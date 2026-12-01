-- |
-- Module      : Haskoin.Node.Chain
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- The block header chain.
--
-- The chain process downloads block headers from connected peers, one peer at a
-- time, connects them to the headers it already has, and stores them in RocksDB.
-- It follows the chain with the most work, and publishes a 'ChainBestBlock'
-- event whenever the best block changes. Once the best block is recent (less
-- than two hours old), has at least the minimum chain work of the network, and
-- no peer is left to sync from, it publishes a single 'ChainSynced' event.
--
-- After a peer has delivered all its headers, it is asked to announce new
-- blocks with headers messages, which are fed back to the chain process by
-- "Haskoin.Node". Peers fall back to inventory messages when they cannot
-- announce with headers, and "Haskoin.Node" feeds those to
-- 'chainBlocksAnnounced'.
--
-- = Why it works this way
--
-- * __One peer at a time.__ Headers form a single chain, so asking several
--   peers for the same range at once would only download it several times.
--   The chain syncs from one peer and moves to the next when it is done or
--   times out, which also means every connected peer eventually gets a chance
--   to show a better chain. "Haskoin.Node.Chain.Sync" decides whose turn it
--   is.
--
-- * __A turn cannot be held forever.__ A turn ends when the peer sends a
--   short batch, or a full batch that brings no header the node did not
--   have, as a peer that replays known headers does. It also ends, with the
--   peer dropped, when it passes the deadline that Bitcoin Core gives its
--   initial headers sync and another peer could take over (see
--   'syncDeadline'). Without these, one peer that kept sending full batches
--   held the turn until it disconnected, and no other peer was asked.
--
-- * __Every hint of unknown blocks is followed.__ A peer announces a new block
--   with a headers message only while it believes the node has the parent.
--   When many blocks are found at once, or the node missed an announcement,
--   the peer sends an inventory message instead, or headers that do not
--   connect. Either way the node asks that peer for headers: at once if
--   another peer holds the turn, as Bitcoin Core does, with at most one
--   request in flight per peer, and again when its turn comes. Ignoring these
--   left the chain stuck at an old height until the peer reconnected.
--
-- * __Quiet means poll.__ If no headers are requested or received for
--   'timeout' seconds, every connected peer is asked for headers again. This
--   costs one small request per peer per quiet period, and ends a stall in
--   which nothing happens at all. A stall in which a peer keeps sending
--   headers is not quiet; the rules above end that one.
--
-- * __Headers are kept before the chain has the minimum work.__ Bitcoin Core
--   first checks that a peer's headers reach the network's minimum chain
--   work and only then stores them (its @HeadersSyncState@). This node
--   stores every valid header at once. During the initial sync, a peer can
--   therefore make the node store a fork of low difficulty, at the cost of
--   its proof of work. The deadline above bounds how long one turn can do
--   this, but not the disk used over many turns.
--
-- * __Most work wins.__ The best chain is the one with the most accumulated
--   proof of work, not the longest or the first seen, as in every Bitcoin
--   implementation.
--
-- * __"Synced" has to be earned.__ Recent headers alone do not prove much: a
--   peer can feed a cheap chain with fresh timestamps. The chain only counts as
--   synced once its work reaches the network's minimum chain work, the same
--   guard Bitcoin Core uses before leaving initial block download. Applications
--   use 'ChainSynced' to start work that only makes sense at the tip, so a false
--   signal would be costly.
--
-- * __Headers are stored, not kept in memory.__ "Haskoin.Node.Chain.Database"
--   describes how, and which key prefixes it uses in the database.
module Haskoin.Node.Chain
  ( ChainConfig (..),
    ChainEvent (..),
    Chain,
    withChain,
    chainRunHeaders,
    HeadersCheck (..),
    HeadersOutcome (..),
    chainCheckHeaders,
    chainCommitHeaders,
    chainLocator,
    chainGetBlock,
    chainGetBest,
    chainGetAncestor,
    chainGetParents,
    chainGetSplitBlock,
    chainPeerConnected,
    chainPeerDisconnected,
    chainIsSynced,
    chainHasHeaders,
    chainBlockMain,
    chainHeaders,
    chainBlocksAnnounced,
    chainSync,
    chainThen,
  )
where

import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (link, withAsync)
import Control.Concurrent.STM
import Control.Monad (filterM, unless, void, when)
import Data.Function (on)
import Data.Functor ((<&>))
import Data.List (isPrefixOf)
import Data.List.NonEmpty qualified as NE
import Data.Maybe (isJust, isNothing)
import Data.String.Conversions (cs)
import Data.Text (Text)
import Data.Time.Clock
import Data.Time.Clock.POSIX (utcTimeToPOSIXSeconds)
import Database.RocksDB (ColumnFamily, DB)
import Haskoin
import Haskoin.Node.Chain.Database
  ( ChainDB (..),
    HeadersCheck (..),
    HeadersOutcome (..),
    initChainDB,
    runHeaders,
    tryHeaders,
  )
import Haskoin.Node.Chain.Sync
import Haskoin.Node.Logger
import Haskoin.Node.Loop (loopForever)
import Haskoin.Node.Peer
import Haskoin.Node.PeerMgr (myVersion)
import NQE
import System.Random (randomRIO)

-- | Configuration for chain syncing process.
data ChainConfig = ChainConfig
  { -- | database handle
    db :: !DB,
    -- | column family
    cf :: !(Maybe ColumnFamily),
    -- | network constants
    net :: !Network,
    -- | send header chain events here
    pub :: !(Publisher ChainEvent),
    -- | seconds to wait for headers from the syncing peer before it is
    -- disconnected; also the quiet period after which all peers are asked for
    -- headers again
    timeout :: !NominalDiffTime,
    -- | log messages here
    logger :: !Logger
  }

-- | Messages handled by the chain process.
data ChainMessage
  = -- | a peer sent headers
    ChainHeaders !Peer ![BlockHeader]
  | -- | a peer announced blocks in an inventory message
    ChainBlocksAnnounced !Peer ![BlockHash]
  | -- | a peer completed the handshake
    ChainPeerConnected !Peer
  | -- | a peer disconnected
    ChainPeerDisconnected !Peer
  | -- | periodic tick to check for timeouts and quiet periods
    ChainPing
  | -- | store headers that were checked, and reply when it is done
    ChainCommit !HeadersCheck !(Listen ())
  | -- | reply once every previous message has been handled
    ChainSyncMsg !(Listen ())

-- | Events originating from chain syncing process.
data ChainEvent
  = -- | chain has new best block
    ChainBestBlock !BlockNode
  | -- | chain is in sync with the network; published only once, with the best
    -- block at that time
    ChainSynced !BlockNode
  deriving stock (Eq, Show)

-- | Handle to a running chain process. Obtain one with 'withChain', or from
-- the 'Haskoin.Node.Node' returned by 'Haskoin.Node.withNode'.
data Chain = Chain
  { -- | configuration
    config :: !ChainConfig,
    -- | mailbox of the chain process
    mailbox :: !(Mailbox ChainMessage),
    -- | syncing state
    state :: !(TVar ChainState),
    -- | reserves the peer that headers are requested from
    owner :: !Owner
  }

instance Eq Chain where
  (==) = (==) `on` (.mailbox)

-- | Mutable state for the header chain process.
data ChainState = ChainState
  { -- | which peers to ask for headers
    sync :: !(SyncState Peer),
    -- | has the header chain ever been considered synced?
    beenInSync :: !Bool
  }

-- | Where the headers of a configuration are stored.
configDB :: ChainConfig -> ChainDB
configDB cfg = ChainDB {db = cfg.db, cf = cfg.cf}

-- | Run a header function of haskoin-core against the database of a chain.
withDB :: Chain -> (forall n. (BlockHeaders n) => n a) -> IO a
withDB ch = runHeaders (configDB ch.config)

-- | Run header functions of haskoin-core, such as 'getAncestor' or
-- 'blockLocator', against the headers of a chain. The functions that start
-- with @chain@ cover the common queries; this is for the rest.
chainRunHeaders ::
  Chain -> (forall n. (BlockHeaders n) => n a) -> IO a
chainRunHeaders = withDB

-- | Start the chain process and pass its handle to the given action. The process
-- is stopped when the action returns, and its exceptions are re-thrown in the
-- calling thread.
--
-- The database is initialised first: purged if its data version is old, and
-- seeded with the genesis block of the network if it has no best block. The
-- current best block is published as a 'ChainBestBlock' event on start.
withChain ::
  ChainConfig -> (Chain -> IO a) -> IO a
withChain cfg action = do
  (inbox, mailbox) <- newMailbox
  now <- getCurrentTime
  st <- newTVarIO ChainState {sync = emptySync now, beenInSync = False}
  owner <- newOwner "Chain"
  let ch = Chain {config = cfg, mailbox = mailbox, state = st, owner = owner}
  initChainDB cfg.net (configDB cfg)
  withAsync (withClock cfg.timeout mailbox (run ch inbox)) $ \a ->
    link a >> action ch
  where
    run ch inbox = do
      withDB ch getBestBlockHeader >>= chainEvent ch . ChainBestBlock
      loopForever $ do
        logDebug cfg.logger "Awaiting event..."
        receive inbox >>= chainMessage ch

-- | Log and publish a chain event.
chainEvent :: Chain -> ChainEvent -> IO ()
chainEvent ch e = do
  case e of
    ChainBestBlock b ->
      logInfo
        ch.config.logger
        ("Best block header at height " <> cs (show b.height))
    ChainSynced b ->
      logInfo
        ch.config.logger
        ("Headers in sync at height " <> cs (show b.height))
  publish e ch.config.pub

-- | Handle a message sent to the chain process.
chainMessage :: Chain -> ChainMessage -> IO ()
chainMessage ch = \case
  ChainPeerConnected p -> do
    logDebug ch.config.logger ("Connected peer " <> p.label)
    update ch (peerConnected p)
    syncNext ch
  ChainPeerDisconnected p -> do
    logDebug ch.config.logger ("Disconnected peer " <> p.label)
    releaseIfSyncing ch p
    update ch (peerDisconnected p)
    syncNext ch
  ChainHeaders p hs -> whenConnected ch p (processHeaders ch p hs)
  ChainBlocksAnnounced p bhs -> whenConnected ch p (processAnnouncement ch p bhs)
  ChainPing -> checkSync ch
  ChainCommit chk r -> commitHeaders ch chk >> atomically (r ())
  ChainSyncMsg r -> atomically (r ())

-- | Ignore messages from peers that are not connected, or that are being
-- disconnected for misbehaving.
whenConnected :: Chain -> Peer -> IO () -> IO ()
whenConnected ch p go =
  getStatus ch p >>= \case
    Just Dropped -> ignore "being dropped"
    Just _ -> go
    Nothing -> ignore "not connected"
  where
    ignore why =
      logDebug ch.config.logger ("Ignoring peer " <> why <> ": " <> p.label)

-- | Import headers sent by a peer.
--
-- An empty message from the syncing peer means it has nothing more. Headers
-- that do not connect mean the node missed an announcement, so the peer is
-- asked for headers. Invalid headers disconnect the peer. After a full
-- message of 'maxHeadersSize' headers the peer is asked for more, and after a
-- shorter one the syncing peer is done.
processHeaders :: Chain -> Peer -> [BlockHeader] -> IO ()
processHeaders ch p [] = do
  logDebug ch.config.logger ("No headers from peer " <> p.label)
  update ch (gotHeaders p)
  syncing <- isSyncing ch p
  when syncing $ finish ch p
processHeaders ch p hs@(h : rest) = do
  logDebug
    ch.config.logger
    ("Processing " <> cs (show (length hs)) <> " headers from peer " <> p.label)
  withDB ch (getBlockHeader h.prev) >>= \case
    Nothing -> do
      logDebug
        ch.config.logger
        ("Headers from peer " <> p.label <> " do not connect")
      update ch (requestSync p)
      syncNext ch
      askAnnouncer ch p
    Just _ -> do
      update ch (gotHeaders p)
      -- Stored headers form a tree from genesis, so the batch brings nothing
      -- new exactly when its last header is stored already.
      known <- isJust <$> chainGetBlock ch (headerHash (NE.last (h NE.:| rest)))
      importHeaders ch hs >>= \case
        Left e -> misbehaving ch p ("could not connect headers: " <> cs e)
        Right lst -> do
          syncing <- isSyncing ch p
          let full = length hs >= fromIntegral maxHeadersSize
          if
            | full && syncing && known -> do
                logDebug ch.config.logger ("No new headers from peer " <> p.label)
                finish ch p
            | full && syncing -> requestHeaders ch p (Just lst)
            | full -> update ch (requestSync p) >> syncNext ch
            | syncing -> finish ch p
            | otherwise -> syncNotif ch

-- | A peer announced blocks in an inventory message. If any is unknown, ask
-- the peer for headers.
processAnnouncement :: Chain -> Peer -> [BlockHash] -> IO ()
processAnnouncement ch p bhs = do
  unknown <- filterM (fmap isNothing . chainGetBlock ch) bhs
  unless (null unknown) $ do
    logDebug
      ch.config.logger
      ( "Peer "
          <> p.label
          <> " announced "
          <> cs (show (length unknown))
          <> " unknown blocks"
      )
    update ch (requestSync p)
    syncNext ch
    askAnnouncer ch p

-- | Ask a peer for headers at once, because it told the node about blocks
-- the node does not have, unless it is the syncing peer, whose request is
-- outstanding, or a request to it is in flight already (see 'mayAsk'). The
-- peer stays queued for its turn as well.
askAnnouncer :: Chain -> Peer -> IO ()
askAnnouncer ch p = do
  now <- getCurrentTime
  s <- (.sync) <$> readTVarIO ch.state
  let syncing = fmap fst (syncingPeer s) == Just p
  when (not syncing && mayAsk now p s) $ do
    best <- withDB ch getBestBlockHeader
    logDebug ch.config.logger ("Asking announcing peer for headers: " <> p.label)
    sendGetHeaders ch now p best

-- | Disconnect the syncing peer if it has not answered in time, or if its
-- turn is past its deadline and another peer can take over. If no peer is
-- syncing, start with a queued one, or queue every peer if nothing has
-- happened for a while.
checkSync :: Chain -> IO ()
checkSync ch = do
  now <- getCurrentTime
  s <- (.sync) <$> readTVarIO ch.state
  let quiet t = now `diffUTCTime` t > ch.config.timeout
  case syncingPeer s of
    Just (p, t)
      | quiet t -> misbehaving ch p "timed out"
      | syncTimedOut now s -> misbehaving ch p "headers sync took too long"
      | otherwise -> return ()
    Nothing
      | not (null (queuedPeers s)) -> syncNext ch
      | quiet (lastActivity s) && not (null (connectedPeers s)) -> do
          logDebug ch.config.logger "No recent header activity, polling peers"
          update ch (pollPeers now)
          syncNext ch
      | otherwise -> return ()

-- | Unless a peer is being synced against already, start with the first queued
-- peer that 'reservePeer' can reserve. Check whether the chain is synced if there
-- is nobody to sync against.
syncNext :: Chain -> IO ()
syncNext ch = do
  s <- (.sync) <$> readTVarIO ch.state
  when (isNothing (syncingPeer s)) $ go (queuedPeers s)
  where
    go [] = syncNotif ch
    go (p : ps) =
      reservePeer ch.owner p >>= \case
        True -> do
          logDebug ch.config.logger ("Syncing against peer " <> p.label)
          now <- getCurrentTime
          best <- withDB ch getBestBlockHeader
          update ch (startSync now (syncDeadline ch.config.net now best) p)
          requestHeaders ch p Nothing
        False -> do
          logDebug ch.config.logger ("Could not lock peer: " <> p.label)
          go ps

-- | Ask the syncing peer for the headers after the given block, or after the
-- best block.
requestHeaders :: Chain -> Peer -> Maybe BlockNode -> IO ()
requestHeaders ch p after = do
  now <- getCurrentTime
  update ch (refreshSync now p)
  bn <- maybe (withDB ch getBestBlockHeader) return after
  sendGetHeaders ch now p bn

-- | Send a peer a request for the headers after the given block, and record
-- it as in flight.
--
-- The locator walks down the stored headers, and fails only when the store
-- lacks an ancestor of a stored block, which a store that only
-- 'connectBlocks' writes never does. The request then cannot be made: the
-- failure is logged as an error, and the peer is let go as one that sent
-- bad headers is ('misbehaving'), so that the node goes on with the others
-- rather than stop.
sendGetHeaders :: Chain -> UTCTime -> Peer -> BlockNode -> IO ()
sendGetHeaders ch now p bn =
  withDB ch (blockLocator bn) >>= \case
    Left e -> do
      logError ch.config.logger ("No block locator at height " <> cs (show bn.height) <> ": " <> cs e)
      misbehaving ch p "no block locator to ask for headers"
    Right loc -> do
      update ch (askHeaders now p)
      logDebug
        ch.config.logger
        ( "Requesting headers after height "
            <> cs (show bn.height)
            <> " from peer "
            <> p.label
        )
      MGetHeaders GetHeaders {version = myVersion, locator = loc, stop = zero}
        `sendMessage` p
  where
    zero = "0000000000000000000000000000000000000000000000000000000000000000"

-- | The syncing peer has no more headers. Ask it to announce new blocks with
-- headers, release it, and move on.
finish :: Chain -> Peer -> IO ()
finish ch p = do
  logDebug ch.config.logger ("Releasing syncing peer " <> p.label)
  MSendHeaders `sendMessage` p
  update ch (finishSync p)
  void (releasePeer ch.owner p)
  syncNext ch

-- | Disconnect a peer that sent invalid headers or timed out, and move on
-- without waiting for its disconnection.
misbehaving :: Chain -> Peer -> Text -> IO ()
misbehaving ch p why = do
  logWarn ch.config.logger ("Disconnecting peer " <> p.label <> ": " <> why)
  releaseIfSyncing ch p
  update ch (dropPeer p)
  killPeer p
  syncNext ch

-- | Release a peer reserved for syncing.
releaseIfSyncing :: Chain -> Peer -> IO ()
releaseIfSyncing ch p = do
  syncing <- isSyncing ch p
  when syncing . void $ releasePeer ch.owner p

-- | Apply a transition to the sync state.
update :: Chain -> (SyncState Peer -> SyncState Peer) -> IO ()
update ch f = atomically . modifyTVar ch.state $ \s -> s {sync = f s.sync}

getStatus :: Chain -> Peer -> IO (Maybe PeerStatus)
getStatus ch p = peerStatus p . (.sync) <$> readTVarIO ch.state

isSyncing :: Chain -> Peer -> IO Bool
isSyncing ch p =
  getStatus ch p <&> \case
    Just (Syncing _ _) -> True
    _ -> False

-- | Check a run of headers against the chain and store nothing. Any thread
-- may call it: it only reads the database.
chainCheckHeaders :: Chain -> [BlockHeader] -> IO HeadersCheck
chainCheckHeaders ch hs = case hs of
  [] -> return HeadersCheck {outcome = HeadersUnconnected, fresh = []}
  first : _
    | not (chained hs) -> bad HeadersDisordered
    | not (all (isValidPOW net) hs) -> bad HeadersBadProofOfWork
    | otherwise ->
        chainGetBlock ch first.prev >>= \case
          Nothing -> bad HeadersUnconnected
          Just _ -> do
            now <- getCurrentTime
            let timestamp = floor (utcTimeToPOSIXSeconds now)
            (result, added, _) <- tryHeaders (configDB ch.config) (connectBlocks net timestamp hs)
            -- The trial stores every header that it connects, also one that
            -- the database has: only the others are new.
            fresh <- filterM (fmap isNothing . chainGetBlock ch . headerHash . (.header)) added
            return $ case result of
              Right (lst : _) -> HeadersCheck {outcome = HeadersConnect lst, fresh}
              Right [] -> HeadersCheck {outcome = HeadersUnconnected, fresh = []}
              Left e
                | "Invalid header timestamp" `isPrefixOf` e -> HeadersCheck {outcome = HeadersTooEarly e, fresh}
                | otherwise -> HeadersCheck {outcome = HeadersBad e, fresh}
  where
    net = ch.config.net
    bad o = return HeadersCheck {outcome = o, fresh = []}
    chained (a : b : rest) = headerHash a == b.prev && chained (b : rest)
    chained _ = True

-- | Store the new headers of a check, and publish the best block if they
-- change it. The chain process does the writing, after everything it was
-- sent before; the call returns when it is done.
chainCommitHeaders :: Chain -> HeadersCheck -> IO ()
chainCommitHeaders ch chk
  | null chk.fresh = return ()
  | otherwise = ChainCommit chk `query` ch.mailbox

-- | Store checked headers; runs in the chain process. Headers checked by
-- two connections at once are stored one after the other: a node says the
-- same of a header whoever checks it, and the best block is chosen again
-- from the one stored now.
commitHeaders :: Chain -> HeadersCheck -> IO ()
commitHeaders ch chk = do
  before <- withDB ch getBestBlockHeader
  let after = foldl chooseBest before chk.fresh
  withDB ch $ do
    addBlockHeaders chk.fresh
    when (after /= before) $ setBestBlockHeader after
  now <- getCurrentTime
  update ch (touchSync now)
  when (before.header /= after.header) $ chainEvent ch (ChainBestBlock after)
  syncNotif ch

-- | The locator of a block: the hashes that a @getheaders@ for what comes
-- after it carries. Empty for a block whose ancestors the chain lacks.
chainLocator :: Chain -> BlockNode -> IO [BlockHash]
chainLocator ch bn = either (const []) id <$> withDB ch (blockLocator bn)

-- | Validate and store a run of headers, and publish the best block if it
-- changed. Returns the node of the last header.
--
-- The best block is compared even when a header fails. haskoin-core's
-- 'connectBlocks' keeps the headers before the one that failed, and they may
-- have moved the best block.
importHeaders ::
  Chain -> [BlockHeader] -> IO (Either String BlockNode)
importHeaders ch hs = do
  now <- getCurrentTime
  let timestamp = floor (utcTimeToPOSIXSeconds now)
  before <- withDB ch getBestBlockHeader
  result <- withDB ch (connectBlocks ch.config.net timestamp hs)
  after <- withDB ch getBestBlockHeader
  when (before.header /= after.header) $
    chainEvent ch (ChainBestBlock after)
  case result of
    Left e -> do
      -- the caller disconnects the peer and says why, with a warning
      logDebug ch.config.logger ("connectBlocks: " <> cs e)
      return (Left e)
    Right [] -> return (Left "no headers")
    Right (lst : _) -> do
      update ch (touchSync now)
      return (Right lst)

-- | Publish a 'ChainSynced' event the first time the chain is synced (see
-- 'isSynced').
syncNotif :: Chain -> IO ()
syncNotif ch = do
  best <- withDB ch getBestBlockHeader
  now <- getCurrentTime
  notify <- atomically $ do
    s <- readTVar ch.state
    if isSynced ch.config.net now best s.sync && not s.beenInSync
      then writeTVar ch.state s {beenInSync = True} >> return True
      else return False
  when notify $ chainEvent ch (ChainSynced best)

-- | Run a loop in the background that sends a 'ChainPing' to the chain
-- process at random intervals. They are at most a quarter of the timeout, so
-- timeouts are noticed promptly, and between 0.1 and 20 seconds, so a short
-- timeout does not make the chain spin and a long one does not make it doze.
withClock ::
  NominalDiffTime -> Mailbox ChainMessage -> IO a -> IO a
withClock to mbox go =
  withAsync clock $ \a -> link a >> go
  where
    upper :: Int
    upper = max 100000 (min 20000000 (floor (to * 1000000) `div` 4))
    clock = loopForever $ do
      threadDelay =<< randomRIO (upper `div` 10, upper)
      ChainPing `send` mbox

-- | Get a block header from the block chain. Returns headers on side chains
-- too; use 'chainBlockMain' to check whether a block is in the main chain.
chainGetBlock :: Chain -> BlockHash -> IO (Maybe BlockNode)
chainGetBlock ch bh = withDB ch (getBlockHeader bh)

-- | Get best block header from chain process.
chainGetBest :: Chain -> IO BlockNode
chainGetBest ch = withDB ch getBestBlockHeader

-- | Get ancestor of 'BlockNode' at 'BlockHeight' from chain process. Returns
-- 'Nothing' if the height is above that of the node.
chainGetAncestor ::
  Chain -> BlockHeight -> BlockNode -> IO (Maybe BlockNode)
chainGetAncestor ch h bn = withDB ch (getAncestor h bn)

-- | Get parents of 'BlockNode' starting at 'BlockHeight' from chain process.
-- The result is in ascending order, from the block at the given height up to
-- the parent of the given node, which is not included.
chainGetParents ::
  Chain -> BlockHeight -> BlockNode -> IO [BlockNode]
chainGetParents ch height = go []
  where
    go acc b
      | height >= b.height = return acc
      | otherwise =
          chainGetBlock ch b.header.prev >>= \case
            Nothing -> return acc
            Just p -> go (p : acc) p

-- | Get last common block from chain process: the most recent block that is an
-- ancestor of both nodes. 'Nothing' when the store lacks an ancestor of one of
-- them, which a store that only the chain process writes never does.
chainGetSplitBlock ::
  Chain -> BlockNode -> BlockNode -> IO (Maybe BlockNode)
chainGetSplitBlock ch l r = withDB ch (splitPoint l r)

-- | Notify chain that a new peer is connected. It is queued to be asked for
-- headers.
chainPeerConnected :: Chain -> Peer -> IO ()
chainPeerConnected ch p = ChainPeerConnected p `send` ch.mailbox

-- | Notify chain that a peer has disconnected.
chainPeerDisconnected :: Chain -> Peer -> IO ()
chainPeerDisconnected ch p = ChainPeerDisconnected p `send` ch.mailbox

-- | Is given 'BlockHash' in the main chain?
chainBlockMain :: Chain -> BlockHash -> IO Bool
chainBlockMain ch bh = do
  best <- chainGetBest ch
  chainGetBlock ch bh >>= \case
    Nothing -> return False
    Just bn -> (== Just bn) <$> chainGetAncestor ch bn.height best

-- | Is chain in sync with network? Once 'True', it stays 'True' even if the
-- chain falls behind later.
chainIsSynced :: Chain -> IO Bool
chainIsSynced ch = (.beenInSync) <$> readTVarIO ch.state

-- | Whether the chain has the headers of its peers: a peer is connected,
-- and headers are awaited from none, neither the one that is being synced
-- against nor one that waits its turn.
--
-- This is not 'chainIsSynced', which also asks that the best block be
-- recent and have the work of the network, and which stays 'True' once it
-- was. A network where no block was found for hours has no recent block,
-- and a node that has every header of it is at its tip all the same. Use
-- this to tell a node that is still taking headers, two thousand at a
-- time, from one that has them: while they come, an application that
-- imports the blocks catches up with the last header that the node has
-- again and again, and is at no tip.
--
-- With no peer it is 'False': there is nobody to have the headers of.
chainHasHeaders :: Chain -> IO Bool
chainHasHeaders ch = do
  s <- (.sync) <$> readTVarIO ch.state
  return (not (null (connectedPeers s)) && isNothing (syncingPeer s) && null (queuedPeers s))

-- | Peer sends a bunch of headers to the chain process. "Haskoin.Node" calls
-- this for every headers message received from an online peer.
chainHeaders :: Chain -> Peer -> [BlockHeader] -> IO ()
chainHeaders ch p hs = ChainHeaders p hs `send` ch.mailbox

-- | Peer announced blocks in an inventory message. If any of them is unknown,
-- the peer is asked for headers. "Haskoin.Node" calls this for every
-- inventory message with blocks received from an online peer.
chainBlocksAnnounced :: Chain -> Peer -> [BlockHash] -> IO ()
chainBlocksAnnounced ch p bhs = ChainBlocksAnnounced p bhs `send` ch.mailbox

-- | Wait until the chain process has handled every message sent to it before.
chainSync :: Chain -> IO ()
chainSync ch = ChainSyncMsg `query` ch.mailbox

-- | Run an action once the chain process has handled every message sent to
-- it before, without waiting for that. "Haskoin.Node" uses it to finish a
-- peer's headers or inventory message only when the chain has dealt with it,
-- so that the backpressure of that one peer holds while the messages of all
-- the other peers keep flowing. 'chainSync' would block the caller for as
-- long as the chain is busy, and the chain can be busy for seconds while it
-- imports headers.
chainThen :: Chain -> STM () -> IO ()
chainThen ch act = ChainSyncMsg (const act) `send` ch.mailbox
