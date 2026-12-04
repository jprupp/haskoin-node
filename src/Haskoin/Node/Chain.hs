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
--   request in flight per peer (at once always on Bitcoin Cash, as Bitcoin
--   Cash Node does), and again when its turn comes. Ignoring these
--   left the chain stuck at an old height until the peer reconnected.
--
-- * __Quiet means poll.__ If no headers are requested or received for
--   'timeout' seconds, every connected peer is asked for headers again. This
--   costs one small request per peer per quiet period, and ends a stall in
--   which nothing happens at all. A stall in which a peer keeps sending
--   headers is not quiet; the rules above end that one.
--
-- * __The rules of the reference node decide what is kept.__ A message
--   of headers is taken as Bitcoin Core 32.1 or Bitcoin Cash Node 29.2.0
--   takes it ("Haskoin.Node.Chain.Receive"). On Bitcoin no header is stored
--   before its chain shows the anti-DoS work: a peer that feeds a long chain
--   of cheap headers goes through the two-phase sync of Core
--   ("Haskoin.Node.Chain.HeadersSync") and leaves nothing behind. On
--   Bitcoin Cash, as in its node, every valid header is stored, and no
--   fork below the final block is taken ("Haskoin.Node.Chain.Finalization").
--   The machine of Bitcoin Core in haskoin-core keeps no commitments, so
--   this cannot be left to it.
--
-- * __Every peer once the chain is recent.__ Both reference nodes ask one
--   peer at a time while the best header is more than a day old, and every
--   peer that connects after that, starting from the parent of the best
--   header so that a peer at the same tip answers with one header.
--
-- * __The application's verdicts are kept.__ A block that the application
--   marks invalid ('chainMarkInvalid') is never followed again, nor any
--   header built on it, and the best header is the best one without it. The
--   mark is on the block only, and a header is invalid when a marked block
--   is its ancestor; the tips of the tree of headers, kept by the store, give
--   the next best branch at once.
--
-- * __Most work wins.__ The best chain is the one with the most accumulated
--   proof of work, not the longest or the first seen, as in every Bitcoin
--   implementation.
--
-- * __\"Synced\" has to be earned.__ Recent headers alone do not prove much: a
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
    chainNewHeadersSync,
    chainLocator,
    chainHeadersStart,
    chainGetBlock,
    chainGetBest,
    chainGetAncestor,
    chainGetAncestorEither,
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

    -- * Invalid blocks, tips and the application
    ChainTip (..),
    chainMarkInvalid,
    chainReconsider,
    chainIsInvalid,
    chainTips,
    chainNewTip,
    chainActiveTip,
    chainFinalized,
  )
where

import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (link, withAsync)
import Control.Concurrent.STM
import Control.Monad (filterM, forM, forM_, unless, void, when)
import Data.Function (on)
import Data.Functor ((<&>))
import Data.List (isPrefixOf)
import Data.Int (Int64)
import Data.List (sortOn)
import Data.Maybe (isJust, isNothing, listToMaybe)
import Data.String.Conversions (cs)
import Data.Text (Text)
import Data.Time.Clock
import Data.Time.Clock.POSIX (posixSecondsToUTCTime, utcTimeToPOSIXSeconds)
import Data.Word (Word64)
import Database.RocksDB (ColumnFamily, DB)
import Haskoin
import Haskoin.Node.Chain.Database
  ( ChainDB (..),
    HeadersCheck (..),
    HeadersOutcome (..),
    deleteMark,
    getMarks,
    getTips,
    initChainDB,
    putMark,
    runHeaders,
    tryHeaders,
  )
import Haskoin.Node.Chain.Finalization qualified as F
import Haskoin.Node.Chain.HeadersSync (HeadersSyncState, SyncSeed (..), headersSyncParams, newHeadersSync)
import Haskoin.Node.Chain.Receive
import Haskoin.Node.Chain.Sync
import Haskoin.Node.Logger
import Haskoin.Node.Loop (labelled, loopForever)
import Haskoin.Node.Peer
import Haskoin.Node.PeerMgr (myVersion)
import NQE
import System.Random (randomIO, randomRIO)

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
  | -- | the application found this block invalid; reply whether it was
    -- marked
    ChainMark !BlockHash !(Listen Bool)
  | -- | take the marks off this block, its ancestors and descendants; reply
    -- whether there was one
    ChainUnmark !BlockHash !(Listen Bool)
  | -- | the tip of the blocks that the application validated moved here
    ChainNewTip !BlockHash

-- | Events originating from chain syncing process.
data ChainEvent
  = -- | chain has new best block
    ChainBestBlock !BlockNode
  | -- | chain is in sync with the network; published only once, with the best
    -- block at that time
    ChainSynced !BlockNode
  | -- | the application marked this block invalid: it and every header
    -- that descends from it are never followed again. A 'ChainBestBlock'
    -- comes first when the best header was one of them. A downloader drops
    -- its requests for the blocks that descend from this one.
    ChainInvalidated !BlockNode
  | -- | the marks on this block, its ancestors and its descendants were
    -- taken off; a 'ChainBestBlock' comes first if their chain is now the
    -- best
    ChainReconsidered !BlockNode
  deriving stock (Eq, Show)

-- | A tip of the tree of headers: a header that no stored header follows,
-- as @getchaintips@ of the reference nodes lists them. The best header is
-- one of them, unless it was marked.
data ChainTip = ChainTip
  { node :: !BlockNode,
    -- | the header is marked invalid or descends from a marked block
    invalid :: !Bool,
    -- | the best header that is not marked on the branch of this tip: the
    -- tip itself when it is valid, otherwise the parent of the lowest mark
    -- under it
    valid :: !BlockNode
  }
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
    owner :: !Owner,
    -- | the best header, as last stored: 'chainGetBest' reads it here and
    -- not in the database, as each connection does on every step (see
    -- 'Haskoin.Node.Driver'). The chain process writes it when it publishes
    -- a 'ChainBestBlock' ('chainEvent'), right after it stored it; a run of
    -- 'chainRunHeaders' reads it again from the database.
    best :: !(TVar BlockNode),
    -- | how many times the chain process wrote @best@: a run of
    -- 'chainRunHeaders' does not put back a best header that it read before
    -- the chain process stored a newer one
    bestWrites :: !(TVar Word64)
  }

instance Eq Chain where
  (==) = (==) `on` (.mailbox)

-- | Mutable state for the header chain process.
data ChainState = ChainState
  { -- | which peers to ask for headers
    sync :: !(SyncState Peer),
    -- | has the header chain ever been considered synced?
    beenInSync :: !Bool,
    -- | what the chain keeps for each peer while it takes its headers
    receivers :: ![(Peer, Receiver)],
    -- | the blocks that the application marked invalid
    marks :: ![BlockNode],
    -- | the tip of the blocks that the application validated
    active :: !BlockNode,
    -- | the final block of Bitcoin Cash Node ("Haskoin.Node.Chain.Finalization")
    finalized :: !(Maybe BlockNode),
    -- | when the headers of the last two hours were received
    arrivals :: !F.Received,
    -- | when the chain started
    started :: !UTCTime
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
--
-- The functions may write, as 'connectBlocks' does, and so the best header
-- that 'chainGetBest' keeps in memory is read again from the database after
-- the run: one read more. It is not put back if the chain process stored a
-- best header in the meantime, which is then the newer one.
chainRunHeaders ::
  Chain -> (forall n. (BlockHeaders n) => n a) -> IO a
chainRunHeaders ch act = do
  before <- readTVarIO ch.bestWrites
  r <- withDB ch act
  stored <- withDB ch getBestBlockHeader
  atomically $ do
    now <- readTVar ch.bestWrites
    when (now == before) $ writeTVar ch.best stored
  return r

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
  initChainDB cfg.net (configDB cfg)
  bestVar <- runHeaders (configDB cfg) getBestBlockHeader >>= newTVarIO
  writes <- newTVarIO 0
  marked <- getMarks (configDB cfg)
  -- a mark is put only on a header that the store has, and the two are
  -- deleted together ('purgeChainDB')
  markNodes <- forM marked $ \h ->
    runHeaders (configDB cfg) (getBlockHeader h) >>= \case
      Just n -> return n
      Nothing -> error ("withChain: the store has a mark on block " <> cs (blockHashToHex h) <> " and not its header")
  st <-
    newTVarIO
      ChainState
        { sync = emptySync now,
          beenInSync = False,
          receivers = [],
          marks = markNodes,
          active = genesisNode cfg.net,
          finalized = Nothing,
          arrivals = F.noneReceived,
          started = now
        }
  owner <- newOwner "Chain"
  let ch = Chain {config = cfg, mailbox = mailbox, state = st, owner = owner, best = bestVar, bestWrites = writes}
  withAsync (labelled "chain" (withClock cfg.timeout mailbox (run ch inbox))) $ \a ->
    link a >> action ch
  where
    run ch inbox = do
      withDB ch getBestBlockHeader >>= chainEvent ch . ChainBestBlock
      loopForever $ do
        logDebug cfg.logger "Awaiting event..."
        receive inbox >>= chainMessage ch

-- | Log and publish a chain event. A 'ChainBestBlock' is published by the
-- chain process right after it stored the best header, and by nothing else:
-- the copy in memory that 'chainGetBest' reads is written here, so that no
-- way of storing a best header can forget it.
chainEvent :: Chain -> ChainEvent -> IO ()
chainEvent ch e = do
  case e of
    ChainBestBlock b -> do
      atomically $ do
        writeTVar ch.best b
        modifyTVar' ch.bestWrites (+ 1)
      logInfo
        ch.config.logger
        ("Best block header at height " <> cs (show b.height))
    ChainSynced b ->
      logInfo
        ch.config.logger
        ("Headers in sync at height " <> cs (show b.height))
    ChainInvalidated b ->
      logWarn
        ch.config.logger
        ("Block marked invalid at height " <> cs (show b.height) <> ": " <> blockHashToHex (headerHash b.header))
    ChainReconsidered b ->
      logInfo
        ch.config.logger
        ("Marks taken off at height " <> cs (show b.height) <> ": " <> blockHashToHex (headerHash b.header))
  publish e ch.config.pub

-- | Handle a message sent to the chain process.
chainMessage :: Chain -> ChainMessage -> IO ()
chainMessage ch = \case
  ChainPeerConnected p -> do
    logDebug ch.config.logger ("Connected peer " <> p.label)
    known <- isJust <$> getStatus ch p
    unless known $ do
      -- Bitcoin Cash Node asks for headers announcements right after the
      -- handshake (@VERACK@); Bitcoin Core once the peer has shown a chain
      -- with the minimum work ('receiveAfter')
      when (rulesOf ch.config.net == BchnRules) $ MSendHeaders `sendMessage` p
      now <- getCurrentTime
      best <- withDB ch getBestBlockHeader
      -- Both nodes ask one peer at a time while the best header is more
      -- than a day old, and every peer once it is not
      -- (@m_best_header->Time() > NodeClock::now() - 24h@).
      if now `diffUTCTime` blockTime best < 24 * 3600
        then do
          update ch (peerConnectedIdle p)
          sendGetHeaders ch now p =<< chainHeadersStart ch best
        else do
          update ch (peerConnected p)
          syncNext ch
  ChainPeerDisconnected p -> do
    logDebug ch.config.logger ("Disconnected peer " <> p.label)
    releaseIfSyncing ch p
    update ch (peerDisconnected p)
    atomically . modifyTVar' ch.state $ \s ->
      let rs = filter ((/= p) . fst) s.receivers
       in foldr seq () rs `seq` s {receivers = rs}
    syncNext ch
  ChainHeaders p hs -> whenConnected ch p (processHeaders ch p hs)
  ChainBlocksAnnounced p bhs -> whenConnected ch p (processAnnouncement ch p bhs)
  ChainPing -> checkSync ch
  ChainCommit chk r -> commitHeaders ch chk >> atomically (r ())
  ChainSyncMsg r -> atomically (r ())
  ChainMark h r -> markInvalid ch h >>= atomically . r
  ChainUnmark h r -> reconsider ch h >>= atomically . r
  ChainNewTip h -> newTip ch h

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

-- | Take the headers of a peer, as the reference node of the network does
-- ("Haskoin.Node.Chain.Receive"): check them, feed a low-work sync, start
-- one, or validate and store them, and do what follows.
--
-- The turn of the syncing peer goes on while a @getheaders@ is sent to it
-- for more, and ends otherwise: when it has nothing more, when its chain has
-- too little work and its message was not full, when its low-work sync ends,
-- and when a full message brings no header the node did not have.
processHeaders :: Chain -> Peer -> [BlockHeader] -> IO ()
processHeaders ch p hs = do
  logDebug ch.config.logger ("Processing " <> cs (show (length hs)) <> " headers from peer " <> p.label)
  r0 <- getReceiver ch p
  case receiveEarly net hs r0 of
    EarlyDone r acts -> setReceiver ch p r >> settle ch p acts
    EarlyGo r acts pend -> do
      setReceiver ch p r
      look <- lookFor pend
      case receiveLate net look pend r of
        LateDone r' acts' -> setReceiver ch p r' >> settle ch p (acts <> acts')
        LateLowWork r' acts' par -> do
          setReceiver ch p r'
          case headersSyncParams net of
            Nothing -> settle ch p (acts <> acts' <> [Note "Ignoring low-work chain"])
            Just _ ->
              lowWorkFrom ch par look.threshold >>= \case
                Nothing -> settle ch p (acts <> acts' <> [Note "No low-work sync: the clock is behind the chain"])
                Just st -> do
                  let (r'', acts'') = startLowWork net st pend.headers r'
                  setReceiver ch p r''
                  settle ch p (acts <> acts' <> acts'')
        LateProcess r' acts' pend' -> do
          setReceiver ch p r'
          acts'' <- store pend' r'
          settle ch p (acts <> acts' <> acts'')
  where
    net = ch.config.net
    lookFor pend = do
      st <- readTVarIO ch.state
      let first = listToMaybe pend.headers
          lastH = listToMaybe (reverse pend.headers)
      par <- maybe (return Nothing) (chainGetBlock ch . (.prev)) first
      onBest <- case lastH of
        Nothing -> return False
        Just h ->
          chainGetBlock ch (headerHash h) >>= \case
            Nothing -> return False
            Just n -> do
              best <- chainGetBest ch
              let onTo top = (== Just n) <$> chainGetAncestor ch n.height top
              (||) <$> onTo best <*> onTo st.active
      return Look {parent = par, lastOnBest = onBest, threshold = antiDoSThreshold net st.active}
    -- validate and store, then what follows
    store pend r = do
      known <- case reverse pend.headers of
        lastH : _ -> isJust <$> chainGetBlock ch (headerHash lastH)
        [] -> return True
      refused <- refusal ch pend.headers
      result <- case refused of
        Just e -> return (Left e)
        Nothing -> do
          arrived ch pend.headers
          importHeaders ch pend.headers
      case result of
        Left e -> do
          let (r', acts) = afterInvalid (rulesOf net) (classify (rulesOf net) e) r
          setReceiver ch p r'
          return (Note ("Headers refused: " <> cs e) : acts)
        Right lst -> do
          st <- readTVarIO ch.state
          loc <- chainLocator ch lst
          let (r', acts, sendHdrs) = receiveAfter net pend lst loc (not st.beenInSync) r
              full = pend.count == maxHeadersResults
          setReceiver ch p r'
          when sendHdrs $ MSendHeaders `sendMessage` p
          syncing <- isSyncing ch p
          -- a full message of headers the node had: the peer replays
          return $
            if full && syncing && known && not pend.validated
              then [Note "No new headers"] <> filter (not . isAsk) acts
              else acts
    isAsk = \case
      Ask _ -> True
      _ -> False

-- | @TryLowWorkHeadersSync@: a low-work sync (@HeadersSyncState@) of a
-- chain that starts after this stored header, with fresh randomness and
-- the anti-DoS threshold of now. 'Nothing' on a network without the
-- low-work sync, and when the clock is behind the chain. The chain uses it
-- for the peers it syncs from; "Haskoin.Node.Driver" for the peers that
-- connected, whose machine keeps no commitments of its own.
chainNewHeadersSync :: Chain -> BlockNode -> IO (Maybe HeadersSyncState)
chainNewHeadersSync ch par = do
  st <- readTVarIO ch.state
  lowWorkFrom ch par (antiDoSThreshold ch.config.net st.active)

lowWorkFrom :: Chain -> BlockNode -> Integer -> IO (Maybe HeadersSyncState)
lowWorkFrom ch par threshold = case headersSyncParams net of
  Nothing -> return Nothing
  Just params -> do
    seed <- SyncSeed <$> randomIO <*> randomIO <*> randomIO
    -- the median time past fails only when the store lacks an ancestor
    -- of a stored header, as 'chainGetAncestor' raises for
    start <- either (error . ("lowWorkFrom: median time past: " <>)) id <$> withDB ch (mtp par)
    loc <- chainLocator ch par
    nowMicros <- (\t -> floor (utcTimeToPOSIXSeconds t * 1000000) :: Int64) <$> getCurrentTime
    case newHeadersSync net params seed par start loc threshold nowMicros of
      Left e -> do
        logError ch.config.logger ("Initial headers sync: " <> cs (show e))
        return Nothing
      Right st -> return (Just st)
  where
    net = ch.config.net

-- | Do what a message of headers comes to, and end the turn of the syncing
-- peer if nothing more is asked of it.
settle :: Chain -> Peer -> [Action] -> IO ()
settle ch p acts = do
  syncing <- isSyncing ch p
  now <- getCurrentTime
  goOn <- or <$> mapM (act now syncing) acts
  dropped <- (== Just Dropped) <$> getStatus ch p
  when (syncing && not goOn && not dropped) $ finish ch p
  syncNext ch
  where
    act now syncing = \case
      Answered -> update ch (gotHeaders p) >> return False
      Ask loc
        | syncing -> do
            update ch (refreshSync now p)
            sendLocator ch now p loc
            return True
        | otherwise -> do
            s <- (.sync) <$> readTVarIO ch.state
            when (mayAsk now p s) $ sendLocator ch now p loc
            return False
      AskBest -> do
        update ch (requestSync p)
        askAnnouncer ch p
        return False
      AskBestNow -> do
        update ch (requestSync p)
        best <- withDB ch getBestBlockHeader
        sendGetHeaders ch now p best
        return False
      Punish n why -> do
        r <- getReceiver ch p
        when (rulesOf ch.config.net == CoreRules || r.score >= banScore) $
          misbehaving ch p why
        when (rulesOf ch.config.net == BchnRules && r.score < banScore) $
          logDebug ch.config.logger ("Peer " <> p.label <> " charged " <> cs (show n) <> ": " <> why)
        return False
      LetGo why -> misbehaving ch p why >> return False
      Note why -> logDebug ch.config.logger ("Peer " <> p.label <> ": " <> why) >> return False

-- | The headers that a run of headers cannot be given, whatever their own
-- validity: one that is marked invalid (@duplicate@), the first new one on
-- a marked block (@bad-prevblk@), and under the rules of Bitcoin Cash Node
-- the first new one that leaves the chain below the final block
-- (@bad-header-finalization@). 'Nothing' when none.
refusal :: Chain -> [BlockHeader] -> IO (Maybe String)
refusal ch hs = do
  st <- readTVarIO ch.state
  if null st.marks && isNothing st.finalized
    then return Nothing
    else go st hs
  where
    go _ [] = return Nothing
    go st (h : rest) =
      chainGetBlock ch (headerHash h) >>= \case
        Just n -> do
          bad <- markedUnder ch st.marks n
          if bad then return (Just "duplicate: block was marked invalid") else go st rest
        Nothing ->
          chainGetBlock ch h.prev >>= \case
            Nothing -> return Nothing
            Just par -> do
              bad <- markedUnder ch st.marks par
              final <- case st.finalized of
                Just f -> (/= Just f) <$> chainGetAncestor ch f.height par
                Nothing -> return False
              return $
                if
                  | bad -> Just "bad-prevblk: parent was marked invalid"
                  | final -> Just "bad-header-finalization: forks below the final block"
                  | otherwise -> Nothing

-- | Remember when new headers arrived, for the finalization of Bitcoin Cash
-- Node: the batch, from its first header that the chain does not have.
arrived :: Chain -> [BlockHeader] -> IO ()
arrived ch hs = forM_ (F.finalizationParams ch.config.net) $ \params -> do
  fresh <- filterM (fmap isNothing . chainGetBlock ch . headerHash) hs
  case (fresh, reverse fresh) of
    (first : _, lastH : _) ->
      chainGetBlock ch first.prev >>= \case
        Nothing -> return ()
        Just par -> do
          now <- getCurrentTime
          let top = par.height + fromIntegral (length fresh)
              lastNode = BlockNode {header = lastH, height = top, work = 0, skip = headerHash lastH}
          -- the node of the last header is stored by the import; only its
          -- height and hash are read
          atomically . modifyTVar' ch.state $ \s ->
            let kept = F.prune params now s.arrivals
             in s {arrivals = F.received now (headerHash par.header) (par.height + 1) lastNode kept}
    _ -> return ()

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
-- the node does not have. Under the rules of Bitcoin Core, not if it is the
-- syncing peer, whose request is outstanding, or if a request to it is in
-- flight already (see 'mayAsk', @MaybeSendGetHeaders@). Bitcoin Cash Node
-- keeps no time of its requests, and answers every announcement of an
-- unknown block with a @getheaders@ (@ProcessMessage@, @INV@): a request
-- that a peer never answered, such as the one sent when it connected while
-- it was in its initial block download, which Bitcoin Cash Node ignores,
-- does not hold back the next one. The peer stays queued for its turn as
-- well.
askAnnouncer :: Chain -> Peer -> IO ()
askAnnouncer ch p = do
  now <- getCurrentTime
  s <- (.sync) <$> readTVarIO ch.state
  let syncing = fmap fst (syncingPeer s) == Just p
      bchn = rulesOf ch.config.net == BchnRules
  when (bchn || (not syncing && mayAsk now p s)) $ do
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
          s' <- (.sync) <$> readTVarIO ch.state
          update ch (startSync now (syncDeadline ch.config.net now best) p)
          -- a request in flight to the peer starts the turn: its answer is
          -- awaited, and no second one is sent (@MaybeSendGetHeaders@)
          if mayAsk now p s'
            then requestHeaders ch p Nothing
            else update ch (refreshSync now p)
        False -> do
          logDebug ch.config.logger ("Could not lock peer: " <> p.label)
          go ps

-- | Ask the syncing peer for the headers after the given block, or after the
-- parent of the best block ('chainHeadersStart').
requestHeaders :: Chain -> Peer -> Maybe BlockNode -> IO ()
requestHeaders ch p after = do
  now <- getCurrentTime
  update ch (refreshSync now p)
  bn <- maybe (withDB ch getBestBlockHeader >>= chainHeadersStart ch) return after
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
      logDebug ch.config.logger ("Requesting headers after height " <> cs (show bn.height) <> " from peer " <> p.label)
      sendLocator ch now p loc

-- | Send a peer a request for the headers after a locator, and record it as
-- in flight.
sendLocator :: Chain -> UTCTime -> Peer -> [BlockHash] -> IO ()
sendLocator ch now p loc = do
  update ch (askHeaders now p)
  MGetHeaders GetHeaders {version = myVersion, locator = loc, stop = zero} `sendMessage` p
  where
    zero = "0000000000000000000000000000000000000000000000000000000000000000"

-- | Where a first request for headers starts: the parent of the best
-- header, so that a peer at the same tip answers with one header and not
-- none, and the node learns its best block, as both reference nodes do
-- (@pindexStart->pprev@). The genesis block, which has no parent, is its
-- own start, as @pindexStart->pprev ? pindexStart->pprev : pindexStart@.
--
-- Raises an error when the store lacks the parent of a stored header that
-- is not the genesis block: the chain process writes a header only with
-- its parent, so the store is corrupt ('chainGetAncestor').
chainHeadersStart :: Chain -> BlockNode -> IO BlockNode
chainHeadersStart ch best
  | best.height == 0 = return best
  | otherwise =
      chainGetBlock ch best.header.prev >>= \case
        Just par -> return par
        Nothing ->
          error . cs $
            "chainHeadersStart: the store has no parent of block "
              <> blockHashToHex (headerHash best.header)
              <> " at height "
              <> cs (show best.height)

-- | The time of a header.
blockTime :: BlockNode -> UTCTime
blockTime bn = posixSecondsToUTCTime (fromIntegral bn.header.timestamp)

-- | The syncing peer has no more headers. Release it, and move on.
finish :: Chain -> Peer -> IO ()
finish ch p = do
  logDebug ch.config.logger ("Releasing syncing peer " <> p.label)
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
update ch f = atomically . modifyTVar' ch.state $ \s ->
  let y = f s.sync
   in evaluatedSync y `seq` s {sync = y}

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
          Just _ ->
            refusal ch hs >>= \case
              Just e
                | "duplicate" `isPrefixOf` e -> bad (HeadersMarked e)
                | otherwise -> bad (HeadersBad e)
              Nothing -> trial
  where
    trial = do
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
  withDB ch (addBlockHeaders chk.fresh)
  -- a header checked before a mark and stored after it is never the best
  ms <- (.marks) <$> readTVarIO ch.state
  eligible <- filterM (fmap not . markedUnder ch ms) chk.fresh
  let after = foldl chooseBest before eligible
  when (after /= before) $ withDB ch (setBestBlockHeader after)
  now <- getCurrentTime
  update ch (touchSync now)
  when (before.header /= after.header) $ chainEvent ch (ChainBestBlock after)
  syncNotif ch

-- | The locator of a block: the hashes that a @getheaders@ for what comes
-- after it carries.
--
-- Raises an error, naming the missing block, when the store lacks an
-- ancestor of the block, as 'chainGetAncestor' does: for a header that the
-- chain stored this means a corrupt store. It was an empty locator, which
-- a peer answers with the headers from the genesis block: a wrong answer
-- given silently.
chainLocator :: Chain -> BlockNode -> IO [BlockHash]
chainLocator ch bn = either (error . ("chainLocator: " <>)) id <$> withDB ch (blockLocator bn)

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

-- | What the chain keeps for a peer.
getReceiver :: Chain -> Peer -> IO Receiver
getReceiver ch p = maybe newReceiver id . lookup p . (.receivers) <$> readTVarIO ch.state

-- | Keep what the chain knows of a peer. The list is written evaluated,
-- spine and entries, with the best header of each: each message of headers
-- writes it, and a lazy filter held every list before it, and a lazy best
-- header every receiver before it, with the headers that they came from,
-- some 450 bytes an announced block.
setReceiver :: Chain -> Peer -> Receiver -> IO ()
setReceiver ch p r = atomically . modifyTVar' ch.state $ \s ->
  let rs = (p, r) : filter ((/= p) . fst) s.receivers
      -- a receiver with its best header: a lazy one held the receiver before
      evaluated :: Receiver -> ()
      evaluated x = x `seq` maybe () (`seq` ()) x.bestKnown
   in foldr (\(_, x) acc -> evaluated x `seq` acc) () rs `seq` s {receivers = rs}

-- | Whether a stored header is marked, or descends from a marked block.
markedUnder :: Chain -> [BlockNode] -> BlockNode -> IO Bool
markedUnder ch ms n = or <$> mapM under ms
  where
    under m
      | m.height > n.height = return False
      | otherwise = (== Just m) <$> chainGetAncestor ch m.height n

-- | The lowest marked block under a stored header, or itself.
lowestMark :: Chain -> [BlockNode] -> BlockNode -> IO (Maybe BlockNode)
lowestMark ch ms n = do
  below <- filterM (\m -> markedUnder ch [m] n) ms
  return (listToMaybe (sortOn (.height) below))

-- | The tips of the tree of headers, each with the best header on its
-- branch that no mark covers.
tipsOf :: Chain -> [BlockNode] -> IO [ChainTip]
tipsOf ch ms = do
  hashes <- getTips (configDB ch.config)
  -- the tips are written with their headers, and the genesis block is
  -- never marked ('markInvalid'), so every lookup finds its header
  nodes <- forM hashes $ \h -> chainGetBlock ch h >>= maybe (missing "tip" h) return
  forM nodes $ \n ->
    lowestMark ch ms n >>= \case
      Nothing -> return ChainTip {node = n, invalid = False, valid = n}
      Just m -> do
        par <- chainGetBlock ch m.header.prev >>= maybe (missing "parent of a marked block" m.header.prev) return
        return ChainTip {node = n, invalid = True, valid = par}
  where
    missing what h = error ("tipsOf: the store has no header for the " <> what <> " " <> cs (blockHashToHex h))

-- | The best header that no mark covers (@RecalculateBestHeader@): the
-- valid tip of the application if it is not marked, then the valid part of
-- each branch, the one with the most work.
bestValid :: Chain -> [BlockNode] -> IO BlockNode
bestValid ch ms = do
  st <- readTVarIO ch.state
  activeBad <- markedUnder ch ms st.active
  let start = if activeBad then genesisNode ch.config.net else st.active
  tips <- tipsOf ch ms
  return (foldl chooseBest start (map (.valid) tips))

-- | Set the best header, and publish it if it changed.
resetBest :: Chain -> BlockNode -> IO ()
resetBest ch best' = do
  before <- withDB ch getBestBlockHeader
  when (before.header /= best'.header) $ do
    withDB ch (setBestBlockHeader best')
    chainEvent ch (ChainBestBlock best')

-- | Mark a block invalid (@InvalidateBlock@, @InvalidBlockFound@): it and
-- its descendants are never followed again, and the best header moves to
-- the best one that is not marked. The genesis block, and a block whose
-- header the chain does not have, cannot be marked.
markInvalid :: Chain -> BlockHash -> IO Bool
markInvalid ch h =
  chainGetBlock ch h >>= \case
    Just n | n.height > 0 -> do
      st <- readTVarIO ch.state
      let ms = n : filter (/= n) st.marks
      putMark (configDB ch.config) h
      atomically . modifyTVar' ch.state $ \s -> s {marks = ms}
      -- a final block that the mark covers goes back to the parent of the
      -- mark, as a disconnected final block does in Bitcoin Cash Node
      forM_ st.finalized $ \f -> do
        covered <- markedUnder ch [n] f
        when covered $ do
          par <- chainGetBlock ch n.header.prev
          atomically . modifyTVar' ch.state $ \s -> s {finalized = par}
      best <- withDB ch getBestBlockHeader
      bad <- markedUnder ch [n] best
      when bad $ bestValid ch ms >>= resetBest ch
      chainEvent ch (ChainInvalidated n)
      syncNotif ch
      return True
    _ -> return False

-- | Take the marks off a block, its descendants and its ancestors
-- (@ResetBlockFailureFlags@), and choose the best header again.
reconsider :: Chain -> BlockHash -> IO Bool
reconsider ch h =
  chainGetBlock ch h >>= \case
    Nothing -> return False
    Just n -> do
      st <- readTVarIO ch.state
      gone <- filterM (\m -> (||) <$> markedUnder ch [m] n <*> markedUnder ch [n] m) st.marks
      forM_ gone $ \m -> deleteMark (configDB ch.config) (headerHash m.header)
      let ms = filter (`notElem` gone) st.marks
      atomically . modifyTVar' ch.state $ \s -> s {marks = ms}
      unless (null gone) $ do
        bestValid ch ms >>= resetBest ch
        chainEvent ch (ChainReconsidered n)
      return (not (null gone))

-- | The tip of the application moved. Under the rules of Bitcoin Cash Node
-- a block may become final (@FindBlockToFinalize@, @FinalizeBlockInternal@):
-- the ancestor ten blocks below the tip, or the first one below it whose
-- header has been known for two hours, never in the first two hours of the
-- chain, never a marked block, and never one off the chain of the final
-- block.
--
-- The walk ('F.walkToFinalize') stops where @FindBlockToFinalize@ stops:
-- at the final block, or at the first block whose header is old enough or
-- has no time; and there is no walk in the first two hours, where the node
-- returns before it. A walk to the genesis block at each tip, with lookups
-- in the header store, made the tips of a store that synced 2,500 blocks
-- after it started take minutes on Bitcoin Cash: every header was new, so
-- none stopped it, and the announcements of its peers waited behind them in
-- the mailbox of the chain.
newTip :: Chain -> BlockHash -> IO ()
newTip ch h =
  chainGetBlock ch h >>= \case
    Nothing -> logWarn ch.config.logger ("New tip of the application without its header: " <> blockHashToHex h)
    Just tip -> do
      atomically . modifyTVar' ch.state $ \s -> s {active = tip}
      forM_ (F.finalizationParams ch.config.net) $ \params -> do
        now <- getCurrentTime
        st <- readTVarIO ch.state
        let arrivals = F.prune params now st.arrivals
            receivedAt c = do
              ts <- forM (F.runsAt c.height arrivals) $ \(t, to) ->
                chainGetBlock ch to >>= \case
                  Just top -> do
                    a <- chainGetAncestor ch c.height top
                    return [t | a == Just c]
                  Nothing -> return []
              return (listToMaybe (concat ts))
        atomically . modifyTVar' ch.state $ \s -> s {arrivals = arrivals}
        found <-
          F.walkToFinalize
            params
            now
            st.started
            st.finalized
            (chainGetAncestor ch)
            (\c -> chainGetBlock ch c.header.prev)
            receivedAt
            tip
        forM_ found $ \c -> do
          bad <- markedUnder ch st.marks c
          sameFork <- case st.finalized of
            Nothing -> return True
            Just f -> (||) <$> descends c f <*> descends f c
          already <- case st.finalized of
            Nothing -> return False
            Just f -> descends f c
          case F.finalizeBlock c bad sameFork already of
            F.Refused why ->
              logWarn ch.config.logger ("Not finalizing at height " <> cs (show c.height) <> ": " <> why)
            F.AlreadyFinal -> return ()
            F.Finalize c' -> do
              logDebug ch.config.logger ("Final block at height " <> cs (show c'.height))
              atomically . modifyTVar' ch.state $ \s -> s {finalized = Just c'}
  where
    -- whether the first descends from the second, or is it
    descends a b
      | b.height > a.height = return False
      | otherwise = (== Just b) <$> chainGetAncestor ch b.height a

-- | Mark a block invalid, as the application found it: it and every
-- header that descends from it are never followed again, the best header
-- moves to the best chain that avoids it, and a 'ChainInvalidated' event is
-- published. A peer that sends a header on it is then judged as the
-- reference node judges one: Bitcoin Core disconnects it, Bitcoin Cash Node
-- charges 100 for a new header on it and disconnects an outbound peer that
-- sends the marked header itself. The mark is kept in the database. 'False'
-- for the genesis block and for a block whose header the chain does not
-- have.
chainMarkInvalid :: Chain -> BlockHash -> IO Bool
chainMarkInvalid ch h = ChainMark h `query` ch.mailbox

-- | Take the marks off a block, its ancestors and its descendants
-- (@reconsiderblock@), and choose the best header again. 'False' when no
-- mark was taken off.
chainReconsider :: Chain -> BlockHash -> IO Bool
chainReconsider ch h = ChainUnmark h `query` ch.mailbox

-- | Whether a header is marked invalid or descends from a marked block.
-- 'False' for a header the chain does not have.
chainIsInvalid :: Chain -> BlockHash -> IO Bool
chainIsInvalid ch h =
  chainGetBlock ch h >>= \case
    Nothing -> return False
    Just n -> do
      ms <- (.marks) <$> readTVarIO ch.state
      markedUnder ch ms n

-- | The tips of the tree of headers, as @getchaintips@ lists them, each with
-- the best header of its branch that no mark covers. After a mark, the
-- best of those is the best header, without waiting for a peer.
chainTips :: Chain -> IO [ChainTip]
chainTips ch = do
  ms <- (.marks) <$> readTVarIO ch.state
  tipsOf ch ms

-- | Tell the chain that the tip of the blocks that the application validated
-- moved to this block, whose header the chain has. The anti-DoS threshold
-- of Bitcoin Core counts from it, and Bitcoin Cash Node finalizes blocks
-- from it. "Haskoin.Node" calls it from 'Haskoin.Node.nodeNewTip' and when
-- it starts.
chainNewTip :: Chain -> BlockHash -> IO ()
chainNewTip ch h = ChainNewTip h `send` ch.mailbox

-- | The tip of the application, as last told ('chainNewTip'); genesis
-- before.
chainActiveTip :: Chain -> IO BlockNode
chainActiveTip ch = (.active) <$> readTVarIO ch.state

-- | The final block of Bitcoin Cash Node, below which no fork is taken;
-- always 'Nothing' on Bitcoin.
chainFinalized :: Chain -> IO (Maybe BlockNode)
chainFinalized ch = (.finalized) <$> readTVarIO ch.state

-- | Get a block header from the block chain. Returns headers on side chains
-- too; use 'chainBlockMain' to check whether a block is in the main chain.
chainGetBlock :: Chain -> BlockHash -> IO (Maybe BlockNode)
chainGetBlock ch bh = withDB ch (getBlockHeader bh)

-- | The best block header, as the chain process last stored it: a read of
-- memory, not of the database (see the field @best@ of t'Chain').
chainGetBest :: Chain -> IO BlockNode
chainGetBest ch = readTVarIO ch.best

-- | Get ancestor of t'BlockNode' at 'BlockHeight' from chain process. Returns
-- 'Nothing' if the height is above that of the node.
--
-- Raises the error of 'getAncestor' when the store lacks a block on the way
-- down. The chain process writes headers only with their parents, in one
-- batch, and deletes none while it runs, so for a node that it stored this
-- means a corrupt database, and the chain process itself stops on it, as
-- Bitcoin Core stops on a corrupt block index: no answer it gave from such a
-- store could be trusted. A caller that holds a node from elsewhere, which
-- the store may not have (one kept from before the headers were synced
-- again, say), uses 'chainGetAncestorEither' instead.
chainGetAncestor ::
  Chain -> BlockHeight -> BlockNode -> IO (Maybe BlockNode)
chainGetAncestor ch h bn = withDB ch (getAncestor h bn)

-- | 'chainGetAncestor' for a node that the store may not hold the ancestors
-- of: 'Left', naming the missing block, when the store lacks a block on the
-- way down, and 'Right' 'Nothing' when the height is above that of the
-- node. It never raises, so a thread that answers outside requests can
-- refuse one such request and go on.
chainGetAncestorEither ::
  Chain -> BlockHeight -> BlockNode -> IO (Either String (Maybe BlockNode))
chainGetAncestorEither ch h bn = withDB ch (getAncestorEither h bn)

-- | Get parents of t'BlockNode' starting at 'BlockHeight' from chain process.
-- The result is in ascending order, from the block at the given height up to
-- the parent of the given node, which is not included.
--
-- Raises an error, naming the missing block, when the store lacks a parent
-- on the way down, as 'chainGetAncestor' does. It returned the parents
-- found so far, a list that silently started above the height asked for.
chainGetParents ::
  Chain -> BlockHeight -> BlockNode -> IO [BlockNode]
chainGetParents ch height = go []
  where
    go acc b
      | height >= b.height = return acc
      | otherwise =
          chainGetBlock ch b.header.prev >>= \case
            Nothing ->
              error . cs $
                "chainGetParents: the store has no parent of block "
                  <> blockHashToHex (headerHash b.header)
                  <> " at height "
                  <> cs (show b.height)
            Just p -> go (p : acc) p

-- | Get last common block from chain process: the most recent block that is an
-- ancestor of both nodes. 'Nothing' when the two share no block, which two
-- nodes of one store never do. When the store lacks an ancestor of one of
-- them it raises the error of 'getAncestor', as 'chainGetAncestor' does.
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

-- | Is given t'BlockHash' in the main chain?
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
