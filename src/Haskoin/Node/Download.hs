{-# LANGUAGE DataKinds #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE RankNTypes #-}

-- |
-- Module      : Haskoin.Node.Download
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- Download the blocks of the best header chain from every peer at once,
-- and hand them to the application.
--
-- "Haskoin.Node.Download.Machine" decides which block to ask of which peer
-- and when to give up on a peer. This module is the thread that runs it: it
-- tells the machine what the node sees (peers coming and going, their
-- headers and announcements, blocks, compact blocks, the best header chain,
-- the clock) and does what the machine says (send @getdata@, @getblocktxn@
-- and @sendcmpct@, drop peers, hand blocks over). Everything it decides
-- comes from the machine; it only reads the headers, asks the application,
-- and writes to the peers.
--
-- = Two modes, chosen by the application
--
-- * __Bulk__: every block is passed to 'store' the moment it arrives, with
--   its height, in whatever order the peers deliver. The application keeps
--   it, and builds its indexes later, in any order. Nothing waits in the
--   node.
-- * __Tip__: blocks are passed to 'acceptBlock' of the application, one
--   after the other in the order of the chain, as Bitcoin Core connects
--   them; compact blocks come from the high-bandwidth peers and are rebuilt
--   by the application from its mempool ('reconstruct', 'complete').
--
-- 'setMode' switches. The application decides: bulk until it is within some
-- blocks of the best header, then tip.
--
-- = Resuming
--
-- When it starts, the downloader asks the application which blocks of the
-- best chain it has ('blockStatus') and asks the peers only for the others.
-- A restart after a crash in bulk mode fetches only what was not stored.
--
-- = Which peers
--
-- The connections that the node opened: those online when it starts, from
-- the peer manager, and those announced after. While the downloader runs, their
-- blocks, compact blocks and @notfound@ come here and not to the protocol
-- machine that runs them ('Haskoin.Node.PeerMgr.peerMgrSetFetching',
-- 'Haskoin.Node.Driver.forMachine'), as their headers go to the header
-- sync of the chain. A connection that a peer opened is run whole by the
-- protocol machine of the reference node ("Haskoin.Node.Driver"), which
-- validates the blocks it receives itself. Each peer is asked for its
-- headers when it connects and again when the headers are synced, starting
-- from the parent of the best header so that an answer always names a block
-- (as Bitcoin Core asks), and its announcements keep the machine up to date
-- on how far its chain goes. While the headers sync, a peer is known as far
-- as its answer went; the blocks above are fetched from the others.
--
-- = Threads
--
-- A block goes from the peer to the application without passing through
-- one thread. The threads that read the peers parse it and check it against
-- its header, each its own peer; a pool of receivers takes it from them
-- straight from the publisher of the peers ('peerMgrEvents'), not through
-- the router of the node, sizes it, and parks it; a pool of workers stores
-- it, several blocks at once. Only the hash and the size of a block reach
-- the one thread that steps the machine, which owns its state alone and
-- decides what to ask, whom to drop and which parked block to hand over.
-- Its decisions are cheap; the bytes, the hashing and the storing are where
-- the time goes, and those run on as many cores as there are peers and
-- workers. Tip mode validates in order, so one worker validates. Whatever
-- is parked or queued for the workers is counted by the machine against
-- its memory budget, which is what holds the peers back when the
-- application is slow.
module Haskoin.Node.Download
  ( DownloadConfig (..),
    Downloader,
    withDownloader,
    setMode,
    refreshTip,
    invalidate,
    DownloadStats (..),
    downloadStats,

    -- * From the machine
    Mode (..),
    Params (..),
    BulkParams (..),
    Reason (..),
    params,
    defaultBulk,
    Micros,
  )
where

import Control.Concurrent (getNumCapabilities)
import Control.Concurrent.Async (link, mapConcurrently_, withAsync)
import Control.Exception (bracket_)
import Control.Concurrent.STM
import Control.Monad (foldM, forM, forM_, forever, when)
import Data.ByteString qualified as B
import Data.Int (Int64)
import Data.List (find)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (catMaybes, fromMaybe)
import Data.Serialize (encode)
import Data.String.Conversions (cs)
import Data.Time.Clock.POSIX (getPOSIXTime)
import Data.Word (Word64)
import Haskoin hiding (CompactVerdict (..), GetBlockTxn (..), NotFound (..))
import Haskoin qualified as H (CompactVerdict (..), GetBlockTxn (..), NotFound (..))
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node (Node (..), NodeEvent (..))
import Haskoin.Node.Application
import Haskoin.Node.Chain
import Haskoin.Node.Download.Machine
import Haskoin.Node.Logger
import Haskoin.Node.Peer
import Haskoin.Node.PeerMgr
  ( OnlinePeer (..),
    getOnlinePeer,
    getPeers,
    myVersion,
    peerMgrEvents,
    peerMgrSetFetching,
  )
import NQE (Publisher, receiveSTM, withSubscription)

-- | What the downloader needs.
data DownloadConfig = DownloadConfig
  { node :: !Node,
    -- | the publisher of the node's events, the @pub@ of its
    -- configuration: the downloader reads the events of the header chain
    -- there
    events :: !(Publisher NodeEvent),
    net :: !Network,
    -- | the application of the node: its tip, the blocks it has, and in
    -- tip mode the validation of each block and the rebuilding of compact
    -- blocks
    application :: !ApplicationFor,
    -- | bulk mode: keep this block, at this height. Called from up to
    -- @workers@ threads at once, in any order: it has to be safe for that.
    store :: !(BlockHeight -> Block -> IO ()),
    -- | the receivers, and as many workers that store: 0 for one per
    -- capability of the runtime, four at most. More is not faster: they all
    -- wait on one queue, and every block wakes each of them (with 24 the
    -- regtest download ran six times slower than with two).
    workers :: !Int,
    -- | the parameters of the machine: 'params' of the network, or others
    downloadParams :: !Params,
    -- | the mode to start in
    startMode :: !Mode,
    logger :: !Logger
  }

-- | What the downloader has done, for a program to show.
data DownloadStats = DownloadStats
  { -- | blocks handed over, to @store@ or to @acceptBlock@
    handed :: !Int,
    -- | their bytes
    bytes :: !Int,
    -- | blocks asked for
    asked :: !Int,
    -- | peers dropped, with why
    dropped :: ![Reason],
    -- | blocks rebuilt from compact blocks
    rebuilt :: !Int
  }
  deriving stock (Eq, Show)

-- | A running downloader.
data Downloader = Downloader
  { commands :: !(TQueue Command),
    stats :: !(TVar DownloadStats)
  }

-- | What reaches the thread of the machine. A block itself does not: it
-- waits in the parking ('Parked') and only its hash and size come here.
data Command
  = CmdMode !Mode
  | CmdTip
  | CmdStored !BlockHash
  | CmdValidated !Int !Bool
  | CmdRebuilt !Int !BlockHash !Int !(Compact ())
  | CmdInvalid !BlockNode
  | -- | a receiver parked a block from a peer: its hash and size
    CmdArrived !Peer !BlockHash !Int
  | -- | anything else a peer did, from a receiver
    CmdPeer !PeerEvent
  | -- | an event of the header chain
    CmdChain !ChainEvent

-- | The blocks that arrived and are not yet handed over or let go of,
-- with when they arrived and their size. The receivers put them here,
-- the workers that store and validate take them, and the thread of the
-- machine only says which.
type Parked = TVar (Map BlockHash (Int64, Int, Block))

-- | Switch modes.
setMode :: Downloader -> Mode -> IO ()
setMode d = atomically . writeTQueue d.commands . CmdMode

-- | Read the tip of the application again, after it validated blocks that
-- it did not get from the downloader, such as those it stored in bulk
-- mode.
refreshTip :: Downloader -> IO ()
refreshTip d = atomically (writeTQueue d.commands CmdTip)

-- | A block was marked invalid by the header chain (the @ChainInvalidated@
-- event of header sync): the requests for it and its descendants are
-- forgotten, and its chain is not fetched further. The downloader calls it
-- on the @ChainInvalidated@ event of the chain; a program may too.
invalidate :: Downloader -> BlockNode -> IO ()
invalidate d = atomically . writeTQueue d.commands . CmdInvalid

-- | What the downloader has done so far.
downloadStats :: Downloader -> IO DownloadStats
downloadStats d = readTVarIO d.stats

-- | The state of the thread: the machine, and what it needs to talk to the
-- peers it names by number.
data Loop = Loop
  { machine :: !(Download Int ()),
    peerIds :: ![(Peer, Int)],
    nextId :: !Int,
    -- | the best block each peer showed
    peerBest :: !(Map Int BlockNode),
    -- | the last block each peer announced that the chain did not have
    -- yet (@hashLastUnknownBlock@): the header sync and this thread read
    -- the same message at once, and the header may be stored after this
    -- thread looked for it
    lastUnknown :: !(Map Int BlockHash),
    -- | the best header the machine was told
    bestSeen :: !BlockNode,
    -- | compact blocks being rebuilt, by peer and hash
    compacts :: !(Map (Int, BlockHash) CompactBlock),
    -- | what each peer is
    infos :: !(Map Int PeerInfo),
    -- | ticks since the parking was last swept
    sweep :: !Int
  }

-- | Run a downloader while an action runs.
withDownloader :: DownloadConfig -> (Downloader -> IO a) -> IO a
withDownloader cfg action = case P.machine cfg.net of
  P.SomeMachine m -> do
    let app = case cfg.application of ApplicationFor f -> f m
    n <- if cfg.workers > 0 then return cfg.workers else min 4 <$> getNumCapabilities
    cmds <- newTQueueIO
    stats <- newTVarIO (DownloadStats 0 0 0 [] 0)
    storeQ <- newTQueueIO
    validateQ <- newTQueueIO
    parked <- newTVarIO Map.empty
    let dl = Downloader cmds stats
        pool k f = mapConcurrently_ id (replicate k f)
    let fetching on = peerMgrSetFetching cfg.node.peerMgr on
    withSubscription (peerMgrEvents cfg.node.peerMgr) $ \peerSub ->
      withSubscription cfg.events $ \sub -> bracket_ (fetching True) (fetching False) $
        withAsync (pool n (receiver peerSub parked cmds)) $ \w0 ->
          withAsync (chainEvents sub cmds) $ \w1 ->
            withAsync (pool n (storeWorker storeQ parked stats cmds)) $ \w2 ->
              withAsync (validateWorker app validateQ parked stats cmds) $ \w3 ->
                withAsync (runLoop cfg app cmds stats storeQ validateQ parked) $ \t -> do
                  mapM_ link [w0, w1, w2, w3, t]
                  action dl
  where
    -- A receiver takes the events of the peers as they come, from the
    -- threads that read them, sizes each block and parks it: the bytes of a
    -- block go from the peer to the application without the thread of the
    -- machine touching them, and several blocks are sized at once.
    receiver peerSub parked cmds = forever $ do
      ev <- atomically (receiveSTM peerSub)
      case ev of
        PeerMessage p (MBlock b) | p.chained -> do
          let h = headerHash b.header
              size = B.length (encode b)
          now <- clock
          size `seq` atomically $ do
            modifyTVar' parked (Map.insert h (now, size, b))
            writeTQueue cmds (CmdArrived p h size)
        PeerMessage p _ | not p.chained -> return ()
        _ -> atomically (writeTQueue cmds (CmdPeer ev))
    chainEvents sub cmds = forever $
      atomically (receiveSTM sub) >>= \case
        ChainEvent e -> atomically (writeTQueue cmds (CmdChain e))
        _ -> return ()
    storeWorker storeQ parked stats cmds = forever $ do
      (ht, h) <- atomically (readTQueue storeQ)
      taken <- unpark parked h
      forM_ taken $ \(size, b) -> do
        cfg.store (fromIntegral ht) b
        counted stats size
      atomically (writeTQueue cmds (CmdStored h))
    validateWorker ::
      Application n -> TQueue (Int, BlockHash, Maybe Peer) -> Parked -> TVar DownloadStats -> TQueue Command -> IO ()
    validateWorker app q parked stats cmds = forever $ do
      (ht, h, src) <- atomically (readTQueue q)
      unpark parked h >>= \case
        Nothing -> atomically (writeTQueue cmds (CmdValidated ht False))
        Just (size, b) -> do
          verdict <- app.acceptBlock b
          counted stats size
          let (ok, blame) = case verdict of
                P.BlockAccepted -> (True, False)
                P.BlockDuplicate -> (True, False)
                P.BlockInvalid who _ -> (False, who)
                _ -> (False, False)
          when blame $ forM_ src killPeer
          atomically (writeTQueue cmds (CmdValidated ht ok))
    unpark parked h = atomically $ do
      m <- readTVar parked
      writeTVar parked (Map.delete h m)
      return ((\(_, size, b) -> (size, b)) <$> Map.lookup h m)
    counted stats size = atomically $ modifyTVar' stats $ \s ->
      s {handed = s.handed + 1, bytes = s.bytes + size}
    clock :: IO Int64
    clock = round . (* 1000000) <$> getPOSIXTime

-- | The thread of the machine.
runLoop ::
  DownloadConfig ->
  Application n ->
  TQueue Command ->
  TVar DownloadStats ->
  TQueue (Int, BlockHash) ->
  TQueue (Int, BlockHash, Maybe Peer) ->
  Parked ->
  IO ()
runLoop cfg app cmds stats storeQ validateQ parked = start
  where
    start = do
      best <- chainGetBest cfg.node.chain
      let genesis = headerHash cfg.net.genesisHeader
          d0 = newDownload cfg.downloadParams genesis
      parents <- chainGetParents cfg.node.chain 1 best
      let hashes = map (headerHash . (.header)) (parents <> [best | best.height > 0])
      -- what the application already has, so that nothing is asked twice
      have <- fmap catMaybes . forM (zip [1 ..] hashes) $ \(ht, h) ->
        app.blockStatus h >>= \case
          P.HaveData -> return (Just ht)
          _ -> return Nothing
      appTip <- tipHeight'
      ibd <- app.initialBlockDownload
      now <- clock
      let inputs = [SetMode cfg.startMode, NewChain 0 hashes, Have have, SetTip appTip ibd]
          (d1, _) = foldl (\(d, os) i -> let (d', o) = step now i d in (d', os <> o)) (d0, []) inputs
      logInfo cfg.logger . cs $
        "Block download from height "
          <> show (prefixHeight d1)
          <> " to "
          <> show best.height
          <> ", "
          <> show (length have)
          <> " blocks already stored"
      let loop0 = Loop d1 [] 0 Map.empty Map.empty best Map.empty Map.empty 0
      -- the peers that connected before the downloader subscribed to their
      -- events: their announcement is gone, and they would never be asked
      -- for a block
      online <- getPeers cfg.node.peerMgr
      loop1 <- foldM (flip connected) loop0 [o.mailbox | o <- online, o.mailbox.chained]
      tick <- registerDelay 100000 >>= newTVarIO
      go tick loop1
    go tick st = do
      ev <- atomically $
        (Just <$> readTQueue cmds)
          `orElse` (readTVar tick >>= readTVar >>= check >> return Nothing)
      st' <- case ev of
        Just c -> command c st
        Nothing -> do
          registerDelay 100000 >>= atomically . writeTVar tick
          feed Tick st >>= sweepParked >>= unknownAgain
      go tick st'
    feed i st0 = do
      now <- clock
      let (m', outs) = step now i st0.machine
          st1 = st0 {machine = m'}
      mapM_ (perform st1) outs
      return st1
    perform st0 = \case
      Request p fs -> withPeer st0 p $ \pr -> do
        let flag = if cfg.net.segWit then InvWitnessBlock else InvBlock
            inv = \case
              Full h -> InvVector flag h.get
              AsCompact h -> InvVector InvCompactBlock h.get
        sendMessage (MGetData (GetData (map inv fs))) pr
        atomically $ modifyTVar' stats $ \s -> s {asked = s.asked + length fs}
      GetBlockTxn p h ixs -> withPeer st0 p $ sendMessage (MGetBlockTxn (H.GetBlockTxn h ixs))
      HighBandwidth p on -> withPeer st0 p $ sendMessage (MSendCompact (SendCompact on compactVersion))
      Drop p r -> withPeer st0 p $ \pr -> do
        logInfo cfg.logger . cs $ "Dropping " <> show pr <> ": " <> show r
        atomically $ modifyTVar' stats $ \s -> s {dropped = r : s.dropped}
        killPeer pr
      Store ht h _ -> atomically (writeTQueue storeQ (ht, h))
      Validate ht h _ -> atomically (writeTQueue validateQ (ht, h, Nothing))
      Discard h -> atomically (modifyTVar' parked (Map.delete h))
      Rebuild p h ht -> case Map.lookup (p, h) st0.compacts of
        Nothing -> return ()
        Just cb -> do
          c <- app.reconstruct cb >>= fromVerdict h
          atomically (writeTQueue cmds (CmdRebuilt p h ht c))
      Invalid ht h ->
        logWarn cfg.logger . cs $ "Invalid block " <> show h <> " at height " <> show ht
    -- every five seconds, the parked blocks that the machine let go of
    -- without saying so (above a fork that replaced them) and that are
    -- older than half a minute
    sweepParked st0
      | st0.sweep < 50 = return st0 {sweep = st0.sweep + 1}
      | otherwise = do
          now <- clock
          atomically . modifyTVar' parked $
            Map.filterWithKey (\h (t, _, _) -> now - t < 30000000 || holds h st0.machine)
          return st0 {sweep = 0}
    command = \case
      CmdMode m -> \st0 -> refresh st0 >>= feed (SetMode m)
      CmdTip -> refresh
      CmdStored h -> feed (Stored h)
      CmdValidated ht ok -> feed (Validated ht ok)
      CmdRebuilt p h ht c -> \st0 -> whole c >> feed (Rebuilt p h ht c) st0
      CmdInvalid bn -> feed (Invalidated (fromIntegral bn.height) (headerHash bn.header))
      CmdArrived p h size -> \st0 -> case lookup p st0.peerIds of
        -- a block of a peer that is gone, or never was ours
        Nothing -> atomically (modifyTVar' parked (Map.delete h)) >> return st0
        Just i -> do
          -- the machine knows the height of a block it asked for
          ht <-
            if null (flightsOf h st0.machine)
              then heightOnChain h
              else return Nothing
          feed (Received i h ht size ()) st0
      CmdPeer e -> peerEvent e
      CmdChain e -> chainEvent e
    whole = \case
      CompactComplete {} -> atomically $ modifyTVar' stats $ \s -> s {rebuilt = s.rebuilt + 1}
      _ -> return ()
    refresh st0 = do
      ht <- tipHeight'
      ib <- app.initialBlockDownload
      feed (SetTip ht ib) st0
    chainEvent e st0 = case e of
      ChainBestBlock _ -> newBest st0
      -- the headers are synced: every peer is asked where its chain is,
      -- as Bitcoin Core asks every peer once its best header is recent;
      -- until then a peer is known from its first answer and its
      -- announcements
      ChainSynced _ -> mapM_ (askHeaders . fst) st0.peerIds >> return st0
      -- a block marked invalid: the requests for it and its descendants
      -- are forgotten
      ChainInvalidated bn -> feed (Invalidated (fromIntegral bn.height) (headerHash bn.header)) st0 >>= newBest
      ChainReconsidered _ -> newBest st0
    peerEvent e st0 = case e of
      PeerConnected p
        | p.chained -> connected p st0
      PeerDisconnected p
        | Just i <- lookup p st0.peerIds -> do
            st1 <- feed (Disconnected i) st0
            return
              st1
                { peerIds = filter ((/= p) . fst) st1.peerIds,
                  peerBest = Map.delete i st1.peerBest,
                  lastUnknown = Map.delete i st1.lastUnknown,
                  infos = Map.delete i st1.infos,
                  compacts = Map.filterWithKey (\(q, _) _ -> q /= i) st1.compacts
                }
      PeerMessage p m
        | Just i <- lookup p st0.peerIds -> message i m st0
      _ -> return st0
    connected p st0 = do
      mo <- getOnlinePeer cfg.node.peerMgr p
      case mo >>= \o -> (o,) <$> o.version of
        Nothing -> return st0
        -- a peer that connected while the downloader started is both
        -- online when it starts and announced after
        Just _ | Just _ <- lookup p st0.peerIds -> return st0
        Just (o, v) -> do
          let i = st0.nextId
              inf = PeerInfo {services = v.services, outbound = not o.inbound, compact = False}
          st1 <-
            feed
              (Connected i inf)
              st0 {peerIds = (p, i) : st0.peerIds, nextId = i + 1, infos = Map.insert i inf st0.infos}
          askHeaders p
          return st1
    -- ask for headers from the parent of the best header, so that the
    -- answer names a block of the peer's chain, as Bitcoin Core asks
    askHeaders p = do
      bst <- chainGetBest cfg.node.chain
      from <- fromMaybe bst <$> chainGetBlock cfg.node.chain bst.header.prev
      loc <- chainLocator cfg.node.chain from
      sendMessage (MGetHeaders GetHeaders {version = myVersion, locator = loc, stop = zero}) p
    message i m st0 = case m of
      MNotFound (H.NotFound ivs) ->
        feed (NotFound i [BlockHash v.invHash | v <- ivs, isBlockInv v.invType]) st0
      MHeaders (Headers hs) -> case reverse hs of
        (hd, _) : _ -> announced i (headerHash hd) st0
        [] -> return st0
      MInv (Inv ivs) -> do
        let bs = [BlockHash v.invHash | v <- ivs, isBlockInv v.invType]
        foldr (\h k s -> announced i h s >>= k) return bs st0
      MSendCompact sc
        | sc.version == compactVersion,
          Just inf <- infoOf i st0 ->
            feed (Connected i inf {compact = True}) st0 {infos = Map.insert i inf {compact = True} st0.infos}
      MCompactBlock cb -> do
        let h = headerHash cb.header
        -- The header of a compact block is news of the peer's chain. The
        -- chain is not given compact blocks: their header is stored here,
        -- as Bitcoin Core takes it (@ProcessNewBlockHeaders@) before the
        -- block, so that the block has a height at once.
        known <- chainGetBlock cfg.node.chain h
        when (null known) $ do
          chk <- chainCheckHeaders cfg.node.chain [cb.header]
          case chk.outcome of
            HeadersConnect _ -> chainCommitHeaders cfg.node.chain chk
            _ -> return ()
        st1 <- announced i h st0
        heightOnChain h >>= \case
          Just ht -> feed (CompactArrived i h ht) st1 {compacts = Map.insert (i, h) cb st1.compacts}
          Nothing -> return st1
      MBlockTxn bt -> case Map.lookup (i, bt.hash) st0.compacts of
        Nothing -> return st0
        Just cb -> do
          c <- app.complete cb bt.transactions >>= fromVerdict bt.hash
          whole c
          ht <- fromMaybe 0 <$> heightOnChain bt.hash
          feed (Filled i bt.hash ht c) st0 {compacts = Map.delete (i, bt.hash) st0.compacts}
      _ -> return st0
    infoOf i st0 = Map.lookup i st0.infos
    -- the peer showed a block: how far along the best chain its chain
    -- goes now (@UpdateBlockAvailability@ keeps the one with most work)
    announced i h st00 = do
      -- the chain may have stored the header before its event reached
      -- this thread: the machine learns of it first, as Bitcoin Core
      -- accepts a header before it fetches the block directly
      st0 <- newBest st00
      chainGetBlock cfg.node.chain h >>= \case
        -- or after: the block is looked for again when the best header
        -- changes (@ProcessBlockAvailability@)
        Nothing -> return st0 {lastUnknown = Map.insert i h st0.lastUnknown}
        Just bn -> case Map.lookup i st0.peerBest of
          Just old | old.work >= bn.work -> return st0 {lastUnknown = Map.delete i st0.lastUnknown}
          _ -> do
            avail <- availOf bn
            feed
              (Availability i avail)
              st0 {peerBest = Map.insert i bn st0.peerBest, lastUnknown = Map.delete i st0.lastUnknown}
    -- at each tick, the blocks that peers announced before the chain had
    -- them, as Bitcoin Core looks for them before each choice of blocks
    -- (@ProcessBlockAvailability@ in @FindNextBlocksToDownload@): a header
    -- that the chain stores without making it the best, such as that of a
    -- branch with less work, changes no best header that 'knownNow' would
    -- wait for
    unknownAgain st0 = foldM (\s (i, h) -> announced i h s) st0 (Map.toList st0.lastUnknown)
    -- @ProcessBlockAvailability@: the blocks that peers announced before
    -- the chain had them, now that it may
    knownNow st0 = do
      found <- forM (Map.toList st0.lastUnknown) $ \(i, h) -> fmap (i,) <$> chainGetBlock cfg.node.chain h
      let fresh = Map.fromList (catMaybes found)
          better i bn = maybe True (\old -> bn.work > old.work) (Map.lookup i st0.peerBest)
      return
        st0
          { peerBest = Map.union (Map.filterWithKey better fresh) st0.peerBest,
            lastUnknown = st0.lastUnknown `Map.difference` fresh
          }
    availOf bn = do
      bst <- chainGetBest cfg.node.chain
      common <-
        chainGetAncestor cfg.node.chain bn.height bst >>= \case
          Just a | a == bn -> return bn.height
          _ -> maybe 0 (.height) <$> chainGetSplitBlock cfg.node.chain bst bn
      tipWork <- appTipWork
      let enough = bn.work >= tipWork && bn.work >= cfg.net.minimumChainWork
      return Avail {common = fromIntegral common, top = fromIntegral bn.height, enough}
    appTipWork = do
      t <- app.tip
      maybe 0 (.work) <$> chainGetBlock cfg.node.chain t
    -- the best header as the chain has it now: the event may be older than
    -- a header that a peer's message already showed
    newBest st0 = do
      bn <- chainGetBest cfg.node.chain
      if bn == st0.bestSeen then return st0 else newChain bn st0
    newChain bn st0 = do
      split <- fromMaybe st0.bestSeen <$> chainGetSplitBlock cfg.node.chain st0.bestSeen bn
      parents <- chainGetParents cfg.node.chain (split.height + 1) bn
      let hs = map (headerHash . (.header)) (parents <> [bn | bn.height > split.height])
      st1 <- feed (NewChain (fromIntegral split.height) hs) st0 {bestSeen = bn} >>= knownNow
      -- every peer's place along the new chain
      foldr
        ( \(i, pb) k s -> do
            av <- availOf pb
            feed (Availability i av) s >>= k
        )
        return
        (Map.toList st1.peerBest)
        st1
    heightOnChain h =
      chainGetBlock cfg.node.chain h >>= \case
        Nothing -> return Nothing
        Just bn -> do
          main <- chainBlockMain cfg.node.chain h
          return (if main then Just (fromIntegral bn.height) else Nothing)
    withPeer st0 i f = forM_ (find ((== i) . snd) st0.peerIds) (f . fst)
    compactVersion :: Word64
    compactVersion = if cfg.net.segWit then 2 else 1
    tipHeight' = do
      t <- app.tip
      maybe 0 (fromIntegral . (.height)) <$> chainGetBlock cfg.node.chain t
    clock :: IO Int64
    clock = round . (* 1000000) <$> getPOSIXTime
    zero = "0000000000000000000000000000000000000000000000000000000000000000"
    isBlockInv t = t == InvBlock || t == InvWitnessBlock
    -- a whole block from a compact block is parked like any other
    fromVerdict h = \case
      H.CompactInvalid -> return CompactInvalid
      H.CompactFailed -> return CompactFailed
      H.CompactMissing ixs -> return (CompactMissing ixs)
      H.CompactComplete b -> do
        now <- clock
        let size = B.length (encode b)
        atomically (modifyTVar' parked (Map.insert h (now, size, b)))
        return (CompactComplete size ())
