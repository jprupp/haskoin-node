-- |
-- Module      : Haskoin.Node
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- A peer-to-peer node for Bitcoin (BTC) and Bitcoin Cash (BCH).
--
-- The node connects to other peers on the network, keeps a number of them
-- online, and synchronises the block chain headers, which it stores in a
-- RocksDB database. It does not download or validate full blocks or
-- transactions by itself: it publishes events and lets the application request
-- whatever data it needs from the connected peers.
--
-- A node is made of two main components, which run in their own threads:
--
-- * The peer manager ("Haskoin.Node.PeerMgr") discovers and connects to peers,
--   performs the version handshake, pings peers to measure latency, and
--   disconnects peers that misbehave, are too slow or have been connected for
--   too long.
--
-- * The chain ("Haskoin.Node.Chain") downloads block headers from peers,
--   connects them to the best chain, and stores them in the database. It
--   follows the announcements of new blocks, whether they come as headers or
--   as inventory, and polls peers when it has heard nothing for a while.
--
-- Everything that happens is published as a 'NodeEvent' to the 'Publisher'
-- given in t'NodeConfig'. Subscribe to it to learn about new best blocks, peers
-- connecting and disconnecting, and every message received from an online
-- peer, such as inventory announcements, blocks and transactions. A
-- subscription is an unbounded queue: the node does not wait for a slow
-- subscriber, so a subscriber that falls behind holds every event it has not
-- read in memory.
--
-- With listeners in its configuration the node also accepts connections,
-- and serves the peers that connect as the reference node of the network
-- would: their connections are run by the protocol machine of that node
-- ("Haskoin.Node.Driver"), with what only the program has given by the
-- @application@ of the configuration ("Haskoin.Node.Application").
--
-- = Purpose
--
-- Talking to the Bitcoin network well is a job of its own, independent of what
-- a program does with the data. Peers have to be found, kept, measured and
-- dropped; messages have to be parsed defensively, because anyone can connect;
-- and the header chain, the backbone that tells which blocks are real, has to
-- be followed through reorganisations. This library does that job and nothing
-- else, so that wallets, indexers and monitors can be built on it without each
-- reimplementing it.
--
-- = Design
--
-- * __Headers only.__ The node syncs block headers, which are small and enough
--   to know the best chain, and leaves blocks and transactions to the
--   application. Applications differ wildly in what they need: an indexer wants
--   every block, a wallet a few transactions, a monitor nothing but
--   announcements. Fetching on request serves all of them.
--
-- * __Events, not callbacks.__ Everything the node learns is published. The
--   node does not know who listens or how many listeners there are, and a slow
--   listener cannot reach into the node's own state.
--
-- * __Processes with one job each.__ The peer manager, the chain and every
--   peer connection are separate NQE processes. Each owns its state and is fed
--   by messages, which keeps the concurrency easy to reason about and lets a
--   failing peer die without disturbing the rest. What each thread does is
--   decided by a pure state machine, and the order in which the events of a
--   peer are passed on is one too ("Haskoin.Node.Router"). docs\/concurrency.md
--   in the repository says, for every thread, what it owns and why threads
--   cannot race.
--
-- * __Plain 'IO'.__ Every function runs in 'IO', without monad transformers
--   or @MonadIO@ and @MonadUnliftIO@ constraints. The types say exactly what
--   runs, GHC has nothing to specialise, and the long-running loops of the node
--   cannot leak memory through an unspecialised dictionary (see
--   "Haskoin.Node.Loop"). Programs that work in their own monad call the node
--   with @liftIO@.
--
-- * __Trust nothing from the network.__ Peers are strangers. Every message is
--   checked against size limits before it is read, invalid input disconnects
--   the peer, every block must hold the transactions its header commits to
--   ("Haskoin.Node.Block"), and a peer cannot make the node allocate memory
--   faster than it can work. The node's subscribers are another matter: the
--   node does not wait for them, so a subscriber must keep up with what it
--   asked for.
--
-- = Example
--
-- @
-- main :: IO ()
-- main =
--   'withLogger' 'LevelInfo' $ \\logger ->
--   withDB "\/tmp\/node" def{createIfMissing = True} $ \\db ->
--   'withPublisher' $ \\pub ->
--   'withSubscription' pub $ \\events -> do
--     let cfg =
--           v'NodeConfig'
--             { maxPeers = 8,
--               db = db,
--               cf = Nothing,
--               peers = [],
--               discover = True,
--               address = NetworkAddress 0 (inetHostAddress 0 0),
--               net = btc,
--               pub = pub,
--               timeout = 120,
--               maxPeerLife = 48 * 3600,
--               connect = 'withConnection',
--               logger = logger,
--               permissions = mempty,
--               listen = [],
--               maxInbound = 0,
--               v2Transport = True,
--               application = 'noApplication' btc
--             }
--     'withNode' cfg $ \\node -> forever $
--       'receive' events >>= \\case
--         v'ChainEvent' ('ChainBestBlock' bn) -> print bn.height
--         _ -> return ()
-- @
--
-- = Requesting data
--
-- Use 'getPeers' to list the peers that are online, then 'getBlocks',
-- 'getTxs' or 'getData' to request data from one of them. Use
-- 'chainGetBlock', 'chainGetBest' and related functions to query the headers
-- that the node has stored.
module Haskoin.Node
  ( -- * Node
    NodeConfig (..),
    NodeEvent (..),
    Node (..),
    withNode,
    withConnection,
    Listener,
    listenOn,
    module Haskoin.Node.Application,
    nodeAddHeaders,
    nodeNewTip,
    nodeTxAccepted,

    -- * Peers
    module Haskoin.Node.Peer,

    -- * Models of peers
    Judgement (..),
    Punishment (..),
    judgementText,
    expectsReject,
    Grants (..),
    grants,
    grantsFor,
    P.Permission (..),
    P.Permissions,

    -- * Blocks
    module Haskoin.Node.Block,

    -- * Peer manager
    module Haskoin.Node.PeerMgr,

    -- * Chain
    module Haskoin.Node.Chain,

    -- * Logging
    module Haskoin.Node.Logger,
  )
where

import Control.Concurrent.Async (link, withAsync)
import Control.Concurrent.STM (atomically)
import Control.Monad (foldM, when)
import Data.Bits ((.&.))
import Data.Functor ((<&>))
import Data.Time.Clock (NominalDiffTime)
import Data.Time.Clock.POSIX (getPOSIXTime)
import Database.RocksDB (ColumnFamily, DB)
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node.Address (Listener, listenOn, withConnection)
import Haskoin.Node.Application
import Haskoin.Node.Driver (newShared)
import Haskoin.Node.Block
import Haskoin.Node.Chain
import Haskoin.Node.Chain.Database (Blob (..), ChainDB (..), loadBans, loadBlob, saveBans, saveBlob)
import Haskoin.Node.Logger
import Haskoin.Node.Loop (labelled, loopForever)
import Haskoin.Node.Peer
import Haskoin.Node.Peer.Remote
  ( Grants (..),
    Judgement (..),
    Punishment (..),
    expectsReject,
    grants,
    grantsFor,
    judgementText,
  )
import Haskoin.Node.PeerMgr
import Haskoin.Node.Router qualified as R
import NQE
import Network.Socket (SockAddr)

-- | General node configuration. Passed to 'withNode'.
--
-- Connecting is a parameter (@connect@) rather than hard-wired so that tests can
-- plug in simulated peers, and deployments can route through a proxy.
data NodeConfig = NodeConfig
  { -- | maximum number of connected peers allowed
    maxPeers :: !Int,
    -- | database handler
    db :: !DB,
    -- | database column family
    cf :: !(Maybe ColumnFamily),
    -- | static list of peers to connect to, as 'toHostService' reads them,
    -- or a Unix socket written @unix:PATH@ ('toSockAddr')
    peers :: ![String],
    -- | activate peer discovery
    discover :: !Bool,
    -- | network address for the local host
    address :: !NetworkAddress,
    -- | network constants
    net :: !Network,
    -- | node events are sent to this publisher
    pub :: !(Publisher NodeEvent),
    -- | seconds without a response before a peer is considered unresponsive
    -- and disconnected; also used as timeout for handshakes and for syncing
    -- headers
    timeout :: !NominalDiffTime,
    -- | disconnect a peer after it has been connected for this many seconds,
    -- so that connections rotate over time
    maxPeerLife :: !NominalDiffTime,
    -- | how to open a connection to a peer address; normally
    -- 'withConnection', but can be replaced to use a proxy or for testing
    connect :: !(SockAddr -> WithConnection),
    -- | log messages here
    logger :: !Logger,
    -- | the permissions that the nodes of @peers@ grant this node with
    -- @-whitelist@ or @-whitebind@, such as
    -- @'grants' ('Data.Set.singleton' 'Haskoin.Network.Protocol.PermMempool')@
    -- to ask for their mempool. Nothing in the protocol tells a peer its
    -- permissions, so the operator who set them up says them here, for each
    -- kind of node, as a t'Grants'. Every message to a peer is judged by a model
    -- of its node first, which knows these permissions
    -- ("Haskoin.Node.Peer.Remote"). Peers that the node discovers grant none.
    permissions :: !Grants,
    -- | where to accept connections from other nodes, each made with
    -- 'listenOn' or any other t'Listener'; none, and the node accepts no
    -- connection
    listen :: ![Listener],
    -- | the most peers that may be connected to this node at a time, next
    -- to the @maxPeers@ that it connects to; see "Haskoin.Node.Eviction"
    -- for what happens when they are all taken
    maxInbound :: !Int,
    -- | on Bitcoin, the encrypted transport of BIP 324 (@-v2transport@ of
    -- Bitcoin Core, on by default there): tried first on the connections
    -- that the node opens, detected on those that peers open, and
    -- @NODE_P2P_V2@ in the services ("Haskoin.Node.Transport"). Bitcoin
    -- Cash has no such transport, and ignores it.
    v2Transport :: !Bool,
    -- | what the node asks of the program that uses it, to serve its peers
    -- as a full node does ("Haskoin.Node.Application"); 'noApplication' for
    -- a node that serves nothing
    application :: !ApplicationFor
  }

-- | A running node, as given by 'withNode'. Use its fields to query and
-- control the peer manager and the chain.
data Node = Node
  { -- | the peer manager
    peerMgr :: !PeerMgr,
    -- | the block header chain
    chain :: !Chain
  }

-- | Events published by the node to the 'Publisher' in t'NodeConfig'.
data NodeEvent
  = -- | something happened to the header chain, such as a new best block
    ChainEvent !ChainEvent
  | -- | a peer connected, disconnected or sent a message
    PeerEvent !PeerEvent
  deriving stock (Eq)

-- | Forward events from the chain to the node publisher, telling the peer
-- manager about every new best block height so that it can tell peers apart
-- that are behind.
chainEvents ::
  PeerMgr -> Inbox ChainEvent -> Publisher NodeEvent -> IO ()
chainEvents mgr input output = loopForever $ do
  event <- receive input
  case event of
    ChainBestBlock bb -> peerMgrBest mgr bb.height
    _ -> return ()
  publish (ChainEvent event) output

-- | Route events from peers to the peer manager and chain, and publish them
-- to the application.
--
-- = Order
--
-- The messages of a peer come from the thread that reads its socket, and its
-- announcements, 'PeerConnected' and 'PeerDisconnected', from the peer
-- manager. This loop keeps the order of the two with the pure machine of
-- "Haskoin.Node.Router": the chain and the application see 'PeerConnected'
-- before any message of the peer past its handshake, and 'PeerDisconnected'
-- after all of them. Messages that arrive between the end of the handshake
-- and the announcement are held, in order, until the announcement comes
-- through the queue. Before, they were passed on at once, ahead of the
-- announcement, and the chain dropped the headers of a peer it did not know
-- yet.
--
-- = Handling
--
-- A message from a peer is handled to completion before the peer may send
-- another one past its small allowance of pending messages (see
-- 'maxPendingMessages'), so that the node's own queues cannot grow faster
-- than it can work. Address, header and inventory messages are only taken
-- from peers that are online: the handshake is complete and the peer is not
-- being disconnected. Inventory with blocks goes to the chain, which asks for
-- headers if it does not know them.
--
-- This loop never waits for the chain. The chain can take seconds over a
-- batch of headers, and a loop that waited for it held up the messages of
-- every peer: blocks and pongs piled up behind the headers, and the
-- application took peers that were delivering for stalled ones. A header or
-- inventory message is instead handed to the chain with the rest of its
-- handling, which runs when the chain is done with it (see 'chainThen'):
-- it is published to the application then, and only then counts as handled
-- for the peer's allowance. The backpressure still holds for the peer that
-- sent it, the chain's mailbox holds at most 'maxPendingMessages' messages of
-- each peer, and the messages of the other peers keep flowing. The chain
-- handles its mailbox in order, so the headers of a peer are imported in the
-- order they came. The application gets a header message only once the
-- chain has its headers, so it can look them up; other messages of the same
-- peer may reach it before.
--
-- Messages for the peer manager, which is quick, are handled the same way,
-- except @version@ and @verack@: the loop waits for those, since whether the
-- next message of that peer is taken depends on them. Once the peer manager
-- has handled one, the loop asks it whether it announced the peer, and if
-- so starts holding the messages of the peer until the announcement comes.
--
-- Messages reach the application only from online peers, except @version@
-- and @verack@, which are the handshake itself and come before
-- 'PeerConnected'. Bitcoin Core ignores anything else a peer sends before
-- the handshake is done, and so does the node: a peer whose version may
-- still be refused cannot feed the application blocks and transactions.
-- Pings are answered from the start.
--
-- Each message is disposed of exactly once, by one of the actions of the
-- machine, and gives back the allowance of its peer exactly once.
peerEvents ::
  Chain -> PeerMgr -> Inbox PeerEvent -> Publisher NodeEvent -> IO ()
peerEvents ch mgr input output = go R.newRouter
  where
    go !router = do
      event <- receive input
      router' <- route router $ case event of
        PeerConnected p -> R.Connected p
        PeerDisconnected p -> R.Disconnected p
        PeerMessage p m -> R.Arrived p m
      go router'
    route router i = do
      let (router', actions) = R.stepRouter i router
      foldM perform router' actions
    perform router = \case
      R.Announce p -> do
        -- The chain asks its peers for headers. A peer that connected to
        -- this node may be a wallet with no headers to give: only one that
        -- says it serves the chain is told to the chain.
        serves <- maybe False servesChain <$> getOnlinePeer mgr p
        -- The protocol machine of a driven connection syncs the headers of
        -- its peer itself, and stores them: the chain does not ask it.
        when (serves && p.chained) $ chainPeerConnected ch p
        atomically (forward (PeerConnected p))
        return router
      R.Retire p -> do
        chainPeerDisconnected ch p
        atomically (forward (PeerDisconnected p))
        return router
      R.Discard p _ -> do
        atomically (peerMessageDoneSTM p)
        return router
      R.Early p m -> do
        ticklePeer mgr p
        handle False p m
        -- the handshake may be complete now; if the peer manager announced
        -- the peer, hold its next messages until the announcement comes.
        -- Only a verack completes it, as @fSuccessfullyConnected@ is set
        -- in both reference nodes: the machine of a driven connection
        -- answers ahead of this thread, and the peer manager may have
        -- announced the peer when its version comes through here, but what
        -- the peer sent between its version and its verack is still from
        -- before the handshake, and is not held for the chain.
        if completes m
          then do
            announced <- maybe False (.state.announced) <$> getOnlinePeer mgr p
            if announced then route router (R.HandshakeDone p) else return router
          else return router
      R.Deliver p m -> do
        ticklePeer mgr p
        online <- isOnline p
        handle online p m
        return router
    handle online p m = do
      let event = PeerMessage p m
          done
            | handshake m || negotiation m || online = forward event >> peerMessageDoneSTM p
            | otherwise = peerMessageDoneSTM p
          now = atomically done
          later f = f done
      case m of
        -- The protocol machine of a driven connection has answered the
        -- message already, and told the peer manager of the handshake:
        -- only the order of the events is kept here.
        _ | p.driven -> case m of
          MVersion _ -> peerMgrSync mgr >> now
          MVerAck -> peerMgrSync mgr >> now
          -- the headers of a peer that this node chose are still for the
          -- chain to sync (see 'Haskoin.Node.Driver.forMachine')
          MHeaders (Headers hs)
            | online && p.chained && length hs <= 2000 -> chainHeaders ch p (map fst hs) >> later (chainThen ch)
          MInv (Inv ivs)
            | online && p.chained,
              bhs@(_ : _) <- [BlockHash iv.invHash | iv <- ivs, isBlock iv] ->
                chainBlocksAnnounced ch p bhs >> later (chainThen ch)
          _ -> now
        MVersion v ->
          peerMgrVersion mgr p v >> peerMgrSync mgr >> now
        MVerAck ->
          peerMgrVerAck mgr p >> peerMgrSync mgr >> now
        MPing (Ping n) ->
          peerMgrPing mgr p n >> later (peerMgrThen mgr)
        MPong (Pong n) ->
          peerMgrPong mgr p n >> later (peerMgrThen mgr)
        MAddr (Addr ns)
          | online -> peerMgrAddrs mgr p (map snd ns) >> later (peerMgrThen mgr)
        MHeaders (Headers hs)
          | online -> chainHeaders ch p (map fst hs) >> later (chainThen ch)
        MInv (Inv ivs)
          | online,
            bhs@(_ : _) <- [BlockHash iv.invHash | iv <- ivs, isBlock iv] ->
              chainBlocksAnnounced ch p bhs >> later (chainThen ch)
        _ -> now
    forward event = publishSTM (PeerEvent event) output
    isOnline p =
      getOnlinePeer mgr p <&> \case
        Just o -> o.online
        _ -> False
    isBlock iv = iv.invType `elem` [InvBlock, InvWitnessBlock]
    servesChain o = not o.inbound || maybe False ((/= 0) . (.&. nodeNetwork) . (.services)) o.version
    handshake = \case
      MVersion _ -> True
      MVerAck -> True
      _ -> False
    completes = \case
      MVerAck -> True
      _ -> False
    -- what the reference nodes send between their version and their
    -- verack, which is published as the handshake is
    negotiation = \case
      MWtxidRelay -> True
      MSendAddrV2 -> True
      _ -> False

-- | Launch node process in the foreground.
--
-- Start the chain and the peer manager in background threads, pass a t'Node'
-- handle to the given action, and stop everything when the action returns. If
-- any component fails, the exception is re-thrown in the calling thread.
withNode ::
  NodeConfig -> (Node -> IO a) -> IO a
withNode cfg action =
  withPublisher $ \peerPub ->
    withSubscription peerPub $ \peerSub ->
      withPublisher $ \chainPub ->
        withSubscription chainPub $ \chainSub ->
          withChain (chainConfig chainPub) $ \chain -> do
            -- the anti-DoS threshold and the finalization count from the
            -- tip of the application
            applicationTip >>= chainNewTip chain
            shared <- newShared
            withPeerMgr (peerMgrConfig chain shared peerPub) $ \peerMgr ->
              withAsync (labelled "chain events" (chainEvents peerMgr chainSub cfg.pub)) $ \a1 ->
                withAsync (labelled "router" (peerEvents chain peerMgr peerSub cfg.pub)) $ \a2 -> do
                  link a1
                  link a2
                  action Node {peerMgr = peerMgr, chain = chain}
  where
    -- the encrypted transport exists on Bitcoin only
    encrypted = cfg.v2Transport && cfg.net.chain == Bitcoin
    applicationTip = case (P.machine cfg.net, cfg.application) of
      (P.SomeMachine m, ApplicationFor f) -> (f m).tip
    chainConfig pub =
      ChainConfig
        { db = cfg.db,
          cf = cfg.cf,
          net = cfg.net,
          pub = pub,
          timeout = cfg.timeout,
          logger = withSource "Chain" cfg.logger
        }
    peerMgrConfig chain shared pub =
      PeerMgrConfig
        { maxPeers = cfg.maxPeers,
          peers = cfg.peers,
          discover = cfg.discover,
          address = cfg.address,
          net = cfg.net,
          pub = pub,
          timeout = cfg.timeout,
          maxPeerLife = cfg.maxPeerLife,
          connect = cfg.connect,
          logger = withSource "PeerMgr" cfg.logger,
          lookupBlock = chainGetBlock chain,
          bestBlock = chainGetBest chain,
          permissions = cfg.permissions,
          listen = cfg.listen,
          maxInbound = cfg.maxInbound,
          v2Transport = encrypted,
          bans =
            let store = ChainDB {db = cfg.db, cf = cfg.cf}
             in BanStore {load = loadBans store, save = saveBans store},
          addrStore =
            let store = ChainDB {db = cfg.db, cf = cfg.cf}
             in AddrStore
                  { loadPeersDat = loadBlob store PeersDat,
                    savePeersDat = saveBlob store PeersDat,
                    loadAnchors = loadBlob store AnchorsDat,
                    saveAnchors = saveBlob store AnchorsDat
                  },
          backend =
            Just
              Backend
                { net = cfg.net,
                  best = chainGetBest chain,
                  header = chainGetBlock chain,
                  ancestor = chainGetAncestor chain,
                  locator = chainLocator chain,
                  checkHeaders = chainCheckHeaders chain,
                  commitHeaders = chainCommitHeaders chain,
                  newLowWork = chainNewHeadersSync chain,
                  encrypted = encrypted,
                  application = cfg.application,
                  -- the peer manager answers these two
                  ownNonce = const (return False),
                  addresses = return [],
                  shared = shared,
                  clock = getPOSIXTime
                }
        }

-- | Tell the peers that the chain of the application has new blocks: their
-- headers, the oldest first, the last one being the new tip. Each peer is
-- told as the reference node would tell it: with a compact block, headers
-- or an inventory, by what it asked for, and not at all of a block that it
-- has. The application calls this after 'tip' changed. The chain is told
-- too ('chainNewTip'): the anti-DoS threshold of Bitcoin Core and the
-- finalization of Bitcoin Cash Node count from the tip.
nodeNewTip :: Node -> [BlockHeader] -> IO ()
nodeNewTip node hs = do
  case reverse hs of
    lastH : _ -> chainNewTip node.chain (headerHash lastH)
    [] -> return ()
  peerMgrNotify node.peerMgr (NewTip hs)

-- | Tell the peers of a transaction that the mempool of the application
-- took, for those that want it: it is announced with the next batch of
-- each, as the reference node times them.
nodeTxAccepted :: Node -> Tx -> IO ()
nodeTxAccepted node = peerMgrNotify node.peerMgr . TxAccepted

-- | Give the node headers that did not come from a peer: those of blocks
-- that the application mined, was handed, or read from its own files. They
-- are checked as the headers of a peer are, and stored if they are valid
-- and follow a header that the node has. The node can only serve, and name
-- as its tip, a block whose header it has.
nodeAddHeaders :: Node -> [BlockHeader] -> IO HeadersOutcome
nodeAddHeaders node hs = do
  chk <- chainCheckHeaders node.chain hs
  case chk.outcome of
    HeadersConnect _ -> chainCommitHeaders node.chain chk
    _ -> return ()
  return chk.outcome
