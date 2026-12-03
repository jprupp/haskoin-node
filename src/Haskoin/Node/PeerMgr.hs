-- |
-- Module      : Haskoin.Node.PeerMgr
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- The peer manager keeps the node connected to the network.
--
-- It keeps a book of peer addresses, filled from the static peers in the
-- configuration, from the DNS seeds of the network when discovery is on, and
-- from addresses relayed by connected peers. A background loop connects to new
-- peers while there are fewer than 'maxPeers' of them.
--
-- For each connection, the peer manager sends a version message, waits for the
-- peer's version and acknowledgement, and then announces the peer as connected
-- with a 'PeerConnected' event. Peers are pinged periodically to measure their
-- latency, and the list returned by 'getPeers' is sorted by median ping time, so
-- that the fastest peers come first. A peer is disconnected if it stops
-- responding, does not answer a ping in time, does not complete the handshake
-- in time, or has been connected for longer than 'maxPeerLife'. A
-- 'PeerDisconnected' event is published when an announced peer goes away.
--
-- With listeners in the configuration, the peer manager also takes the
-- connections that other nodes open (@Accepted@), up to 'maxInbound' of them.
-- It speaks second on those: nothing is sent before the version of the peer.
-- When the inbound slots are full, the peer that makes room is the one the
-- reference node of the network would evict ("Haskoin.Node.Eviction"). The
-- connections that the node opens and those it accepts are counted apart.
--
-- A connection that a peer opened is run by the protocol machine of the
-- reference node ("Haskoin.Node.Driver"), when the configuration has a
-- backend for it: the machine sends the handshake and the pings and serves
-- the peer, and reports to the peer manager, which only keeps the books.
--
-- The static peers of the configuration are the peers that the operator
-- trusts, and they are kept: never rotated, tried again within seconds
-- when their connection ends, for as long as it takes, and with a slot
-- kept for each while it is away.
--
-- Most of the @peerMgr*@ functions are used by "Haskoin.Node" to feed messages
-- received from peers to the peer manager; applications rarely need to call
-- them directly.
--
-- = State machines
--
-- The rules live in pure modules, and this one stores their state and carries
-- out what they decide:
--
-- * "Haskoin.Node.PeerMgr.Lifecycle": the life of each connection, from the
--   handshake ("Haskoin.Node.PeerMgr.Handshake") through pings to its
--   disconnection, with a reason.
--
-- * "Haskoin.Node.PeerMgr.Addresses": which address to try next, and how long
--   to wait before trying an address again after its connection ended.
--
-- = Why it works this way
--
-- * __Peers are ranked by measured latency.__ The fastest peers deliver
--   blocks and transactions soonest, so applications that pick the first peer
--   from 'getPeers' get the best service without measuring anything themselves.
--
-- * __Connections rotate.__ Peers are dropped after 'maxPeerLife' even when
--   they behave. A node that keeps the same few peers forever is easier to
--   isolate from the honest network, and stuck with them if they degrade.
--   Rotation keeps the peer set fresh.
--
-- * __Configured peers stay.__ Rotation is a defence against peers that
--   nobody chose. A configured peer is a node that the operator trusts,
--   often their own, and the one whose word an application takes: it is
--   never rotated. When its connection ends it is tried again every ten
--   seconds at most ('configuredBackoff'), and meanwhile its slot is kept:
--   seed and gossiped addresses cannot take it ('roomForOthers'). The only
--   reason for a configured peer to have no connection is that it takes
--   none.
--
-- * __Silence is failure.__ A peer that sends nothing, or ignores a ping, for
--   longer than @timeout@ is dropped. Waiting for a peer that has gone away
--   would stall whatever was waiting on it.
--
-- * __A dropped peer is gone at once.__ A peer told to disconnect is no longer
--   offered by 'getPeers' and its messages are no longer routed, even before
--   its connection closes. Its process stops at once ('killPeer'), and one
--   that is still there a timeout later has its thread cancelled (the
--   'Abort' of "Haskoin.Node.PeerMgr.Lifecycle"), so that a peer that stopped
--   reading cannot keep its slot.
--
-- * __Bad addresses wait.__ An address that fails is tried again later each
--   time, and one whose peer broke the protocol is not tried again for a long
--   time, so the node does not hammer dead peers or return to bad ones.
--
-- * __Relayed addresses are untrusted.__ Peers gossip addresses, and a
--   malicious peer could gossip private or loopback addresses to make the node
--   probe its own network. Only public addresses are accepted, from gossip and
--   from DNS seeds alike, and only a bounded number are kept, so gossip cannot
--   exhaust memory.
--
-- * __One connection per network group.__ Addresses that the node learned are
--   picked at random, and at most one connection is open to each network group
--   (a \/16 of IPv4, a \/32 of IPv6; see 'Haskoin.Node.Address.netGroup'), as in
--   Bitcoin Core. One operator with one block of addresses can then hold one
--   slot, not all of them. Configured peers are exempt: the operator chose
--   them.
module Haskoin.Node.PeerMgr
  ( PeerMgrConfig (..),
    PeerEvent (..),
    OnlinePeer (..),
    PeerState (..),
    Stage (..),
    DisconnectReason (..),
    PeerMgr,
    peerMgrEvents,
    peerMgrSetBlockSink,
    withPeerMgr,
    peerMgrBest,
    peerMgrVersion,
    peerMgrPing,
    peerMgrPong,
    peerMgrAddrs,
    peerMgrVerAck,
    peerMgrSync,
    peerMgrThen,
    peerMgrNotify,
    peerMgrBan,
    BanStore (..),
    noBanStore,
    AddrStore (..),
    noAddrStore,
    HostKey,
    getPeers,
    getOnlinePeer,
    ticklePeer,
    buildVersion,
    myVersion,
    toSockAddr,
    toHostService,
    isRoutable,
  )
where

import Control.Applicative ((<|>))
import Control.Concurrent (forkIO, threadDelay)
import Control.Concurrent.Async (Async, ExceptionInLinkedThread (..), cancel, link, withAsync)
import Control.Concurrent.STM
import Control.Exception (SomeException, finally, fromException)
import Control.Monad (forM_, unless, void, when, (<=<))
import Data.Bits (shiftL, (.&.), (.|.))
import Data.ByteString (ByteString)
import Data.ByteString qualified as B
import Data.Function (on)
import Data.List (find, sort, sortOn)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Int (Int64)
import Data.Maybe (fromMaybe, isJust, isNothing)
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Serialize (encode)
import Data.String.Conversions (cs)
import Data.Time.Clock
import Data.Time.Clock.POSIX (posixSecondsToUTCTime, utcTimeToPOSIXSeconds)
import Data.Word (Word32, Word64)
import GHC.Records (HasField (..))
import Haskoin
import Haskoin.Node.Address
  ( Listener,
    NetGroup,
    isRoutable,
    netGroup,
    peerHostAddress,
    seenAs,
    toHostService,
    toSockAddr,
  )
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node.Eviction
import Haskoin.Network.AddrMan.Address qualified as AA
import Haskoin.Network.AddrMan.Outbound qualified as AO
import Haskoin.Node.Logger
import Haskoin.Node.Loop (labelled, loopForever)
import Haskoin.Node.Peer
import Haskoin.Node.Peer.Remote (Grants, newRemoteOf)
import Haskoin.Node.PeerMgr.AddrMan
import Haskoin.Node.PeerMgr.Addresses
import Haskoin.Node.PeerMgr.Handshake
import Haskoin.Node.PeerMgr.Lifecycle
import Haskoin.Node.Transport (v2Connection)
import Haskoin.Network.Transport qualified as T
import NQE
import Network.Socket (SockAddr (..))
import System.Random (randomIO, randomRIO)

-- | Configuration of the peer manager. "Haskoin.Node" builds it from the
-- 'Haskoin.Node.NodeConfig'.
data PeerMgrConfig = PeerMgrConfig
  { -- | maximum number of peers to connect to
    maxPeers :: !Int,
    -- | static peers to connect to, as @host@ or @host:port@; IPv6 addresses
    -- go in square brackets, as in @[::1]:8333@
    peers :: ![String],
    -- | connect to the network seeds and to addresses relayed by peers
    discover :: !Bool,
    -- | address of this node, sent in version messages
    address :: !NetworkAddress,
    -- | network constants
    net :: !Network,
    -- | peer events are published here
    pub :: !(Publisher PeerEvent),
    -- | seconds without a message from a peer, or without an answer to a
    -- ping, before it is disconnected
    timeout :: !NominalDiffTime,
    -- | seconds after which a peer is disconnected regardless
    maxPeerLife :: !NominalDiffTime,
    -- | how to open a connection to a peer address
    connect :: !(SockAddr -> WithConnection),
    -- | log messages here
    logger :: !Logger,
    -- | look up a stored block header; given to every peer as the
    -- @lookupBlock@ of its t'PeerConfig', to check the blocks it sends
    lookupBlock :: !(BlockHash -> IO (Maybe BlockNode)),
    -- | the best stored block header; given to every peer as the
    -- @bestBlock@ of its t'PeerConfig'
    bestBlock :: !(IO BlockNode),
    -- | the permissions that the nodes of @peers@ grant this node with
    -- @-whitelist@ or @-whitebind@. The model of each such peer judges the
    -- messages sent to it with them ("Haskoin.Node.Peer.Remote"), from the
    -- set of t'Grants' of its node. Peers found any other way grant none.
    permissions :: !Grants,
    -- | where to accept connections from other nodes: one
    -- t'Haskoin.Node.Address.Listener' for each address, usually made with
    -- 'Haskoin.Node.Address.listenOn'. With none, the node opens connections
    -- and accepts none.
    listen :: ![Listener],
    -- | the most peers that may be connected to this node at a time, next
    -- to the 'maxPeers' that it connects to. When they are all taken, a new
    -- one takes the place of the peer that
    -- 'Haskoin.Node.Eviction.selectNodeToEvict' picks, or is turned away.
    -- 'Haskoin.Node.Eviction.connectionLimits' gives the number that a
    -- reference node has for its @-maxconnections@.
    maxInbound :: !Int,
    -- | What the connections that the protocol machine of this node runs
    -- ask of the rest of the node ("Haskoin.Node.Driver"): today the ones
    -- that peers open. The peer manager answers @ownNonce@ and @addresses@
    -- itself, whatever is given here. With 'Nothing' no machine runs, and a
    -- peer that connects gets the handshake and the pings only.
    backend :: !(Maybe Backend),
    -- | the encrypted transport of BIP 324 on the connections, both ways
    -- ("Haskoin.Node.Transport"); for Bitcoin only
    v2Transport :: !Bool,
    -- | where the list of banned hosts is kept between runs
    bans :: !BanStore,
    -- | where the address manager is kept between runs
    addrStore :: !AddrStore
  }

-- | The store of the banned hosts: each with the time in seconds when its
-- ban ends. "Haskoin.Node" keeps them in the database of the headers.
data BanStore = BanStore
  { load :: IO [(HostKey, Word64)],
    save :: [(HostKey, Word64)] -> IO ()
  }

-- | The store of the address manager ("Haskoin.Node.PeerMgr.AddrMan"):
-- the bytes of @peers.dat@ and of @anchors.dat@ of the reference nodes.
-- "Haskoin.Node" keeps them in the database of the headers.
data AddrStore = AddrStore
  { loadPeersDat :: IO (Maybe ByteString),
    savePeersDat :: ByteString -> IO (),
    loadAnchors :: IO (Maybe ByteString),
    saveAnchors :: ByteString -> IO ()
  }

-- | A store of the address manager that keeps nothing.
noAddrStore :: AddrStore
noAddrStore =
  AddrStore
    { loadPeersDat = return Nothing,
      savePeersDat = const (return ()),
      loadAnchors = return Nothing,
      saveAnchors = const (return ())
    }

-- | A store that keeps nothing.
noBanStore :: BanStore
noBanStore = BanStore {load = return [], save = const (return ())}

-- | Handle to a running peer manager. Obtain one with 'withPeerMgr', or from
-- the 'Haskoin.Node.Node' returned by 'Haskoin.Node.withNode'.
data PeerMgr = PeerMgr
  { -- | configuration
    config :: !PeerMgrConfig,
    -- | supervisor that runs the peer processes
    supervisor :: !Supervisor,
    -- | mailbox of the peer manager process
    mailbox :: !(Mailbox PeerMgrMessage),
    -- | height of the best block, sent to peers in version messages
    best :: !(TVar BlockHeight),
    -- | the configured addresses to connect to
    addresses :: !(TVar (AddressBook SockAddr)),
    -- | the address manager of the reference node of the network, for the
    -- addresses that the node finds and chooses by itself
    book :: !AddrBook,
    -- | open connections, fastest peers first
    peers :: !(TVar [OnlinePeer]),
    -- | the addresses of each configured peer, as its name last resolved
    configured :: !(TVar [[SockAddr]]),
    -- | how well connected the log last said the node was ('Connected')
    told :: !(TVar Connected),
    -- | key of the network groups of the eviction candidates, which peers
    -- must not know, drawn when the manager starts
    groupKey :: !Word64,
    -- | the number of the next connection that a machine runs
    counter :: !(TVar Int),
    -- | the hosts that a machine said to discourage, which are turned away
    -- when the inbound slots are nearly full and evicted first
    discouraged :: !(TVar (Set HostKey)),
    -- | the hosts that a machine said to ban, and until when
    banned :: !(TVar (Map HostKey UTCTime)),
    -- | the addresses that hung up on the key of the encrypted transport,
    -- which the node connects to with the first transport
    v1Only :: !(TVar (Set SockAddr)),
    -- | the sink of the block download while it runs, given to every
    -- connection that a machine runs ('peerMgrSetBlockSink')
    blockSink :: !(TVar (Maybe BlockSink))
  }

-- | The host of an address, without its port. A Unix socket has none, and
-- is never banned.
type HostKey = Either Word32 (Word32, Word32, Word32, Word32)

hostKey :: SockAddr -> Maybe HostKey
hostKey = \case
  SockAddrInet _ h -> Just (Left h)
  SockAddrInet6 _ _ h _ -> Just (Right h)
  SockAddrUnix _ -> Nothing

-- | How well connected the node is, as its log says at the level of
-- information. Peers come and go all the time, and a line for each change
-- buries the ones that matter: that the node lost its last peer, and that
-- it has peers again.
data Connected = NoPeers | SomePeers | AllPeers
  deriving (Eq, Show)

-- | Messages handled by the peer manager process.
data PeerMgrMessage
  = -- | connect to a peer address: a configured one, or one that the
    -- address manager chose, for this kind of connection, and whether a
    -- failure counts against the address
    Connect !SockAddr !(Maybe (AO.ConnectionType, Bool))
  | -- | a peer connected to a listener, from this address
    Accepted !SockAddr !WithConnection
  | -- | the protocol machine of a connection reports
    PeerReport !Peer !Report
  | -- | news for the protocol machine of every connection that has one
    Broadcast !Notice
  | -- | check the timers of a peer
    CheckPeer !Peer
  | -- | a peer process stopped, with the exception that stopped it
    PeerDied !Child !(Maybe SomeException)
  | -- | the height of the best block changed
    ManagerBest !BlockHeight
  | -- | a peer acknowledged our version
    PeerVerAck !Peer
  | -- | a peer sent its version
    PeerVersion !Peer !Version
  | -- | a peer pinged us with a nonce
    PeerPing !Peer !Word64
  | -- | a peer answered a ping with a nonce
    PeerPong !Peer !Word64
  | -- | a peer relayed addresses
    PeerAddrs !Peer ![NetworkAddress]
  | -- | reply once every previous message has been handled
    Sync !(Listen ())

-- | A connection to a peer.
--
-- Peers are compared for equality by their t'Peer' handle, and ordered by the
-- median of their recent ping times, so that sorting a list puts the fastest
-- peers first. Peers without any ping measurement sort as if their median ping
-- were 60 seconds.
--
-- The fields @version@, @online@, @verack@, @ping@, @pings@, @connected@ and
-- @tickled@ of earlier releases are now computed from 'state', so record dot
-- syntax such as @o.version@ keeps working. They cannot be set or pattern
-- matched.
data OnlinePeer = OnlinePeer
  { -- | network address of the peer
    address :: !SockAddr,
    -- | stage of the connection and its timers; see
    -- "Haskoin.Node.PeerMgr.Lifecycle"
    state :: !PeerState,
    -- | thread running the peer process
    async :: !(Async ()),
    -- | handle to talk to the peer
    mailbox :: !Peer,
    -- | nonce of the version message we sent, used to detect connections to
    -- ourselves
    nonce :: !Word64,
    -- | whether it is a static peer of the configuration, which the
    -- operator trusts: it is never rotated
    configured :: !Bool,
    -- | whether the peer opened the connection. Such a peer may serve
    -- nothing: its version says what it offers.
    inbound :: !Bool,
    -- | why the node chose the peer by itself, from its address manager:
    -- full relay, blocks only, or a feeler; 'Nothing' for a configured or
    -- an inbound peer
    chosen :: !(Maybe AO.ConnectionType),
    -- | the services that the version of the peer announced
    announcedServices :: !Word64,
    -- | when the peer last sent a block that the application took as new,
    -- and a transaction that its mempool took; known only of the
    -- connections that a protocol machine runs
    lastBlock :: !(Maybe UTCTime),
    lastTx :: !(Maybe UTCTime)
  }

instance Eq OnlinePeer where
  (==) = (==) `on` (.mailbox)

instance Ord OnlinePeer where
  -- a peer not yet pinged sorts as one of a minute, behind every peer of
  -- a sane link: an order of preference, where no answer is wrong
  compare = compare `on` \o -> fromMaybe 60 (median o.state.pings)

-- | Version message sent by the peer, if received.
instance HasField "version" OnlinePeer (Maybe Version) where
  getField o = stageVersion o.state

-- | Whether the peer is online: the handshake is complete and the peer is not
-- being disconnected.
instance HasField "online" OnlinePeer Bool where
  getField o = isOnline o.state

-- | Whether the peer acknowledged our version.
instance HasField "verack" OnlinePeer Bool where
  getField o = case o.state.stage of
    Handshaking h -> hasVerAck h
    Online _ _ -> True
    Disconnecting _ _ -> False

-- | Time and nonce of the ping awaiting an answer, if any.
instance HasField "ping" OnlinePeer (Maybe (UTCTime, Word64)) where
  getField o = pendingPing o.state

-- | Round-trip times of the last eleven pings, sorted.
instance HasField "pings" OnlinePeer [NominalDiffTime] where
  getField o = sort o.state.pings

-- | When the connection was opened.
instance HasField "connected" OnlinePeer UTCTime where
  getField o = o.state.connected

-- | When the peer last sent a message.
instance HasField "tickled" OnlinePeer UTCTime where
  getField o = o.state.lastHeard

-- | Start a peer manager and pass it to the given action. The peer manager and
-- all its peers are stopped when the action returns.
--
-- The peer manager does not connect to any peer until it learns the height of
-- the best block through 'peerMgrBest'. "Haskoin.Node" does this as soon as the
-- chain is loaded.
withPeerMgr :: PeerMgrConfig -> (PeerMgr -> IO a) -> IO a
withPeerMgr cfg action = do
  inbox <- newInbox
  let died (a, e) = PeerDied a e `sendSTM` inbox
  withSupervisor (Notify died) $ \sup -> do
    best <- newTVarIO 0
    addresses <- newTVarIO emptyBook
    peers <- newTVarIO []
    configured <- newTVarIO []
    told <- newTVarIO NoPeers
    groupKey <- randomIO
    counter <- newTVarIO 0
    discouraged <- newTVarIO Set.empty
    kept <- cfg.bans.load
    banned <- newTVarIO (Map.fromList [(h, posixSecondsToUTCTime (fromIntegral t)) | (h, t) <- kept])
    savedPeers <- cfg.addrStore.loadPeersDat
    savedAnchors <- cfg.addrStore.loadAnchors
    started <- nowMicros
    book <- newAddrBook cfg.net started savedPeers savedAnchors
    v1Only <- newTVarIO Set.empty
    blockSink <- newTVarIO Nothing
    let mgr =
          PeerMgr
            { config = cfg,
              supervisor = sup,
              mailbox = inboxToMailbox inbox,
              best = best,
              addresses = addresses,
              book = book,
              peers = peers,
              configured = configured,
              told = told,
              groupKey = groupKey,
              counter = counter,
              discouraged = discouraged,
              banned = banned,
              v1Only = v1Only,
              blockSink = blockSink
            }
    withAsync (labelled "peer manager" (peerManager mgr inbox)) $ \a ->
      withConnectLoop mgr (withListeners mgr (link a >> action mgr)) `finally` saveBook mgr

-- | Run the listeners of the configuration in the background. Each hands
-- the connections it accepts to the peer manager, which decides on them in
-- its own thread, with the rest of what it knows of the peers.
withListeners :: PeerMgr -> IO a -> IO a
withListeners mgr act = foldr run act mgr.config.listen
  where
    run listener rest =
      withAsync (listener (\sa conn -> Accepted sa conn `send` mgr.mailbox)) $ \a ->
        link a >> rest

-- | Main loop of the peer manager process. Waits for the best block height, then
-- handles messages forever.
peerManager :: PeerMgr -> Inbox PeerMgrMessage -> IO ()
peerManager mgr inbox = do
  logDebug mgr.config.logger "Getting best block..."
  (atomically . writeTVar mgr.best) <=< receiveMatch inbox $ \case
    ManagerBest b -> Just b
    _ -> Nothing
  loopForever $ do
    logDebug mgr.config.logger "Awaiting event..."
    dispatch mgr =<< receive inbox

-- | Time limits of a connection. One to a configured peer is never
-- rotated.
limits :: PeerMgr -> OnlinePeer -> Limits
limits mgr o =
  Limits
    { timeout = mgr.config.timeout,
      maxLife = if o.configured || o.inbound then Nothing else Just mgr.config.maxPeerLife
    }

-- | Handle a message sent to the peer manager.
dispatch :: PeerMgr -> PeerMgrMessage -> IO ()
dispatch mgr = \case
  PeerVersion p v -> do
    logDebug mgr.config.logger ("Received version from peer " <> p.label)
    ops <- readTVarIO mgr.peers
    now <- getCurrentTime
    let nonces = map (.nonce) ops
        -- A peer that connected to this node need not serve anything: the
        -- reference nodes ask services of the peers they choose only.
        accepts
          | any (\o -> o.mailbox == p && o.inbound) ops = checkInboundVersion nonces
          | otherwise = checkVersion mgr.config.net nonces
    peerInput mgr p $
      either (Refused now) (GotHandshake now . GotVersion) (accepts v)
  PeerVerAck p -> do
    logDebug mgr.config.logger ("Received version ack from peer " <> p.label)
    now <- getCurrentTime
    peerInput mgr p (GotHandshake now GotVerAck)
  PeerPong p n -> do
    now <- getCurrentTime
    peerInput mgr p (GotPong now n)
  CheckPeer p -> do
    now <- getCurrentTime
    nonce <- randomIO
    -- The machine of a driven connection has the timers of the reference
    -- node and pings by itself: the clock of the peer manager only sees
    -- to it that a connection that was told to close does.
    -- On a connection that a peer opened, the timers are those of the
    -- machine alone. On one that this node opened, @timeout@ still rules:
    -- the clock asks the machine for a ping and drops a peer that is late.
    leaving <- maybe False (isLeaving . (.state)) <$> getOnlinePeer mgr p
    when (p.chained || leaving) $ peerInput mgr p (Tick now nonce)
  PeerPing p n -> MPong (Pong n) `sendMessage` p
  PeerAddrs p nas -> relayedAddresses mgr p nas
  ManagerBest h -> atomically $ writeTVar mgr.best h
  Connect sa kind -> connectPeer mgr sa kind
  Accepted sa conn -> acceptPeer mgr sa conn
  PeerReport p r -> peerReport mgr p r
  Broadcast n -> do
    ops <- readTVarIO mgr.peers
    forM_ ops $ \o -> when (o.mailbox.driven && isOnline o.state) $ Tell n `send` o.mailbox.mailbox
  PeerDied a e -> peerDied mgr a e
  Sync r -> atomically (r ())

-- | Apply an input to the state of a connection and carry out the resulting
-- actions. Inputs for connections that are gone are ignored.
peerInput :: PeerMgr -> Peer -> PeerInput -> IO ()
peerInput mgr p input = do
  result <- atomically $ do
    ops <- readTVar mgr.peers
    case find ((== p) . (.mailbox)) ops of
      Nothing -> return Nothing
      Just o -> do
        let (st, actions) = stepPeer (limits mgr o) input o.state
            o' = o {state = st}
        writeTVar mgr.peers (sort (o' : filter (/= o) ops))
        return (Just (o', actions))
  forM_ result $ \(o, actions) -> forM_ actions (perform o)
  where
    perform o = \case
      ReplyVerAck -> unless p.driven $ do
        -- The side that listens sends its version when it has the version
        -- of the peer, and its verack after it. A protocol machine sends
        -- both by itself.
        when o.inbound $ do
          ver <- ourVersion mgr o.address o.nonce
          MVersion ver `sendMessage` p
        MVerAck `sendMessage` p
      Announce -> do
        unless o.inbound . atomically $ modifyTVar' mgr.addresses (markConnected o.address)
        -- the address manager hears of a handshake with an address it chose
        when (isJust o.chosen) $ do
          t <- nowMicros
          forM_ (toService o.address) $ \s -> do
            succeeded mgr.book (t `div` 1000000) s
            servicesOf mgr.book s o.announcedServices
        logDebug mgr.config.logger ("Connected to peer " <> p.label)
        publish (PeerConnected p) mgr.config.pub
        logConnectedPeers mgr
      SendPing n
        | p.driven -> Tell PingRequested `send` p.mailbox
        | otherwise -> MPing (Ping n) `sendMessage` p
      Disconnect r -> do
        logWarn
          mgr.config.logger
          ("Disconnecting peer " <> p.label <> ": " <> cs (show r))
        killPeer p
      Abort r -> do
        logWarn
          mgr.config.logger
          ("Cancelling peer " <> p.label <> ", which did not stop in time: " <> cs (show r))
        -- in a thread of its own, since 'cancel' waits for the thread to end
        -- and the peer manager must not
        void (forkIO (cancel o.async))

-- | Record that a peer just sent a message, so that it is not disconnected for
-- being idle. "Haskoin.Node" calls this for every message received.
ticklePeer :: PeerMgr -> Peer -> IO ()
ticklePeer mgr p = getCurrentTime >>= peerInput mgr p . Heard

-- | Learn the routable addresses that an online peer relayed, if discovery is
-- on.
relayedAddresses :: PeerMgr -> Peer -> [NetworkAddress] -> IO ()
relayedAddresses mgr p nas
  | mgr.config.discover =
      getOnlinePeer mgr p >>= \case
        Just o | isOnline o.state -> do
          let sas = filter isRoutable $ map (hostToSockAddr . (.address)) nas
          logDebug
            mgr.config.logger
            ( "Received "
                <> cs (show (length nas))
                <> " addresses from peer "
                <> p.label
                <> ", "
                <> cs (show (length sas))
                <> " routable"
            )
          t <- nowMicros
          let secs = t `div` 1000000
          (bookManager mgr).learn o.address [toNetworkAddressV2 (fromIntegral secs, na) | na <- nas]
          return (length sas `seq` ())
        _ ->
          logDebug
            mgr.config.logger
            ("Ignoring addresses from peer that is not online " <> p.label)
  | otherwise =
      logDebug mgr.config.logger ("Ignoring addresses from peer " <> p.label)

-- | Forget a connection whose process stopped, decide when to try its address
-- again, and publish its disconnection if it had been announced.
peerDied :: PeerMgr -> Child -> Maybe SomeException -> IO ()
peerDied mgr a e = do
  now <- getCurrentTime
  gone <- atomically $ do
    ops <- readTVar mgr.peers
    case find ((== a) . (.async)) ops of
      Nothing -> return Nothing
      Just o -> do
        let outcome = connectionOutcome o.state e
        writeTVar mgr.peers (filter (/= o) ops)
        -- The address of a peer that connected to this node is not one to
        -- connect to: the book hears nothing of it.
        when o.configured $ modifyTVar' mgr.addresses (finishAddress now outcome o.address)
        return (Just (o, outcome))
  -- The address manager hears when a connection that it chose ends, but for
  -- one that relays blocks only (@AddrMan::Connected@ in @FinalizeNode@).
  forM_ gone $ \(o, _) ->
    when (o.state.announced && isJust o.chosen && o.chosen /= Just AO.BlockRelay) $ do
      t <- nowMicros
      forM_ (toService o.address) $ \s -> finished mgr.book (t `div` 1000000) s
  case gone of
    Nothing -> logError mgr.config.logger "Unknown peer process stopped"
    Just (o, outcome) -> do
      -- an error of this node, which an operator must see
      forM_ (internalFault =<< e) $ \why ->
        logError mgr.config.logger $
          "Connection to peer " <> o.mailbox.label <> " ended by an error of this node: " <> why
      logDebug mgr.config.logger $
        "Connection to peer "
          <> o.mailbox.label
          <> " ended: "
          <> cs (show outcome)
          <> maybe "" (\x -> " (" <> cs (show x) <> ")") e
      when o.state.announced $
        publish (PeerDisconnected o.mailbox) mgr.config.pub
      logConnectedPeers mgr

-- | How a connection ended, from its last state and the exception that stopped
-- its process, if any.
--
-- A peer process only stops without an exception when told to disconnect. If
-- the peer manager did not do that, another process did, such as the chain
-- after invalid headers, so the address waits as after a failure.
--
-- An error of this node ('internalFault'), such as a question that the
-- environment of a protocol machine cannot answer, ends the connection as a
-- normal disconnection: the peer did nothing wrong, and its address is
-- neither counted as failing nor kept away as one that misbehaved.
connectionOutcome :: PeerState -> Maybe SomeException -> Outcome
connectionOutcome st e =
  case (st.stage, peerException =<< e) of
    (Disconnecting TooOld _, _) -> Disconnected
    (Disconnecting Evicted _, _) -> Disconnected
    (Disconnecting (ByNode r _) _, _)
      | r `elem` [P.ProtocolViolation, P.Misbehaviour] -> Misbehaved
      | otherwise -> Disconnected
    (Disconnecting (Rejected _) _, _) -> Misbehaved
    (Disconnecting _ _, _) -> Failed
    (_, Just ConnectionClosed)
      | st.announced -> Disconnected
      | otherwise -> Failed
    (_, Just _) -> Misbehaved
    (_, Nothing)
      | isJust (internalFault =<< e) -> Disconnected
      | otherwise -> Failed
  where
    peerException x =
      fromException x
        <|> (fromException x >>= \(ExceptionInLinkedThread _ inner) -> fromException inner)

-- | Log how many peers are online out of the maximum: for debugging at
-- every change, and at a level that an operator reads when the node loses
-- its last peer or has one again ('Connected').
logConnectedPeers :: PeerMgr -> IO ()
logConnectedPeers mgr = do
  l <- length . filter (not . (.inbound)) <$> getPeers mgr
  let now
        | l == 0 = NoPeers
        | l >= mgr.config.maxPeers = AllPeers
        | otherwise = SomePeers
      count = "Peers connected: " <> cs (show l) <> "/" <> cs (show mgr.config.maxPeers)
  before <- atomically (swapTVar mgr.told now)
  if
    | now == before -> logDebug mgr.config.logger count
    | now == NoPeers -> logWarn mgr.config.logger count
    | before == NoPeers -> logInfo mgr.config.logger count
    -- a node that rotates a peer is as well connected as it was
    | otherwise -> logDebug mgr.config.logger count

-- | Next address to connect to. The configured peers and, if discovery is on,
-- the seeds are loaded when there is nothing to try and they were not loaded
-- recently.
--
-- Configured peers come first, from the book of the configuration. Then, if
-- discovery is on and a slot is free that no configured peer is waiting for
-- ('othersFit'), the address manager decides, as the loop of the reference
-- node does ('Haskoin.Network.AddrMan.Outbound.nextConnection'): a full-relay or block-relay-only peer, a
-- feeler, an anchor, at most one of each group.
getNewPeer :: PeerMgr -> IO (Maybe (SockAddr, Maybe (AO.ConnectionType, Bool)))
getNewPeer mgr = do
  now <- getCurrentTime
  reload <- needsReload now <$> readTVarIO mgr.addresses
  when reload $ loadPeers mgr now
  r <- randomIO
  configured <- atomically . stateTVar mgr.addresses $ \book ->
    case takeAddress now r (const True) book of
      Just (sa, book') -> (Just sa, book')
      Nothing -> (Nothing, book)
  room <- atomically (othersFit mgr)
  case configured of
    Just sa -> return (Just (sa, Nothing))
    Nothing
      | mgr.config.discover && room -> automatic
      | otherwise -> return Nothing
  where
    automatic = do
      t <- nowMicros
      ops <- outbound <$> readTVarIO mgr.peers
      let peers =
            [ AO.Peer
                { address = s,
                  -- an outbound peer that the node did not choose was
                  -- configured: @ConnectionType::MANUAL@ by definition
                  connectionType = maybe AO.Manual id o.chosen,
                  successfullyConnected = isOnline o.state,
                  disconnecting = False
                }
            | o <- ops,
              Just s <- [toService o.address]
            ]
      nextOutbound mgr.book (outboundConfig mgr) t peers >>= \case
        AO.Wait -> return Nothing
        d -> case fromService d.address.service of
          Nothing -> return Nothing
          Just sa -> do
            -- a feeler waits up to a second, so that nodes do not act in step
            when (d.delay > 0) $ threadDelay (fromIntegral (min 1000000 d.delay))
            return (Just (sa, Just (d.connectionType, d.countFailure)))

-- | What the loop of outbound connections of the reference node is told of
-- this node: its slots, the networks it reaches (IPv4 and IPv6), no DNS or
-- fixed seeds of its own (the node resolves the seeds of the network
-- itself, 'loadPeers').
outboundConfig :: PeerMgr -> AO.OutboundConfig
outboundConfig mgr =
  let fam = mgr.config.net.chain
      base = AO.defaultOutboundConfig fam (fromIntegral mgr.config.net.defaultPort)
      full = min AO.maxOutboundFullRelayConnections mgr.config.maxPeers
      blocks = min (AO.maxBlockRelayOnlyConnections fam) (max 0 (mgr.config.maxPeers - full))
   in base
        { AO.maxOutboundFullRelay = full,
          AO.maxOutboundBlockRelay = blocks,
          AO.reachable = Set.fromList [AA.NetIPv4, AA.NetIPv6],
          AO.dnsSeed = False,
          AO.fixedSeeds = False
        }

-- | The time in microseconds since 1970, as the address manager takes it.
nowMicros :: IO Int64
nowMicros = floor . (* 1000000) . utcTimeToPOSIXSeconds <$> getCurrentTime

-- | Keep the address manager, and the addresses of the block-relay-only
-- peers as anchors, for the next run.
saveBook :: PeerMgr -> IO ()
saveBook mgr = do
  bytes <- peersDat mgr.book
  mgr.config.addrStore.savePeersDat bytes
  ops <- getPeers mgr
  now <- (`div` 1000000) <$> nowMicros
  let anchors =
        [ (s, o.announcedServices)
        | o <- ops,
          o.chosen == Just AO.BlockRelay,
          Just s <- [toService o.address]
        ]
  mgr.config.addrStore.saveAnchors (anchorsDat mgr.book now anchors)

-- | Whether a seed or gossiped address may be connected to now: a slot is
-- free, and no configured peer that has no connection is waiting for it
-- ('roomForOthers').
othersFit :: PeerMgr -> STM Bool
othersFit mgr = do
  open <- map (.address) . outbound <$> readTVar mgr.peers
  names <- readTVar mgr.configured
  return (roomForOthers mgr.config.maxPeers names open)

-- | The connections that this node opened.
outbound :: [OnlinePeer] -> [OnlinePeer]
outbound = filter (not . (.inbound))

-- | Resolve the configured peers and, if discovery is on, the seeds of the
-- network, and add them to the address book. Seed results must be routable,
-- like relayed addresses: whoever answers the DNS query could otherwise point
-- the node at its own network. Bitcoin Core's address manager refuses them
-- too. On regtest the seed is @localhost@, so local peers there have to be
-- configured.
loadPeers :: PeerMgr -> UTCTime -> IO ()
loadPeers mgr now = do
  let net = mgr.config.net
      resolve = fmap concat . mapM (toSockAddr net)
  -- one list for each name: a name is one peer, whatever it resolves to
  names <- mapM (toSockAddr net) mgr.config.peers
  let configured = concat names
      secs = floor (utcTimeToPOSIXSeconds now)
  when mgr.config.discover $
    forM_ net.seeds $ \seed -> do
      sas <- filter isRoutable <$> resolve [seed]
      addSeeds mgr.book secs seed sas
  atomically $ do
    writeTVar mgr.configured names
    modifyTVar' mgr.addresses $ \book ->
      markLoaded now (foldr (addAddress Configured) book configured)

-- | Start a peer process for an address and send it our version, unless
-- there are no free slots or the address is connected already. A configured
-- address that is not connected to is given back to the book. An address of
-- the address manager is marked as tried there (@AddrMan::Attempt@), as the
-- reference node marks it before it connects; the address manager chose it
-- by the rules of slots and groups of that node.
connectPeer :: PeerMgr -> SockAddr -> Maybe (AO.ConnectionType, Bool) -> IO ()
connectPeer mgr sa kind = do
  ops <- outbound <$> readTVarIO mgr.peers
  let configured = isNothing kind
  if
    | length ops >= mgr.config.maxPeers -> giveBack "no free slots"
    | any ((== sa) . (.address)) ops -> giveBack "already connected"
    | otherwise -> do
        let as = maybe "" ((" as " <>) . cs . show . fst) kind
        logDebug mgr.config.logger ("Connecting to peer " <> cs (show sa) <> as)
        t <- nowMicros
        forM_ kind $ \(_, countFailure) ->
          forM_ (toService sa) $ \s -> attempted mgr.book (t `div` 1000000) s countFailure
        let granted = if configured then mgr.config.permissions else mempty
        plain <- Set.member sa <$> readTVarIO mgr.v1Only
        let conn
              | mgr.config.v2Transport && not plain =
                  v2Connection mgr.config.net T.Initiator fallBack (mgr.config.connect sa)
              | otherwise = mgr.config.connect sa
            fallBack = do
              logDebug mgr.config.logger ("Peer " <> cs (show sa) <> " speaks the first transport only")
              atomically (modifyTVar' mgr.v1Only (Set.insert sa))
        (p, nonce) <- launchPeer mgr sa False configured (fst <$> kind) granted conn
        -- a protocol machine sends its version by itself
        unless p.driven $ do
          ver <- ourVersion mgr sa nonce
          MVersion ver `sendMessage` p
  where
    giveBack why = do
      logDebug
        mgr.config.logger
        ("Not connecting to peer " <> cs (show sa) <> ": " <> why)
      when (isNothing kind) . atomically $ modifyTVar' mgr.addresses (returnAddress sa)

-- | Our version message for the peer at an address, with a nonce.
ourVersion :: PeerMgr -> SockAddr -> Word64 -> IO Version
ourVersion mgr sa nonce = do
  height <- readTVarIO mgr.best
  now <- getCurrentTime
  let net = mgr.config.net
      services = if net.segWit then 8 else 0
      rmt = NetworkAddress services (peerHostAddress sa)
      unix = floor (utcTimeToPOSIXSeconds now)
  return (buildVersion net nonce height mgr.config.address rmt unix)

-- | Start the process of a peer and list it among the connections: for an
-- address that this node connects to, or for a connection that it accepted.
-- Gives the handle of the peer and the nonce of the version for it.
launchPeer ::
  PeerMgr -> SockAddr -> Bool -> Bool -> Maybe AO.ConnectionType -> Grants -> WithConnection -> IO (Peer, Word64)
launchPeer mgr sa inbound configured kind granted conn = do
  nonce <- randomIO
  seed <- randomIO
  now <- getCurrentTime
  let net = mgr.config.net
      (addrNet, local) = seenAs sa
      opened = floor (utcTimeToPOSIXSeconds now * 1000000)
      model = newRemoteOf (not inbound) net granted addrNet local opened seed
      pc0 =
        PeerConfig
          { pub = mgr.config.pub,
            net = net,
            label = (if inbound then "inbound " else "") <> cs (show sa),
            connect = conn,
            logger = withSource "Peer" mgr.config.logger,
            lookupBlock = mgr.config.lookupBlock,
            bestBlock = mgr.config.bestBlock,
            remote = model,
            drive = Nothing
          }
  -- The protocol machine runs every connection, when there is a backend
  -- for it.
  key <- atomically (stateTVar mgr.counter (\n -> (n, n + 1)))
  let driven b =
        Drive
          { backend = b {ownNonce = isOwnNonce mgr, addresses = addressesToGive mgr},
            key = key,
            role = roleOf inbound configured kind,
            peerNetwork = addrNet,
            peerIsLocal = local,
            report = \q r -> PeerReport q r `send` mgr.mailbox,
            sink = mgr.blockSink
          }
      pc = pc0 {drive = driven <$> mgr.config.backend}
  (inbox, mailbox) <- newMailbox
  p <- newPeer pc mailbox
  a <- mgr.supervisor `addChild` withHousekeeping mgr p (peer pc p inbox)
  atomically . modifyTVar' mgr.peers $ \x ->
    sort $
      OnlinePeer
        { address = sa,
          state = newPeerState now,
          async = a,
          mailbox = p,
          nonce = nonce,
          configured = configured,
          inbound = inbound,
          chosen = kind,
          announcedServices = 0,
          lastBlock = Nothing,
          lastTx = Nothing
        }
        : x
  return (p, nonce)

-- | The role of a connection, as its machine is told.
roleOf :: Bool -> Bool -> Maybe AO.ConnectionType -> Role
roleOf inbound configured kind
  | inbound = RoleInbound
  | configured = RoleManual
  | otherwise = case kind of
      Just AO.BlockRelay -> RoleBlockRelay
      Just AO.Feeler -> RoleFeeler
      _ -> RoleOutbound

-- | Whether a nonce is that of the version of a connection that this node
-- opened and whose handshake is not complete: a version that carries it
-- comes from this node itself.
isOwnNonce :: PeerMgr -> Word64 -> IO Bool
isOwnNonce mgr n = any own <$> readTVarIO mgr.peers
  where
    own o = not o.inbound && o.nonce == n && not (isOnline o.state)

-- | The address manager of the node, as the rest of it sees one: the two
-- calls of the address manager of the reference nodes that the protocol
-- needs. The address book of this module answers them today
-- ('bookManager'); a port of @AddrMan@ answers the same two with its @add@
-- and its @getAddr@.
data AddressManager = AddressManager
  { -- | addresses that a peer sent, with the address of that peer
    -- (@AddrMan::Add@)
    learn :: SockAddr -> [NetworkAddressV2] -> IO (),
    -- | addresses for a peer that asks: at most so many, and at most so
    -- many percent of those known (@AddrMan::GetAddr@)
    give :: Int -> Int -> IO [NetworkAddressV2]
  }

-- | The most addresses of an answer to @getaddr@, and the share of the
-- known addresses that it may give, in percent (@MAX_ADDR_TO_SEND@ and
-- @MAX_PCT_ADDR_TO_SEND@ of both nodes).
maxAddrToSend, maxPctAddrToSend :: Int
maxAddrToSend = 1000
maxPctAddrToSend = 23

-- | The address manager of the reference node as the protocol sees it
-- ("Haskoin.Node.PeerMgr.AddrMan"). It learns the addresses of peers when
-- discovery is on, with the peer as their source, and gives the answer to
-- a @getaddr@ that the reference node gives: at most 1000 addresses and 23
-- percent of those known, the same for about a day.
bookManager :: PeerMgr -> AddressManager
bookManager mgr =
  AddressManager
    { learn = \from as ->
        when mgr.config.discover $ do
          t <- nowMicros
          learnAddresses mgr.book (t `div` 1000000) from as,
      give = \_ _ -> nowMicros >>= giveAddresses mgr.book
    }

-- | The addresses to give a peer that asks for some.
addressesToGive :: PeerMgr -> IO [NetworkAddressV2]
addressesToGive mgr = (bookManager mgr).give maxAddrToSend maxPctAddrToSend

-- | Pass an address on to two other peers, as both nodes do
-- (@RelayAddress@). They choose the two by a hash that changes once a day;
-- here they are drawn at random.
relayAddress :: PeerMgr -> Peer -> NetworkAddressV2 -> IO ()
relayAddress mgr from a = do
  ops <- filter (\o -> o.mailbox /= from && o.mailbox.driven && isOnline o.state) <$> readTVarIO mgr.peers
  keys <- mapM (const (randomIO :: IO Word64)) ops
  forM_ (take 2 (map snd (sortOn fst (zip keys ops)))) $ \o ->
    Tell (RelayAddress a) `send` o.mailbox.mailbox

-- | Take the report of a protocol machine.
peerReport :: PeerMgr -> Peer -> Report -> IO ()
peerReport mgr p r = do
  now <- getCurrentTime
  host <- (>>= hostKey . (.address)) <$> getOnlinePeer mgr p
  case r of
    Opened n -> touch (withNonce n)
    SawVersion v
      -- of a peer that this node chose, the services that it always asked
      | p.chained -> do
          touch (\o -> o {announcedServices = v.services})
          nonces <- map (.nonce) <$> readTVarIO mgr.peers
          peerInput mgr p $
            either (Refused now) (GotHandshake now . GotVersion) (checkVersion mgr.config.net nonces v)
      | otherwise -> peerInput mgr p (GotHandshake now (GotVersion v))
    Handshaken -> peerInput mgr p (GotHandshake now GotVerAck)
    Pinged rtt -> do
      -- the answer to the ping that the clock asked for, if it waits for one
      waiting <- (>>= pendingPing . (.state)) <$> getOnlinePeer mgr p
      peerInput mgr p $ case waiting of
        Just (_, n) -> GotPong now n
        Nothing -> Measured (fromIntegral rtt / 1000000)
    HeardAddresses as False -> do
      -- the addresses of a peer that is gone are dropped, as a node reads
      -- an @addr@ only from a connected peer; they were learnt with an
      -- empty Unix socket for source, which the book takes for loopback
      getOnlinePeer mgr p >>= mapM_ (\o -> (bookManager mgr).learn o.address as)
    HeardAddresses as True ->
      forM_ (filter routable as) (relayAddress mgr p)
    SentBlock -> touch (\o -> o {lastBlock = Just now})
    SentTx -> touch (\o -> o {lastTx = Just now})
    Scored n c ->
      logWarn mgr.config.logger ("Peer " <> p.label <> " misbehaved (" <> cs (show n) <> "): " <> c.reason)
    Shunned c -> do
      logWarn mgr.config.logger ("Discouraging peer " <> p.label <> ": " <> c.reason)
      forM_ host $ \h -> atomically (modifyTVar' mgr.discouraged (Set.insert h))
    BannedFor secs c -> do
      logWarn mgr.config.logger ("Banning peer " <> p.label <> ": " <> c.reason)
      forM_ host $ \h -> banHost mgr h (fromIntegral secs)
    Closing why c -> peerInput mgr p (Closed now why c.reason)
  where
    routable a = maybe False (isRoutable . hostToSockAddr . (.address) . snd) (fromNetworkAddressV2 a)
    touch f = atomically . modifyTVar' mgr.peers $ map (\o -> if o.mailbox == p then f o else o)
    withNonce n o =
      OnlinePeer
        { address = o.address,
          state = o.state,
          async = o.async,
          mailbox = o.mailbox,
          nonce = n,
          configured = o.configured,
          inbound = o.inbound,
          chosen = o.chosen,
          announcedServices = o.announcedServices,
          lastBlock = o.lastBlock,
          lastTx = o.lastTx
        }

-- | Decide on a connection that a listener accepted, as the reference node
-- of the network does ('admitInbound'): keep it while there is a free
-- inbound slot; when there is none, keep it in place of the peer that
-- 'selectNodeToEvict' picks, or close it when every peer is protected. A
-- peer that is kept gets a process, and nothing is sent to it before its
-- version comes.
acceptPeer :: PeerMgr -> SockAddr -> WithConnection -> IO ()
acceptPeer mgr sa conn = do
  ops <- readTVarIO mgr.peers
  now <- getCurrentTime
  shunned <- readTVarIO mgr.discouraged
  bans <- readTVarIO mgr.banned
  let open = filter (not . isLeaving . (.state)) ops
      count = length (filter (.inbound) ops)
      candidates = map (evictionCandidate mgr.groupKey shunned) open
      host = hostKey sa
      banned = maybe False (> now) (host >>= (`Map.lookup` bans))
      discouraged = maybe False (`Set.member` shunned) host
      rules = evictionRules mgr.config.net
  case admitInbound rules mgr.config.maxInbound count False banned discouraged candidates of
    Admit -> keep
    AdmitEvicting p -> do
      logInfo mgr.config.logger ("Evicting peer " <> p.label <> " to make room for " <> cs (show sa))
      peerInput mgr p (Evict now)
      keep
    refused -> do
      logDebug mgr.config.logger ("Connection from " <> cs (show sa) <> " dropped: " <> cs (show refused))
      -- Run the connection with nothing to do, which closes it.
      void (forkIO (conn (const (return ()))))
  where
    keep = do
      logDebug mgr.config.logger ("Connection from " <> cs (show sa) <> " accepted")
      let conn'
            | mgr.config.v2Transport = v2Connection mgr.config.net T.Responder (return ()) conn
            | otherwise = conn
      void (launchPeer mgr sa True False Nothing mempty conn')

-- | Whether a connection was told to close.
isLeaving :: PeerState -> Bool
isLeaving st = case st.stage of
  Disconnecting _ _ -> True
  _ -> False

-- | The selection of the node whose network this is.
evictionRules :: Network -> EvictionRules
evictionRules net = case net.chain of
  BitcoinCash -> BchnEviction
  Bitcoin -> CoreEviction

-- | What the eviction knows of a connection, with the hosts that are
-- discouraged.
evictionCandidate :: Word64 -> Set HostKey -> OnlinePeer -> Candidate Peer
evictionCandidate key shunned o =
  Candidate
    { peer = o.mailbox,
      connected = floor (utcTimeToPOSIXSeconds o.state.connected),
      minPing = case o.state.pings of
        [] -> maxBound
        ps -> floor (minimum ps * 1000000),
      lastBlockTime = maybe 0 (floor . utcTimeToPOSIXSeconds) o.lastBlock,
      lastTxTime = maybe 0 (floor . utcTimeToPOSIXSeconds) o.lastTx,
      relevantServices = maybe False full (stageVersion o.state),
      -- before its version a peer relays nothing: @m_relays_txs{false}@
      -- of Bitcoin Core's @CNode@, @fRelayTxes{false}@ of Bitcoin Cash
      -- Node's; it was 'True', which protected a peer in its handshake
      relayTxs = maybe False (.relay) (stageVersion o.state),
      bloomFilter = False,
      keyedNetGroup = keyedGroup key (netGroup o.address),
      preferEvict = maybe False (`Set.member` shunned) (hostKey o.address),
      isLocal = local,
      network = addrNet,
      noBan = False,
      inbound = o.inbound
    }
  where
    (addrNet, local) = seenAs o.address
    full v = v.services .&. nodeNetwork /= 0

-- | A network group as a number that peers cannot predict: the first eight
-- bytes of the SHA-256 of the key and the group. The reference nodes use
-- SipHash with a key of their own; only the order and the equality of the
-- numbers matter.
keyedGroup :: Word64 -> NetGroup -> Word64
keyedGroup key g =
  B.foldl' (\acc b -> acc `shiftL` 8 .|. fromIntegral b) 0 . B.take 8 . encode . sha256 $
    encode key <> cs (show g)

-- | Run a peer process along with a loop that asks the peer manager to check
-- the peer's timers at random intervals between a quarter and a half of the
-- timeout.
withHousekeeping :: PeerMgr -> Peer -> IO () -> IO ()
withHousekeeping mgr p go =
  withAsync checks $ \a -> link a >> go
  where
    micros = floor (mgr.config.timeout * 1000000) :: Int
    checks = loopForever $ do
      threadDelay =<< randomRIO (micros `div` 4, micros `div` 2)
      CheckPeer p `send` mgr.mailbox

-- | Run a loop in the background that connects to a new peer every 0.1 to 5
-- seconds while there are free slots.
withConnectLoop :: PeerMgr -> IO a -> IO a
withConnectLoop mgr act =
  withAsync go $ \a -> link a >> act
  where
    go = do
      saved <- nowMicros >>= newTVarIO
      loopForever $ do
        n <- length . outbound <$> readTVarIO mgr.peers
        when (n < mgr.config.maxPeers) $
          getNewPeer mgr >>= mapM_ (\(sa, kind) -> Connect sa kind `send` mgr.mailbox)
        -- the address manager is kept every 15 minutes
        -- (@DUMP_PEERS_INTERVAL@ of both nodes)
        t <- nowMicros
        due <- (\l -> t - l > 15 * 60 * 1000000) <$> readTVarIO saved
        when due $ saveBook mgr >> atomically (writeTVar saved t)
        threadDelay =<< randomRIO (100000 :: Int, 500000)

-- | Peers that are online, sorted so that those with the lowest median ping
-- come first. Peers in the handshake or being disconnected are left out.
getPeers :: PeerMgr -> IO [OnlinePeer]
getPeers mgr = filter (isOnline . (.state)) <$> readTVarIO mgr.peers

-- | The publisher of the events of every peer, before the router of
-- "Haskoin.Node" orders them: a subscriber gets each message from the
-- thread that read it, in the order of each peer, but may see messages of a
-- peer before its 'PeerConnected', and the headers of a peer before the
-- chain has them. The messages that a 'BlockSink' takes are not published.
peerMgrEvents :: PeerMgr -> Publisher PeerEvent
peerMgrEvents mgr = mgr.config.pub

-- | Give, or take away, the sink of the block download
-- ("Haskoin.Node.Download"). While there is one, the blocks, compact blocks
-- and block transactions of the connections that the node opened go to it,
-- from the thread that reads each connection, and not to their protocol
-- machines ('Haskoin.Node.Driver.forMachine'), the publisher of the peers
-- or the router of the node. A transaction, so that the download can take
-- its sink away and hand back what it had not handled in one step.
peerMgrSetBlockSink :: PeerMgr -> Maybe BlockSink -> STM ()
peerMgrSetBlockSink mgr = writeTVar mgr.blockSink

-- | Information about a connection, or 'Nothing' if the peer manager does not
-- know it. The peer may still be in the handshake, or being disconnected;
-- check its 'state'.
getOnlinePeer :: PeerMgr -> Peer -> IO (Maybe OnlinePeer)
getOnlinePeer mgr p = find ((== p) . (.mailbox)) <$> readTVarIO mgr.peers

-- | Ban a host for so long, and keep the list of bans that have not ended.
banHost :: PeerMgr -> HostKey -> NominalDiffTime -> IO ()
banHost mgr h secs = do
  now <- getCurrentTime
  current <- atomically . stateTVar mgr.banned $ \m ->
    let m' = Map.filter (> now) (Map.insert h (secs `addUTCTime` now) m) in (m', m')
  mgr.config.bans.save [(k, floor (utcTimeToPOSIXSeconds t)) | (k, t) <- Map.toList current]

-- | Ban the host of an address for so long, as the operator of a reference
-- node does with @setban@: no connection from it is taken until the ban
-- ends, and the ban outlives the node. An address without a host, such as
-- a Unix socket, cannot be banned.
peerMgrBan :: PeerMgr -> SockAddr -> NominalDiffTime -> IO ()
peerMgrBan mgr sa secs = forM_ (hostKey sa) $ \h -> banHost mgr h secs

-- | Give news to the protocol machine of every online connection that has
-- one: a new tip of the application, a transaction that its mempool took.
peerMgrNotify :: PeerMgr -> Notice -> IO ()
peerMgrNotify mgr n = Broadcast n `send` mgr.mailbox

-- | Tell the peer manager the height of the best block.
peerMgrBest :: PeerMgr -> BlockHeight -> IO ()
peerMgrBest mgr bh = ManagerBest bh `send` mgr.mailbox

-- | Tell the peer manager that a peer acknowledged our version.
peerMgrVerAck :: PeerMgr -> Peer -> IO ()
peerMgrVerAck mgr p = PeerVerAck p `send` mgr.mailbox

-- | Tell the peer manager that a peer sent its version.
peerMgrVersion :: PeerMgr -> Peer -> Version -> IO ()
peerMgrVersion mgr p ver = PeerVersion p ver `send` mgr.mailbox

-- | Tell the peer manager that a peer sent a ping, so that it answers with a pong.
peerMgrPing :: PeerMgr -> Peer -> Word64 -> IO ()
peerMgrPing mgr p nonce = PeerPing p nonce `send` mgr.mailbox

-- | Tell the peer manager that a peer answered a ping.
peerMgrPong :: PeerMgr -> Peer -> Word64 -> IO ()
peerMgrPong mgr p nonce = PeerPong p nonce `send` mgr.mailbox

-- | Tell the peer manager about addresses relayed by a peer. They are added to
-- the known addresses if discovery is on and they are routable.
peerMgrAddrs :: PeerMgr -> Peer -> [NetworkAddress] -> IO ()
peerMgrAddrs mgr p addrs = PeerAddrs p addrs `send` mgr.mailbox

-- | Wait until the peer manager has handled every message sent to it before.
peerMgrSync :: PeerMgr -> IO ()
peerMgrSync mgr = Sync `query` mgr.mailbox

-- | Run an action once the peer manager has handled every message sent to it
-- before, without waiting for that. The non-blocking form of 'peerMgrSync'
-- (see 'Haskoin.Node.Chain.chainThen').
peerMgrThen :: PeerMgr -> STM () -> IO ()
peerMgrThen mgr act = Sync (const act) `send` mgr.mailbox

-- | Median of a list, or 'Nothing' if it is empty.
median :: (Ord a, Fractional a) => [a] -> Maybe a
median ls
  | null ls =
      Nothing
  | even (length ls) =
      Just . (/ 2) . sum . take 2 $
        drop (length ls `div` 2 - 1) ls'
  | otherwise =
      Just (ls' !! (length ls `div` 2))
  where
    ls' = sort ls

-- | Build our version message from the network, a random nonce, the best block
-- height, our address, the remote address and the current time in seconds since
-- the Unix epoch.
buildVersion ::
  Network ->
  Word64 ->
  BlockHeight ->
  NetworkAddress ->
  NetworkAddress ->
  Word64 ->
  Version
buildVersion net nonce height loc rmt time =
  -- The version, timestamp and start height of a version message are signed
  -- numbers, as in Bitcoin Core. The values the node sends are far below the
  -- point where the conversion would change them.
  Version
    { version = fromIntegral myVersion,
      services = loc.services,
      timestamp = fromIntegral time,
      addrRecv = rmt,
      addrSend = loc,
      nonce = nonce,
      userAgent = VarString net.userAgent,
      startHeight = fromIntegral height,
      relay = True
    }

-- | Protocol version that the node speaks.
myVersion :: Word32
myVersion = 70012
