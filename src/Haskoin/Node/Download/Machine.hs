-- |
-- Module      : Haskoin.Node.Download.Machine
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- Which block to ask of which peer, as a pure state machine.
--
-- A node that has the headers of the best chain still has to fetch the
-- blocks, from many peers at once, without asking two peers for the same
-- block, without letting one slow peer hold everything up, and without
-- asking a peer for more than it can give. Bitcoin Core and Bitcoin Cash
-- Node do it in @net_processing.cpp@, in code that spans the peers
-- (@FindNextBlocksToDownload@, @BlockRequested@, @RemoveBlockRequest@, the
-- timers of @SendMessages@). The protocol machines of haskoin-core translate
-- each connection and leave that part to the node: this module is it.
--
-- = Two modes
--
-- * __Tip__ ('Tip') is the reference node, ported function by function: a
--   window of 1024 blocks ahead of the last block that the node has with all
--   its ancestors, 16 blocks in flight per peer, a peer that holds up the
--   window dropped after two seconds (Bitcoin Core doubles this up to 64 for
--   the next peer, and lets it decay), a peer dropped when its first block
--   has been in flight for a block interval and a half per other peer
--   downloading, compact blocks fetched from up to three peers in parallel,
--   and blocks handed over in order ('Validate'), for the application to
--   validate one after the other.
--
-- * __Bulk__ ('Bulk') is for catching up. The application stores blocks in
--   any order and builds its indexes later, so the window no longer follows
--   what the application has validated: it follows the lowest block that
--   nobody has delivered yet, and is larger. Every block is handed over the
--   moment it arrives ('Store'), with its height. Each peer gets as many
--   requests in flight as its throughput and latency justify, from 16 up to
--   a hard cap, and all the requests together never promise more bytes than
--   a memory budget allows. A peer that goes quiet is dropped after a few
--   of its own delivery intervals instead of ten minutes.
--
-- The application chooses the mode ('SetMode'): bulk until it is close to
-- the best header, then tip.
--
-- = What the machine is told, and what it says
--
-- The machine reads nothing: the driver ("Haskoin.Node.Download") tells it
-- the best header chain ('NewChain'), the blocks that the application
-- already has ('Have', 'SetTip'), which peers are connected with which
-- services ('Connected', 'Disconnected'), how far along the best chain each
-- peer's own chain goes ('Availability'), what arrives ('Received',
-- 'NotFound', the compact block inputs), and the time, with every input.
-- It answers with 'Output's: requests, peers to drop, blocks to hand over.
-- Peers are of any ordered type and blocks of any type, so the tests run it
-- against a simulated network of integers.
--
-- = The best header chain
--
-- The chain is an abstract input: a sequence of block hashes and the height
-- of the first. A peer's chain is described relative to it, by an
-- t'Avail': the height up to which it has our chain, and the height of its
-- best block.
-- Where the reference nodes would download a block of a fork whose work is
-- between that of the tip and that of the best header, this machine fetches
-- only blocks of the best header chain; the fork is fetched once it is the
-- best chain.
--
-- = Where it differs from the reference nodes, and why
--
-- * A block that a peer says it does not have (@notfound@) is ignored by
--   both nodes: the request stays in flight until the peer stalls or times
--   out. In bulk mode the machine takes the block off the peer at once and
--   stops asking that peer for blocks at or above it. In tip mode it does as
--   the nodes do.
-- * When a block arrives, every request for it is removed, not only that
--   of the peer that sent it: the others would only bring a second copy.
-- * Core decides whether it can fetch directly at the tip from the age of
--   its tip (@CanDirectFetch@); here tip mode is that decision.
module Haskoin.Node.Download.Machine
  ( -- * Parameters
    Reference (..),
    Params (..),
    BulkParams (..),
    defaultBulk,
    params,
    witnessHeight,
    Micros,

    -- * State
    Mode (..),
    Download,
    newDownload,
    PeerInfo (..),
    Avail (..),
    Fetch (..),
    Reason (..),
    Compact (..),

    -- * Steps
    Input (..),
    Output (..),
    step,

    -- * Queries
    mode,
    tipHeight,
    prefixHeight,
    inFlight,
    peerLimit,
    peerFlights,
    flightsOf,
    pendingBytes,
    stallTimeout,
    highBandwidthPeers,
    isConnected,
    committedBytes,
    duplicateFlights,
    describePeer,
    holds,
    freeHeight,
    untakenBelowFree,
  )
where

import Data.Bits (shiftL, shiftR, xor, (.&.))
import Data.Foldable (toList)
import Data.Int (Int64)
import Data.IntMap.Strict (IntMap)
import Data.IntMap.Strict qualified as IntMap
import Data.IntSet (IntSet)
import Data.IntSet qualified as IntSet
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isJust)
import Data.Sequence (Seq)
import Data.Sequence qualified as Seq
import Data.Text (Text)
import Data.Word (Word32, Word64)
import Haskoin (BlockHash, Network (..), nodeNetwork, nodeNetworkLimited, nodeWitness)

-- | Microseconds, the unit of time of the machine.
type Micros = Int64

-- | The reference node whose rules tip mode follows.
data Reference
  = -- | Bitcoin Core 32.1
    Core
  | -- | Bitcoin Cash Node 29.2.0
    BitcoinCashNode
  deriving stock (Eq, Show)

-- | What the machine needs to know of the network and of the policy. The
-- reference values are those of 'params'.
data Params = Params
  { reference :: !Reference,
    -- | the target time between blocks (@nPowTargetSpacing@), 600 seconds
    spacing :: !Micros,
    -- | the first height at which a block has witness data, which only a
    -- peer with 'nodeWitness' can give (@DEPLOYMENT_SEGWIT@); 'Nothing' on
    -- a network without it
    witnessFrom :: !(Maybe Int),
    -- | @BLOCK_DOWNLOAD_WINDOW@, 1024
    window :: !Int,
    -- | @MAX_BLOCKS_IN_TRANSIT_PER_PEER@, 16
    perPeer :: !Int,
    -- | @BLOCK_STALLING_TIMEOUT_DEFAULT@ (Bitcoin Cash Node:
    -- @BLOCK_STALLING_TIMEOUT@), 2 seconds
    stallDefault :: !Int,
    -- | @BLOCK_STALLING_TIMEOUT_MAX@, 64 seconds; Bitcoin Cash Node does not
    -- adapt the timeout, and has 2
    stallMax :: !Int,
    -- | @BLOCK_DOWNLOAD_TIMEOUT_BASE@ and @BLOCK_DOWNLOAD_TIMEOUT_PER_PEER@,
    -- in hundredths of a block interval: 100 and 50
    timeoutBase :: !Int64,
    timeoutPerPeer :: !Int64,
    -- | @NODE_NETWORK_LIMITED_MIN_BLOCKS@, 288
    limitedBlocks :: !Int,
    -- | @MAX_CMPCTBLOCKS_INFLIGHT_PER_BLOCK@, 3
    compactPerBlock :: !Int,
    -- | @MIN_BLOCKS_TO_KEEP@, 288: how far above the tip a block that
    -- nobody asked for may be and still be taken (@AcceptBlock@)
    keepBlocks :: !Int,
    -- | the high-bandwidth compact block peers (BIP 152), 3
    highBandwidth :: !Int,
    bulk :: !BulkParams
  }
  deriving stock (Eq, Show)

-- | The policy of bulk mode. None of it comes from a reference node: see
-- docs\/block-download.md for why each value is safe and polite.
data BulkParams = BulkParams
  { -- | how far ahead of the lowest missing block to fetch, in blocks
    window :: !Int,
    -- | requests in flight per peer to begin with: the 16 of the nodes
    initial :: !Int,
    -- | the fewest a peer is left with however slow it is
    least :: !Int,
    -- | the hard cap per peer, far below the 50000 entries of a @getdata@
    -- that the nodes accept and the 1000 they send at a time
    most :: !Int,
    -- | the most bytes promised: blocks handed over and not yet stored,
    -- and the expected size of every block in flight
    budget :: !Int,
    -- | how much of a peer's own throughput to keep queued at it, in
    -- microseconds, on top of twice its latency
    queue :: !Micros,
    -- | a peer with blocks in flight that delivers nothing for this long
    -- is dropped, before its first block
    quietFirst :: !Micros,
    -- | and once it delivered: four of its delivery intervals, within
    -- these bounds
    quietLeast :: !Micros,
    quietMost :: !Micros
  }
  deriving stock (Eq, Show)

-- | The bulk policy of the package: a window of 16384 blocks, 16 requests
-- per peer to start with, from 2 to 128, a budget of 256 MiB, a second of
-- throughput queued, and a peer dropped after 15 quiet seconds before its
-- first block, between 5 and 60 after.
defaultBulk :: BulkParams
defaultBulk =
  BulkParams
    { window = 16384,
      initial = 16,
      least = 2,
      most = 128,
      budget = 256 * 1024 * 1024,
      queue = 1000000,
      quietFirst = 15000000,
      quietLeast = 5000000,
      quietMost = 60000000
    }

-- | The parameters of the reference node of a network, with
-- 'defaultBulk'.
params :: Network -> Params
params net =
  Params
    { reference = ref,
      spacing = fromIntegral net.targetSpacing * 1000000,
      witnessFrom = witnessHeight net,
      window = 1024,
      perPeer = 16,
      stallDefault = 2,
      stallMax = if ref == Core then 64 else 2,
      timeoutBase = 100,
      timeoutPerPeer = 50,
      limitedBlocks = 288,
      compactPerBlock = 3,
      keepBlocks = 288,
      highBandwidth = 3,
      bulk = defaultBulk
    }
  where
    ref = if isJust net.sigHashForkId then BitcoinCashNode else Core

-- | The height of the first block with witness data: those of
-- @DEPLOYMENT_SEGWIT@ in Bitcoin Core's @chainparams.cpp@ for the main
-- network (481824) and the third test network (834624), and 0 on any other
-- network with witness data, which asks for it from the start.
witnessHeight :: Network -> Maybe Int
witnessHeight net
  | not net.segWit = Nothing
  | net.name == "btc" = Just 481824
  | net.name == "btctest" = Just 834624
  | otherwise = Just 0

-- | The two modes.
data Mode
  = -- | catching up: blocks handed over as they arrive, in any order
    Bulk
  | -- | at the tip: blocks handed over in order, as the reference node
    Tip
  deriving stock (Eq, Show)

-- | What a peer is, as the machine sees it when it connects.
data PeerInfo = PeerInfo
  { -- | the services of its version
    services :: !Word64,
    -- | the node opened the connection (or the peer has @noban@), and it is
    -- no address-fetch connection: a peer to download from by preference
    -- (@fPreferredDownload@ without the services, which the machine adds)
    outbound :: !Bool,
    -- | the peer sent @sendcmpct@ with a version that the node speaks
    compact :: !Bool
  }
  deriving stock (Eq, Show)

-- | How far a peer's chain goes along the best header chain
-- (@pindexBestKnownBlock@ and its fork with the best chain).
data Avail = Avail
  { -- | the height of the last block of the best header chain that the
    -- peer's best block descends from
    common :: !Int,
    -- | the height of the peer's best block
    top :: !Int,
    -- | the peer's best block has at least the work of the tip of the
    -- application and the minimum chain work of the network
    enough :: !Bool
  }
  deriving stock (Eq, Show)

-- | One item of a @getdata@.
data Fetch
  = -- | the whole block
    Full !BlockHash
  | -- | the block as a compact block (@MSG_CMPCT_BLOCK@)
    AsCompact !BlockHash
  deriving stock (Eq, Show)

-- | Why the machine drops a peer.
data Reason
  = -- | it held up the window for longer than the stalling timeout
    Stalling
  | -- | its first block was in flight for longer than the download timeout
    DownloadTimeout
  | -- | bulk mode: it delivered nothing for too long
    Quiet
  | -- | it sent an invalid compact block or block transactions
    Misbehaving !Text
  deriving stock (Eq, Show)

-- | What came of rebuilding a compact block from the mempool, or of
-- filling it with the transactions of a @blocktxn@.
data Compact b
  = -- | the message is malformed: the peer is to blame
    CompactInvalid
  | -- | a collision of short ids, or the like: nobody is to blame
    CompactFailed
  | -- | these positions are missing
    CompactMissing ![Word32]
  | -- | the block is whole: the block, and its size in bytes
    CompactComplete !Int !b
  deriving stock (Eq, Show)

-- | What the machine is told. The time comes with each, as an argument of
-- 'step'.
data Input p b
  = -- | the clock: about every 100 ms
    Tick
  | -- | a peer finished its handshake; again when what it is changes
    Connected !p !PeerInfo
  | -- | a peer is gone
    Disconnected !p
  | -- | how far a peer's chain goes, from its headers or announcements
    Availability !p !Avail
  | -- | the best header chain: keep the heights up to the first number,
    -- then these blocks, the lowest first
    NewChain !Int ![BlockHash]
  | -- | the application has the blocks at these heights of the chain
    Have ![Int]
  | -- | the application's tip, the last block it validated, and whether it
    -- is still in initial block download
    SetTip !Int !Bool
  | -- | the application chose a mode
    SetMode !Mode
  | -- | a block arrived: its hash, its height on the best chain if it is
    -- there ('Nothing' will do for a block in flight, whose height the
    -- machine knows), its size in bytes, and the block
    Received !p !BlockHash !(Maybe Int) !Int !b
  | -- | the peer does not have these blocks
    NotFound !p ![BlockHash]
  | -- | bulk mode: the application stored the block it was handed
    Stored !BlockHash
  | -- | tip mode: the application validated the block it was handed at
    -- this height: valid or not
    Validated !Int !Bool
  | -- | a compact block arrived for a block at this height of the chain
    CompactArrived !p !BlockHash !Int
  | -- | what came of rebuilding it ('Rebuild'), at its height
    Rebuilt !p !BlockHash !Int !(Compact b)
  | -- | what came of filling it with a @blocktxn@, at its height
    Filled !p !BlockHash !Int !(Compact b)
  | -- | the block at this height of the chain was marked invalid (by the
    -- header chain, @ChainInvalidated@): the requests for it and its
    -- descendants are forgotten and the chain ends below it, until a new
    -- best chain comes
    Invalidated !Int !BlockHash

-- | What the machine says to do, in order.
data Output p b
  = -- | send a @getdata@ for these blocks
    Request !p ![Fetch]
  | -- | send a @getblocktxn@ for these positions of the block
    GetBlockTxn !p !BlockHash ![Word32]
  | -- | rebuild this compact block, at this height, from the mempool, and
    -- say what came of it ('Rebuilt')
    Rebuild !p !BlockHash !Int
  | -- | disconnect the peer
    Drop !p !Reason
  | -- | bulk mode: hand the block to the application to store, with its
    -- height; say 'Stored' once it is
    Store !Int !BlockHash !b
  | -- | tip mode: hand the block to the application to validate, in the
    -- order of the chain; say 'Validated' once it is
    Validate !Int !BlockHash !b
  | -- | the block at this height is invalid: the chain from it is to be
    -- marked so (header sync)
    Invalid !Int !BlockHash
  | -- | a block that arrived is not taken (a duplicate, off the chain, too
    -- far ahead): whoever keeps its bytes may let go of them
    Discard !BlockHash
  | -- | tell the peer to announce new blocks as compact blocks, or to stop
    -- (@sendcmpct@ with announce set or not)
    HighBandwidth !p !Bool
  deriving stock (Eq, Show)

-- | A block in flight from a peer (@QueuedBlock@).
data Flight = Flight
  { hash :: !BlockHash,
    height :: !Int,
    at :: !Micros,
    -- | a compact block of it is being rebuilt
    partial :: !Bool
  }

-- | What the machine keeps of a peer (@CNodeState@ and @Peer@).
data PeerState = PeerState
  { info :: !PeerInfo,
    avail :: !(Maybe Avail),
    -- | @pindexLastCommonBlock@, as a height of the best chain
    lastCommon :: !(Maybe Int),
    -- | @vBlocksInFlight@, the oldest first
    flights :: !(Seq Flight),
    -- | @m_downloading_since@
    downloadingSince :: !Micros,
    -- | @m_stalling_since@
    stallingSince :: !(Maybe Micros),
    -- | bulk mode: requests allowed in flight
    limit :: !Int,
    -- | bulk mode: bytes per second delivered, smoothed; 0 before a block
    rate :: !Double,
    -- | bulk mode: the shortest time between a request and its block,
    -- smoothed, in microseconds
    latency :: !Double,
    -- | the last time the peer delivered a block, or was first asked
    lastDelivery :: !Micros,
    -- | bulk mode: the peer does not have the blocks from this height
    lacks :: !(Maybe Int)
  }

-- | The state of the download.
data Download p b = Download
  { prm :: !Params,
    dmode :: !Mode,
    clock :: !Micros,
    -- | the best header chain from 'base'
    chain :: !(Seq BlockHash),
    base :: !Int,
    -- | heights of the chain at or above 'base' whose blocks the node has:
    -- stored, validated, or received and waiting
    have :: !IntSet,
    -- | every height up to this one is had (at least @base - 1@)
    prefix :: !Int,
    -- | bulk mode: every height above 'prefix' and below this one is
    -- taken, had or in flight ('untakenBelowFree'), so that the choice of
    -- the next blocks starts here and does not walk the blocks in flight
    -- of every peer again for each block ('findNext'). It moves up as it
    -- is checked ('advanceFree') and goes back to the prefix whenever a
    -- height may have become free: a request removed, a new chain.
    free :: !Int,
    -- | the application's tip and whether it is in initial block download
    tip :: !Int,
    ibd :: !Bool,
    peers :: !(Map p PeerState),
    -- | @mapBlocksInFlight@: the peers each block is asked of, the first
    -- asked first
    flying :: !(Map BlockHash [p]),
    -- | @m_block_stalling_timeout@, in seconds
    stallSecs :: !Int,
    -- | bulk mode: blocks handed over and not yet stored, and their sizes
    storing :: !(Map BlockHash Int),
    pending :: !Int,
    -- | tip mode: blocks received and waiting for their parents, with the
    -- peer that sent them
    waiting :: !(IntMap (BlockHash, Int, b, Maybe p)),
    -- | tip mode: handed over, waiting for the verdict, with their sender
    judging :: !(IntMap (Maybe p)),
    -- | a block's expected size, smoothed, and the largest of late
    sizeAvg :: !Double,
    sizeMax :: !Int,
    -- | the high-bandwidth compact block peers, the oldest first
    -- (@lNodesAnnouncingHeaderAndIDs@)
    announcers :: ![p],
    -- | to vary the order in which peers are served, as the reference
    -- nodes shuffle theirs: a generator of pseudo-random numbers, with a
    -- fixed seed, so that a run can be replayed
    turn :: !Word64
  }

-- | A download with no chain but the genesis block, no peer, in bulk mode,
-- with the application at the genesis block and in initial block
-- download.
newDownload :: Params -> BlockHash -> Download p b
newDownload prm genesis =
  Download
    { prm = prm,
      dmode = Bulk,
      clock = 0,
      chain = Seq.singleton genesis,
      base = 0,
      have = IntSet.singleton 0,
      prefix = 0,
      free = 1,
      tip = 0,
      ibd = True,
      peers = Map.empty,
      flying = Map.empty,
      stallSecs = prm.stallDefault,
      storing = Map.empty,
      pending = 0,
      waiting = IntMap.empty,
      judging = IntMap.empty,
      sizeAvg = 1000000,
      sizeMax = 0,
      announcers = [],
      turn = 0x9E3779B97F4A7C15
    }

-- | The mode.
mode :: Download p b -> Mode
mode = (.dmode)

-- | The application's tip.
tipHeight :: Download p b -> Int
tipHeight = (.tip)

-- | The height up to which the node has every block.
prefixHeight :: Download p b -> Int
prefixHeight = (.prefix)

-- | The blocks in flight from a peer.
inFlight :: (Ord p) => p -> Download p b -> Int
inFlight p d = maybe 0 (Seq.length . (.flights)) (Map.lookup p d.peers)

-- | The blocks a peer may have in flight: its bulk limit, or the
-- reference value in tip mode.
peerLimit :: (Ord p) => p -> Download p b -> Int
peerLimit p d = case d.dmode of
  Tip -> d.prm.perPeer
  Bulk -> maybe d.prm.bulk.initial (.limit) (Map.lookup p d.peers)

-- | The hashes in flight from a peer, the oldest first.
peerFlights :: (Ord p) => p -> Download p b -> [BlockHash]
peerFlights p d = maybe [] (map (.hash) . toList . (.flights)) (Map.lookup p d.peers)

-- | The peers a block is asked of.
flightsOf :: BlockHash -> Download p b -> [p]
flightsOf h d = Map.findWithDefault [] h d.flying

-- | Bytes handed over in bulk mode and not yet stored, and those received
-- in tip mode and not yet validated.
pendingBytes :: Download p b -> Int
pendingBytes d = d.pending + sum [s | (_, s, _, _) <- IntMap.elems d.waiting]

-- | The bytes that the machine has promised: 'pendingBytes' and the
-- expected size of every block in flight.
committedBytes :: Download p b -> Int
committedBytes d = pendingBytes d + Map.size d.flying * estimate d

-- | The blocks asked of more than one peer: only compact blocks at the tip
-- may be.
duplicateFlights :: Download p b -> Int
duplicateFlights d = Map.size (Map.filter ((> 1) . length) d.flying)

-- | The stalling timeout, in seconds.
stallTimeout :: Download p b -> Int
stallTimeout = (.stallSecs)

-- | The high-bandwidth compact block peers.
highBandwidthPeers :: Download p b -> [p]
highBandwidthPeers = (.announcers)

-- | Whether the machine knows the peer.
isConnected :: (Ord p) => p -> Download p b -> Bool
isConnected p d = Map.member p d.peers

-- | The expected size of a block: the larger of the smoothed size and the
-- largest of late, so that blocks larger than usual do not burst the
-- budget.
estimate :: Download p b -> Int
estimate d = max 1 (max (round d.sizeAvg) d.sizeMax)

-- | Take an input at a time, in microseconds. The time never goes back:
-- an earlier time counts as the latest seen.
step :: (Ord p) => Micros -> Input p b -> Download p b -> (Download p b, [Output p b])
step t i d0 =
  let d = d0 {clock = max t d0.clock}
   in case i of
        Tick -> timers d
        Connected p inf -> schedule [p] (connect p inf d)
        Disconnected p -> scheduleAll (disconnect p d)
        Availability p a -> availability p a d
        NewChain fork hs -> scheduleAll (newChain fork hs d)
        Have hs -> scheduleAll (foldl' (flip markHave) d hs)
        SetTip h b -> scheduleAll (setTip h b d)
        SetMode m -> scheduleAll (setMode m d)
        Received p h mh s b -> received p h mh s b d
        NotFound p hs -> notFound p hs d
        Stored h -> stored h d
        Validated h ok -> validated h ok d
        CompactArrived p h ht -> compactArrived p h ht d
        Rebuilt p h ht c -> rebuilt p h ht c d
        Filled p h ht c -> filled p h ht c d
        Invalidated ht h -> invalidated ht h d

-- * The chain

-- | The hash at a height of the best chain.
hashAt :: Int -> Download p b -> Maybe BlockHash
hashAt ht d
  | ht < d.base = Nothing
  | otherwise = Seq.lookup (ht - d.base) d.chain

-- | The height of the last block of the chain.
chainTop :: Download p b -> Int
chainTop d = d.base + Seq.length d.chain - 1

-- | Whether the node has the block at a height.
hasAt :: Int -> Download p b -> Bool
hasAt ht d = ht < d.base || IntSet.member ht d.have

-- | Record that the node has a block, and move the prefix up.
markHave :: Int -> Download p b -> Download p b
markHave ht d
  | ht < d.base || ht > chainTop d = d
  | otherwise =
      let have' = IntSet.insert ht d.have
       in compactChain d {have = have', prefix = advance have' d.prefix}
  where
    advance s p
      | IntSet.member (p + 1) s = advance s (p + 1)
      | otherwise = p

-- | Forget the hashes far below the prefix, which no request needs.
compactChain :: Download p b -> Download p b
compactChain d
  | drop' < 4096 = d
  | otherwise =
      let base' = d.base + drop'
       in d
            { chain = Seq.drop drop' d.chain,
              base = base',
              have = snd (IntSet.split (base' - 1) d.have)
            }
  where
    -- keep the block at the prefix, and some below it for reorganisations
    drop' = d.prefix - d.base - 1024

-- | A new best header chain: the heights above the fork go, and the new
-- hashes follow. Requests in flight stay, as in the reference nodes; a
-- block that arrives for a height that changed is no longer of the chain.
newChain :: Int -> [BlockHash] -> Download p b -> Download p b
newChain fork hs d
  | fork < d.base - 1 = d -- deeper than the hashes kept: refused
  | otherwise =
      let kept = Seq.take (fork - d.base + 1) d.chain
          above = fst (IntSet.split (fork + 1) d.have)
       in d
            { chain = kept <> Seq.fromList hs,
              have = above,
              prefix = min d.prefix fork,
              free = min d.prefix fork + 1,
              waiting = fst (IntMap.split (fork + 1) d.waiting),
              peers = Map.map (\ps -> ps {lastCommon = min fork <$> ps.lastCommon}) d.peers
            }

-- | The application's tip: every block up to it is had.
setTip :: Int -> Bool -> Download p b -> Download p b
setTip h b d =
  let d' = d {tip = h, ibd = b}
   in foldl' (flip markHave) d' [max d.base (d.prefix + 1) .. min h (chainTop d)]

-- | A change of mode. The limits of the peers start again from the
-- reference value.
setMode :: Mode -> Download p b -> Download p b
setMode m d = d {dmode = m, peers = Map.map (\ps -> ps {limit = d.prm.bulk.initial}) d.peers}

-- * Peers

connect :: (Ord p) => p -> PeerInfo -> Download p b -> Download p b
connect p inf d
  -- a peer seen again: what it is now, such as that it speaks compact
  -- blocks
  | Map.member p d.peers = d {peers = Map.adjust (\ps -> ps {info = inf}) p d.peers}
  | otherwise =
      d
        { peers =
            Map.insert
              p
              PeerState
                { info = inf,
                  avail = Nothing,
                  lastCommon = Nothing,
                  flights = Seq.empty,
                  downloadingSince = 0,
                  stallingSince = Nothing,
                  limit = d.prm.bulk.initial,
                  rate = 0,
                  latency = 0,
                  lastDelivery = d.clock,
                  lacks = Nothing
                }
              d.peers
        }

-- | A peer is gone: its requests go with it (@FinalizeNode@).
disconnect :: (Ord p) => p -> Download p b -> Download p b
disconnect p d = case Map.lookup p d.peers of
  Nothing -> d
  Just ps ->
    let d' = foldl' (\acc f -> unflight p f.hash acc) d (toList ps.flights)
     in resetFree d' {peers = Map.delete p d'.peers, announcers = filter (/= p) d'.announcers}

-- | A height may have become free: the choice starts again from the
-- prefix.
resetFree :: Download p b -> Download p b
resetFree d = d {free = d.prefix + 1}

-- | Move 'free' up over the heights that are taken. Each height is passed
-- once between two resets, so this costs nothing for each block on
-- average.
advanceFree :: Download p b -> Download p b
advanceFree d = d {free = go (freeHeight d)}
  where
    go ht
      | taken ht d = go (ht + 1)
      | otherwise = ht

-- | The height from which the choice of bulk mode looks for blocks to ask
-- for: above the prefix, and every height between them taken.
freeHeight :: Download p b -> Int
freeHeight d = max d.free (d.prefix + 1)

-- | Whether the block at a height of the chain is had or in flight, as
-- 'findNext' tells them: had first.
taken :: Int -> Download p b -> Bool
taken ht d = case hashAt ht d of
  Nothing -> False
  Just h -> hasAt ht d || Map.member h d.flying

-- | The heights between the prefix and 'freeHeight' that are not taken:
-- none, or the choice of bulk mode would skip them. For the tests.
untakenBelowFree :: Download p b -> [Int]
untakenBelowFree d = [ht | ht <- [d.prefix + 1 .. freeHeight d - 1], not (taken ht d)]

-- | Remove the request of one peer for a block from the global map.
unflight :: (Ord p) => p -> BlockHash -> Download p b -> Download p b
unflight p h d = d {flying = Map.update gone h d.flying}
  where
    gone ps = case filter (/= p) ps of
      [] -> Nothing
      ps' -> Just ps'

-- | Whether a peer can give blocks at all (@CanServeBlocks@; Bitcoin Cash
-- Node: not @fClient@).
canServe :: PeerInfo -> Bool
canServe inf = inf.services .&. (nodeNetwork + nodeNetworkLimited) /= 0

-- | Whether a peer gives only the last 288 blocks (@IsLimitedPeer@,
-- @m_limited_node@).
isLimited :: PeerInfo -> Bool
isLimited inf = inf.services .&. nodeNetwork == 0 && inf.services .&. nodeNetworkLimited /= 0

-- | @fPreferredDownload@.
preferred :: PeerInfo -> Bool
preferred inf = inf.outbound && canServe inf

-- | Bitcoin Core's @CanServeWitnesses@.
canWitness :: PeerInfo -> Bool
canWitness inf = inf.services .&. nodeWitness /= 0

-- | A peer told how far its chain goes. In tip mode a peer that shows new
-- blocks at the tip is asked for them at once (@HeadersDirectFetchBlocks@).
availability :: (Ord p) => p -> Avail -> Download p b -> (Download p b, [Output p b])
availability p a d = case Map.lookup p d.peers of
  Nothing -> (d, [])
  Just ps ->
    let raised = maybe True (\o -> a.common > o.common) ps.avail
        -- @pindexLastCommonBlock@ goes back to the fork when the peer's
        -- chain no longer contains it
        lc = case ps.lastCommon of
          Just c | c <= a.common -> Just c
          _ -> Nothing
        d' = d {peers = Map.insert p ps {avail = Just a, lastCommon = lc} d.peers}
        (d'', direct) =
          if d.dmode == Tip && raised && a.enough
            then directFetch p a d'
            else (d', [])
        (d''', more) = schedule [p] d''
     in (d''', direct <> more)

-- | @HeadersDirectFetchBlocks@: the blocks of the chain from the tip up
-- to the peer's best that the node lacks, the earliest first, as long as
-- the peer has room, and as a compact block when it is the one block
-- in flight and the peer speaks them.
directFetch :: (Ord p) => p -> Avail -> Download p b -> (Download p b, [Output p b])
directFetch p a d = case Map.lookup p d.peers of
  Nothing -> (d, [])
  Just ps
    -- a reorganisation deeper than the walk: rely on parallel download
    | a.common - d.tip > d.prm.perPeer + 1 -> (d, [])
    | otherwise ->
        let wanted =
              [ (ht, h)
              | ht <- [d.tip + 1 .. a.common],
                Just h <- [hashAt ht d],
                not (hasAt ht d),
                not (Map.member h d.flying),
                witnessOk ps.info ht d
              ]
            room = d.prm.perPeer - Seq.length ps.flights
            chosen = take room wanted
            d' = foldl' (\acc (ht, h) -> requested p ht h False acc) d chosen
            fetches = case chosen of
              [(_, h)]
                | ps.info.compact && Map.size d'.flying == 1 -> [AsCompact h]
              _ -> map (Full . snd) chosen
         in (d', [Request p fetches | not (null chosen)])

witnessOk :: PeerInfo -> Int -> Download p b -> Bool
witnessOk inf ht d = case d.prm.witnessFrom of
  Just w | ht >= w -> canWitness inf
  _ -> True

-- | @BlockRequested@: the block is in flight from the peer.
requested :: (Ord p) => p -> Int -> BlockHash -> Bool -> Download p b -> Download p b
requested p ht h part d = case Map.lookup p d.peers of
  Nothing -> d
  Just ps ->
    let first = Seq.null ps.flights
        ps' =
          ps
            { flights = ps.flights Seq.|> Flight {hash = h, height = ht, at = d.clock, partial = part},
              downloadingSince = if first then d.clock else ps.downloadingSince,
              lastDelivery = if first then max ps.lastDelivery d.clock else ps.lastDelivery
            }
     in d
          { peers = Map.insert p ps' d.peers,
            flying = Map.insertWith (\new old -> old <> new) h [p] d.flying
          }

-- | @RemoveBlockRequest@ for one peer: the block leaves its queue, and its
-- stalling mark goes.
removeRequest :: (Ord p) => p -> BlockHash -> Download p b -> Download p b
removeRequest p h d0 = case Map.lookup p d.peers of
  Nothing -> unflight p h d
  Just ps ->
    case Seq.findIndexL ((== h) . (.hash)) ps.flights of
      Nothing -> unflight p h d
      Just ix ->
        let ps' =
              ps
                { flights = Seq.deleteAt ix ps.flights,
                  downloadingSince =
                    if ix == 0 then max ps.downloadingSince d.clock else ps.downloadingSince,
                  stallingSince = Nothing
                }
         in unflight p h d {peers = Map.insert p ps' d.peers}
  where
    d = resetFree d0

-- | Every request for a block, from every peer.
removeAll :: (Ord p) => BlockHash -> Download p b -> Download p b
removeAll h d = foldl' (\acc p -> removeRequest p h acc) d (flightsOf h d)

-- * Choosing blocks

-- | Run the choice for every peer, starting from a peer drawn at random.
-- A counter would do in a real network, but its period can fall in step
-- with that of a peer that comes back after each drop, and give that peer
-- the same block every time; the simulation found it.
scheduleAll :: (Ord p) => Download p b -> (Download p b, [Output p b])
scheduleAll d =
  let ks = Map.keys d.peers
      n = length ks
      next = xorshift d.turn
      r = if n == 0 then 0 else fromIntegral (next `mod` fromIntegral n)
   in schedule (drop r ks <> take r ks) d {turn = next}

-- | Marsaglia's xorshift64.
xorshift :: Word64 -> Word64
xorshift x0 =
  let x1 = x0 `xor` (x0 `shiftL` 13)
      x2 = x1 `xor` (x1 `shiftR` 7)
   in x2 `xor` (x2 `shiftL` 17)

-- | The @getdata@ part of @SendMessages@ for some peers.
schedule :: (Ord p) => [p] -> Download p b -> (Download p b, [Output p b])
schedule ks d0 = foldl' one (d0, []) ks
  where
    one (d, outs) p = case Map.lookup p d.peers of
      Nothing -> (d, outs)
      Just ps ->
        let (d', o) = chooseFor p ps d
         in (d', outs <> o)

-- | The number of blocks a peer may be asked for now, if it may be asked.
budgetFor :: PeerState -> Download p b -> Int
budgetFor ps d = case d.dmode of
  Tip
    | eligibleTip ps d -> max 0 (d.prm.perPeer - Seq.length ps.flights)
    | otherwise -> 0
  Bulk
    | canServe ps.info && (preferred ps.info || numPreferred d == 0 || Map.null d.flying) ->
        let committed = committedBytes d
            room = d.prm.bulk.budget - committed
            -- with nothing promised, one block may be asked for whatever
            -- its expected size, or a budget smaller than a block would
            -- stop the download
            fits
              | committed == 0 = max 1 (room `div` estimate d)
              | otherwise = room `div` estimate d
         in max 0 (min (ps.limit - Seq.length ps.flights) fits)
    | otherwise -> 0

-- | Whether the reference node asks a peer for blocks in @SendMessages@.
eligibleTip :: PeerState -> Download p b -> Bool
eligibleTip ps d = case d.prm.reference of
  Core ->
    let sync =
          preferred ps.info
            || (canServe ps.info && (numPreferred d == 0 || Map.null d.flying))
     in canServe ps.info && ((sync && not (isLimited ps.info)) || not d.ibd)
  BitcoinCashNode ->
    let fetch = preferred ps.info || (numPreferred d == 0 && canServe ps.info)
     in canServe ps.info && ((fetch && not (isLimited ps.info)) || not d.ibd)

-- | @m_num_preferred_download_peers@.
numPreferred :: Download p b -> Int
numPreferred d = Map.size (Map.filter (preferred . (.info)) d.peers)

chooseFor :: (Ord p) => p -> PeerState -> Download p b -> (Download p b, [Output p b])
chooseFor p ps d0
  | count <= 0 = (d, [])
  | otherwise = case findNext p ps count d of
      Nothing -> (d, [])
      Just (lc, chosen, staller) ->
        let d1 = d {peers = Map.adjust (\s -> s {lastCommon = Just lc}) p d.peers}
            d2 = foldl' (\acc (ht, h) -> requested p ht h False acc) d1 chosen
            noneInFlight = inFlight p d2 == 0
            d3 = case staller of
              Just s | noneInFlight -> markStalling s d2
              _ -> d2
         in (d3, [Request p (map (Full . snd) chosen) | not (null chosen)])
  where
    count = budgetFor ps d
    d = case d0.dmode of
      Bulk -> advanceFree d0
      Tip -> d0

-- | @m_stalling_since@ is set once.
markStalling :: (Ord p) => p -> Download p b -> Download p b
markStalling s d = d {peers = Map.adjust mark s d.peers}
  where
    mark ps = case ps.stallingSince of
      Nothing -> ps {stallingSince = Just d.clock}
      Just _ -> ps

-- | @FindNextBlocksToDownload@ and @FindNextBlocks@ along the best chain:
-- the new @pindexLastCommonBlock@, up to @count@ blocks to ask for, the
-- lowest first, and the peer that holds up the window, if one does.
-- 'Nothing' when the peer has nothing of interest.
findNext :: (Ord p) => p -> PeerState -> Int -> Download p b -> Maybe (Int, [(Int, BlockHash)], Maybe p)
findNext p ps count d = do
  a <- ps.avail
  if not a.enough then Nothing else Just ()
  let guess = case ps.lastCommon of
        Just c -> c
        -- Core: the fork of the peer's best with the active chain;
        -- Bitcoin Cash Node guesses the same block of the active chain
        Nothing -> min a.common d.tip
      -- the blocks below the hashes kept are all had
      start = max guess (min a.common (d.base - 1))
      top = case (d.dmode, ps.lacks) of
        (Bulk, Just l) -> min a.common (l - 1)
        _ -> a.common
      -- the window counts from the last common block in tip mode, as the
      -- nodes do, and from the lowest missing block in bulk mode
      windowEnd = case d.dmode of
        Tip -> start + d.prm.window
        Bulk -> max start d.prefix + d.prm.bulk.window
      maxHeight = min top (windowEnd + 1)
      limitedDepth ht =
        isLimited ps.info
          && limitedRule
          && a.top - ht >= d.prm.limitedBlocks - 2
      -- Bitcoin Cash Node does not check how deep a limited peer is asked
      -- in tip mode; bulk mode does, on both networks
      limitedRule = d.dmode == Bulk || d.prm.reference == Core
      -- the blocks chosen are kept in reverse, with their number
      free = freeHeight d
      go ht lc acc n waiting
        | ht > maxHeight || n >= count = (lc, acc, Nothing)
        -- bulk mode: the heights from here to 'free' are all taken, so the
        -- walk would only pass them, noting the first peer that holds one
        -- in flight; that peer is looked for only if it is needed, for a
        -- staller. Every one of them is a height of the chain, and the
        -- witness rule, which only stops a walk, stops none of them.
        | d.dmode == Bulk,
          ht > d.prefix,
          ht < free,
          free - 1 <= maxHeight,
          witnessOk ps.info (free - 1) d =
            go free lc acc n (maybe (firstFlying ht) Just waiting)
        | otherwise = case hashAt ht d of
            Nothing -> (lc, acc, Nothing)
            Just h
              | not (witnessOk ps.info ht d) -> (lc, acc, Nothing)
              | hasAt ht d ->
                  let lc' = if ht <= d.prefix then ht else lc
                   in go (ht + 1) lc' acc n waiting
              | Just (w : _) <- Map.lookup h d.flying ->
                  go (ht + 1) lc acc n (Just (fromMaybe w waiting))
              | ht > windowEnd ->
                  let staller = case waiting of
                        Just w | n == 0 && w /= p -> Just w
                        _ -> Nothing
                   in (lc, acc, staller)
              | limitedDepth ht -> go (ht + 1) lc acc n waiting
              | otherwise -> go (ht + 1) lc ((ht, h) : acc) (n + 1) waiting
      -- the first peer of the first block in flight from a height to 'free'
      firstFlying ht
        | ht >= free = Nothing
        | not (hasAt ht d), Just h <- hashAt ht d, Just (w : _) <- Map.lookup h d.flying = Just w
        | otherwise = firstFlying (ht + 1)
  if start >= top
    then Just (start, [], Nothing)
    else
      let (lc, acc, staller) = go (start + 1) start [] (0 :: Int) Nothing
       in Just (lc, reverse acc, staller)

-- * Timers

-- | The block timers of @SendMessages@, then the choice for every peer.
timers :: (Ord p) => Download p b -> (Download p b, [Output p b])
timers d0 =
  let (d1, drops) = foldl' check (d0, []) (Map.toList d0.peers)
      (d2, more) = scheduleAll d1
   in (d2, drops <> more)
  where
    downloading = Map.size (Map.filter (not . Seq.null . (.flights)) d0.peers)
    check (d, outs) (p, ps)
      | Just since <- ps.stallingSince,
        since < d.clock - fromIntegral d.stallSecs * 1000000 =
          -- the next peer gets twice the time, so that a slow link of our
          -- own does not cost every peer in turn
          let d' = disconnect p d {stallSecs = min (2 * d.stallSecs) d.prm.stallMax}
           in (d', outs <> [Drop p Stalling])
      | not (Seq.null ps.flights),
        d.clock > ps.downloadingSince + downloadTimeout =
          (disconnect p d, outs <> [Drop p DownloadTimeout])
      -- peers send blocks in the order they were asked: in bulk mode the
      -- first block of the queue has to come within the quiet limit of
      -- becoming the first, or the peer is withholding it or too slow
      | d.dmode == Bulk,
        not (Seq.null ps.flights),
        d.clock - max ps.lastDelivery ps.downloadingSince > quietLimit ps d
          || d.clock - ps.downloadingSince > 2 * quietLimit ps d =
          (disconnect p d, outs <> [Drop p Quiet])
      | otherwise = (d, outs)
    downloadTimeout =
      d0.prm.spacing
        * (d0.prm.timeoutBase + d0.prm.timeoutPerPeer * fromIntegral (max 0 (downloading - 1)))
        `div` 100

-- | How long a peer may go without delivering in bulk mode.
quietLimit :: PeerState -> Download p b -> Micros
quietLimit ps d
  | ps.rate <= 0 = d.prm.bulk.quietFirst
  | otherwise =
      let interval = fromIntegral (estimate d) / ps.rate * 1000000
       in max d.prm.bulk.quietLeast (min d.prm.bulk.quietMost (round (4 * interval)))

-- * Blocks

-- | A block arrived.
received :: (Ord p) => p -> BlockHash -> Maybe Int -> Int -> b -> Download p b -> (Download p b, [Output p b])
received p h mh size b d0 =
  let asked = p `elem` flightsOf h d0
      -- a block in flight has the height it was asked at
      mh' = case mh of
        Just _ -> mh
        Nothing -> flightHeight h d0
      d1 = removeAll h (measure p h size d0)
      d =
        d1
          { sizeAvg = 0.9 * d0.sizeAvg + 0.1 * fromIntegral size,
            -- the largest of late: it fades by 2% a block
            sizeMax = max size (d1.sizeMax * 49 `div` 50)
          }
      onChain = case mh' of
        Just ht | hashAt ht d == Just h -> Just ht
        _ -> Nothing
      -- the block is not taken: the driver may let go of it
      discard = let (d', o) = schedule [p] d in (d', Discard h : o)
   in case onChain of
        Nothing -> discard
        Just ht
          | hasAt ht d0 -> discard
          -- @AcceptBlock@: a block that nobody asked for is taken only
          -- when it is not too far above the tip
          | not asked && ht > d.tip + d.prm.keepBlocks -> discard
          -- the requests removed were for this height, which is now had:
          -- every height that was taken still is
          | otherwise -> accept (Just p) ht h size b d {free = d0.free}

-- | Take a block of the chain at a height: hand it over at once in bulk
-- mode, or queue it for its turn in tip mode.
accept :: (Ord p) => Maybe p -> Int -> BlockHash -> Int -> b -> Download p b -> (Download p b, [Output p b])
accept src ht h size b d0 =
  let d = markHave ht d0
   in case d.dmode of
        Bulk ->
          let d' = d {storing = Map.insert h size d.storing, pending = d.pending + size}
              (d'', more) = maybe (d', []) (\p -> schedule [p] d') src
           in (d'', Store ht h b : more)
        Tip ->
          let d' = d {waiting = IntMap.insert ht (h, size, b, src) d.waiting}
              (d'', handed) = release d'
              (d''', more) = maybe (d'', []) (\p -> schedule [p] d'') src
           in (d''', handed <> more)

-- | Tip mode: hand over the waiting blocks whose parents the node has, in
-- order.
release :: Download p b -> (Download p b, [Output p b])
release d = case IntMap.lookupMin d.waiting of
  Just (ht, (h, _, b, src))
    | all (`hasAt` d) [d.tip + 1 .. ht - 1] || ht <= d.prefix ->
        let d' = d {waiting = IntMap.delete ht d.waiting, judging = IntMap.insert ht src d.judging}
            (d'', more) = release d'
         in (d'', Validate ht h b : more)
  _ -> (d, [])

-- | Measure the peer that delivered a block: its throughput and latency,
-- and from them its limit in bulk mode.
measure :: (Ord p) => p -> BlockHash -> Int -> Download p b -> Download p b
measure p h size d = d {peers = Map.adjust m p d.peers}
  where
    m ps =
      let sent = case [f.at | f <- toList ps.flights, f.hash == h] of
            t : _ -> Just t
            [] -> Nothing
          -- the time since the peer last delivered, or since it was
          -- asked, if it was idle in between
          dt = fromIntegral (max 1000 (d.clock - ps.lastDelivery)) :: Double
          sample = fromIntegral size / dt * 1000000
          rate'
            | ps.rate <= 0 = sample
            | otherwise = 0.8 * ps.rate + 0.2 * sample
          lat = maybe ps.latency (\t0 -> fromIntegral (max 0 (d.clock - t0))) sent
          latency'
            | ps.latency <= 0 || lat < ps.latency = lat
            | otherwise = 0.95 * ps.latency + 0.05 * lat
          horizon = fromIntegral d.prm.bulk.queue + 2 * latency'
          wanted = ceiling (rate' * horizon / 1000000 / fromIntegral (estimate d)) :: Int
          limit'
            | isJust sent = max d.prm.bulk.least (min d.prm.bulk.most (min (2 * ps.limit) wanted))
            | otherwise = ps.limit
       in ps
            { rate = if isJust sent then rate' else ps.rate,
              latency = latency',
              limit = limit',
              lastDelivery = if isJust sent then d.clock else ps.lastDelivery
            }

-- | The peer does not have these blocks. Tip mode ignores it, as the
-- nodes do; bulk mode takes them off the peer and asks it for nothing at
-- or above the lowest of them.
notFound :: (Ord p) => p -> [BlockHash] -> Download p b -> (Download p b, [Output p b])
notFound p hs d = case (d.dmode, Map.lookup p d.peers) of
  (Bulk, Just ps) ->
    let mine = [f | f <- toList ps.flights, f.hash `elem` hs, not f.partial]
        low = case map (.height) mine of
          [] -> Nothing
          xs -> Just (minimum xs)
        lacks' = case (ps.lacks, low) of
          (Just a, Just b) -> Just (min a b)
          (a, b) -> maybe a Just b
        d' = foldl' (\acc f -> removeRequest p f.hash acc) d mine
        d'' = d' {peers = Map.adjust (\s -> s {lacks = lacks'}) p d'.peers}
     in scheduleAll d''
  _ -> (d, [])

-- | Bulk mode: the application stored a block; its bytes leave the
-- budget, and the stalling timeout decays as when Core connects a block.
stored :: (Ord p) => BlockHash -> Download p b -> (Download p b, [Output p b])
stored h d = case Map.lookup h d.storing of
  Nothing -> (d, [])
  Just s ->
    let d' = decay d {storing = Map.delete h d.storing, pending = d.pending - s}
     in -- the budget was what held the peers back only if it was nearly full
        if committedBytes d + estimate d > d.prm.bulk.budget then scheduleAll d' else (d', [])

-- | @BlockConnected@: a stalling timeout that was doubled goes back by 15%
-- a block, in whole seconds, down to its default.
decay :: Download p b -> Download p b
decay d
  | d.stallSecs == d.prm.stallDefault = d
  | otherwise = d {stallSecs = max d.prm.stallDefault (d.stallSecs * 85 `div` 100)}

-- | Tip mode: the application validated a block it was handed.
validated :: (Ord p) => Int -> Bool -> Download p b -> (Download p b, [Output p b])
validated ht ok d0 = case IntMap.lookup ht d0.judging of
  Nothing -> (d0, [])
  Just src ->
    let d = d0 {judging = IntMap.delete ht d0.judging}
     in if ok
          then
            let d' = decay d {tip = max d.tip ht}
                -- @BlockChecked@: valid, out of initial block download,
                -- and no other block in flight, so that it is the best
                (d'', hb) = case (src, hashAt ht d) of
                  (Just p, Just h)
                    | not d.ibd,
                      Map.null (Map.delete h d.flying) ->
                        announcer p d'
                  _ -> (d', [])
                (d''', more) = release d''
                (d4, sch) = scheduleAll d'''
             in (d4, hb <> more <> sch)
          else
            -- the chain from the invalid block is not to be fetched: drop
            -- it, and say so for the headers to be marked
            let h = hashAt ht d
                d' = newChain (ht - 1) [] d
             in (d', maybe [] (\x -> [Invalid ht x]) h)

-- | @MaybeSetPeerAsAnnouncingHeaderAndIDs@: the peer that delivered a new
-- block becomes a high-bandwidth peer, and the oldest of three makes room,
-- unless that would leave no outbound peer among them.
announcer :: (Ord p) => p -> Download p b -> (Download p b, [Output p b])
announcer p d = case Map.lookup p d.peers of
  Just ps
    | ps.info.compact ->
        if p `elem` d.announcers
          then (d {announcers = filter (/= p) d.announcers <> [p]}, [])
          else
            let outboundOf q = maybe False (.info.outbound) (Map.lookup q d.peers)
                full = length d.announcers >= d.prm.highBandwidth
                victim
                  | not full = Nothing
                  | otherwise = case d.announcers of
                      v : rest
                        | not ps.info.outbound,
                          outboundOf v,
                          not (any outboundOf rest),
                          w : _ <- rest ->
                            Just w
                        | otherwise -> Just v
                      [] -> Nothing
                kept = maybe d.announcers (\v -> filter (/= v) d.announcers) victim
             in ( d {announcers = kept <> [p]},
                  HighBandwidth p True : maybe [] (\v -> [HighBandwidth v False]) victim
                )
  _ -> (d, [])

-- * Compact blocks

-- | A compact block arrived (the @CMPCTBLOCK@ handler of
-- @ProcessMessage@), for a block at a height of the chain.
compactArrived :: (Ord p) => p -> BlockHash -> Int -> Download p b -> (Download p b, [Output p b])
compactArrived p h ht d = case Map.lookup p d.peers of
  Nothing -> (d, [])
  Just ps
    | hashAt ht d /= Just h -> (d, [])
    | hasAt ht d -> (d, [])
    | not asked && not hb -> (d, []) -- unsolicited
    | ht <= d.tip -> (d, [Request p [Full h] | asked])
    | null already && d.dmode /= Tip -> (d, [])
    | ht <= d.tip + 2 ->
        if (length already < d.prm.compactPerBlock && Seq.length ps.flights < d.prm.perPeer) || asked
          then case [f | f <- toList ps.flights, f.hash == h] of
            f : _
              | f.partial -> (d, []) -- already rebuilding it from this peer
              | otherwise -> (setPartial p h d, [Rebuild p h ht])
            [] -> (requested p ht h True d, [Rebuild p h ht])
          else
            -- optimistic: rebuild anyway, without a request in flight
            (d, [Rebuild p h ht])
    | asked -> (d, [Request p [Full h]])
    | otherwise -> (d, [])
    where
      already = flightsOf h d
      asked = p `elem` already
      hb = p `elem` d.announcers

setPartial :: (Ord p) => p -> BlockHash -> Download p b -> Download p b
setPartial p h d = d {peers = Map.adjust f p d.peers}
  where
    f ps = ps {flights = fmap (\x -> if x.hash == h then x {partial = True} else x) ps.flights}

-- | Whether a peer is rebuilding a block for the machine.
rebuilding :: (Ord p) => p -> BlockHash -> Download p b -> Bool
rebuilding p h d = case Map.lookup p d.peers of
  Just ps -> any (\f -> f.hash == h && f.partial) ps.flights
  Nothing -> False

-- | What came of rebuilding a compact block.
rebuilt :: (Ord p) => p -> BlockHash -> Int -> Compact b -> Download p b -> (Download p b, [Output p b])
rebuilt p h ht c d
  | not (rebuilding p h d) = case c of
      -- the optimistic rebuild: only a whole block counts
      CompactComplete size b -> received p h (Just ht) size b d
      _ -> (d, [])
  | otherwise = case c of
      CompactInvalid ->
        (disconnect p (removeRequest p h d), [Drop p (Misbehaving "invalid compact block")])
      CompactFailed
        | first -> (d, [Request p [Full h]])
        | otherwise -> (removeRequest p h d, [])
      CompactMissing ixs
        | first -> (d, [GetBlockTxn p h ixs])
        | hb && (outboundPeer || fromOutbound || length already < d.prm.compactPerBlock - 1) ->
            (d, [GetBlockTxn p h ixs])
        | otherwise -> (removeRequest p h d, [])
      CompactComplete size b -> received p h (Just ht) size b d
  where
    already = flightsOf h d
    first = case already of
      q : _ -> q == p
      [] -> True
    hb = p `elem` d.announcers
    outboundPeer = maybe False (.info.outbound) (Map.lookup p d.peers)
    fromOutbound = any (\q -> maybe False (.info.outbound) (Map.lookup q d.peers)) already

-- | What came of filling a compact block with a @blocktxn@
-- (@ProcessCompactBlockTxns@).
filled :: (Ord p) => p -> BlockHash -> Int -> Compact b -> Download p b -> (Download p b, [Output p b])
filled p h ht c d
  | not (rebuilding p h d) = (d, []) -- not asked of this peer
  | otherwise = case c of
      CompactInvalid ->
        (disconnect p (removeRequest p h d), [Drop p (Misbehaving "invalid compact block transactions")])
      CompactFailed
        | first -> (d, [Request p [Full h]])
        | otherwise -> (removeRequest p h d, [])
      CompactMissing _
        | first -> (d, [Request p [Full h]])
        | otherwise -> (removeRequest p h d, [])
      CompactComplete size b -> received p h (Just ht) size b d
  where
    first = case flightsOf h d of
      q : _ -> q == p
      [] -> True

-- | The height at which a block in flight was asked for.
flightHeight :: (Ord p) => BlockHash -> Download p b -> Maybe Int
flightHeight h d = case flightsOf h d of
  p : _ -> Map.lookup p d.peers >>= \ps -> case [f.height | f <- toList ps.flights, f.hash == h] of
    ht : _ -> Just ht
    [] -> Nothing
  [] -> Nothing

-- | What the machine keeps of a peer, in words, for the messages of tests.
describePeer :: (Ord p) => p -> Download p b -> String
describePeer p d = case Map.lookup p d.peers of
  Nothing -> "unknown"
  Just ps ->
    unwords
      [ "avail",
        show (fmap (\a -> (a.common, a.top, a.enough)) ps.avail),
        "lastCommon",
        show ps.lastCommon,
        "lacks",
        show ps.lacks,
        "limit",
        show ps.limit,
        "flights",
        show (map (.height) (toList ps.flights)),
        "prefix",
        show d.prefix,
        "committed",
        show (committedBytes d),
        "estimate",
        show (estimate d)
      ]

-- | A block of the chain was marked invalid: forget the requests for it
-- and for every block above it, which descend from it, and end the chain
-- below it. The requests cannot be taken back from the peers; what they
-- still send is off the chain and discarded.
invalidated :: (Ord p) => Int -> BlockHash -> Download p b -> (Download p b, [Output p b])
invalidated ht h d
  | hashAt ht d /= Just h = (d, [])
  | otherwise =
      let doomed = [f.hash | ps <- Map.elems d.peers, f <- toList ps.flights, f.height >= ht]
          d' = foldl' (flip removeAll) d doomed
       in scheduleAll (newChain (ht - 1) [] d')

-- | Whether the machine still counts on the bytes of a block: handed over
-- and not stored, or waiting for its parents.
holds :: BlockHash -> Download p b -> Bool
holds h d = Map.member h d.storing || any (\(x, _, _, _) -> x == h) (IntMap.elems d.waiting)
