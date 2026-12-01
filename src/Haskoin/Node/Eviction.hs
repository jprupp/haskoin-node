-- |
-- Module      : Haskoin.Node.Eviction
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- Which inbound peer makes room when the inbound slots are full, and how many
-- of those slots a node has: a port of the reference nodes.
--
-- A node that listens has a fixed number of inbound slots, and anyone can
-- fill them. A node that dropped the newcomer when it is full could be kept
-- away from honest peers by an attacker who connects first; one that dropped
-- a random peer could be emptied by an attacker who keeps connecting. The
-- reference nodes answer with a selection that an attacker cannot win
-- cheaply: peers are protected for properties that are expensive to fake
-- (a distinct network group, a low ping time, having relayed new blocks or
-- transactions, a long uptime, a network that is hard to reach), and the
-- peer to evict is taken from what is left, in the network group with the
-- most connections.
--
-- This module is that selection as pure functions, so that it can be tested
-- with the tests of the node (@net_peer_eviction_tests.cpp@) and shown never
-- to pick a protected peer:
--
-- * 'selectNodeToEvict' ports @SelectNodeToEvict@ of Bitcoin Core 32.1
--   (@src\/node\/eviction.cpp@) and the selection of
--   @CConnman::AttemptToEvictConnection@ of Bitcoin Cash Node 29.2.0
--   (@src\/net.cpp@), which is the older form of the same code: it has no
--   protection of block-relay-only peers and none by network.
-- * 'protectByRatio' ports @ProtectEvictionCandidatesByRatio@ of Bitcoin
--   Core.
-- * 'connectionLimits' ports the split of @-maxconnections@ into outbound and
--   inbound slots (@CConnman::Init@, @src\/net.h@).
-- * 'admitInbound' ports the decision of
--   @CConnman::CreateNodeFromAcceptedSocket@ (@src\/net.cpp@) on a connection
--   that was just accepted.
--
-- The nodes sort with @std::sort@, which may order equal elements either
-- way, so which of two equal peers is protected is not defined upstream. This
-- module sorts stably: among equal peers the one that comes first in the
-- input stays first.
--
-- = What the types rule out
--
-- * A peer chosen for eviction is an t'Evictable', which only 'toEvictable'
--   makes, from a candidate that opened its connection and has no @noban@.
--   'selectCandidate' cannot return anything else, and every step of the
--   selection after 'toEvictable' is polymorphic in what it sorts and keeps,
--   so it can only return one of the candidates it was given.
-- * A t'ConnectionLimits' is only made by 'connectionLimits': its fields are
--   read with record dot syntax, but no other code can build one or change
--   one, so every value has the counts that 'connectionLimits' gives.
--
-- What the types cannot say, such as which peers are protected, the
-- properties of "Haskoin.Node.EvictionSpec" state; @docs\/invariants.md@
-- lists them.
module Haskoin.Node.Eviction
  ( -- * Candidates
    Candidate (..),
    EvictionRules (..),
    Disadvantaged (..),
    disadvantaged,

    -- * Selection
    Evictable,
    toEvictable,
    evictableCandidate,
    selectNodeToEvict,
    selectCandidate,
    protectByRatio,
    youngestOfLargestGroup,
    evictable,

    -- * Slots
    ConnectionLimits,
    connectionLimits,
    maxOutboundFullRelay,
    maxBlockRelayOnly,
    maxFeeler,
    defaultMaxConnections,
    Admission (..),
    admitInbound,
  )
where

import Data.Function (on)
import Data.Int (Int64)
import Data.List (sortBy)
import Data.Map.Strict qualified as Map
import Data.Word (Word64)
import GHC.Records (HasField (..))
import Haskoin (AddressNetwork (..))

-- | The node whose selection is used.
data EvictionRules
  = -- | Bitcoin Core 32.1, @SelectNodeToEvict@
    CoreEviction
  | -- | Bitcoin Cash Node 29.2.0, @CConnman::AttemptToEvictConnection@
    BchnEviction
  deriving stock (Eq, Show)

-- | What the selection knows of a peer (@NodeEvictionCandidate@). The
-- parameter is the name of the peer for the caller.
data Candidate k = Candidate
  { -- | name of the peer
    peer :: !k,
    -- | when the connection opened, in seconds (@m_connected@)
    connected :: !Int64,
    -- | shortest ping time measured, in microseconds (@m_min_ping_time@);
    -- the nodes start it at the largest value
    minPing :: !Int64,
    -- | when the peer last sent a block that the node did not have, in
    -- seconds, or zero (@m_last_block_time@)
    lastBlockTime :: !Int64,
    -- | when the peer last sent a transaction that the mempool accepted, in
    -- seconds, or zero (@m_last_tx_time@)
    lastTxTime :: !Int64,
    -- | the peer offers the services of a full node (@fRelevantServices@)
    relevantServices :: !Bool,
    -- | the peer wants transactions (@m_relay_txs@)
    relayTxs :: !Bool,
    -- | the peer loaded a Bloom filter (@fBloomFilter@)
    bloomFilter :: !Bool,
    -- | the network group of the peer, hashed with a key that peers do not
    -- know (@nKeyedNetGroup@)
    keyedNetGroup :: !Word64,
    -- | the address of the peer is discouraged (@prefer_evict@)
    preferEvict :: !Bool,
    -- | the peer connected from this machine (@m_is_local@)
    isLocal :: !Bool,
    -- | the network that the peer connected through (@m_network@)
    network :: !AddressNetwork,
    -- | the peer has the permission @noban@ (@m_noban@)
    noBan :: !Bool,
    -- | the peer opened the connection (@m_conn_type@ is @INBOUND@)
    inbound :: !Bool
  }
  deriving stock (Eq, Show)

-- | The networks whose peers Bitcoin Core protects for being hard to reach,
-- next to the peers of this machine.
data Disadvantaged = Cjdns | I2p | Onion
  deriving stock (Eq, Show)

-- | The disadvantaged network of an address network, if it is one.
disadvantaged :: AddressNetwork -> Maybe Disadvantaged
disadvantaged = \case
  AddrCJDNS -> Just Cjdns
  AddrI2P -> Just I2p
  AddrTorV2 -> Just Onion
  AddrTorV3 -> Just Onion
  _ -> Nothing

-- | An order of the nodes, as the comparison functions of @std::sort@: true
-- when the first comes before the second.
type Less a = a -> a -> Bool

-- | The stable sort of an order.
sortLess :: Less a -> [a] -> [a]
sortLess lt = sortBy cmp
  where
    cmp a b
      | lt a b = LT
      | lt b a = GT
      | otherwise = EQ

-- | Whether a peer can be evicted at all: it opened the connection and has
-- no permission that protects it (@ProtectNoBanConnections@ and
-- @ProtectOutboundConnections@).
evictable :: Candidate k -> Bool
evictable c = c.inbound && not c.noBan

-- | A candidate that 'evictable' allows. Only 'toEvictable' makes one, so a
-- value of this type is a peer that may be evicted, wherever it goes.
newtype Evictable k = Evictable (Candidate k)
  deriving stock (Eq, Show)

-- | The candidate, if 'evictable' allows it: the one check of this module
-- that a peer may be evicted at all.
toEvictable :: Candidate k -> Maybe (Evictable k)
toEvictable c
  | evictable c = Just (Evictable c)
  | otherwise = Nothing

-- | What the selection knows of the peer.
evictableCandidate :: Evictable k -> Candidate k
evictableCandidate (Evictable c) = c

-- | @ReverseCompareNodeMinPingTime@
reverseMinPing :: Less (Candidate k)
reverseMinPing Candidate {minPing = a} Candidate {minPing = b} = a > b

-- | @ReverseCompareNodeTimeConnected@
reverseConnected :: Less (Candidate k)
reverseConnected Candidate {connected = a} Candidate {connected = b} = a > b

-- | @CompareNetGroupKeyed@
netGroupKeyed :: Less (Candidate k)
netGroupKeyed Candidate {keyedNetGroup = a} Candidate {keyedNetGroup = b} = a < b

-- | @CompareNodeBlockTime@
blockTime :: Less (Candidate k)
blockTime
  Candidate {lastBlockTime = ta, relevantServices = sa, connected = ca}
  Candidate {lastBlockTime = tb, relevantServices = sb, connected = cb}
    | ta /= tb = ta < tb
    | sa /= sb = sb
    | otherwise = ca > cb

-- | @CompareNodeTXTime@
txTime :: Less (Candidate k)
txTime
  Candidate {lastTxTime = ta, relayTxs = ra, bloomFilter = fa, connected = ca}
  Candidate {lastTxTime = tb, relayTxs = rb, bloomFilter = fb, connected = cb}
    | ta /= tb = ta < tb
    | ra /= rb = rb
    | fa /= fb = fa
    | otherwise = ca > cb

-- | @CompareNodeBlockRelayOnlyTime@
blockRelayOnlyTime :: Less (Candidate k)
blockRelayOnlyTime
  Candidate {relayTxs = ra, lastBlockTime = ta, relevantServices = sa, connected = ca}
  Candidate {relayTxs = rb, lastBlockTime = tb, relevantServices = sb, connected = cb}
    | ra /= rb = ra
    | ta /= tb = ta < tb
    | sa /= sb = sb
    | otherwise = ca > cb

-- | One of the four groups that 'protectByRatio' protects: the peers of this
-- machine, or those of a disadvantaged network.
data Group = LocalGroup | NetGroup !Disadvantaged
  deriving stock (Eq, Show)

-- | Whether a peer is of a group.
inGroup :: Group -> Candidate k -> Bool
inGroup LocalGroup Candidate {isLocal = l} = l
inGroup (NetGroup d) Candidate {network = n} = disadvantaged n == Just d

-- | @CompareNodeNetworkTime@: the peers of the group last, and by increasing
-- uptime within each part. For the peers of this machine the network is
-- @NET_MAX@ upstream, which no peer has, so that only the first test counts.
networkTime :: Group -> Less (Candidate k)
networkTime g a@Candidate {isLocal = la, connected = ca} b@Candidate {isLocal = lb, connected = cb} =
  case g of
    LocalGroup
      | la /= lb -> lb
      | otherwise -> ca > cb
    NetGroup _
      | inGroup g a /= inGroup g b -> inGroup g b
      | otherwise -> ca > cb

-- | @EraseLastKElements@: sort, then remove those of the last @k@ elements
-- that the predicate holds for.
eraseLastK :: Less a -> Int -> (a -> Bool) -> [a] -> [a]
eraseLastK lt k p xs =
  let sorted = sortLess lt xs
      n = length sorted
      erase = max 0 (min k n)
      (front, back) = splitAt (n - erase) sorted
   in front <> filter (not . p) back

-- | Protect half of the candidates: up to a quarter for being of this
-- machine or of a disadvantaged network, the fewest first, and the rest for
-- their uptime. What is left are the candidates still open to eviction
-- (@ProtectEvictionCandidatesByRatio@ of Bitcoin Core).
protectByRatio :: [Candidate k] -> [Candidate k]
protectByRatio = protectByRatioOn id

-- | 'protectByRatio' of anything that has a candidate, so that the
-- selection can run it on t'Evictable' peers. Being polymorphic, it can
-- only return elements that it was given.
protectByRatioOn :: (a -> Candidate k) -> [a] -> [a]
protectByRatioOn view cs0 =
  let initial = length cs0
      total = initial `div` 2
      byNetwork = total `div` 2
      groups0 =
        sortBy
          (\a b -> compare (snd a) (snd b))
          [ (g, length (filter (inGroup g . view) cs0))
          | g <- [NetGroup Cjdns, NetGroup I2p, LocalGroup, NetGroup Onion]
          ]
      (cs1, done) = rounds byNetwork initial groups0 cs0 0
   in eraseLastK (reverseConnected `on` view) (total - done) (const True) cs1
  where
    -- The loop of the node: each pass protects a share of each group that
    -- still has peers. The fuel is the number of candidates: a pass that
    -- goes on protects at least one of them.
    rounds limit fuel groups cs done
      | fuel <= 0 || done >= limit || live == 0 = (cs, done)
      | otherwise =
          let perGroup = max ((limit - done) `div` live) 1
              (groups', cs', done', progress) = pass limit perGroup groups cs done
           in if progress then rounds limit (fuel - 1) groups' cs' done' else (cs', done')
      where
        live = length (filter ((/= 0) . snd) groups)
    -- One pass over the groups, which ends early once enough are protected.
    pass _ _ [] cs done = ([], cs, done, False)
    pass limit perGroup ((g, count) : rest) cs done
      | count == 0 = again count cs done False
      | delta == 0 = again count cs' done False
      | done + delta >= limit = ((g, count) : rest, cs', done + delta, True)
      | otherwise = again (count - delta) cs' (done + delta) True
      where
        cs' = eraseLastK (networkTime g `on` view) perGroup (inGroup g . view) cs
        delta = length cs - length cs'
        again count' cs'' done' progress =
          let (rest', cs''', done'', progress') = pass limit perGroup rest cs'' done'
           in ((g, count') : rest', cs''', done'', progress || progress')

-- | The peer to disconnect to make room for a new inbound peer, if any may
-- be: 'Nothing' when every peer is protected (@SelectNodeToEvict@ of Bitcoin
-- Core, and the selection of @CConnman::AttemptToEvictConnection@ of Bitcoin
-- Cash Node). The peer is always one of the candidates given, and never one
-- that 'evictable' refuses.
--
-- The candidates are every connection that is not already closing. In order:
-- those with @noban@ and those the node opened are left out; four are
-- protected for their network group, eight for their ping time, four for the
-- last transaction they sent, on Bitcoin Core up to eight that relay no
-- transactions for the last block they sent, four more for the last block,
-- and half of the rest ('protectByRatio' on Bitcoin Core, the longest
-- connected on Bitcoin Cash Node). Of what remains, the discouraged ones
-- alone if there are any; then the youngest peer of the network group with
-- the most peers.
selectNodeToEvict :: EvictionRules -> [Candidate k] -> Maybe k
selectNodeToEvict rules cs = (.peer) . evictableCandidate <$> selectCandidate rules cs

-- | The candidate that 'selectNodeToEvict' names. Its type says that
-- 'evictable' allowed it; it is one of the candidates given.
selectCandidate :: EvictionRules -> [Candidate k] -> Maybe (Evictable k)
selectCandidate rules cs0 =
  let c1 = [e | Just e <- map toEvictable cs0]
      c2 = eraseLastK (on' netGroupKeyed) 4 (const True) c1
      c3 = eraseLastK (on' reverseMinPing) 8 (const True) c2
      c4 = eraseLastK (on' txTime) 4 (const True) c3
      c5 = case rules of
        CoreEviction -> eraseLastK (on' blockRelayOnlyTime) 8 (blockRelayOnly . evictableCandidate) c4
        BchnEviction -> c4
      c6 = eraseLastK (on' blockTime) 4 (const True) c5
      c7 = case rules of
        CoreEviction -> protectByRatioOn evictableCandidate c6
        BchnEviction -> eraseLastK (on' reverseConnected) (length c6 `div` 2) (const True) c6
      c8 = case filter ((.preferEvict) . evictableCandidate) c7 of
        [] -> c7
        discouraged -> discouraged
   in youngestOn evictableCandidate c8
  where
    on' lt = lt `on` evictableCandidate
    blockRelayOnly c = not c.relayTxs && c.relevantServices

-- | The last step of the selection: the first peer, in the order given, of
-- the network group with the most peers, and among groups of one size the
-- one whose first peer connected last. The nodes find it in one pass that
-- compares the size of a group as it grows, which this fold repeats.
youngestOfLargestGroup :: [Candidate k] -> Maybe k
youngestOfLargestGroup cs = (.peer) <$> youngestOn id cs

-- | 'youngestOfLargestGroup' of anything that has a candidate: one of the
-- elements given.
youngestOn :: (a -> Candidate k) -> [a] -> Maybe a
youngestOn view cs = pick (foldl visit (Map.empty, 0 :: Int, 0 :: Int64, Nothing) cs)
  where
    visit (groups, most, mostTime, best) c =
      let g = (view c).keyedNetGroup
          (first, size) = case Map.lookup g groups of
            Nothing -> (c, 1)
            Just (f, n) -> (f, n + 1)
          groups' = Map.insert g (first, size) groups
          groupTime = (view first).connected
       in if size > most || (size == most && groupTime > mostTime)
            then (groups', size, groupTime, Just first)
            else (groups', most, mostTime, best)
    pick (_, _, _, best) = best

-- | The slots of a node, from the most connections it may have
-- (@-maxconnections@). Only 'connectionLimits' makes one. Its counts are
-- read as fields:
--
-- * @outboundFullRelay@: connections that the node opens to relay
--   everything (@m_max_outbound_full_relay@), at most
--   'maxOutboundFullRelay';
-- * @outboundBlockRelay@: connections that the node opens to relay blocks
--   only (@m_max_outbound_block_relay@), at most 'maxBlockRelayOnly';
-- * @automaticOutbound@: every connection that the node opens by itself,
--   those two and the feeler (@m_max_automatic_outbound@);
-- * @inboundSlots@: connections that peers open (@m_max_inbound@).
--
-- None is negative, and the inbound slots and the outbound ones but the
-- feeler never add up to more than the connections allowed. The
-- constructor is hidden so that no other code can make or change a value
-- that breaks this.
data ConnectionLimits = ConnectionLimits
  { full :: !Int,
    blocks :: !Int,
    automatic :: !Int,
    inbound :: !Int
  }
  deriving stock (Eq, Show)

instance HasField "outboundFullRelay" ConnectionLimits Int where
  getField l = l.full

instance HasField "outboundBlockRelay" ConnectionLimits Int where
  getField l = l.blocks

instance HasField "automaticOutbound" ConnectionLimits Int where
  getField l = l.automatic

instance HasField "inboundSlots" ConnectionLimits Int where
  getField l = l.inbound

-- | @MAX_OUTBOUND_FULL_RELAY_CONNECTIONS@ of both nodes.
maxOutboundFullRelay :: Int
maxOutboundFullRelay = 8

-- | @MAX_BLOCK_RELAY_ONLY_CONNECTIONS@ of both nodes. Bitcoin Cash Node
-- defines it and counts it in the split, but opens no such connection.
maxBlockRelayOnly :: Int
maxBlockRelayOnly = 2

-- | @MAX_FEELER_CONNECTIONS@ of both nodes.
maxFeeler :: Int
maxFeeler = 1

-- | @DEFAULT_MAX_PEER_CONNECTIONS@ of both nodes.
defaultMaxConnections :: Int
defaultMaxConnections = 125

-- | Split the most connections a node may have into its slots, as
-- @CConnman::Init@ does (@src\/net.h@ of Bitcoin Core; Bitcoin Cash Node
-- computes the same numbers in @src\/init.cpp@ and @src\/net.cpp@). A
-- negative number counts as zero.
connectionLimits :: Int -> ConnectionLimits
connectionLimits most =
  let total = max 0 most
      full = min maxOutboundFullRelay total
      blocks = min maxBlockRelayOnly (total - full)
      automatic = full + blocks + maxFeeler
   in ConnectionLimits
        { full = full,
          blocks = blocks,
          automatic = automatic,
          inbound = max 0 (total - automatic)
        }

-- | What a node does with a connection that it just accepted.
data Admission k
  = -- | keep it
    Admit
  | -- | keep it, and disconnect this peer to make room
    AdmitEvicting !k
  | -- | close it: its address is banned
    DropBanned
  | -- | close it: its address is discouraged and the slots are nearly full
    DropDiscouraged
  | -- | close it: the slots are full and no peer may be evicted
    DropFull
  deriving stock (Eq, Show)

-- | Decide on an accepted connection, in the order of the checks of
-- @CConnman::CreateNodeFromAcceptedSocket@. The arguments: the inbound slots;
-- the inbound connections open now, those that are closing included, as the
-- node counts them; whether the newcomer has @noban@; whether its address is
-- banned; whether it is discouraged; and the candidates for eviction, which
-- are the connections that are not already closing.
admitInbound ::
  EvictionRules -> Int -> Int -> Bool -> Bool -> Bool -> [Candidate k] -> Admission k
admitInbound rules slots count noban banned discouraged cs
  | not noban && banned = DropBanned
  | not noban && count + 1 >= slots && discouraged = DropDiscouraged
  | count >= slots = maybe DropFull AdmitEvicting (selectNodeToEvict rules cs)
  | otherwise = Admit
