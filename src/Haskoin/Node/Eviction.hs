{-# LANGUAGE CPP #-}
#ifdef LIQUID
{-# OPTIONS_GHC -fplugin=LiquidHaskell #-}
#endif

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
-- with the tests of the node (@net_peer_eviction_tests.cpp@) and proved never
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
module Haskoin.Node.Eviction
  ( -- * Candidates
    Candidate (..),
    EvictionRules (..),
    Disadvantaged (..),
    disadvantaged,

    -- * Selection
    selectNodeToEvict,
    protectByRatio,
    youngestOfLargestGroup,
    evictable,
    enoughToEvict,

    -- * Slots
    ConnectionLimits (..),
    connectionLimits,
    maxOutboundFullRelay,
    maxBlockRelayOnly,
    maxFeeler,
    defaultMaxConnections,
    Admission (..),
    admitInbound,
  )
where

import Data.Int (Int64)
import Data.List (sortBy)
-- for the measure isJust of Liquid Haskell, which the refinements use
import Data.Maybe ()
import Data.Map.Strict qualified as Map
import Data.Word (Word64)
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
--
-- Liquid Haskell is told that 'sortBy' keeps the length of a list: it
-- returns a permutation of it, as its documentation says.
{-@ assume sortBy :: (a -> a -> Ordering) -> xs : [a] -> {v : [a] | len v == len xs} @-}
{-@ sortLess :: Less a -> xs : [a] -> {v : [a] | len v == len xs} @-}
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
{-@ measure evictable @-}
evictable :: Candidate k -> Bool
evictable Candidate {noBan = nb, inbound = i} = i && not nb

-- | The candidates that 'evictable' allows, in order: @filter evictable@,
-- with what it keeps stated for Liquid Haskell.
{-@ keepEvictable :: cs : [Candidate k] -> {v : [{c : Candidate k | evictable c}] | len v <= len cs} @-}
keepEvictable :: [Candidate k] -> [Candidate k]
keepEvictable [] = []
keepEvictable (c : cs)
  | evictable c = c : keepEvictable cs
  | otherwise = keepEvictable cs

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
--
-- It removes at most @k@ elements and adds none.
{-@ eraseLastK :: Less a -> k : Int -> (a -> Bool) -> xs : [a]
               -> {v : [a] | len v <= len xs && len xs - (if k <= 0 then 0 else k) <= len v} @-}
eraseLastK :: Less a -> Int -> (a -> Bool) -> [a] -> [a]
eraseLastK lt k p xs =
  let sorted = sortLess lt xs
      n = length sorted
      erase = max 0 (min k n)
   in case splitAt (n - erase) sorted of
        (front, back) -> front ++ filter (not . p) back

-- | Protect half of the candidates: up to a quarter for being of this
-- machine or of a disadvantaged network, the fewest first, and the rest for
-- their uptime. What is left are the candidates still open to eviction
-- (@ProtectEvictionCandidatesByRatio@ of Bitcoin Core).
protectByRatio :: [Candidate k] -> [Candidate k]
protectByRatio = protectByRatioOn id

-- | 'protectByRatio' of anything that has a candidate. Being polymorphic,
-- it can only return elements that it was given: whatever is true of each
-- of them is true of what is left. Liquid Haskell proves that it leaves at
-- least one of a list that is not empty.
{-@ protectByRatioOn :: (a -> Candidate k) -> xs : [a]
                     -> {v : [a] | len v <= len xs && (len xs > 0 => len v > 0)} @-}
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
   in case rounds view byNetwork initial groups0 cs0 0 of
        Protected cs1 done ->
          eraseLastK (\a b -> reverseConnected (view a) (view b)) (total - done) (const True) cs1

-- | What the rounds of 'protectByRatioOn' leave, and how many they
-- protected.
data Protected a = Protected ![a] !Int

{-@ data Protected a = Protected {protectedLeft :: [a], protectedCount :: Nat} @-}

-- | One pass of 'protectByRatioOn' over the groups: the groups with what is
-- left of their counts, the candidates left, how many are protected, and
-- whether the pass protected any.
data Pass a = Pass ![(Group, Int)] ![a] !Int !Bool

{-@ data Pass a = Pass {passGroups :: [(Group, Int)], passLeft :: [a], passCount :: Nat, passProgress :: Bool} @-}

-- | The loop of the node: each pass protects a share of each group that
-- still has peers. The fuel is the number of candidates: a pass that goes
-- on protects at least one of them.
--
-- The candidates protected and those left add up to those given. The count
-- stays below twice the limit: a pass stops once it reaches the limit, and
-- goes past it by less than the share of one group, which is at most the
-- limit.
{-@ rounds :: (a -> Candidate k) -> limit : Nat -> fuel : Int -> [(Group, Int)] -> cs : [a] -> done : Nat
           -> {p : Protected a | protectedCount p + len (protectedLeft p) == done + len cs
                                 && (protectedCount p == done || protectedCount p < 2 * limit)}
           / [fuel] @-}
rounds :: (a -> Candidate k) -> Int -> Int -> [(Group, Int)] -> [a] -> Int -> Protected a
rounds view limit fuel groups cs done
  | fuel <= 0 || done >= limit || live == 0 = Protected cs done
  | otherwise =
      let perGroup = max ((limit - done) `div` live) 1
       in case pass view limit perGroup groups cs done of
            Pass groups' cs' done' progress
              | progress -> rounds view limit (fuel - 1) groups' cs' done'
              | otherwise -> Protected cs' done'
  where
    live = length (filter ((/= 0) . snd) groups)

-- | One pass over the groups, which ends early once enough are protected.
{-@ pass :: (a -> Candidate k) -> limit : Int -> perGroup : {v : Int | v >= 1} -> gs : [(Group, Int)]
         -> cs : [a] -> done : {v : Nat | v < limit}
         -> {p : Pass a | passCount p + len (passLeft p) == done + len cs && passCount p < limit + perGroup}
         / [len gs] @-}
pass :: (a -> Candidate k) -> Int -> Int -> [(Group, Int)] -> [a] -> Int -> Pass a
pass _ _ _ [] cs done = Pass [] cs done False
pass view limit perGroup ((g, count) : rest) cs done
  | count == 0 = again count cs done False
  | delta == 0 = again count cs' done False
  | done + delta >= limit = Pass ((g, count) : rest) cs' (done + delta) True
  | otherwise = again (count - delta) cs' (done + delta) True
  where
    cs' = eraseLastK (\a b -> networkTime g (view a) (view b)) perGroup (inGroup g . view) cs
    delta = length cs - length cs'
    again count' cs'' done' progress = case pass view limit perGroup rest cs'' done' of
      Pass rest' cs''' done'' progress' -> Pass ((g, count') : rest') cs''' done'' (progress || progress')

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
selectNodeToEvict rules cs0 = case selectCandidate rules cs0 of
  Just Candidate {peer = k} -> Just k
  Nothing -> Nothing

-- | How many candidates that 'evictable' allows are enough for 'selectNodeToEvict' to find a peer, whatever they are: one
-- more than the most it protects before the last half (4 + 8 + 4 + 8 + 4
-- on Bitcoin Core, 4 + 8 + 4 + 4 on Bitcoin Cash Node), since half of one
-- candidate, rounded down, is none. Liquid Haskell proves it.
{-@ measure enoughToEvict @-}
{-@ enoughToEvict :: EvictionRules -> Nat @-}
enoughToEvict :: EvictionRules -> Int
enoughToEvict CoreEviction = 29
enoughToEvict BchnEviction = 21

-- | The candidate that 'selectNodeToEvict' names, of those that
-- 'evictable' allows.
selectCandidate :: EvictionRules -> [Candidate k] -> Maybe (Candidate k)
selectCandidate rules cs = selectFrom rules (keepEvictable cs)

-- | The selection of the candidates that 'evictable' allows. Liquid
-- Haskell proves that it names one of them whenever they are at least
-- 'enoughToEvict'; being of them, it is one that 'evictable' allows.
{-@ selectFrom :: rules : EvictionRules -> cs : [{c : Candidate k | evictable c}]
               -> {v : Maybe ({c : Candidate k | evictable c}) | len cs >= enoughToEvict rules => isJust v} @-}
selectFrom :: EvictionRules -> [Candidate k] -> Maybe (Candidate k)
selectFrom rules c1 =
  let c2 = eraseLastK netGroupKeyed 4 (const True) c1
      c3 = eraseLastK reverseMinPing 8 (const True) c2
      c4 = eraseLastK txTime 4 (const True) c3
      c5 = case rules of
        CoreEviction -> eraseLastK blockRelayOnlyTime 8 blockRelayOnly c4
        BchnEviction -> c4
      c6 = eraseLastK blockTime 4 (const True) c5
      c7 = case rules of
        CoreEviction -> protectByRatioOn id c6
        BchnEviction -> eraseLastK reverseConnected (length c6 `div` 2) (const True) c6
   in youngestOn id (preferDiscouraged id c7)
  where
    blockRelayOnly Candidate {relayTxs = r, relevantServices = s} = not r && s

-- | The discouraged candidates alone if there are any, or else all of them.
-- Of anything that has a candidate, so that what is true of each element
-- given is true of each element returned.
{-@ preferDiscouraged :: (a -> Candidate k) -> xs : [a] -> {v : [a] | len xs > 0 => len v > 0} @-}
preferDiscouraged :: (a -> Candidate k) -> [a] -> [a]
preferDiscouraged view cs = case filter (preferred . view) cs of
  [] -> cs
  discouraged -> discouraged
  where
    preferred Candidate {preferEvict = p} = p

-- | The last step of the selection: the first peer, in the order given, of
-- the network group with the most peers, and among groups of one size the
-- one whose first peer connected last. The nodes find it in one pass that
-- compares the size of a group as it grows, which this fold repeats.
youngestOfLargestGroup :: [Candidate k] -> Maybe k
youngestOfLargestGroup cs = case youngestOn id cs of
  Just Candidate {peer = k} -> Just k
  Nothing -> Nothing

-- | 'youngestOfLargestGroup' of anything that has a candidate: one of the
-- elements given, and one whenever any is given. The first element starts
-- the largest group, of one.
{-@ youngestOn :: (a -> Candidate k) -> xs : [a] -> {v : Maybe a | len xs > 0 => isJust v} @-}
youngestOn :: (a -> Candidate k) -> [a] -> Maybe a
youngestOn _ [] = Nothing
youngestOn view (c0 : cs) = Just (pick (foldl visit (start c0) cs))
  where
    start c = case view c of
      Candidate {keyedNetGroup = g, connected = t} -> (Map.singleton g (c, 1), 1 :: Int, t, c)
    visit (groups, most, mostTime, best) c = case view c of
      Candidate {keyedNetGroup = g} -> case Map.lookup g groups of
        Nothing -> grow g c 1 groups most mostTime best
        Just (f, n) -> grow g f (n + 1) groups most mostTime best
    -- the group of the candidate has grown to this size
    grow g first size groups most mostTime best =
      let groups' = Map.insert g (first, size) groups
          groupTime = case view first of Candidate {connected = ft} -> ft
       in if size > most || (size == most && groupTime > mostTime)
            then (groups', size, groupTime, first)
            else (groups', most, mostTime, best)
    pick (_, _, _, best) = best

-- | The slots of a node, from the most connections it may have
-- (@-maxconnections@).
data ConnectionLimits = ConnectionLimits
  { -- | connections that the node opens to relay everything
    -- (@m_max_outbound_full_relay@)
    outboundFullRelay :: !Int,
    -- | connections that the node opens to relay blocks only
    -- (@m_max_outbound_block_relay@)
    outboundBlockRelay :: !Int,
    -- | every connection that the node opens by itself, the feeler included
    -- (@m_max_automatic_outbound@)
    automaticOutbound :: !Int,
    -- | connections that peers open (@m_max_inbound@)
    inboundSlots :: !Int
  }
  deriving stock (Eq, Show)

-- The fields as Liquid Haskell names them, for the refinement of
-- 'connectionLimits'. The record states no invariant: a caller may build
-- any value.
{-@ measure limitsFull :: ConnectionLimits -> Int
      limitsFull (ConnectionLimits f b a i) = f
  @-}
{-@ measure limitsBlocks :: ConnectionLimits -> Int
      limitsBlocks (ConnectionLimits f b a i) = b
  @-}
{-@ measure limitsAutomatic :: ConnectionLimits -> Int
      limitsAutomatic (ConnectionLimits f b a i) = a
  @-}
{-@ measure limitsInbound :: ConnectionLimits -> Int
      limitsInbound (ConnectionLimits f b a i) = i
  @-}

-- | @MAX_OUTBOUND_FULL_RELAY_CONNECTIONS@ of both nodes.
{-@ inline maxOutboundFullRelay @-}
maxOutboundFullRelay :: Int
maxOutboundFullRelay = 8

-- | @MAX_BLOCK_RELAY_ONLY_CONNECTIONS@ of both nodes. Bitcoin Cash Node
-- defines it and counts it in the split, but opens no such connection.
{-@ inline maxBlockRelayOnly @-}
maxBlockRelayOnly :: Int
maxBlockRelayOnly = 2

-- | @MAX_FEELER_CONNECTIONS@ of both nodes.
{-@ inline maxFeeler @-}
maxFeeler :: Int
maxFeeler = 1

-- | @DEFAULT_MAX_PEER_CONNECTIONS@ of both nodes.
defaultMaxConnections :: Int
defaultMaxConnections = 125

-- | Split the most connections a node may have into its slots, as
-- @CConnman::Init@ does (@src\/net.h@ of Bitcoin Core; Bitcoin Cash Node
-- computes the same numbers in @src\/init.cpp@ and @src\/net.cpp@). A
-- negative number counts as zero.
--
-- Liquid Haskell proves that no slot count is negative; that the outbound
-- slots are at most 'maxOutboundFullRelay' and 'maxBlockRelayOnly'; that
-- the automatic outbound slots are those two and the feeler; that the
-- inbound slots and the outbound ones, but for the feeler, never add up to
-- more than the connections allowed; and that there are inbound slots only
-- once the outbound ones are all there.
{-@ connectionLimits :: most : Int
                     -> {v : ConnectionLimits
                        | 0 <= limitsFull v && limitsFull v <= 8
                          && 0 <= limitsBlocks v && limitsBlocks v <= 2
                          && limitsAutomatic v == limitsFull v + limitsBlocks v + 1
                          && 0 <= limitsInbound v
                          && limitsFull v + limitsBlocks v + limitsInbound v <= (if most < 0 then 0 else most)
                          && (limitsInbound v > 0 => (limitsFull v == 8 && limitsBlocks v == 2))} @-}
connectionLimits :: Int -> ConnectionLimits
connectionLimits most =
  let total = max 0 most
      full = min maxOutboundFullRelay total
      blocks = min maxBlockRelayOnly (total - full)
      automatic = full + blocks + maxFeeler
   in ConnectionLimits
        { outboundFullRelay = full,
          outboundBlockRelay = blocks,
          automaticOutbound = automatic,
          inboundSlots = max 0 (total - automatic)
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

-- Which decision an t'Admission' is, for the refinement of 'admitInbound'.
{-@ measure isAdmit :: Admission k -> Bool
      isAdmit (Admit) = true
      isAdmit (AdmitEvicting k) = false
      isAdmit (DropBanned) = false
      isAdmit (DropDiscouraged) = false
      isAdmit (DropFull) = false
  @-}
{-@ measure isAdmitEvicting :: Admission k -> Bool
      isAdmitEvicting (Admit) = false
      isAdmitEvicting (AdmitEvicting k) = true
      isAdmitEvicting (DropBanned) = false
      isAdmitEvicting (DropDiscouraged) = false
      isAdmitEvicting (DropFull) = false
  @-}
{-@ measure isDropBanned :: Admission k -> Bool
      isDropBanned (Admit) = false
      isDropBanned (AdmitEvicting k) = false
      isDropBanned (DropBanned) = true
      isDropBanned (DropDiscouraged) = false
      isDropBanned (DropFull) = false
  @-}

-- | Decide on an accepted connection, in the order of the checks of
-- @CConnman::CreateNodeFromAcceptedSocket@. The arguments: the inbound slots;
-- the inbound connections open now, those that are closing included, as the
-- node counts them; whether the newcomer has @noban@; whether its address is
-- banned; whether it is discouraged; and the candidates for eviction, which
-- are the connections that are not already closing.
--
-- Liquid Haskell proves that a connection is kept without an eviction only
-- while there is a free slot, kept with one only when there is none, and
-- never kept from a banned address unless it has @noban@.
{-@ admitInbound :: EvictionRules -> slots : Int -> count : Int -> noban : Bool -> banned : Bool -> Bool
                 -> [Candidate k]
                 -> {v : Admission k | (isAdmit v => count < slots)
                                       && (isAdmitEvicting v => count >= slots)
                                       && ((banned && not noban) => isDropBanned v)} @-}
admitInbound ::
  EvictionRules -> Int -> Int -> Bool -> Bool -> Bool -> [Candidate k] -> Admission k
admitInbound rules slots count noban banned discouraged cs
  | not noban && banned = DropBanned
  | not noban && count + 1 >= slots && discouraged = DropDiscouraged
  | count >= slots = maybe DropFull AdmitEvicting (selectNodeToEvict rules cs)
  | otherwise = Admit
