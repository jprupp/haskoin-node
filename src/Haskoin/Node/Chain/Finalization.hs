-- |
-- Module      : Haskoin.Node.Chain.Finalization
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- The automatic finalization of Bitcoin Cash Node 29.2.0, the part of it
-- that decides which headers the node takes.
--
-- = What it is
--
-- Bitcoin Cash Node has no low-work headers sync. What it has instead is a
-- rule against deep reorganisations: once a block is ten blocks below the
-- tip of the chain it has validated (@-maxreorgdepth@), and its header has
-- been known for two hours (@-finalizationdelay@), the block is final
-- (@FindBlockToFinalize@, @FinalizeBlockInternal@ of @src\/validation.cpp@).
-- No chain that leaves the chain below a final block is followed, however
-- much work it has, and a header that does is refused with a score of 100
-- (@bad-header-finalization@, in @ContextualCheckBlockHeader@). The delay
-- keeps an attacker from finalizing a block by forking the chain deeper
-- than ten blocks, and no block is final in the first two hours after the
-- node starts.
--
-- = What is here and what is the application's
--
-- The final block moves when the application connects a block
-- (@ConnectTip@), so "Haskoin.Node.Chain" moves it when the application says
-- its tip moved, and refuses the headers. The parking of a block that would
-- reorganise more than one block (@-parkdeepreorg@), and its unparking once
-- its chain has enough more work, decide which blocks to connect, not which
-- headers to take: they belong to the application, as block acceptance does.
--
-- Bitcoin Cash Node keeps the time each header was received in memory, and
-- takes 0 for one loaded from disk. Here the times are kept for each batch
-- of headers, as runs (@Received@), those that come within a second joined,
-- and only for two hours: a header older than that is final as one loaded
-- from disk is.
module Haskoin.Node.Chain.Finalization
  ( FinalizationParams (..),
    finalizationParams,
    Received,
    noneReceived,
    received,
    prune,
    runsAt,
    findBlockToFinalize,
    walkToFinalize,
    Finalizing (..),
    finalizeBlock,
  )
where

import Data.Text (Text)
import Data.Time.Clock (NominalDiffTime, UTCTime, addUTCTime, diffUTCTime)
import Haskoin (BlockHash, BlockHeight, BlockNode (..), ChainFamily (..), Network (..), headerHash)

-- | The settings of the finalization, by their defaults in Bitcoin Cash Node
-- 29.2.0 (@src\/validation.h@).
data FinalizationParams = FinalizationParams
  { -- | @DEFAULT_MAX_REORG_DEPTH@: 10 blocks below the tip
    maxReorgDepth :: !BlockHeight,
    -- | @DEFAULT_MIN_FINALIZATION_DELAY@: two hours, after the start of the
    -- node and after the header was received
    finalizationDelay :: !NominalDiffTime
  }
  deriving stock (Eq, Show)

-- | The finalization of the family of a network: that of Bitcoin Cash Node
-- on Bitcoin Cash, none on Bitcoin, whose node has no such rule.
finalizationParams :: Network -> Maybe FinalizationParams
finalizationParams net = case net.chain of
  BitcoinCash -> Just (FinalizationParams 10 7200)
  Bitcoin -> Nothing

-- | When the headers of the last two hours were received: for each batch,
-- the time, the heights of its first new header and of its last, and the
-- hash of its last. Kept evaluated, spine and entries ('received',
-- 'prune'): the chain keeps it for hours, and a lazy entry held the whole
-- message of headers that it was built from, and a lazy list each list that
-- it was pruned from, some 330 bytes a header that never went.
--
-- A batch that continues the last one and comes within a second of the
-- first batch of its entry joins that entry, which takes the time of the
-- later batch: a node that is told of blocks one at a time, as a store that
-- catches up on announcements is, keeps one entry for a second of them and
-- not one for each block, a few hundred bytes each for two hours. The time
-- of a header is then up to a second later than it was received, and the
-- header is final up to a second later: the cautious side.
newtype Received = Received [Arrival]

-- | A batch of headers, or batches that came within a second, one after the
-- other (t'Received').
data Arrival = Arrival
  { -- | when the first batch of the entry came: no later batch joins it
    -- after a second
    since :: !UTCTime,
    -- | when the last batch came, the time of every header of the entry
    at :: !UTCTime,
    -- | the height of the first header
    from :: !BlockHeight,
    -- | the height and the hash of the last header
    upTo :: !BlockHeight,
    upToHash :: !BlockHash
  }

-- | No header received.
noneReceived :: Received
noneReceived = Received []

-- | New headers were received at a time: the hash of the parent of the first
-- new one, its height, and the node of the last.
received :: UTCTime -> BlockHash -> BlockHeight -> BlockNode -> Received -> Received
received t parent from to (Received rs) = case rs of
  a : rest
    | parent == a.upToHash,
      from == a.upTo + 1,
      t `diffUTCTime` a.since < 1 ->
        put (a {at = t, upTo = to.height, upToHash = headerHash to.header}) rest
  _ -> put (Arrival t t from to.height (headerHash to.header)) rs
  where
    put a rest = a `seq` Received (a : rest)

-- | Forget the batches older than the delay: their headers are final as
-- those loaded from disk are.
prune :: FinalizationParams -> UTCTime -> Received -> Received
prune p now (Received rs) = foldr seq () kept `seq` Received kept
  where
    kept = [r | r <- rs, p.finalizationDelay `addUTCTime` r.at > now]

-- | The batches whose heights cover a height, the oldest first: the header
-- at that height was received at the time of the first one whose last
-- header descends from it, which the caller checks in the store.
runsAt :: BlockHeight -> Received -> [(UTCTime, BlockHash)]
runsAt h (Received rs) = reverse [(r.at, r.upToHash) | r <- rs, r.from <= h, h <= r.upTo]

-- | @FindBlockToFinalize@, with the clock given: the block to finalize, if
-- any. The arguments: the time now, the time the chain started, the final
-- block, and the candidates, from the ancestor 'maxReorgDepth' below the
-- tip of the application down, each with the time its header was received
-- ('Nothing' for a header loaded from disk or received before the delay).
-- Nothing is final in the first 'finalizationDelay' after the start; then
-- the first candidate whose header is old enough is the one, unless the
-- walk reaches the final block first. The caller may stop the list at the
-- final block or at the first candidate without a time: nothing after
-- either is looked at.
findBlockToFinalize ::
  FinalizationParams -> UTCTime -> UTCTime -> Maybe BlockNode -> [(BlockNode, Maybe UTCTime)] -> Maybe BlockNode
findBlockToFinalize p now started final candidates
  | now < p.finalizationDelay `addUTCTime` started = Nothing
  | otherwise = go candidates
  where
    go [] = Nothing
    go ((c, t) : rest)
      | Just c == final = Nothing
      -- no time: as a header loaded from disk, whose received time is 0
      -- in Bitcoin Cash Node (@GetHeaderReceivedTime@), so old enough
      | maybe True (\r -> now >= p.finalizationDelay `addUTCTime` r) t = Just c
      | otherwise = go rest

-- | @FindBlockToFinalize@ as Bitcoin Cash Node runs it, with the clock given
-- and the lookups in the store passed in: the block to finalize, if any,
-- when the tip of the application is the last argument (@pindexNew@).
--
-- Its steps are the node's, in its order: nothing below a tip of height
-- 'maxReorgDepth' (@GetAncestor@ of a negative height is null); nothing in
-- the first 'finalizationDelay' after the start; then, from the ancestor
-- 'maxReorgDepth' below the tip, down the parents, the first block whose
-- header is old enough ('Nothing' counts as old: a header loaded from disk
-- has time 0), unless the walk reaches the final block or the genesis block
-- first. The check of the start comes before any lookup, where the node
-- computes the candidate first: neither has an effect, and in the first two
-- hours the walk then costs nothing.
--
-- The walk stops at the first old header, and every header of the chain
-- older than two hours is old, so it is long only when many headers came in
-- the last two hours on a chain started more than two hours ago; the node
-- walks them too. 'findBlockToFinalize' is the same rule over a list of
-- candidates that the caller gathered; this one gathers no more than the
-- node looks at, which is what "Haskoin.Node.Chain" needs: a walk to the
-- genesis block at each tip, with lookups in the store, is what it must
-- avoid. The monad is any: the tests count the lookups in a pure one.
walkToFinalize ::
  (Monad m) =>
  FinalizationParams ->
  -- | the time now
  UTCTime ->
  -- | the time the chain started
  UTCTime ->
  -- | the final block
  Maybe BlockNode ->
  -- | the ancestor of a node at a height
  (BlockHeight -> BlockNode -> m (Maybe BlockNode)) ->
  -- | the parent of a node
  (BlockNode -> m (Maybe BlockNode)) ->
  -- | when the header of a node was received, if in the last two hours
  (BlockNode -> m (Maybe UTCTime)) ->
  -- | the tip of the application
  BlockNode ->
  m (Maybe BlockNode)
walkToFinalize p now started final ancestor parent receivedAt tip
  | tip.height < p.maxReorgDepth = return Nothing
  | now < p.finalizationDelay `addUTCTime` started = return Nothing
  | otherwise = ancestor (tip.height - p.maxReorgDepth) tip >>= go
  where
    go Nothing = return Nothing
    go (Just c)
      | Just c == final = return Nothing
      | otherwise =
          -- no time is old enough, as in 'findBlockToFinalize'
          receivedAt c >>= \t ->
            if maybe True (\r -> now >= p.finalizationDelay `addUTCTime` r) t
              then return (Just c)
              else parent c >>= go

-- | What 'finalizeBlock' decides.
data Finalizing
  = -- | the block becomes the final block
    Finalize !BlockNode
  | -- | the block is final already: it is the final block or below it
    AlreadyFinal
  | -- | the block may not be final, for this reason of Bitcoin Cash Node
    Refused !Text
  deriving stock (Eq, Show)

-- | @FinalizeBlockInternal@, given what the store says of the block: whether
-- it is marked invalid (@finalize-invalid-block@), whether it is on the
-- chain of the final block, below or above it (@AreOnTheSameFork@,
-- otherwise @bad-fork-prior-finalized@), and whether it is final already.
finalizeBlock :: BlockNode -> Bool -> Bool -> Bool -> Finalizing
finalizeBlock c invalid sameFork already
  | invalid = Refused "finalize-invalid-block"
  | not sameFork = Refused "bad-fork-prior-finalized"
  | already = AlreadyFinal
  | otherwise = Finalize c
