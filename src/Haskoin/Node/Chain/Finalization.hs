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
-- of headers, as runs (@Received@), and only for two hours: a header older
-- than that is final as one loaded from disk is.
module Haskoin.Node.Chain.Finalization
  ( FinalizationParams (..),
    finalizationParams,
    Received,
    noneReceived,
    received,
    prune,
    runsAt,
    findBlockToFinalize,
    Finalizing (..),
    finalizeBlock,
  )
where

import Data.Text (Text)
import Data.Time.Clock (NominalDiffTime, UTCTime, addUTCTime)
import Haskoin (BlockHeight, BlockNode (..), ChainFamily (..), Network (..))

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
-- the time, the height of its first new header and the node of its last.
newtype Received = Received [(UTCTime, BlockHeight, BlockNode)]

-- | No header received.
noneReceived :: Received
noneReceived = Received []

-- | New headers were received at a time, from a height up to a node.
received :: UTCTime -> BlockHeight -> BlockNode -> Received -> Received
received t from to (Received rs) = Received ((t, from, to) : rs)

-- | Forget the batches older than the delay: their headers are final as
-- those loaded from disk are.
prune :: FinalizationParams -> UTCTime -> Received -> Received
prune p now (Received rs) = Received [r | r@(t, _, _) <- rs, p.finalizationDelay `addUTCTime` t > now]

-- | The batches whose heights cover a height, the oldest first: the header
-- at that height was received at the time of the first one whose last node
-- descends from it, which the caller checks in the store.
runsAt :: BlockHeight -> Received -> [(UTCTime, BlockNode)]
runsAt h (Received rs) = reverse [(t, to) | (t, from, to) <- rs, from <= h, h <= to.height]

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
      | maybe True (\r -> now >= p.finalizationDelay `addUTCTime` r) t = Just c
      | otherwise = go rest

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
