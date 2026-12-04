-- | The automatic finalization of Bitcoin Cash Node, with the clock given.
module Haskoin.Node.Chain.FinalizationSpec (spec) where

import Data.Map.Strict qualified as Map
import Data.Time.Clock (UTCTime, addUTCTime)
import Data.Time.Clock.POSIX (posixSecondsToUTCTime)
import Haskoin
import Haskoin.Node.Chain.Finalization
import Haskoin.Node.Test (mkHeaders)
import Test.Hspec
import Test.Hspec.QuickCheck (prop)
import Test.QuickCheck (Gen, choose, elements, forAll, listOf1, oneof)

net :: Network
net = bchRegTest

-- | A chain of 30 nodes on genesis, with work and heights (skip unused).
nodes :: [BlockNode]
nodes = zipWith node [1 ..] (mkHeaders net 0 net.genesisHeader 1600000000 30)
  where
    node i h = BlockNode {header = h, height = i, work = 2 * fromIntegral i + 2, skip = headerHash h}

at :: Int -> BlockNode
at i = nodes !! (i - 1)

hashAt :: Int -> BlockHash
hashAt i = headerHash (at i).header

t0 :: UTCTime
t0 = posixSecondsToUTCTime 1700000000

hours :: Double -> UTCTime
hours h = realToFrac (h * 3600) `addUTCTime` t0

params :: FinalizationParams
params = FinalizationParams 10 7200

-- | The genesis node, then those of 'nodes': a whole chain, by height.
chain :: [BlockNode] -> Map.Map BlockHeight BlockNode
chain ns = Map.fromList [(n.height, n) | n <- genesis : ns]
  where
    genesis = BlockNode {header = net.genesisHeader, height = 0, work = 2, skip = headerHash net.genesisHeader}

-- | 'walkToFinalize' on a chain, with the times of reception by height, in
-- a monad that writes each lookup down: the result and the lookups.
walk ::
  Map.Map BlockHeight BlockNode ->
  Map.Map BlockHeight UTCTime ->
  UTCTime ->
  Maybe BlockNode ->
  BlockNode ->
  ([String], Maybe BlockNode)
walk ch times now final =
  walkToFinalize params now t0 final ancestor parent receivedAt
  where
    ancestor h _ = (["ancestor"], Map.lookup h ch)
    parent c
      | c.height == 0 = (["parent"], Nothing)
      | otherwise = (["parent"], Map.lookup (c.height - 1) ch)
    receivedAt c = (["received"], Map.lookup c.height times)

-- | @FindBlockToFinalize@ of Bitcoin Cash Node 29.2.0 written again as the
-- C++ reads, on a chain given by height (@src/validation.cpp@): the
-- reference that 'walkToFinalize' must equal.
bchnFind :: Map.Map BlockHeight BlockNode -> Map.Map BlockHeight UTCTime -> UTCTime -> Maybe BlockNode -> BlockNode
  -> Maybe BlockNode
bchnFind ch times now final tip
  -- pindexNew->GetAncestor(pindexNew->nHeight - maxreorgdepth)
  | toInteger tip.height - 10 < 0 = Nothing
  -- now < GetStartupTime() + finalizationdelay
  | now < 7200 `addUTCTime` t0 = Nothing
  | otherwise = loop (Map.lookup (tip.height - 10) ch)
  where
    loop Nothing = Nothing
    loop (Just c)
      | Just c == final = Nothing
      -- headerReceivedTime is 0 for a header loaded from disk
      | now >= 7200 `addUTCTime` Map.findWithDefault epoch c.height times = Just c
      | c.height == 0 = Nothing
      | otherwise = loop (Map.lookup (c.height - 1) ch)
    epoch = posixSecondsToUTCTime 0

spec :: Spec
spec = do
  describe "parameters" $ do
    it "are those of Bitcoin Cash Node on Bitcoin Cash, none on Bitcoin" $ do
      finalizationParams bch `shouldBe` Just (FinalizationParams 10 7200)
      finalizationParams btc `shouldBe` Nothing

  describe "findBlockToFinalize" $ do
    let from i = [(at j, Nothing) | j <- [i, i - 1 .. 1]]
    it "finalizes nothing in the first two hours after the start" $ do
      findBlockToFinalize params (hours 1.99) t0 Nothing (from 20) `shouldBe` Nothing
      findBlockToFinalize params (hours 2) t0 Nothing (from 20) `shouldBe` Just (at 20)

    it "takes the first candidate whose header is two hours old" $ do
      let cs = [(at 20, Just (hours 3)), (at 19, Just (hours 2.5)), (at 18, Just (hours 1)), (at 17, Nothing)]
      findBlockToFinalize params (hours 4) t0 Nothing cs `shouldBe` Just (at 18)
      findBlockToFinalize params (hours 4.5) t0 Nothing cs `shouldBe` Just (at 19)
      findBlockToFinalize params (hours 5) t0 Nothing cs `shouldBe` Just (at 20)

    it "stops at the final block" $ do
      let cs = [(at 20, Just (hours 3)), (at 19, Nothing)]
      findBlockToFinalize params (hours 4) t0 (Just (at 19)) cs `shouldBe` Nothing
      findBlockToFinalize params (hours 4) t0 (Just (at 20)) cs `shouldBe` Nothing

    it "finalizes nothing without a candidate" $
      findBlockToFinalize params (hours 10) t0 Nothing [] `shouldBe` Nothing

  describe "walkToFinalize" $ do
    let ch = chain nodes
        node i = Map.findWithDefault (at 1) i ch
        times = Map.fromList [(15, hours 4), (14, hours 3.5), (13, hours 2.9), (12, hours 1)]
    it "takes the first old header from ten below the tip, as Bitcoin Cash Node" $ do
      walk ch times (hours 5) Nothing (at 25)
        `shouldBe` (["ancestor", "received", "parent", "received", "parent", "received"], Just (at 13))
      bchnFind ch times (hours 5) Nothing (at 25) `shouldBe` Just (at 13)

    it "stops at the final block, and passes over one below the old header" $ do
      snd (walk ch times (hours 5) (Just (at 14)) (at 25)) `shouldBe` Nothing
      snd (walk ch times (hours 5) (Just (at 15)) (at 25)) `shouldBe` Nothing
      snd (walk ch times (hours 5) (Just (at 12)) (at 25)) `shouldBe` Just (at 13)

    it "takes a header of no time, as one loaded from disk, and the genesis block ten below the tip" $ do
      snd (walk ch times (hours 5) Nothing (at 21)) `shouldBe` Just (at 11)
      walk ch times (hours 5) Nothing (at 9) `shouldBe` ([], Nothing)
      snd (walk ch times (hours 5) Nothing (at 10)) `shouldBe` Just (node 0)

    it "walks down to the genesis block when every header is new, as the node does" $ do
      let young = Map.fromList [(i, hours 4) | i <- [1 .. 30]]
          (lookups, r) = walk ch young (hours 5) Nothing (at 30)
      r `shouldBe` Just (node 0)
      length (filter (== "received") lookups) `shouldBe` 21

    it "looks nothing up in the first two hours after the start, on 3,000 new headers" $ do
      let big = chain (zipWith mk [1 ..] (mkHeaders net 0 net.genesisHeader 1600000000 3000))
          mk i h = BlockNode {header = h, height = i, work = 2 * fromIntegral i + 2, skip = headerHash h}
          young = Map.fromList [(i, hours 1) | i <- [1 .. 3000]]
          tip = Map.findWithDefault (at 1) 3000 big
      walk big young (hours 1.5) Nothing tip `shouldBe` ([], Nothing)
      -- and, once started for two hours, one lookup when the candidate is old
      fst (walk big Map.empty (hours 2.5) Nothing tip) `shouldBe` ["ancestor", "received"]

    prop "equals the C++ rule of Bitcoin Cash Node, and findBlockToFinalize on every candidate" $
      forAll walkCase $ \(ts, now, finalAt, tipAt) -> do
        let tms = Map.fromList ts
            final = (`Map.lookup` ch) =<< finalAt
            tip = node tipAt
            r = snd (walk ch tms now final tip)
            cands = [(node i, Map.lookup i tms) | tipAt >= 10, i <- [tipAt - 10, tipAt - 11 .. 0]]
        r `shouldBe` bchnFind ch tms now final tip
        r `shouldBe` findBlockToFinalize params now t0 final cands

  describe "finalizeBlock" $ do
    it "refuses a block marked invalid" $
      finalizeBlock (at 5) True True False `shouldBe` Refused "finalize-invalid-block"
    it "refuses a block off the chain of the final block" $
      finalizeBlock (at 5) False False False `shouldBe` Refused "bad-fork-prior-finalized"
    it "keeps a block that is final already" $
      finalizeBlock (at 5) False True True `shouldBe` AlreadyFinal
    it "finalizes the block otherwise" $
      finalizeBlock (at 5) False True False `shouldBe` Finalize (at 5)

  describe "received" $ do
    it "covers the heights of a batch until the delay passes" $ do
      let r = received (hours 1) (hashAt 4) 5 (at 9) noneReceived
      map fst (runsAt 7 r) `shouldBe` [hours 1]
      runsAt 10 r `shouldBe` []
      runsAt 4 r `shouldBe` []
      runsAt 7 (prune params (hours 2.9) r) `shouldBe` [(hours 1, hashAt 9)]
      runsAt 7 (prune params (hours 3) r) `shouldBe` []

    it "gives the oldest batch first" $ do
      let r = received (hours 2) (hashAt 4) 5 (at 12) (received (hours 1) (hashAt 4) 5 (at 9) noneReceived)
      map fst (runsAt 7 r) `shouldBe` [hours 1, hours 2]

    -- the headers of the first batch take the later time: final later
    it "joins a batch that continues the last within a second, at the later time" $ do
      let later = addUTCTime 0.5 (hours 1)
          r = received later (hashAt 9) 10 (at 12) (received (hours 1) (hashAt 4) 5 (at 9) noneReceived)
      runsAt 7 r `shouldBe` [(later, hashAt 12)]
      runsAt 11 r `shouldBe` [(later, hashAt 12)]

    it "keeps apart a batch that comes a second after the first of the last" $ do
      let next = addUTCTime 0.6
          r0 = received (hours 1) (hashAt 4) 5 (at 9) noneReceived
          r1 = received (next (hours 1)) (hashAt 9) 10 (at 11) r0
          r2 = received (next (next (hours 1))) (hashAt 11) 12 (at 13) r1
      runsAt 7 r2 `shouldBe` [(next (hours 1), hashAt 11)]
      runsAt 12 r2 `shouldBe` [(next (next (hours 1)), hashAt 13)]

    it "keeps apart a batch that does not continue the last" $ do
      let r = received (hours 1) (hashAt 5) 6 (at 12) (received (hours 1) (hashAt 4) 5 (at 9) noneReceived)
      runsAt 7 r `shouldBe` [(hours 1, hashAt 9), (hours 1, hashAt 12)]

-- | Times of reception for some heights of 'nodes', a time now, a height of
-- the final block, and a height of the tip.
walkCase :: Gen ([(BlockHeight, UTCTime)], UTCTime, Maybe BlockHeight, BlockHeight)
walkCase = do
  ts <- listOf1 ((,) <$> choose (0, 30) <*> (hours <$> choose (0, 6)))
  now <- hours <$> oneof [choose (0, 2.5), choose (2, 8)]
  final <- oneof [pure Nothing, Just <$> choose (0, 30)]
  tip <- elements [0 .. 30]
  return (ts, now, final, tip)
