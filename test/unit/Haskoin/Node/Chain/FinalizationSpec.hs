-- | The automatic finalization of Bitcoin Cash Node, with the clock given.
module Haskoin.Node.Chain.FinalizationSpec (spec) where

import Data.Time.Clock (UTCTime, addUTCTime)
import Data.Time.Clock.POSIX (posixSecondsToUTCTime)
import Haskoin
import Haskoin.Node.Chain.Finalization
import Haskoin.Node.Test (mkHeaders)
import Test.Hspec

net :: Network
net = bchRegTest

-- | A chain of 30 nodes on genesis, with work and heights (skip unused).
nodes :: [BlockNode]
nodes = zipWith node [1 ..] (mkHeaders net 0 net.genesisHeader 1600000000 30)
  where
    node i h = BlockNode {header = h, height = i, work = 2 * fromIntegral i + 2, skip = headerHash h}

at :: Int -> BlockNode
at i = nodes !! (i - 1)

t0 :: UTCTime
t0 = posixSecondsToUTCTime 1700000000

hours :: Double -> UTCTime
hours h = realToFrac (h * 3600) `addUTCTime` t0

params :: FinalizationParams
params = FinalizationParams 10 7200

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
      let r = received (hours 1) 5 (at 9) noneReceived
      map fst (runsAt 7 r) `shouldBe` [hours 1]
      runsAt 10 r `shouldBe` []
      runsAt 4 r `shouldBe` []
      runsAt 7 (prune params (hours 2.9) r) `shouldBe` [(hours 1, at 9)]
      runsAt 7 (prune params (hours 3) r) `shouldBe` []

    it "gives the oldest batch first" $ do
      let r = received (hours 2) 5 (at 12) (received (hours 1) 5 (at 9) noneReceived)
      map fst (runsAt 7 r) `shouldBe` [hours 1, hours 2]
