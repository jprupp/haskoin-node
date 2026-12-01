-- | Invariants of modules whose own specs other work is changing, stated as
-- properties in one place: the header store, the timers of a connection
-- and the address book. @docs\/invariants.md@ lists them with the rest.
module Haskoin.Node.InvariantSpec (spec) where

import Control.Exception (try)
import Data.Either (fromRight)
import Data.Maybe (isJust)
import Data.Time.Calendar (fromGregorian)
import Data.Time.Clock (UTCTime (..), addUTCTime)
import Data.Word (Word64)
import Haskoin
import Haskoin.Node (buildVersion)
import Haskoin.Node.Chain.Database
import Haskoin.Node.PeerMgr.Addresses
import Haskoin.Node.PeerMgr.Handshake
import Haskoin.Node.PeerMgr.Lifecycle
import Haskoin.Node.Test
import Test.Hspec
import Test.Hspec.QuickCheck (modifyMaxSuccess, prop)
import Test.QuickCheck
import Test.QuickCheck.Monadic (assert, monadicIO, run)

net :: Network
net = btcRegTest

spec :: Spec
spec = do
  describe "the header store" $ do
    it "throws MissingBestBlock, and no error call, when it has no best header" $
      withTestDB $ \db -> do
        r <- try (runHeaders ChainDB {db, cf = Nothing} getBestBlockHeader)
        fmap (.height) r `shouldBe` Left MissingBestBlock
    modifyMaxSuccess (const 10) $
      prop "stores each header one above its parent, with more work, and the best with the most" $
        forAll (choose (1, 12)) $ \n -> forAll (choose (0, n)) $ \at' -> forAll (choose (1, 12)) $ \m ->
          monadicIO $ do
            ok <- run . withTestDB $ \db -> do
              let c = ChainDB {db, cf = Nothing}
                  main = mkHeaders net 1 net.genesisHeader 1700000000 n
                  forkParent = if at' == 0 then net.genesisHeader else main !! (at' - 1)
                  fork = mkHeaders net 2 forkParent 1700000000 m
              initChainDB net c
              a <- runHeaders c (connectBlocks net 1800000000 main)
              b <- runHeaders c (connectBlocks net 1800000000 fork)
              let nodes = fromRight [] a <> fromRight [] b
              parents <- mapM (\bn -> runHeaders c (getBlockHeader bn.header.prev)) nodes
              best <- runHeaders c getBestBlockHeader
              let linked = and (zipWith follows nodes parents)
                  follows bn = maybe False (\p -> bn.height == p.height + 1 && bn.work > p.work)
              return (length nodes == n + m && linked && all ((<= best.work) . (.work)) nodes)
            assert ok
    modifyMaxSuccess (const 10) $
      prop "builds locators whose heights strictly decrease to genesis" $
        forAll (choose (1, 40)) $ \n -> monadicIO $ do
          hs <- run . withTestDB $ \db -> do
            let c = ChainDB {db, cf = Nothing}
            initChainDB net c
            _ <- runHeaders c (connectBlocks net 1800000000 (mkHeaders net 1 net.genesisHeader 1700000000 n))
            best <- runHeaders c getBestBlockHeader
            loc <- runHeaders c (blockLocatorNodes best)
            return (map (.height) (fromRight [] loc), best.height)
          let (heights, top) = hs
          assert (take 1 heights == [top])
          assert (and (zipWith (>) heights (drop 1 heights)))
          assert (drop (length heights - 1) heights == [0])

  describe "the timers of a connection" $ do
    prop "never moves the times of a connection backwards, whatever order its inputs come in" $
      \(ins :: [Input]) ->
        let steps = scanl (\st (Input i) -> fst (stepPeer limits i st)) (newPeerState t0) ins
            heard = map (.lastHeard) steps
         in conjoin
              [ counterexample "last heard" (and (zipWith (<=) heard (drop 1 heard))),
                counterexample "connected" (all ((== t0) . (.connected)) steps)
              ]
    prop "records no negative round trip" $
      \(ins :: [Input]) ->
        let st = foldl' (\s i -> fst (stepPeer limits i s)) (newPeerState t0) (online <> ins')
            ins' = [i | Input i <- ins]
         in counterexample (show st.pings) (all (>= 0) st.pings)

  describe "the address book" $
    prop "hands out an address whenever one can be tried, whatever the random number" $
      \(r :: Word64) (NonEmpty addrs) ->
        let book = foldr (addAddress Discovered) emptyBook (addrs :: [Int])
         in isJust (takeAddress t0 r (const True) book)

t0 :: UTCTime
t0 = UTCTime (fromGregorian 2026 1 1) 0

limits :: Limits
limits = Limits {timeout = 10, maxLife = Just 100}

version :: Version
version = buildVersion net 7 0 (zeroAddress nodeNetwork) (zeroAddress 0) 0

online :: [PeerInput]
online = [GotHandshake t0 (GotVersion version), GotHandshake t0 GotVerAck]

-- | A random input, at a time of the first 200 seconds, in no order: the
-- threads that stamp them can be overtaken by one another.
newtype Input = Input PeerInput
  deriving stock (Show)

instance Arbitrary Input where
  arbitrary =
    Input
      <$> oneof
        [ Heard <$> time,
          GotHandshake <$> time <*> elements [GotVersion version, GotVerAck],
          GotPong <$> time <*> nonce,
          Tick <$> time <*> nonce
        ]
    where
      time = (\s -> realToFrac (s :: Double) `addUTCTime` t0) <$> choose (0, 200)
      nonce = chooseBoundedIntegral (1, 3)
