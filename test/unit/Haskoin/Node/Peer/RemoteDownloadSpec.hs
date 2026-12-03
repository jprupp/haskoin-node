-- | The block download of the model of a peer ("Haskoin.Node.Peer.Remote"):
-- the node at the other end downloads blocks from this node too, in the
-- passes of @SendMessages@ between the blocks of a @getdata@ of this node,
-- which it serves one pass at a time. It finds the fork of the best block
-- of this node, as this node announced it, with its tip, by bisection, and
-- reads the window after it (@ancestorOf@): Bitcoin Cash Node always, and
-- Bitcoin Core when the block announced is not the best header. The facts
-- of the model do not hold those ancestors; the model must answer them,
-- and judge every message.
module Haskoin.Node.Peer.RemoteDownloadSpec (spec) where

import Control.Monad (forM_)
import Data.Map.Strict qualified as Map
import Haskoin
import Haskoin.Node
import Haskoin.Node.Peer.Remote
import Haskoin.Node.Test (fullNodeServices, mkHeaders, nowTimestamp, withTestDB, withTestLogger)
import NQE (withPublisher)
import Test.Hspec

spec :: Spec
spec = describe "Haskoin.Node.Peer.Remote block download" $
  forM_ [btcRegTest, bchRegTest] $ \net ->
    forM_ [(True, "opened by this node"), (False, "opened by the peer")] $ \(weOpened, how) ->
      it (unwords ["judges the messages after the announcement of a block below the best header on", net.name <> ",", how]) $
        withTestDB $ \db -> withTestLogger $ \logger -> withPublisher $ \pub ->
          withChain (ChainConfig db Nothing net pub 600 logger) $ \chain -> do
            t <- subtract 100000 <$> nowTimestamp
            let hs = mkHeaders net 1 net.genesisHeader t 30
            chainCheckHeaders chain hs >>= chainCommitHeaders chain
            best <- chainGetBest chain
            own <- chainLocator chain best
            up <- chainGetBlock chain best.header.prev >>= maybe (return []) (chainLocator chain)
            let facts =
                  Facts
                    { now = fromIntegral t * 1000000,
                      best = best,
                      known = Map.empty,
                      locators = Map.fromList [(headerHash best.header, own), (best.header.prev, up)]
                    }
                -- this node serves blocks, so the node at the other end
                -- downloads from it
                ver = (buildVersion net 1 30 zero zero 0) {services = fullNodeServices net, relay = True}
                r0 = newRemoteOf weOpened net mempty AddrIPv4 False 0 7
                r1 = foldl' (\r m -> snd (judge facts m r)) r0 [MVersion ver, MVerAck]
                r2 = learnVersion ver r1
                block i = (headerHash (hs !! i)).get
                messages =
                  [ MInv (Inv [InvVector InvBlock (block 19)]),
                    MGetData (GetData [InvVector InvBlock (block i) | i <- [4 .. 8]]),
                    MPing (Ping 1),
                    MPing (Ping 2)
                  ]
                (judgements, _) =
                  foldl' (\(js, r) m -> let (j, r') = judge facts m r in (js <> [j], r')) ([], r2) messages
            map judgementText judgements `shouldBe` map (const "the node takes it") messages
  where
    zero = NetworkAddress 0 (inetHostAddress 0 0)
