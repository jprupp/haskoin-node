-- | The model of a peer ("Haskoin.Node.Peer.Remote") on a long-lived
-- connection while this node's best header moves to another branch: the
-- chain-sync check of the machines (@ConsiderEviction@), which asks for the
-- parent of the header it holds, must never run in the model, whose
-- environment knows the best header alone.
module Haskoin.Node.Peer.RemoteChainSyncSpec (spec) where

import Control.Exception (evaluate)
import Control.Monad (forM_, void)
import Data.Map.Strict qualified as Map
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Network.Protocol.BitcoinCashNode.State qualified as BS
import Haskoin.Network.Protocol.BitcoinCore.State qualified as CS
import Haskoin.Node
import Haskoin.Node.Peer.Remote
import Haskoin.Node.Test (fullNodeServices, headersMessage, mkHeaders, nowTimestamp, withTestDB, withTestLogger)
import NQE (withPublisher)
import Test.Hspec

spec :: Spec
spec = describe "Haskoin.Node.Peer.Remote chain sync" $
  forM_ [btcRegTest, bchRegTest] $ \net ->
    forM_ [(True, "opened by this node"), (False, "opened by the peer")] $ \(weOpened, how) ->
      -- Both machines check the chain of an outbound full-relay or
      -- block-relay peer only. The model is the node at the other end: of a
      -- connection that this node opened it is inbound, of one that the peer
      -- opened it is manual (newRemoteOf). Its chain-sync state is never set,
      -- whatever the time, the branch of the best header, or the headers that
      -- this node sends from an old branch.
      it ("never checks the chain of this node on " <> net.name <> ", " <> how) $
        withChainOf net $ \chain -> do
          t <- subtract 100000 <$> nowTimestamp
          let mainHs = mkHeaders net 1 net.genesisHeader t 30
              forkHs = case drop 9 mainHs of
                fork : _ -> mkHeaders net 2 fork (t + 50) 40
                [] -> []
              commit hs = chainCheckHeaders chain hs >>= chainCommitHeaders chain
              factsAt :: Integer -> IO Facts
              factsAt minutes = do
                best <- chainGetBest chain
                own <- chainLocator chain best
                up <- chainGetBlock chain best.header.prev >>= maybe (return []) (chainLocator chain)
                return
                  Facts
                    { now = fromIntegral (minutes * 60 * 1000000),
                      best = best,
                      known = Map.empty,
                      locators = Map.fromList [(headerHash best.header, own), (best.header.prev, up)]
                    }
          commit mainHs
          f0 <- factsAt 0
          let r0 = newRemoteOf weOpened net mempty AddrIPv4 False 0 7
              ver = buildVersion net 1 0 zero zero 0
              r1 = foldl' (\r m -> snd (judge f0 m r)) r0 [MVersion ver, MVerAck]
              r2 = learnVersion ver {services = fullNodeServices net, relay = True} r1
              oldTip = map headerHash (drop 29 mainHs)
          -- a reorganisation of the best header onto the longer branch
          commit forkHs
          fs <- mapM factsAt [21, 23, 45, 90]
          let messages =
                [ MPing (Ping 1),
                  headersMessage (take 1 (drop 29 mainHs)),
                  MInv (Inv [InvVector InvBlock h.get | h <- oldTip]),
                  MPing (Ping 2)
                ]
          final <-
            foldlM' r2 (zip fs messages) $ \r (f, m) -> do
              let (judgement, r') = judge f m r
              void (evaluate (length (show judgement)))
              case r' of
                Remote model -> void (evaluate (length (show (fst (predict f m model)))))
              return r'
          case final of
            Remote model -> do
              let st = modelConnection model
                  setup = modelSetup model
              setup.connectionType `shouldSatisfy` (`elem` [P.Inbound, P.Manual])
              workHeaderOf st `shouldBe` Nothing
  where
    zero = NetworkAddress 0 (inetHostAddress 0 0)
    foldlM' z xs g = foldl' (\acc x -> acc >>= \a -> g a x) (return z) xs

-- | The header that the chain-sync check of the machine holds.
workHeaderOf :: P.Connection n -> Maybe BlockHash
workHeaderOf = \case
  P.CoreConnection _ s -> s.blocks.chainSync.workHeader
  P.BchnConnection _ s -> (.hash) <$> s.blocks.chainSync.workHeader

-- | A chain in a temporary database.
withChainOf :: Network -> (Chain -> IO a) -> IO a
withChainOf net f =
  withTestDB $ \db -> withTestLogger $ \logger -> withPublisher $ \pub ->
    withChain (ChainConfig db Nothing net pub 600 logger) f
