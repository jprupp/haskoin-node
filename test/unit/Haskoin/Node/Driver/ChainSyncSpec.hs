-- | The chain-sync check of an outbound peer (@ConsiderEviction@) through
-- the driver ("Haskoin.Node.Driver"): when its timeout fires, the machine
-- sends a @getheaders@ with the locator of the parent of the header it
-- kept, the tip of the node when the timeout started, which may by then be
-- behind the best header or on a branch that the node left. The driver must
-- have gathered that header, its parent and the locator of the parent.
--
-- The node protects every peer it connects to from this check, as the
-- headers are synced by "Haskoin.Node.Chain" ('Haskoin.Node.Driver.seamed'),
-- so the check is turned on here by hand ('unprotected') and its timeout
-- made to fire at once ('expired').
module Haskoin.Node.Driver.ChainSyncSpec (spec) where

import Control.Monad (foldM, forM_)
import Data.Time.Clock.POSIX (getPOSIXTime)
import Haskoin
import Haskoin.Node
import Haskoin.Node.Application.Memory
import Haskoin.Node.Driver
import Haskoin.Node.Test
import NQE (withPublisher)
import Test.Hspec

spec :: Spec
spec = describe "Haskoin.Node.Driver chain sync" $
  forM_ [btcRegTest, bchRegTest] $ \net -> do
    it ("asks a peer that stays behind for the headers after the old tip on " <> net.name) $
      check net $ \commit mainHs _ -> commit (take 5 (drop 30 mainHs))
    it ("asks from the old tip after a reorganisation that leaves it on " <> net.name) $
      check net $ \commit _ forkHs -> commit forkHs

-- | Thirty headers, the tip at the best header; an outbound connection to a
-- peer that announces nothing, whose check arms its timeout with the tip;
-- then the change of the chain, and the timeout fired.
check :: Network -> (([BlockHeader] -> IO ()) -> [BlockHeader] -> [BlockHeader] -> IO ()) -> IO ()
check net change =
  withTestDB $ \db -> withTestLogger $ \logger -> withPublisher $ \pub ->
    withChain (ChainConfig db Nothing net pub 600 logger) $ \chain -> do
      t <- nowTimestamp
      let mainHs = mkHeaders net 1 net.genesisHeader (t - 10000) 60
          forkHs = case drop 19 mainHs of
            fork : _ -> mkHeaders net 2 fork (t - 5000) 30
            [] -> []
          commit hs = chainCheckHeaders chain hs >>= chainCommitHeaders chain
      commit (take 30 mainHs)
      mem <- newMemory net
      shared <- newShared
      now <- getPOSIXTime
      let backend =
            Backend
              { net = net,
                best = chainGetBest chain,
                header = chainGetBlock chain,
                ancestor = chainGetAncestor chain,
                locator = chainLocator chain,
                checkHeaders = chainCheckHeaders chain,
                commitHeaders = chainCommitHeaders chain,
                newLowWork = chainNewHeadersSync chain,
                encrypted = False,
                application = atBest (memoryApplication mem),
                ownNonce = const (return False),
                addresses = return [],
                shared = shared,
                clock = getPOSIXTime
              }
          atBest (ApplicationFor g) =
            ApplicationFor (\m -> (g m) {tip = headerHash . (.header) <$> chainGetBest chain})
          feed s0 = foldM (one backend) (s0, [])
          start = openSession backend RoleOutbound AddrIPv4 False (floor (now * 1000000)) 1
      ver <- remoteVersion net (fullNodeServices net) 42
      (s1, _) <- feed start [InMessage (MVersion ver), InMessage MVerAck]
      -- the timeout starts with the tip of now
      oldTip <- chainGetBest chain
      (s2, _) <- feed (unprotected s1) [InTick]
      change commit mainHs forkHs
      (_, out) <- feed (expired s2) [InTick]
      parent <- chainGetBlock chain oldTip.header.prev >>= maybe (fail "no parent of the old tip") return
      expected <- chainLocator chain parent
      [gh.locator | OutMessage (MGetHeaders gh) <- out] `shouldBe` [expected]
  where
    one b (s, out) i = do
      (s', st) <- advance b 0 s i
      (s'', more) <- foldM (one b) (s', []) st.more
      return (s'', out <> st.out <> more)
