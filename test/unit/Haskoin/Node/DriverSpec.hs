-- | The seam between the protocol machine of a connection and the rest of
-- the node ("Haskoin.Node.Driver"), driven step by step without a socket:
-- a real chain of headers, an application in memory, and the messages of a
-- scripted peer.
module Haskoin.Node.DriverSpec (spec) where

import Control.Monad (foldM)
import Data.Maybe (listToMaybe)
import Data.Time.Clock.POSIX (getPOSIXTime)
import Haskoin
import Haskoin.Node
import Haskoin.Node.Application.Memory
import Haskoin.Node.Driver
import Haskoin.Node.Test
import NQE (withPublisher)
import Test.Hspec

spec :: Spec
spec = describe "Haskoin.Node.Driver" $ do
  -- Bitcoin Cash Node keeps a pointer to the best block of a peer, whose
  -- status changes as the block is stored. The machine keeps what it saw,
  -- and the driver looks it up again on each step. Here the application
  -- keeps the blocks it is given but has validated none yet (its tip is
  -- the genesis block, which is old), and the best header is another
  -- block: nothing else makes the driver look the block up again. It was
  -- asked for at each tick.
  it "asks Bitcoin Cash Node once for a block that the application took" $
    withSession bchRegTest $ \chain mem feed start -> do
      t <- nowTimestamp
      let bs = mkBlocks bchRegTest 7 bchRegTest.genesisHeader t 2
      b1 <- maybe (fail "no block") return (listToMaybe bs)
      let h1 = headerHash b1.header
          cb = compactBlock (shortIdKind bchRegTest) 1 b1
      chainCheckHeaders chain (map (.header) bs) >>= chainCommitHeaders chain
      ver <- remoteVersion bchRegTest (fullNodeServices bchRegTest) 42
      (s1, _) <- feed start [InMessage (MVersion ver), InMessage MVerAck]
      -- the tip is old: the machine does not take the compact block, keeps
      -- its header as the best block of the peer, and asks for the block
      (s2, asked) <- feed s1 [InMessage (MCompactBlock cb), InTick]
      requests h1 asked `shouldBe` 1
      (s3, _) <- feed s2 [InMessage (MBlock b1)]
      memoryHas mem h1 `shouldReturn` True
      (_, again) <- feed s3 (replicate 5 InTick)
      requests h1 again `shouldBe` 0
  where
    requests h out = length [() | OutMessage (MGetData (GetData ivs)) <- out, iv <- ivs, iv.invHash == h.get]

-- | A session of a connection that the node opened, to a peer of the
-- network, with a chain of headers in a temporary database and an
-- application in memory whose tip stays the genesis block: one that keeps
-- the blocks it is given, and validates them later.
withSession :: Network -> (Chain -> Memory -> Feed -> Session -> IO a) -> IO a
withSession net f =
  withTestDB $ \db -> withTestLogger $ \logger -> withPublisher $ \pub ->
    withChain (ChainConfig db Nothing net pub 600 logger) $ \chain -> do
      mem <- newMemory net
      shared <- newShared
      t <- getPOSIXTime
      let backend = backendOf chain mem shared
      f chain mem (feedWith backend) (openSession backend RoleOutbound AddrIPv4 True (floor (t * 1000000)) 1)
  where
    backendOf chain mem shared =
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
          application = lagging (memoryApplication mem),
          ownNonce = const (return False),
          addresses = return [],
          shared = shared,
          clock = getPOSIXTime
        }
    lagging (ApplicationFor g) = ApplicationFor (\m -> (g m) {tip = return (headerHash net.genesisHeader)})

-- | Give inputs to the machine, and those that its steps add, as the
-- thread of a connection does; the session and everything it wrote.
type Feed = Session -> [In] -> IO (Session, [Outgoing])

feedWith :: Backend -> Feed
feedWith b = go
  where
    go s0 = foldM one (s0, [])
    one (s, out) i = do
      (s', st) <- advance b 0 s i
      (s'', more) <- go s' st.more
      return (s'', out <> st.out <> more)
