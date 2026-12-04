-- | The size of the memo of the connections ("Haskoin.Node.Driver"): each
-- connection keeps what its last step read, so the memo is as large as the
-- working set of a step, whatever the height of the chain, the number of
-- reorganisations and the connections that came and went.
module Haskoin.Node.Driver.MemoSpec (spec) where

import Control.Monad (foldM, forM_)
import Data.IORef
import Data.Set qualified as Set
import Data.Word (Word32)
import Data.Time.Clock.POSIX (getPOSIXTime)
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node
import Haskoin.Node.Driver
import Haskoin.Node.Test
import NQE (withPublisher)
import Test.Hspec
import System.Mem (performMajorGC)
import GHC.Stats (GCDetails (..), RTSStats (..), getRTSStats)

-- | The most entries that the memo of one connection holds in these tests:
-- the blocks of its state, the tip and the best header, a few locators, and
-- the window of the block download of a peer that is ahead, up to 1025
-- heights of a node, an ancestor and a place on the chain each. Bitcoin
-- Cash Node walks it from the last block in common, which may be a window
-- behind the tip; Bitcoin Core from the fork with the tip.
perConnection :: Int
perConnection = 3500

spec :: Spec
spec = describe "Haskoin.Node.Driver memo" $
  forM_ [btcRegTest, bchRegTest] $ \net -> describe net.name $ do
    -- A peer sends 20,000 headers, 2000 a message, and the tip follows 500
    -- behind; another connection only ticks. The memo stays as large
    -- after the last message as after the first.
    it "stays bounded while 20,000 headers come and the tip follows" $
      withHarness net 20000 $ \h -> do
        a <- h.connect 0 RoleInbound
        b <- h.connect 1 RoleOutbound
        let chunks = takeWhile (not . null) (map (\i -> take 2000 (drop (2000 * i) h.headers)) [0 ..])
        sizes <-
          snd
            <$> foldM
              ( \((sa, sb), acc) (i, chunk) -> do
                  sa1 <- h.feed 0 sa [InMessage (headersMessage chunk)]
                  newTip <- h.tipAt (2000 * i + 1500)
                  sa2 <- h.feed 0 sa1 [InNotice (NewTip newTip), InTick, InTick]
                  sb1 <- h.feed 1 sb [InNotice (NewTip newTip), InTick, InTick]
                  size <- memoSize h.shared
                  return ((sa2, sb1), acc <> [size])
              )
              ((a, b), [])
              (zip [0 :: Int ..] chunks)
        length sizes `shouldBe` 10
        all ((== 2) . fst) sizes `shouldBe` True
        maximum (map snd sizes) `shouldSatisfy` (<= 2 * perConnection)
        -- no larger after the last message than after the second
        case map snd (drop 1 sizes) of
          second : rest -> rest `shouldSatisfy` all (<= second + 100)
          [] -> expectationFailure "no sizes"
    -- Eight connections tick with nothing to do, 100,000 steps in all:
    -- the live heap is no larger after them than after the first 10,000. A
    -- step that kept a link to the one before, a summary or a memo written
    -- unevaluated, would grow it by each step.
    it "keeps the heap flat over 100,000 idle steps" $
      withHarness net 300 $ \h -> do
        _ <- h.tipAt 200
        ss <- mapM (\k -> h.connect k (if even k then RoleInbound else RoleOutbound)) [0 .. 7]
        let live = performMajorGC >> ((.gc.gcdetails_live_bytes) <$> getRTSStats)
            rounds ss0 0 = return ss0
            rounds ss0 r = do
              ss1 <- mapM (\(k, s) -> h.feed k s [InTick]) (zip [0 ..] ss0)
              rounds ss1 (r - 1 :: Int)
        s1 <- rounds ss 1250
        early <- live
        s2 <- rounds s1 11250
        late <- live
        length s2 `shouldBe` 8
        -- 90,000 steps: a leak of 3 bytes a step fails
        (toInteger late - toInteger early) `shouldSatisfy` (< 256 * 1024)
    -- Thirty connections open, take some steps and close, while the tip
    -- moves from one branch to the other: only the open ones have a memo.
    it "keeps no memo of a closed connection, across reorganisations" $
      withHarness net 300 $ \h -> do
        let fork = mkHeaders net 9 (h.headers !! 99) (h.t0 + 50) 150
        h.store fork
        kept <- h.connect 0 RoleInbound
        final <-
          foldM
            ( \k0 i -> do
                newTip <- if even i then h.tipAt (200 + i) else h.tipOn fork (100 + i)
                c <- h.connect i (if even i then RoleInbound else RoleOutbound)
                _ <- h.feed i c [InNotice (NewTip newTip), InTick, InMessage (MPing (Ping 1)), InTick]
                h.close i
                h.feed 0 k0 [InNotice (NewTip newTip), InTick]
            )
            kept
            [1 .. 30]
        _ <- h.feed 0 final [InTick]
        (connections, entries) <- memoSize h.shared
        connections `shouldBe` 1
        entries `shouldSatisfy` (<= perConnection)

-- | A store of headers, a chain of them to send or store, an application
-- whose tip a spec moves, and connections by number.
data Harness = Harness
  { headers :: ![BlockHeader],
    t0 :: !Word32,
    shared :: !Shared,
    store :: [BlockHeader] -> IO (),
    -- | the tip at a height of the chain, with its blocks; the headers of
    -- the blocks above the old tip, for the notice
    tipAt :: Int -> IO [BlockHeader],
    -- | the tip at a height of a fork that leaves the chain at height 100
    tipOn :: [BlockHeader] -> Int -> IO [BlockHeader],
    connect :: Int -> Role -> IO Session,
    feed :: Int -> Session -> [In] -> IO Session,
    close :: Int -> IO ()
  }

withHarness :: Network -> Int -> (Harness -> IO a) -> IO a
withHarness net n f =
  withTestDB $ \db -> withTestLogger $ \logger -> withPublisher $ \pub ->
    withChain (ChainConfig db Nothing net pub 600 logger) $ \chain -> do
      t <- subtract 400000 <$> nowTimestamp
      let hs = mkHeaders net 1 net.genesisHeader t n
          genesis = headerHash net.genesisHeader
      tipRef <- newIORef genesis
      haveRef <- newIORef (Set.singleton genesis)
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
                application =
                  ApplicationFor $ \_ ->
                    (nullApplication net)
                      { serves = fullNodeServices net,
                        tip = readIORef tipRef,
                        blockStatus = \h -> do
                          have <- readIORef haveRef
                          return (if Set.member h have then P.HaveData else P.HeaderOnly)
                      },
                ownNonce = const (return False),
                addresses = return [],
                shared = shared,
                clock = getPOSIXTime
              }
          commit xs = chainCheckHeaders chain xs >>= chainCommitHeaders chain
          moveTo path = do
            commit path
            modifyIORef' haveRef (Set.union (Set.fromList (map headerHash path)))
            let top = drop (length path - 1) path
            mapM_ (writeIORef tipRef . headerHash) top
            return top
          -- the inputs, and those that the steps add
          feedAll _ s [] = return s
          feedAll k s (i : is) = do
            (s', st) <- advance backend k s i
            feedAll k s' (st.more <> is)
      ver <- remoteVersion net (fullNodeServices net) 42
      f
        Harness
          { headers = hs,
            t0 = t,
            shared = shared,
            store = commit,
            tipAt = \k -> moveTo (take k hs),
            tipOn = \fork k -> moveTo (take 100 hs <> take (k - 100) fork),
            connect = \k role ->
              feedAll
                k
                (openSession backend role AddrIPv4 False (floor (now * 1000000)) (fromIntegral k + 1))
                [InMessage (MVersion ver), InMessage MVerAck, InTick],
            feed = feedAll,
            close = closeSession backend
          }
