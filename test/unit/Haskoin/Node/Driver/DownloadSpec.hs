-- | The block download of the machines through the driver
-- ("Haskoin.Node.Driver"): a peer that connected to this node shows a chain
-- with more work than the tip, and the machine asks it for the blocks after
-- the last block both have, sixteen at most, oldest first
-- (@FindNextBlockToDownload@ of both nodes). The machine finds them with
-- @ancestorOf@ of its environment, at any height under the best block of
-- the peer, and the fork with the tip by bisection: the driver must have
-- gathered every one of them, or the step raises.
module Haskoin.Node.Driver.DownloadSpec (spec) where

import Control.Monad (foldM, forM_)
import Data.IORef
import Data.Word (Word32)
import Data.Set qualified as Set
import Data.Time.Clock.POSIX (getPOSIXTime)
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node
import Haskoin.Node.Driver
import Haskoin.Node.Test
import NQE (withPublisher)
import Test.Hspec

spec :: Spec
spec = describe "Haskoin.Node.Driver block download" $
  forM_ [btcRegTest, bchRegTest] $ \net -> describe net.name $ do
    it "asks a peer that sends the headers of a longer chain for the blocks after the tip" $
      withLocal net $ \n -> do
        n.store (take 30 n.main)
        n.tipAt (take 30 n.main)
        s <- n.connect
        (s1, _) <- n.feed s [InMessage (headersMessage (take 30 (drop 30 n.main)))]
        (_, out) <- n.feed s1 [InTick]
        asked out `shouldBe` heights n.main [31 .. 46]
    it "asks a peer that announces a longer chain whose headers it has for the blocks after the tip" $
      withLocal net $ \n -> do
        n.store (take 60 n.main)
        n.tipAt (take 30 n.main)
        s <- n.connect
        (_, out) <- n.feed s [InMessage (blockInv (n.main !! 59)), InTick]
        asked out `shouldBe` heights n.main [31 .. 46]
    -- the fork of the two chains is at height 20, below the tip at 40
    it "asks a peer on another branch with more work for the blocks after the fork" $
      withLocal net $ \n -> do
        let fork = mkHeaders net 2 (n.main !! 19) (n.t0 + 50) 40
        n.store (take 40 n.main)
        n.store fork
        n.tipAt (take 40 n.main)
        s <- n.connect
        (_, out) <- n.feed s [InMessage (blockInv (fork !! 39)), InTick]
        asked out `shouldBe` take 16 (map headerHash fork)
    -- Five blocks are asked; the tip then moves to a branch that leaves the
    -- chain at height 25, while the peer announces sixty: the download goes
    -- on from the last block in common it kept, at 30.
    it "goes on after a reorganisation of the tip while blocks are in flight" $
      withLocal net $ \n -> do
        let fork = mkHeaders net 3 (n.main !! 24) (n.t0 + 50) 8
        n.store (take 60 n.main)
        n.store fork
        n.tipAt (take 30 n.main)
        s <- n.connect
        (s1, out1) <- n.feed s [InMessage (blockInv (n.main !! 34)), InTick]
        asked out1 `shouldBe` heights n.main [31 .. 35]
        n.tipAt (take 25 n.main <> fork)
        (_, out2) <- n.feed s1 [InMessage (blockInv (n.main !! 59)), InTick]
        asked out2 `shouldBe` heights n.main [36 .. 46]
    it "asks nothing of a peer whose best block it lacks, and then the blocks once it has the headers" $
      withLocal net $ \n -> do
        n.store (take 30 n.main)
        n.tipAt (take 30 n.main)
        s <- n.connect
        (s1, out1) <- n.feed s [InMessage (blockInv (n.main !! 39)), InTick]
        asked out1 `shouldBe` []
        -- the headers come from another peer
        n.store (take 10 (drop 30 n.main))
        (_, out2) <- n.feed s1 [InTick]
        asked out2 `shouldBe` heights n.main [31 .. 40]
    -- The step of the announcement reads the window from the store, as far
    -- as the walk of the machine can go: a walk of the skip pointers to the
    -- top of a slice of 32 heights, and its blocks one parent at a time (34
    -- reads). The next steps read them from the memo of the connections.
    it "reads the window of the download once" $
      withLocal net $ \n -> do
        n.store (take 1100 n.main)
        n.tipAt (take 30 n.main)
        s <- n.connect
        writeIORef n.readCount 0
        (s2, out) <- n.feed s [InMessage (blockInv (n.main !! 1099)), InTick]
        first <- readIORef n.readCount
        asked out `shouldBe` heights n.main [31 .. 46]
        writeIORef n.readCount 0
        _ <- n.feed s2 [InTick, InMessage (MPing (Ping 3)), InTick]
        later <- readIORef n.readCount
        (first > 0, first <= 40, later) `shouldBe` (True, True, 0)
    -- A store's application has the data of the blocks that a peer sends,
    -- and its tip stays behind until it takes them, as a store's does while
    -- it syncs. The step of a @block@ message reads the block and its
    -- parent, and not the window of the download: the machines do not take
    -- the block of a @block@ message for a best block of the peer. When
    -- they did, each step read the 1024 blocks after the tip and asked the
    -- application for their status, and a store synced ten times slower.
    it "reads a few headers and statuses for each block that the peer sends" $
      withLocal net $ \n -> do
        n.store (take 1100 n.main)
        n.have (take 1100 n.main)
        s <- n.connect
        writeIORef n.readCount 0
        writeIORef n.statusCount 0
        let blocks = [MBlock (Block h []) | h <- take 1000 n.main]
        _ <- foldM (\s' m -> fst <$> n.feed s' [InMessage m]) s blocks
        reads' <- readIORef n.readCount
        statuses <- readIORef n.statusCount
        (reads' <= 8 * 1000, statuses <= 8 * 1000) `shouldBe` (True, True)
  where
    asked out = [BlockHash iv.invHash | OutMessage (MGetData (GetData ivs)) <- out, iv <- ivs]
    heights hs ns = [headerHash (hs !! (k - 1)) | k <- ns :: [Int]]
    blockInv h = MInv (Inv [InvVector InvBlock (headerHash h).get])

-- | A node with a store of headers, an application whose tip and blocks a
-- spec sets, and a connection from a peer.
data Local = Local
  { -- | headers after the genesis block, the first at height 1
    main :: ![BlockHeader],
    -- | the time of the first of them
    t0 :: !Word32,
    -- | add headers to the store
    store :: [BlockHeader] -> IO (),
    -- | the chain of the application, after the genesis block: its blocks
    -- have their data, and the last is the tip
    tipAt :: [BlockHeader] -> IO (),
    -- | the connection, after the handshake
    connect :: IO Session,
    feed :: Session -> [In] -> IO (Session, [Outgoing]),
    -- | the data of blocks, which the application has without taking them
    -- as its tip
    have :: [BlockHeader] -> IO (),
    -- | reads of the store: headers and walks to an ancestor
    readCount :: !(IORef Int),
    -- | the statuses of blocks asked of the application
    statusCount :: !(IORef Int)
  }

withLocal :: Network -> (Local -> IO a) -> IO a
withLocal net f =
  withTestDB $ \db -> withTestLogger $ \logger -> withPublisher $ \pub ->
    withChain (ChainConfig db Nothing net pub 600 logger) $ \chain -> do
      -- old blocks: the machines do not fetch them directly on their headers
      t <- subtract 200000 <$> nowTimestamp
      let chainHs = mkHeaders net 1 net.genesisHeader t 1100
          genesis = headerHash net.genesisHeader
      tipRef <- newIORef genesis
      haveRef <- newIORef (Set.singleton genesis)
      counter <- newIORef (0 :: Int)
      statuses <- newIORef (0 :: Int)
      shared <- newShared
      now <- getPOSIXTime
      let bump = modifyIORef' counter (+ 1)
          backend =
            Backend
              { net = net,
                best = chainGetBest chain,
                header = \h -> bump >> chainGetBlock chain h,
                ancestor = \h bn -> bump >> chainGetAncestor chain h bn,
                locator = chainLocator chain,
                checkHeaders = chainCheckHeaders chain,
                commitHeaders = chainCommitHeaders chain,
                newLowWork = chainNewHeadersSync chain,
                encrypted = False,
                application =
                  ApplicationFor $ \_ ->
                    (nullApplication net)
                      { tip = readIORef tipRef,
                        blockStatus = \h -> do
                          modifyIORef' statuses (+ 1)
                          have <- readIORef haveRef
                          return (if Set.member h have then P.HaveData else P.HeaderOnly)
                      },
                ownNonce = const (return False),
                addresses = return [],
                shared = shared,
                clock = getPOSIXTime
              }
          fed = feedWith backend
          opened = do
            ver <- remoteVersion net (fullNodeServices net) 42
            let hello = [InMessage (MVersion ver), InMessage MVerAck, InTick]
            fst <$> fed (openSession backend RoleInbound AddrIPv4 False (floor (now * 1000000)) 1) hello
      f
        Local
          { main = chainHs,
            t0 = t,
            store = \hs -> chainCheckHeaders chain hs >>= chainCommitHeaders chain,
            tipAt = \hs -> do
              modifyIORef' haveRef (Set.union (Set.fromList (map headerHash hs)))
              writeIORef tipRef (maybe genesis headerHash (lastOf hs)),
            have = modifyIORef' haveRef . Set.union . Set.fromList . map headerHash,
            connect = opened,
            feed = fed,
            readCount = counter,
            statusCount = statuses
          }
  where
    lastOf hs = case reverse hs of
      h : _ -> Just h
      [] -> Nothing

feedWith :: Backend -> Session -> [In] -> IO (Session, [Outgoing])
feedWith b = go
  where
    go s0 = foldM one (s0, [])
    one (s, out) i = do
      (s', st) <- advance b 0 s i
      (s'', more) <- go s' st.more
      return (s'', out <> st.out <> more)
