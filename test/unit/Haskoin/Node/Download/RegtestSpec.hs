-- | The block downloader against three real nodes of each implementation
-- in Podman: a regtest chain of 2000 blocks, empty and full, downloaded in
-- bulk mode from all three at once into memory, in any order, while one
-- node is stopped and another frozen; every block compared with the bytes
-- of the node; then tip mode, following new blocks, compact blocks among
-- them. The download is also timed with one, two and three peers. The
-- tests are skipped as those of "Haskoin.Node.RegtestSpec" are.
module Haskoin.Node.Download.RegtestSpec (spec) where

import Control.Concurrent (threadDelay)
import Control.Concurrent.STM
import Control.Monad (forM_, forever, replicateM_, void, when)
import Data.ByteString (ByteString)
import Data.ByteString qualified as B
import Data.ByteString.Char8 qualified as C8
import Data.Char (isHexDigit, isSpace)
import Data.List (intercalate, isInfixOf)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isJust)
import Data.Serialize (encode)
import Data.String (fromString)
import Data.Text qualified as T
import Debug.Trace (traceMarkerIO)
import GHC.Stats (RTSStats (..), getRTSStats, getRTSStatsEnabled)
import Data.Time.Clock (diffUTCTime, getCurrentTime)
import Haskoin
import Haskoin.Node
import Haskoin.Node qualified as NC (NodeConfig (..))
import Haskoin.Node.Application.Memory
import Haskoin.Node.Download
import Haskoin.Node.Test
import Control.Concurrent.Async (withAsync)
import NQE (withPublisher, withSubscription)
import System.Log.FastLogger (fromLogStr)
import Regtest.Podman
import Regtest.Bulk (writeBulkChain)
import System.CPUTime (getCPUTime)
import System.Environment (lookupEnv)
import System.FilePath ((</>))
import System.IO.Temp (withTempDirectory)
import Numeric (showFFloat)
import Text.Read (readMaybe)
import System.IO (hFlush, stdout)
import Test.Hspec

spec :: Spec
spec = do
  skip <- runIO (isJust <$> lookupEnv "HASKOIN_NODE_SKIP_REGTEST")
  usable <- if skip then return (Left "HASKOIN_NODE_SKIP_REGTEST set") else runIO podmanUsable
  case usable of
    Left why -> describe "Regtest download" $ it "runs the nodes in Podman" $ pendingWith why
    Right () -> forM_ [BitcoinCore, BitcoinCashNode] $ \impl -> do
      describe ("Download from " <> implName impl) (downloadTests impl)
      describe ("Bulk download measured from " <> implName impl) (measureTests impl)
      describe ("Interop with " <> implName impl) (interopTests impl)

-- | The height of the chain that the tests mine.
chainLength :: Int
chainLength = 2000

-- | Node 0 with a chain of 'chainLength' blocks, twenty of them full of
-- transactions, and nodes 1 and 2 synced to it.
withChainOfThree :: Impl -> (Container -> IO a) -> IO a
withChainOfThree impl f =
  withContainer impl $ \c -> do
    startNode c 0 []
    let wallet args = cli c 0 ("-rpcwallet=w" : args)
        net = implNet impl
    void $ cli c 0 ["createwallet", "w"]
    addr <- trim <$> wallet ["getnewaddress"]
    void $ mineTo c 0 200 addr
    -- sixty full blocks of ten transactions of 600 outputs each, about
    -- 200 kB, with empty blocks between them, in one command in the
    -- container
    let call = cliCommand 0 <> " -rpcwallet=w "
        quiet = " > /dev/null; "
    void . shell c $
      concat
        [ "J='" <> outputs net 1 600 <> "'; ",
          "for b in $(seq 60); do ",
          "for t in $(seq 10); do " <> call <> "sendmany '' \"$J\"" <> quiet <> "done; ",
          call <> "generatetoaddress 1 " <> addr <> quiet,
          call <> "generatetoaddress $((b % 7)) " <> addr <> quiet,
          "done"
        ]
    height <- read . trim <$> cli c 0 ["getblockcount"]
    void $ mine c 0 (chainLength - height)
    forM_ [1, 2] $ \i -> startNode c i ["-addnode=" <> nodeAddress c 0]
    tip <- trim <$> cli c 0 ["getbestblockhash"]
    forM_ [1, 2] $ \i ->
      waitUntil 180 ("node " <> show i <> " to sync") ((== tip) . trim <$> cli c i ["getbestblockhash"])
    f c

-- | Outputs of 1000 satoshis to so many addresses, as @sendmany@ takes them.
outputs :: Network -> Int -> Int -> String
outputs net k n =
  "{" <> intercalate "," [show (addressOf i) <> ":0.00001" | i <- [1 .. n]] <> "}"
  where
    addressOf i = maybe "" T.unpack (addrToText net (PubKeyAddress (ripemd160 (C8.pack (show (k, i))))))

trim :: String -> String
trim = filter (not . isSpace)

waitUntil :: Double -> String -> IO Bool -> IO ()
waitUntil = eventually

-- | The bytes of every block of node 0 from height 1 to @n@, read in one
-- command in the container.
blocksOfNode :: Container -> Int -> IO [B.ByteString]
blocksOfNode c n = map hexBytes . lines <$> shell c script
  where
    call = cliCommand 0
    script =
      "for h in $(seq 1 "
        <> show n
        <> "); do "
        <> call
        <> " getblock $("
        <> call
        <> " getblockhash $h) 0; done"
    hexBytes = fromMaybe B.empty . decodeHex . T.pack . filter isHexDigit

downloadTests :: Impl -> Spec
downloadTests impl = do
  let net = implNet impl
  it "downloads from three nodes at once, survives one stopped and one frozen, then follows the tip" $
    withChainOfThree impl $ \c -> do
      addrs <- mapM (hostAddress c) [0, 1, 2]
      stored <- newTVarIO Map.empty
      twice <- newTVarIO (0 :: Int)
      let keep ht b _ = do
            -- slow enough that the nodes can be stopped during the download
            threadDelay 3000
            atomically $ do
              m <- readTVar stored
              when (Map.member ht m) (modifyTVar' twice (+ 1))
              writeTVar stored (Map.insert ht (encode b) m)
      mem <- newMemory net
      -- a small budget, so that the download keeps pace with the storing
      -- and the nodes are stopped in the middle of it
      let small = (params net) {bulk = defaultBulk {budget = 64 * 1024}}
      withDownloadNode net addrs (memoryApplication mem) keep small Bulk $ \t dl -> do
        let count = Map.size <$> readTVarIO stored
            arrived = (.handed) <$> downloadStats dl
        waitUntil 120 "a third of the blocks" ((>= chainLength `div` 3) <$> arrived)
        stopNode c 1
        waitUntil 120 "two thirds of the blocks" ((>= 2 * chainLength `div` 3) <$> arrived)
        -- node 2 answers nothing from now on, and keeps its connection: it
        -- withholds what it is asked for
        online <- length <$> getPeers t.node.peerMgr
        freezeNode c 2
        waitUntil 300 "every block" ((>= chainLength) <$> count)
        thawNode c 2
        readTVarIO twice `shouldReturn` 0
        blocks <- readTVarIO stored
        theirs <- blocksOfNode c chainLength
        let ours = [Map.findWithDefault B.empty (fromIntegral h) blocks | h <- [1 .. chainLength]]
            differ = length (filter not (zipWith (==) ours theirs))
        (length theirs, differ) `shouldBe` (chainLength, 0)
        st <- downloadStats dl
        -- the frozen node is dropped if it was asked for a block after it
        -- froze; whether it was depends on the peers' order
        report impl $
          "bulk with a node stopped and one frozen: "
            <> show online
            <> " peers online at the freeze, drops "
            <> show st.dropped
        -- the application builds its chain from what it stored, then
        -- follows the tip
        forM_ ours $ \bytes -> case decodeBlock net bytes of
          Just b -> void (memoryAddBlock mem b)
          Nothing -> expectationFailure "a block that does not decode"
        memoryHeight mem `shouldReturn` fromIntegral chainLength
        setMode dl Tip
        handedBefore <- (.handed) <$> downloadStats dl
        replicateM_ 3 $ do
          _ <- mine c 0 1
          tip <- fromString . trim <$> cli c 0 ["getbestblockhash"]
          waitUntil 60 "the new block in the application" ((== tip) <$> memoryTip mem)
          -- the application tells the node of its new tip
          chainGetBlock t.node.chain tip >>= mapM_ (nodeNewTip t.node . pure . (.header))
        _ <- mine c 0 3
        tip <- fromString . trim <$> cli c 0 ["getbestblockhash"]
        waitUntil 60 "three more blocks in the application" ((== tip) <$> memoryTip mem)
        st2 <- downloadStats dl
        (st2.handed - handedBefore) `shouldBe` 6
        report impl ("tip mode: " <> show st2.rebuilt <> " blocks rebuilt from compact blocks")
  -- The connections that the node opens say version 70016, so Bitcoin Core
  -- offers compact blocks on them, and sends new blocks as compact blocks to
  -- a peer that chose it as high-bandwidth.
  when (impl == BitcoinCore) $
    it "rebuilds the blocks at the tip from compact blocks of Bitcoin Core" $
      withContainer impl $ \c -> do
        startNode c 0 []
        void $ mine c 0 20
        addrs <- mapM (hostAddress c) [0]
        mem <- newMemory net
        let prm = params net
        withDownloadNode net addrs (memoryApplication mem) (\_ _ _ -> return ()) prm Tip $ \t dl -> do
          tip0 <- fromString . trim <$> cli c 0 ["getbestblockhash"]
          waitUntil 60 "the chain in the application" ((== tip0) <$> memoryTip mem)
          chainGetBlock t.node.chain tip0 >>= mapM_ (nodeNewTip t.node . pure . (.header))
          replicateM_ 3 $ do
            _ <- mine c 0 1
            tip <- fromString . trim <$> cli c 0 ["getbestblockhash"]
            waitUntil 60 "the new block in the application" ((== tip) <$> memoryTip mem)
            chainGetBlock t.node.chain tip >>= mapM_ (nodeNewTip t.node . pure . (.header))
          st <- downloadStats dl
          report impl ("tip mode: " <> show st.rebuilt <> " blocks rebuilt from compact blocks")
          st.rebuilt `shouldSatisfy` (> 0)
  -- The downloader of a program that starts it once its peers are
  -- connected and its headers synced: the announcements of the peers are
  -- gone, and only the list of the peer manager says that they are there.
  it "downloads from a quiet peer that connected before the downloader started" $
    withContainer impl $ \c -> do
      startNode c 0 []
      void $ mine c 0 50
      addrs <- mapM (hostAddress c) [0]
      stored <- newTVarIO (0 :: Int)
      mem <- newMemory net
      let keep _ _ _ = atomically (modifyTVar' stored (+ 1))
          -- the headers synced: the peer is online (the events of the
          -- node go to the downloader's publisher, not to the test's)
          first t = void $ waitForBest 60 t ((== 50) . (.height))
      withDownloadNodeAfter first net addrs (memoryApplication mem) keep (params net) Bulk $ \_ dl -> do
        waitUntil 60 "every block" ((>= 50) <$> readTVarIO stored)
        st <- downloadStats dl
        (st.handed, st.dropped) `shouldBe` (50, [])
  -- One peer that announces nothing after its first answer: the downloader
  -- starts with the node, while the headers sync, and learns how far the
  -- peer's chain goes from answers that may come before the chain stored
  -- their headers (more than one message of headers here).
  it "downloads from a quiet peer that it started with, while the headers sync" $
    withContainer impl $ \c -> do
      startNode c 0 []
      void $ mine c 0 2100
      addrs <- mapM (hostAddress c) [0]
      stored <- newTVarIO (0 :: Int)
      mem <- newMemory net
      let keep _ _ _ = atomically (modifyTVar' stored (+ 1))
      withDownloadNode net addrs (memoryApplication mem) keep (params net) Bulk $ \_ dl -> do
        waitUntil 120 "every block" ((>= 2100) <$> readTVarIO stored)
        st <- downloadStats dl
        (st.handed, st.dropped) `shouldBe` (2100, [])

-- | The whole node against a real one of each network: it syncs a chain
-- from node 0 through the header sync of the reference node and the block
-- download at the tip, serves it to node 1, which knows only this node, and
-- passes on the blocks found after; on Bitcoin over the encrypted
-- transport, with compact blocks on the connection it opened. Neither real
-- node bans it or logs that it misbehaved, and nor does it log that of
-- them.
interopTests :: Impl -> Spec
interopTests impl = do
  let net = implNet impl
  it "syncs from one node and serves another, both ways, with nothing against either" $ withContainer impl $ \c -> do
    startNode c 0 []
    let wallet args = cli c 0 ("-rpcwallet=w" : args)
    void $ cli c 0 ["createwallet", "w"]
    addr <- trim <$> wallet ["getnewaddress"]
    void $ mineTo c 0 120 addr
    warnings <- newTVarIO []
    mem <- newMemory net
    listener <- inboundListener c 0
    a0 <- hostAddress c 0
    let capture =
          Logger
            { level = LevelWarn,
              source = "",
              push = \s -> atomically (modifyTVar' warnings (C8.unpack (fromLogStr s) :))
            }
        cfg pub x =
          (setTimeout 600 x)
            { NC.pub = pub,
              NC.application = memoryApplication mem,
              NC.listen = [listener],
              NC.maxInbound = 8,
              NC.v2Transport = True,
              NC.logger = capture
            }
    withPublisher $ \pub ->
      withSubscription pub $ \_ ->
        withTestNode net [a0] withConnection (cfg pub) $ \t -> do
          let dcfg =
                DownloadConfig
                  { node = t.node,
                    events = pub,
                    net = net,
                    application = memoryApplication mem,
                    store = \_ _ _ -> return (),
                    workers = 0,
                    downloadParams = params net,
                    startMode = Tip,
                    logger = capture
                  }
              -- the application tells the node of its new tip
              told = forever $ do
                tip <- memoryTip mem
                chainGetBlock t.node.chain tip >>= mapM_ (nodeNewTip t.node . pure . (.header))
                waitUntil 600 "a new tip" ((/= tip) <$> memoryTip mem)
              tipOf i = fromString . trim <$> cli c i ["getbestblockhash"]
          withDownloader dcfg $ \dl -> withAsync told $ \_ -> do
            tip0 <- tipOf 0
            waitUntil 120 "the chain of node 0 in the application" ((== tip0) <$> memoryTip mem)
            -- node 1 knows only this node
            startNode c 1 []
            void $ cli c 1 ["addnode", inboundAddress 0, "onetry"]
            waitUntil 120 "node 1 to have the chain" ((== tip0) <$> tipOf 1)
            -- blocks found after, with a transaction each, reach both
            replicateM_ 3 $ do
              void $ wallet ["sendtoaddress", addr, "1"]
              threadDelay 1000000
              void $ mine c 0 1
              tip <- tipOf 0
              waitUntil 60 "the new block in the application" ((== tip) <$> memoryTip mem)
              waitUntil 60 "the new block in node 1" ((== tip) <$> tipOf 1)
            st <- downloadStats dl
            report impl ("interop: " <> show st.rebuilt <> " blocks rebuilt from compact blocks")
            when (impl == BitcoinCore) $ do
              forM_ [0, 1] $ \i -> do
                info <- cli c i ["getpeerinfo"]
                info `shouldSatisfy` isInfixOf "\"transport_protocol_type\": \"v2\""
              st.rebuilt `shouldSatisfy` (> 0)
            forM_ [0, 1] $ \i -> do
              banned <- cli c i ["listbanned"]
              filter (not . isSpace) banned `shouldBe` "[]"
              misbehaviourLogged c i `shouldReturn` False
            ws <- readTVarIO warnings
            filter (\w -> any (`isInfixOf` w) ["misbehaved", "Banning", "Discouraging"]) ws `shouldBe` []

-- | What a measurement downloads: so many full blocks, of so many kB, from
-- one peer, then two, up to so many. @HASKOIN_NODE_MEASURE=FULL:KB:PEERS@
-- sets them; the default is small enough for every run of the suite. Each
-- container runs three nodes, so more peers take more containers.
measureSize :: IO (Int, Int, Int)
measureSize =
  lookupEnv "HASKOIN_NODE_MEASURE" >>= \case
    Just s | [(f, ':' : r1)] <- reads s, [(kb, ':' : r2)] <- reads r1, [(k, "")] <- reads r2 -> return (f, kb, k)
    _ -> return (500, 50, 3)

-- | The download of a chain of full blocks ("Regtest.Bulk"), imported by
-- every node, timed with one peer, then two, and so on: blocks and bytes a
-- second, and the CPU time of this process for each block, which depends
-- less than the time on what else the machine runs.
measureTests :: Impl -> Spec
measureTests impl = do
  let net = implNet impl
  it "measures a bulk download of full blocks with more and more peers" $ do
    (full, kb, most) <- measureSize
    dir <- fromMaybe ".stack-work" <$> lookupEnv "HASKOIN_NODE_MEASURE_DIR"
    withTempDirectory dir "bulk" $ \tmp -> do
      let file = tmp </> "chain.dat"
      end <- subtract 600 <$> nowTimestamp
      (height, size) <- writeBulkChain net file end full (kb * 1000)
      report impl $
        unwords ["chain of", show height, "blocks,", show size, "bytes,", show (most :: Int), "peers at most"]
      withBulkNodes impl file height most $ \addrs ->
        forM_ [1 .. most] $ \k -> do
          mem <- newMemory net
          -- the headers first, and only then the downloader, so that the
          -- time is that of the blocks
          let synced t = void (waitForBest 300 t ((>= fromIntegral height) . (.height)))
              none _ _ _ = return ()
          withDownloadNodeAfter synced net (take k addrs) (memoryApplication mem) none (params net) Bulk $
            \_ dl -> do
              start <- getCurrentTime
              cpu0 <- getCPUTime
              rts0 <- rtsNow
              -- the window of the download in the eventlog, with +RTS -l
              traceMarkerIO ("start " <> show k)
              waitUntil 1800 "every block" ((>= height) . (.handed) <$> downloadStats dl)
              traceMarkerIO ("end " <> show k)
              end' <- getCurrentTime
              cpu1 <- getCPUTime
              rts1 <- rtsNow
              st <- downloadStats dl
              let secs = realToFrac (diffUTCTime end' start) :: Double
                  cpu = fromIntegral (cpu1 - cpu0) / 1e12 :: Double
              report impl $
                unwords
                  [ show k,
                    "peer(s):",
                    show (round (fromIntegral st.handed / secs) :: Int),
                    "blocks/s,",
                    showFFloat (Just 1) (fromIntegral st.bytes / secs / 1e6) "",
                    "MB/s,",
                    show (round (cpu * 1e6 / fromIntegral st.handed) :: Int),
                    "us CPU/block,",
                    show st.bytes,
                    "bytes in",
                    show secs,
                    "s"
                  ]
                    <> rtsReport st.bytes rts0 rts1

-- | The bytes allocated, and the CPU time of the collector and of the
-- rest of the program, in nanoseconds, so far; with @+RTS -T@ only.
rtsNow :: IO (Maybe (Integer, Integer, Integer))
rtsNow =
  getRTSStatsEnabled >>= \case
    False -> return Nothing
    True -> do
      r <- getRTSStats
      return (Just (fromIntegral r.allocated_bytes, fromIntegral r.gc_cpu_ns, fromIntegral r.mutator_cpu_ns))

-- | What the program allocated for each byte of block downloaded between
-- two readings of 'rtsNow', and the share of its CPU time spent collecting.
rtsReport :: Int -> Maybe (Integer, Integer, Integer) -> Maybe (Integer, Integer, Integer) -> String
rtsReport bytes (Just (a0, g0, m0)) (Just (a1, g1, m1)) =
  unwords
    [ ",",
      showFFloat (Just 1) (fromIntegral (a1 - a0) / fromIntegral (max 1 bytes) :: Double) "",
      "B allocated/B, GC",
      show (round (100 * fromIntegral (g1 - g0) / fromIntegral (max 1 (g1 - g0 + m1 - m0)) :: Double) :: Int)
        <> "% of CPU"
    ]
rtsReport _ _ _ = ""

-- | Nodes that have imported a chain from a file, as many as asked, three
-- to a container; their addresses for the node under test.
withBulkNodes :: Impl -> FilePath -> Int -> Int -> ([String] -> IO a) -> IO a
withBulkNodes impl file height = go []
  where
    go acc n f
      | n <= 0 = f acc
      | otherwise = withContainer impl $ \c -> do
          let here = [0 .. min 3 n - 1]
              args = ["-loadblock=/data/chain.dat", "-dbcache=32", "-par=1", "-debug=0"]
          void (shell c "mkdir -p /data")
          copyInto c file "/data/chain.dat"
          forM_ here $ \i -> startNode c i args
          forM_ here $ \i ->
            waitUntil 900 ("node " <> show i <> " to import the chain") $
              (>= height) . fromMaybe 0 . readMaybe . trim <$> cli c i ["getblockcount"]
          addrs <- mapM (hostAddress c) here
          go (acc <> addrs) (n - length here) f

-- | Print a line of measurement.
report :: Impl -> String -> IO ()
report impl s = putStrLn ("      [" <> implName impl <> "] " <> s) >> hFlush stdout

-- | A node connected to the given peers, with a downloader that starts in
-- the mode given, the application given, and a function to store blocks in
-- bulk mode.
withDownloadNode ::
  Network ->
  [String] ->
  ApplicationFor ->
  (BlockHeight -> Block -> ByteString -> IO ()) ->
  Params ->
  Mode ->
  (TestNode -> Downloader -> IO a) ->
  IO a
withDownloadNode = withDownloadNodeAfter (const (return ()))

-- | 'withDownloadNode', with an action on the node before the downloader
-- starts.
withDownloadNodeAfter ::
  (TestNode -> IO ()) ->
  Network ->
  [String] ->
  ApplicationFor ->
  (BlockHeight -> Block -> ByteString -> IO ()) ->
  Params ->
  Mode ->
  (TestNode -> Downloader -> IO a) ->
  IO a
withDownloadNodeAfter first net addrs app keep prm mode f =
  -- No subscription of the test to the events of the node: one that is not
  -- read holds every block that the node publishes.
  withPublisher $ \pub ->
    withTestNode net addrs withConnection (\cfg -> (setTimeout 600 cfg) {NC.pub = pub, NC.application = app}) $
      \t -> do
        let cfg =
              DownloadConfig
                { node = t.node,
                  events = pub,
                  net = net,
                  application = app,
                  store = keep,
                  workers = 0,
                  downloadParams = prm,
                  startMode = mode,
                  logger = Logger {level = LevelError, source = "", push = \_ -> return ()}
                }
        first t
        withDownloader cfg (f t)
