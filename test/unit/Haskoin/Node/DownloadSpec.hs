-- | The block downloader in a whole node, against scripted peers in
-- memory: what reaches the application when blocks come from several peers
-- at once, each on the thread that reads it, some twice and some unasked.
-- The real nodes are in "Haskoin.Node.Download.RegtestSpec".
module Haskoin.Node.DownloadSpec (spec) where

import Control.Concurrent.STM
import Control.Monad (forM_, replicateM_, unless, when)
import Data.IntMap.Strict qualified as IntMap
import Data.List (find, isPrefixOf)
import Haskoin
import Haskoin.Node
import Haskoin.Node qualified as NC (NodeConfig (..))
import Haskoin.Node.Application.Memory
import Haskoin.Node.Download
import Haskoin.Node.Test
import NQE (withPublisher)
import System.Random (randomIO)
import Test.Hspec
import Test.Hspec.QuickCheck (modifyMaxSuccess, prop)
import Test.QuickCheck

spec :: Spec
spec = describe "Block download in memory" $ do
  it "takes the peers that were online before it started" $
    downloadOnce (Peers [Honest, Honest]) 150 True >>= (`shouldBe` (150, 0, True))
  modifyMaxSuccess (const 25) $
    prop "hands every block over once, from peers that send blocks twice and unasked" $
      \peers (Positive extra) -> ioProperty $ do
        let n = 60 + extra `mod` 200
        (count, twice, same) <- downloadOnce peers n False
        return (count === n .&&. twice === 0 .&&. same === True)

-- | How a scripted peer serves.
data Serving
  = -- | each block asked for, once
    Honest
  | -- | each block asked for, twice
    Twice
  | -- | each block asked for, then the block after it, unasked
    Eager
  deriving stock (Eq, Show, Bounded, Enum)

-- | One to four peers, each serving in its own way.
newtype Peers = Peers [Serving]
  deriving stock (Eq, Show)

instance Arbitrary Peers where
  arbitrary = do
    k <- chooseInt (1, 4)
    Peers <$> vectorOf k arbitraryBoundedEnum
  shrink (Peers ps) = [Peers ps' | ps' <- shrinkList (const []) ps, not (null ps')]

-- | Download a chain of so many blocks from the peers into an application
-- that counts what it is handed: the blocks, how many it got twice, and
-- whether they are those of the chain, at their heights. With @first@,
-- the downloader starts once every peer is online.
downloadOnce :: Peers -> Int -> Bool -> IO (Int, Int, Bool)
downloadOnce (Peers kinds) n first = do
  let net = btcRegTest
  now <- nowTimestamp
  let chain = mkBlocks net 7 net.genesisHeader (now - fromIntegral n - 60) n
  blocks <- newTVarIO chain
  stored <- newTVarIO IntMap.empty
  twice <- newTVarIO (0 :: Int)
  mem <- newMemory net
  let addrs = ["10.1.1." <> show i | i <- [1 .. length kinds]]
      connect sa =
        let kind = maybe Honest snd (find ((`isPrefixOf` show sa) . (<> ":") . fst) (zip addrs kinds))
         in memoryConnection net (servingRemote kind blocks)
      keep ht b _ = atomically $ do
        m <- readTVar stored
        when (IntMap.member (fromIntegral ht) m) (modifyTVar' twice (+ 1))
        writeTVar stored (IntMap.insert (fromIntegral ht) (headerHash b.header) m)
  withPublisher $ \pub ->
    withTestNode net addrs connect (\c -> (setTimeout 60 c) {NC.pub = pub, NC.application = memoryApplication mem}) $
      \t -> do
        when first $
          eventually 20 "every peer online" ((== length kinds) . length <$> getPeers t.node.peerMgr)
        let cfg =
              DownloadConfig
                { node = t.node,
                  events = pub,
                  net = net,
                  application = memoryApplication mem,
                  store = keep,
                  workers = 0,
                  downloadParams = params net,
                  startMode = Bulk,
                  logger = Logger {level = LevelError, source = "", push = \_ -> return ()}
                }
        withDownloader cfg $ \_ -> do
          eventually 60 "every block" ((>= n) . IntMap.size <$> readTVarIO stored)
          m <- readTVarIO stored
          k <- readTVarIO twice
          let same = IntMap.elems m == map (headerHash . (.header)) chain
          return (IntMap.size m, k, same)

-- | A peer that completes the handshake, serves the headers of the blocks
-- and the blocks, in its own way.
servingRemote :: Serving -> TVar [Block] -> Remote -> IO ()
servingRemote kind blocks r = do
  v <- remoteVersion r.net (fullNodeServices r.net) =<< randomIO
  remoteSend r (MVersion v)
  let go =
        remoteReceive r >>= \case
          Nothing -> return ()
          Just (MGetData (GetData ivs)) -> do
            bs <- readTVarIO blocks
            let indexed = zip [0 :: Int ..] bs
                wanted iv = find ((== iv.invHash) . (.get) . headerHash . (.header) . snd) indexed
            forM_ ivs $ \iv -> case wanted iv of
              Nothing -> remoteSend r (MNotFound (NotFound [iv]))
              Just (i, b) -> do
                replicateM_ (if kind == Twice then 2 else 1) (remoteSend r (MBlock b))
                unless (kind /= Eager) $
                  forM_ (lookup (i + 1) indexed) (remoteSend r . MBlock)
            go
          Just m -> respondHonestly r blocks m >> go
  go
