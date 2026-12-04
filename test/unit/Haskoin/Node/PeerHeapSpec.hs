-- | The heap of a connection does not grow with the messages that it takes
-- ("Haskoin.Node.Peer"): a peer pings the node 40,000 times, and the live
-- heap after the last pong is no larger than after the first 4000. The loop
-- of a connection once ran itself again and then returned, which kept a
-- frame for every message and every tick, for as long as the connection
-- was open.
module Haskoin.Node.PeerHeapSpec (spec) where

import Control.Concurrent.STM
import Control.Monad (forM_, forever)
import Data.Word (Word64)
import GHC.Stats (GCDetails (..), RTSStats (..), getRTSStats)
import Haskoin
import Haskoin.Node
import Haskoin.Node qualified as NC (NodeConfig (..))
import Haskoin.Node.Test
import Network.Socket (SockAddr (..), tupleToHostAddress)
import System.Mem (performMajorGC)
import System.Random (randomIO)
import System.Timeout (timeout)
import NQE (receive)
import Test.Hspec

spec :: Spec
spec = describe "Haskoin.Node a connection" $
  it "keeps the heap flat over 40,000 messages" $ do
    q <- newTQueueIO
    -- how many pings the peer has had answered, and how many it may send
    answered <- newTVarIO (0 :: Int)
    allowed <- newTVarIO (0 :: Int)
    let net = btcRegTest
        cfg c =
          c
            { NC.listen = [\handler -> forever (atomically (readTQueue q) >>= uncurry handler)],
              NC.maxInbound = 4,
              NC.application = ApplicationFor (\_ -> (nullApplication net) {serves = fullNodeServices net})
            }
        script r = do
          v <- remoteVersion net 0 =<< randomIO
          remoteSend r (MVersion v)
          remoteReceiveMatch 10 "the verack of the node" r $ \case
            MVerAck -> Just ()
            _ -> Nothing
          remoteSend r MVerAck
          forM_ [1 :: Word64 ..] $ \n -> do
            atomically (readTVar allowed >>= \a -> check (fromIntegral n <= a))
            remoteSend r (MPing (Ping n))
            remoteReceiveMatch 10 "a pong" r $ \case
              MPong (Pong m) | m == n -> Just ()
              _ -> Nothing
            atomically (writeTVar answered (fromIntegral n))
        upTo n = do
          atomically (writeTVar allowed n)
          eventually 120 ("the pong of ping " <> show n) ((>= n) <$> readTVarIO answered)
        live = performMajorGC >> ((.gc.gcdetails_live_bytes) <$> getRTSStats)
        address = SockAddrInet 8333 (tupleToHostAddress (11, 2, 1, 1))
    withTestNode net [] withConnection cfg $ \t -> do
      -- the events of the node, which the test reads to keep their queue
      -- off its heap
      let drain = timeout 1000 (receive t.events) >>= maybe (return ()) (const drain)
      atomically (writeTQueue q (address, memoryConnection net script))
      upTo 4000
      drain
      early <- live
      upTo 40000
      drain
      late <- live
      -- 36,000 messages: a leak of 8 bytes a message fails
      (toInteger late - toInteger early) `shouldSatisfy` (< 288 * 1024)
