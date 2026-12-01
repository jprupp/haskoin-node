-- | The framing of the messages of a peer that connected to the node, which
-- the protocol machine judges ('Haskoin.Node.Peer' reads them with its
-- @frameConduit@): a payload too large is refused from its header alone.
--
-- The connections that the node opens read their messages with another
-- conduit, which "Haskoin.Node.PeerSpec" tests in the same way. Neither can
-- be checked by Liquid Haskell, which does not see the order of effects in
-- a conduit; @docs\/liquid-haskell.md@ lists this test in its place.
module Haskoin.Node.FramingSpec (spec) where

import Control.Concurrent.STM
import Control.Exception (finally)
import Data.ByteString qualified as B
import Data.Serialize (runPut)
import Data.Serialize.Put (putWord32le)
import Data.Word (Word32)
import Haskoin
import Haskoin.Node
import Haskoin.Node qualified as NC (NodeConfig (..))
import Haskoin.Node.Test
import Network.Socket (SockAddr (..), tupleToHostAddress)
import System.Random (randomIO)
import Test.Hspec

net :: Network
net = btcRegTest

-- | A valid message with the length of its payload replaced.
withLength :: Word32 -> B.ByteString -> B.ByteString
withLength len bs = B.take 16 bs <> runPut (putWord32le len) <> B.drop 20 bs

spec :: Spec
spec =
  describe "a peer that connected to the node" $
    it "is dropped for a payload over the limit before it sends the payload" $ do
      q <- newTQueueIO
      closed <- newTVarIO False
      let listener handler = atomically (readTQueue q) >>= uncurry handler
          listening c = c {NC.listen = [listener], NC.maxInbound = 4}
          -- 33 MiB announced, and only the header of the message sent: a
          -- node that waited for the payload would keep the connection
          script r = do
            v <- remoteVersion net 0 =<< randomIO
            remoteSend r (MVersion v)
            remoteReceiveMatch 10 "the verack of the node" r $ \case
              MVerAck -> Just ()
              _ -> Nothing
            remoteSend r MVerAck
            let block = encodeMessage net (MBlock (Block net.genesisHeader []))
            remoteSendRaw r (B.take 24 (withLength (33 * 1024 * 1024) block))
            let hold = remoteReceive r >>= maybe (return ()) (const hold)
            hold
          conn f = memoryConnection net script f `finally` atomically (writeTVar closed True)
          address = SockAddrInet 8333 (tupleToHostAddress (11, 1, 1, 1))
      withTestNode net [] withConnection listening $ \_ -> do
        atomically (writeTQueue q (address, conn))
        eventually 10 "the connection to close" (readTVarIO closed)
