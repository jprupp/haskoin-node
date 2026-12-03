-- | An error of this node in the run of a connection: a step of the protocol
-- machine that raises, as one would whose environment lacks what it asks
-- ("Haskoin.Node.Driver"). The connection ends, the error is logged at the
-- level of errors with its message, the peer is not counted as misbehaving
-- or failing, and the node goes on: another peer connects.
module Haskoin.Node.FaultSpec (spec) where

import Control.Concurrent.STM
import Control.Exception (finally)
import Control.Monad (forever)
import Data.ByteString.Char8 qualified as B8
import Data.IORef
import Data.List (isInfixOf)
import Haskoin
import Haskoin.Node
import Haskoin.Node qualified as NC (NodeConfig (..))
import Haskoin.Node.Test
import Network.Socket (SockAddr (..), tupleToHostAddress)
import System.Random (randomIO)
import System.Log.FastLogger (fromLogStr)
import Test.Hspec

spec :: Spec
spec = describe "Haskoin.Node an error of this node in a connection" $
  it "ends the connection, logs the error, does not punish the peer, and goes on" $ do
    q <- newTQueueIO
    armed <- newTVarIO False
    lines' <- newIORef []
    let net = btcRegTest
        genesis = headerHash net.genesisHeader
        -- the tip of the application raises once armed: the next step of
        -- a connection reads it
        app =
          ApplicationFor $ \_ ->
            (nullApplication net)
              { serves = fullNodeServices net,
                tip =
                  readTVarIO armed >>= \a ->
                    return (if a then error "injected fault of the application" else genesis)
              }
        capture =
          Logger {level = LevelDebug, source = "", push = \l -> modifyIORef' lines' (B8.unpack (fromLogStr l) :)}
        cfg c =
          c
            { NC.listen = [\handler -> forever (atomically (readTQueue q) >>= uncurry handler)],
              NC.maxInbound = 4,
              NC.application = app,
              NC.logger = capture
            }
        -- a scripted peer that completes the handshake and stays; whether
        -- it shook hands and whether the node closed the connection
        dial i = do
          shook <- newTVarIO False
          closed <- newTVarIO False
          let script r = do
                v <- remoteVersion net 0 =<< randomIO
                remoteSend r (MVersion v)
                remoteReceiveMatch 10 "the verack of the node" r $ \case
                  MVerAck -> Just ()
                  _ -> Nothing
                remoteSend r MVerAck
                atomically (writeTVar shook True)
                let hold = remoteReceive r >>= maybe (return ()) (const hold)
                hold
              address = SockAddrInet 8333 (tupleToHostAddress (11, fromIntegral (i :: Int), 1, 1))
              conn f = memoryConnection net script f `finally` atomically (writeTVar closed True)
          atomically (writeTQueue q (address, conn))
          return (shook, closed)
        logged :: String -> IO Bool
        logged s = any (s `isInfixOf`) <$> readIORef lines'
    withTestNode net [] withConnection cfg $ \t -> do
      (shook1, closed1) <- dial 1
      eventually 10 "the handshake of the first peer" (readTVarIO shook1)
      atomically (writeTVar armed True)
      eventually 10 "the end of the first connection" (readTVarIO closed1)
      eventually 5 "the error in the log" $
        logged "[Error#PeerMgr] Connection to peer"
      logged "injected fault of the application" `shouldReturn` True
      eventually 5 "the outcome in the log" (logged "ended: Disconnected")
      logged "ended: Misbehaved" `shouldReturn` False
      atomically (writeTVar armed False)
      (shook2, _) <- dial 2
      eventually 10 "the handshake of the second peer" (readTVarIO shook2)
      peers <- getPeers t.node.peerMgr
      length peers `shouldBe` 1
