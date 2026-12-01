-- | A node that accepts connections: the handshake as the side that listens,
-- the inbound slots, and the eviction of a peer when they are full. The
-- peers that connect are scripted and in memory, or a second node through a
-- Unix socket; "Haskoin.Node.RegtestSpec" has real nodes connect.
module Haskoin.Node.ListenSpec (spec) where

import Control.Concurrent (threadDelay)
import Control.Concurrent.STM
import Control.Exception (finally)
import Control.Monad (forM_, forever, replicateM, void)
import Data.Maybe (isJust)
import Haskoin
import Haskoin.Node
import Haskoin.Node qualified as NC (NodeConfig (..))
import Haskoin.Node.Test
import NQE (receiveMatch)
import Network.Socket (SockAddr (..), tupleToHostAddress)
import System.FilePath ((</>))
import System.IO.Temp (withSystemTempDirectory)
import System.Random (randomIO)
import System.Timeout (timeout)
import Test.Hspec

net :: Network
net = btcRegTest

-- | A listener that hands over the connections put in a queue.
queueListener :: TQueue (SockAddr, WithConnection) -> Listener
queueListener q handler = forever $ atomically (readTQueue q) >>= uncurry handler

-- | A routable address of a network group of its own for each number.
peerAddress :: Int -> SockAddr
peerAddress i =
  SockAddrInet 8333 (tupleToHostAddress (fromIntegral (11 + i `div` 200), fromIntegral i, 1, 1))

-- | What a scripted peer saw of the node.
data Dialled = Dialled
  { -- | the version and the verack came, in this order
    shook :: !(TVar Bool),
    -- | the node closed the connection
    closed :: !(TVar Bool)
  }

-- | A scripted peer that opens a connection as a node does: it sends its
-- version, waits for the version of the node and then its verack, sends its
-- own verack, and answers pings until the node closes the connection.
dial :: TQueue (SockAddr, WithConnection) -> Int -> IO Dialled
dial q i = do
  shook <- newTVarIO False
  closed <- newTVarIO False
  let script r = do
        v <- remoteVersion net 0 =<< randomIO
        remoteSend r (MVersion v)
        first <- remoteReceive r
        second <- remoteReceive r
        case (first, second) of
          (Just (MVersion _), Just MVerAck) -> do
            remoteSend r MVerAck
            atomically (writeTVar shook True)
            let go =
                  remoteReceive r >>= \case
                    Nothing -> return ()
                    Just (MPing (Ping n)) -> remoteSend r (MPong (Pong n)) >> go
                    Just _ -> go
            go
          _ -> return ()
      -- the node ends its run of the connection when it closes it
      conn f = memoryConnection net script f `finally` atomically (writeTVar closed True)
  atomically (writeTQueue q (peerAddress i, conn))
  return Dialled {shook, closed}

-- | A node that listens on a queue, with this many inbound slots.
withListeningNode :: Int -> (TQueue (SockAddr, WithConnection) -> TestNode -> IO a) -> IO a
withListeningNode slots f = do
  q <- newTQueueIO
  let listening c = c {NC.listen = [queueListener q], NC.maxInbound = slots}
  withTestNode net [] withConnection listening (f q)

inboundPeers :: TestNode -> IO [OnlinePeer]
inboundPeers t = filter (.inbound) <$> getPeers t.node.peerMgr

spec :: Spec
spec = do
  describe "the handshake of the side that listens" $ do
    it "sends nothing before the version of the peer, then its version and its verack" $ do
      q <- newTQueueIO
      heard <- newTVarIO []
      let listening c = c {NC.listen = [queueListener q], NC.maxInbound = 4}
          script r = do
            quiet <- timeout 300000 (remoteReceive r)
            atomically (modifyTVar' heard (<> [fmap (fmap msgType) quiet]))
            v <- remoteVersion net 0 =<< randomIO
            remoteSend r (MVersion v)
            a <- remoteReceive r
            b <- remoteReceive r
            atomically (modifyTVar' heard (<> [Just (fmap msgType a), Just (fmap msgType b)]))
            remoteSend r MVerAck
            void (remoteReceive r)
      withTestNode net [] withConnection listening $ \t -> do
        atomically (writeTQueue q (peerAddress 1, memoryConnection net script))
        p <- waitForPeer t
        Just o <- getOnlinePeer t.node.peerMgr p
        o.inbound `shouldBe` True
        readTVarIO heard `shouldReturn` [Nothing, Just (Just MCVersion), Just (Just MCVerAck)]

    it "takes a peer that serves nothing, and does not ask it for headers" $
      withListeningNode 4 $ \q t -> do
        d <- dial q 1
        _ <- waitForPeer t
        eventually 5 "the handshake of the scripted peer" (readTVarIO d.shook)
        -- the chain would have asked a peer it knew of at once
        chainHasHeaders t.node.chain `shouldReturn` False

    it "connects two nodes through a Unix socket, one of which listens" $
      withSystemTempDirectory "haskoin-node-listen-" $ \dir -> do
        let path = dir </> "node.sock"
            listening c =
              c
                { NC.listen = [listenOn (SockAddrUnix path)],
                  NC.maxInbound = 4,
                  -- the other node only keeps a peer that says it serves the chain
                  NC.address = zeroAddress (fullNodeServices net)
                }
        withTestNode net [] withConnection listening $ \a ->
          withTestNode net ["unix:" <> path] withConnection id $ \b -> do
            pa <- waitForPeer a
            pb <- waitForPeer b
            Just oa <- getOnlinePeer a.node.peerMgr pa
            Just ob <- getOnlinePeer b.node.peerMgr pb
            (oa.inbound, ob.inbound) `shouldBe` (True, False)
            pingPeer 10 pa `shouldReturn` True
            pingPeer 10 pb `shouldReturn` True

    it "drops a connection of the node to itself" $
      withSystemTempDirectory "haskoin-node-listen-" $ \dir -> do
        let path = dir </> "node.sock"
            listening c =
              c
                { NC.listen = [listenOn (SockAddrUnix path)],
                  NC.maxInbound = 4,
                  NC.address = zeroAddress (fullNodeServices net)
                }
        withTestNode net ["unix:" <> path] withConnection listening $ \t -> do
          connected <- timeout 2000000 . receiveMatch t.events $ \case
            PeerEvent (PeerConnected p) -> Just p
            _ -> Nothing
          isJust connected `shouldBe` False

  describe "the inbound slots" $ do
    it "takes no connection without a slot" $
      withListeningNode 0 $ \q t -> do
        d <- dial q 1
        eventually 5 "the connection to close" (readTVarIO d.closed)
        readTVarIO d.shook `shouldReturn` False
        length <$> inboundPeers t `shouldReturn` 0

    it "turns a peer away when the slots are taken and no peer may be evicted" $
      withListeningNode 2 $ \q t -> do
        ds <- mapM (dial q) [1, 2]
        forM_ ds $ \d -> eventually 5 "a handshake" (readTVarIO d.shook)
        late <- dial q 3
        eventually 5 "the third connection to close" (readTVarIO late.closed)
        readTVarIO late.shook `shouldReturn` False
        -- two peers are too few for the eviction to give one up
        mapM (readTVarIO . (.closed)) ds `shouldReturn` [False, False]
        length <$> inboundPeers t `shouldReturn` 2

    it "evicts a peer to make room when the slots are full" $ do
      -- every network group here has one peer, and nothing else tells the
      -- peers apart: 4 are protected for their group, 8 for their ping
      -- time, 4 for their transactions, 4 for their blocks, and half of
      -- the 20 that are left, for having been connected longest
      let slots = 40
      withListeningNode slots $ \q t -> do
        ds <- mapM (dial q) [1 .. slots]
        forM_ ds $ \d -> eventually 20 "a handshake" (readTVarIO d.shook)
        eventually 20 "every peer to be online" ((== slots) . length <$> inboundPeers t)
        late <- dial q (slots + 1)
        eventually 10 "the handshake of the newcomer" (readTVarIO late.shook)
        eventually 10 "one peer to be evicted" (elem True <$> mapM (readTVarIO . (.closed)) ds)
        threadDelay 200000
        gone <- length . filter id <$> mapM (readTVarIO . (.closed)) ds
        gone `shouldBe` 1
        eventually 10 "the slots to be full again" ((== slots) . length <$> inboundPeers t)

    it "does not count the peers it connects to" $ do
      blocks <- newTVarIO []
      q <- newTQueueIO
      let listening c = c {NC.listen = [queueListener q], NC.maxInbound = 1}
          outbound _ = memoryConnection net (honestRemote blocks)
      withTestNode net ["10.1.1.1", "10.1.1.2"] outbound listening $ \t -> do
        _ <- replicateM 2 (waitForPeer t)
        d <- dial q 1
        eventually 5 "the handshake of the inbound peer" (readTVarIO d.shook)
        length <$> inboundPeers t `shouldReturn` 1
        length <$> getPeers t.node.peerMgr `shouldReturn` 3
