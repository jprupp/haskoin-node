{-# LANGUAGE RecordWildCards #-}

-- | A node that accepts connections: the handshake as the side that listens,
-- the inbound slots, and the eviction of a peer when they are full. The
-- peers that connect are scripted and in memory, or a second node through a
-- Unix socket; "Haskoin.Node.RegtestSpec" has real nodes connect.
module Haskoin.Node.ListenSpec (spec) where

import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (withAsync)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Concurrent.STM
import Control.Exception (finally)
import Control.Monad (forM, forM_, forever, replicateM, replicateM_)
import Data.ByteString qualified as B
import Data.Maybe (isJust)
import Data.Serialize (encode, runGet)
import Haskoin
import Haskoin.Node
import Haskoin.Node qualified as NC (NodeConfig (..))
import Haskoin.Node.Application.Memory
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

-- | The hash that stands for no block.
zero :: BlockHash
zero = "0000000000000000000000000000000000000000000000000000000000000000"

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

-- | A scripted peer that completes the handshake and then talks: what its
-- talk gives.
converse :: Network -> TQueue (SockAddr, WithConnection) -> Int -> (Remote -> IO a) -> IO a
converse network q i talk = do
  result <- newEmptyMVar
  let script r = do
        v <- remoteVersion network 0 =<< randomIO
        remoteSend r (MVersion v)
        remoteReceiveMatch 10 "the verack of the node" r $ \case
          MVerAck -> Just ()
          _ -> Nothing
        remoteSend r MVerAck
        talk r >>= putMVar result
        hold r
  atomically (writeTQueue q (peerAddress i, memoryConnection network script))
  within 30 "the talk of the scripted peer" (takeMVar result)

-- | A scripted peer of a network, from the address of a number, and
-- whether the node has closed its connection. The script is stopped when
-- the node closes the connection, so it cannot say so itself.
scripted :: Network -> TQueue (SockAddr, WithConnection) -> Int -> (Remote -> IO ()) -> IO (TVar Bool)
scripted network q i script = do
  closed <- newTVarIO False
  let conn f = memoryConnection network script f `finally` atomically (writeTVar closed True)
  atomically (writeTQueue q (peerAddress i, conn))
  return closed

-- | Read what the node sends until it closes the connection.
hold :: Remote -> IO ()
hold r = remoteReceive r >>= maybe (return ()) (const (hold r))

-- | A scripted peer that completes the handshake, does something and
-- stays.
afterHandshake :: Network -> (Remote -> IO ()) -> Remote -> IO ()
afterHandshake network act r = do
  v <- remoteVersion network 0 =<< randomIO
  remoteSend r (MVersion v)
  remoteReceiveMatch 10 "the verack of the node" r $ \case
    MVerAck -> Just ()
    _ -> Nothing
  remoteSend r MVerAck
  act r
  hold r

-- | A chain of blocks on the genesis block, mined a short while ago.
chainOf :: Network -> Int -> IO [Block]
chainOf network n = do
  now <- nowTimestamp
  return (mkBlocks network 7 network.genesisHeader (now - 3600) n)

-- | A node with an application in memory that has a chain, which listens
-- on a queue.
withServingNode ::
  Network -> [Block] -> (TQueue (SockAddr, WithConnection) -> TestNode -> Memory -> IO a) -> IO a
withServingNode network blocks f = do
  q <- newTQueueIO
  mem <- newMemory network
  let cfg c = c {NC.listen = [queueListener q], NC.maxInbound = 8, NC.application = memoryApplication mem}
  withTestNode network [] withConnection cfg $ \t -> do
    outcome <- if null blocks then return Nothing else Just <$> nodeAddHeaders t.node (map (.header) blocks)
    case outcome of
      Just (HeadersConnect _) -> return ()
      Nothing -> return ()
      Just other -> expectationFailure ("the headers of the test chain: " <> show other)
    mapM_ (memoryAddBlock mem) blocks
    f q t mem

-- | A node that listens on a queue, with this many inbound slots.
withListeningNode :: Int -> (TQueue (SockAddr, WithConnection) -> TestNode -> IO a) -> IO a
withListeningNode slots f = do
  q <- newTQueueIO
  let listening c = c {NC.listen = [queueListener q], NC.maxInbound = slots}
  withTestNode net [] withConnection listening (f q)

-- | An application that says it serves the chain, and has only the genesis
-- block to serve.
serving :: ApplicationFor
serving = ApplicationFor (const (nullApplication net) {serves = fullNodeServices net})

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
            hold r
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
                  NC.application = serving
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

    it "speaks the encrypted transport with another node that does, through a Unix socket" $
      withSystemTempDirectory "haskoin-node-listen-" $ \dir -> do
        let path = dir </> "node.sock"
            listening c =
              c
                { NC.listen = [listenOn (SockAddrUnix path)],
                  NC.maxInbound = 4,
                  NC.application = serving,
                  NC.v2Transport = True
                }
        withTestNode net [] withConnection listening $ \a ->
          withTestNode net ["unix:" <> path] withConnection (\c -> c {NC.v2Transport = True}) $ \b -> do
            pa <- waitForPeer a
            pb <- waitForPeer b
            pingPeer 10 pa `shouldReturn` True
            pingPeer 10 pb `shouldReturn` True

    it "falls back to the first transport with a node that speaks only it" $
      withSystemTempDirectory "haskoin-node-listen-" $ \dir -> do
        let path = dir </> "node.sock"
            listening c =
              c
                { NC.listen = [listenOn (SockAddrUnix path)],
                  NC.maxInbound = 4,
                  NC.application = serving
                }
        withTestNode net [] withConnection listening $ \a ->
          withTestNode net ["unix:" <> path] withConnection (\c -> c {NC.v2Transport = True}) $ \b -> do
            -- the first connection carries the key, which the listener
            -- takes for a bad message header; the next one is of the first
            -- transport
            pa <- waitForPeer a
            pb <- waitForPeer b
            pingPeer 10 pa `shouldReturn` True
            pingPeer 10 pb `shouldReturn` True

    it "drops a connection of the node to itself" $
      withSystemTempDirectory "haskoin-node-listen-" $ \dir -> do
        let path = dir </> "node.sock"
            listening c =
              c
                { NC.listen = [listenOn (SockAddrUnix path)],
                  NC.maxInbound = 4,
                  NC.application = serving
                }
        withTestNode net ["unix:" <> path] withConnection listening $ \t -> do
          connected <- timeout 2000000 . receiveMatch t.events $ \case
            PeerEvent (PeerConnected p) -> Just p
            _ -> Nothing
          isJust connected `shouldBe` False

  describe "a node that serves its chain" $ do
    it "gives its headers and its blocks to a node that connects to it" $
      withSystemTempDirectory "haskoin-node-listen-" $ \dir -> do
        blocks <- chainOf net 40
        mem <- newMemory net
        let path = dir </> "node.sock"
            hashes = map (headerHash . (.header)) blocks
            serving' c =
              c {NC.listen = [listenOn (SockAddrUnix path)], NC.maxInbound = 4, NC.application = memoryApplication mem}
        withTestNode net [] withConnection serving' $ \a -> do
          _ <- nodeAddHeaders a.node (map (.header) blocks)
          mapM_ (memoryAddBlock mem) blocks
          withTestNode net ["unix:" <> path] withConnection id $ \b -> do
            p <- waitForPeer b
            _ <- waitForBest 30 b ((== last hashes) . headerHash . (.header))
            Just got <- getBlocks net 20 p hashes
            map (headerHash . (.header)) got `shouldBe` hashes

    it "advertises the services of its application, and none without one" $ do
      let offered q = do
            result <- newEmptyMVar
            _ <- scripted net q 1 $ \r -> do
              v <- remoteVersion net 0 =<< randomIO
              remoteSend r (MVersion v)
              ours <- remoteReceiveMatch 10 "the version of the node" r $ \case
                MVersion x -> Just x.services
                _ -> Nothing
              putMVar result ours
              hold r
            within 30 "the scripted peer" (takeMVar result)
      withListeningNode 4 (\q _ -> offered q) `shouldReturn` 0
      withServingNode net [] (\q _ _ -> offered q) `shouldReturn` fullNodeServices net

    it "keeps the headers that a peer sends it, as the chain it follows" $ do
      blocks <- chainOf net 5
      withListeningNode 4 $ \q t -> do
        _ <- scripted net q 1 . afterHandshake net $ \r ->
          remoteSend r (headersMessage (map (.header) blocks))
        best <- waitForBest 30 t ((== 5) . (.height))
        headerHash best.header `shouldBe` headerHash (last blocks).header

    it "gives its application the blocks and the transactions that a peer sends" $ do
      blocks <- chainOf net 2
      withServingNode net [] $ \q _ mem -> do
        let tx = coinbaseTx 77 1
        _ <- scripted net q 1 . afterHandshake net $ \r -> do
          remoteSend r (headersMessage (map (.header) blocks))
          mapM_ (remoteSend r . MBlock) blocks
          remoteSend r (MTx tx)
        eventually 10 "the blocks to reach the application" ((== 2) <$> memoryHeight mem)
        eventually 10 "the transaction to reach the mempool" (elem (txHash tx) <$> memoryMempool mem)

    it "syncs with another node in both directions through a socket" $
      withSystemTempDirectory "haskoin-node-listen-" $ \dir -> do
        -- Five blocks go back: the machine of Bitcoin Core in haskoin-core
        -- fetches no more than five announced blocks at once (its count of
        -- the blocks walked grows too fast), and what is past that is for
        -- the block download to ask for.
        blocks <- chainOf net 25
        memA <- newMemory net
        memB <- newMemory net
        let path = dir </> "node.sock"
            (old, new) = splitAt 20 blocks
            hash = headerHash . (.header)
            cfgA c =
              c
                { NC.listen = [listenOn (SockAddrUnix path)],
                  NC.maxInbound = 4,
                  NC.application = memoryApplication memA
                }
            cfgB c = c {NC.application = memoryApplication memB}
        withTestNode net [] withConnection cfgA $ \a ->
          withAsync (followPeers a memA) $ \_ -> do
            _ <- nodeAddHeaders a.node (map (.header) old)
            mapM_ (memoryAddBlock memA) old
            withTestNode net ["unix:" <> path] withConnection cfgB $ \b ->
              withAsync (followPeers b memB) $ \_ -> do
                -- from the node that listens to the node that connected
                eventually 30 "the second node to have the chain of the first" $
                  (== hash (last old)) <$> memoryTip memB
                -- and back: blocks that the second node finds
                _ <- nodeAddHeaders b.node (map (.header) new)
                mapM_ (memoryAddBlock memB) new
                eventually 30 "the first node to have the blocks of the second" $
                  (== hash (last new)) <$> memoryTip memA
                memoryHeight memA `shouldReturn` 25

    it "closes on a peer that asks for the mempool without the right to, on Bitcoin" $ do
      blocks <- chainOf net 2
      withServingNode net blocks $ \q _ _ -> do
        gone <- scripted net q 1 (afterHandshake net (`remoteSend` MMempool))
        eventually 10 "the connection to close" (readTVarIO gone)

    it "drops a payload that does not parse, and keeps the connection, as both nodes do" $ do
      blocks <- chainOf net 3
      withServingNode net blocks $ \q _ _ -> do
        let hashes = map (headerHash . (.header)) blocks
        answer <- converse net q 1 $ \r -> do
          -- a ping payload is eight bytes: three, with a right checksum
          remoteSendRaw r (encodeMessage net (MOther "ping" "\1\2\3"))
          let fromGenesis = GetHeaders {version = 70012, locator = [headerHash net.genesisHeader], stop = zero}
          remoteSend r (MGetHeaders fromGenesis)
          remoteReceiveMatch 10 "headers" r $ \case
            MHeaders (Headers hs) -> Just (map (headerHash . fst) hs)
            _ -> Nothing
        answer `shouldBe` hashes

    it "answers getheaders with the headers after the locator" $ do
      blocks <- chainOf net 12
      withServingNode net blocks $ \q _ _ -> do
        let hashes = map (headerHash . (.header)) blocks
            ask r loc = do
              remoteSend r (MGetHeaders GetHeaders {version = 70012, locator = loc, stop = zero})
              remoteReceiveMatch 10 "headers" r $ \case
                MHeaders (Headers hs) -> Just (map (headerHash . fst) hs)
                _ -> Nothing
        (fromStart, fromFifth) <- converse net q 1 $ \r ->
          (,) <$> ask r [headerHash net.genesisHeader] <*> ask r [hashes !! 4]
        fromStart `shouldBe` hashes
        fromFifth `shouldBe` drop 5 hashes

    it "sends a block with its witness data or without, as it is asked for" $ do
      plain <- chainOf net 3
      -- The witness of a transaction is not in its id, so the last block
      -- with a witness on its coinbase is still the block of its header.
      let dressed = case reverse plain of
            lst : older -> reverse (lst {txs = map (\tx -> tx {witness = [["witness"]]}) lst.txs} : older)
            [] -> []
          target = headerHash (last dressed).header
          ask r kind = do
            remoteSend r (MGetData (GetData [InvVector kind target.get]))
            remoteReceiveMatch 10 "the block" r $ \case
              MBlock b -> Just (map (.witness) b.txs)
              _ -> Nothing
      withServingNode net dressed $ \q _ _ -> do
        (stripped, whole) <- converse net q 1 $ \r -> (,) <$> ask r InvBlock <*> ask r InvWitnessBlock
        stripped `shouldBe` [[]]
        whole `shouldBe` [[["witness"]]]

    it "says notfound for a block it does not have, and nothing for one it never heard of" $ do
      blocks <- chainOf net 3
      withServingNode net (take 2 blocks) $ \q _ _ -> do
        let unknown = headerHash (blocks !! 2).header
        answer <- converse net q 1 $ \r -> do
          remoteSend r (MGetData (GetData [InvVector InvWitnessBlock unknown.get]))
          timeout 500000 . remoteReceiveMatch 10 "an answer" r $ \case
            MBlock _ -> Just ("block" :: String)
            MNotFound _ -> Just "notfound"
            _ -> Nothing
        -- Bitcoin Core ignores a getdata for a block that it does not know
        answer `shouldBe` Nothing

    it "announces a new block to a peer that asked for headers" $ do
      blocks <- chainOf net 6
      withServingNode net (take 5 blocks) $ \q t mem -> do
        let new = blocks !! 5
        got <- converse net q 1 $ \r -> do
          remoteSend r MSendHeaders
          -- the peer has the chain of the node: it asked for it
          remoteSend r . MGetHeaders $
            GetHeaders {version = 70012, locator = [headerHash net.genesisHeader], stop = zero}
          _ <- remoteReceiveMatch 10 "headers" r $ \case
            MHeaders (Headers hs) | length hs == 5 -> Just ()
            _ -> Nothing
          _ <- nodeAddHeaders t.node [new.header]
          _ <- memoryAddBlock mem new
          nodeNewTip t.node [new.header]
          remoteReceiveMatch 10 "the announcement" r $ \case
            MHeaders (Headers [(h, _)]) -> Just (headerHash h)
            MInv (Inv [iv]) -> Just (BlockHash iv.invHash)
            _ -> Nothing
        got `shouldBe` headerHash new.header

    it "gives the transactions of its mempool to a peer that asks" $ do
      blocks <- chainOf net 2
      withServingNode net blocks $ \q _ mem -> do
        let tx = coinbaseTx 99 1
        _ <- memoryAddTx mem tx
        got <- converse net q 1 $ \r -> do
          remoteSend r (MGetData (GetData [InvVector InvTx (txHash tx).get]))
          remoteReceiveMatch 10 "the transaction" r $ \case
            MTx x -> Just (txHash x)
            _ -> Nothing
        got `shouldBe` txHash tx

    -- The reference nodes send their relay minimum while their mempool has
    -- room, 100 for Bitcoin Core and 1000 for Bitcoin Cash Node: the
    -- rounding of the fee filter applies to the minimum of the mempool, 0,
    -- and the relay minimum comes after it. Rounded up from 1000, the filter
    -- of Bitcoin Cash is 1071 one time in three, and the peer keeps the
    -- transactions that pay the minimum from the node; one of twelve peers
    -- would see it with a probability of 99 in 100.
    it "asks its peers for every transaction that pays the relay minimum" $
      forM_ [(btcRegTest, 100), (bchRegTest, 1000)] $ \(network, relayMin) -> do
        mem <- newMemory network
        forM_ [noApplication network, memoryApplication mem] $ \app -> do
          q <- newTQueueIO
          let cfg c = c {NC.listen = [queueListener q], NC.maxInbound = 16, NC.application = app}
              -- a peer of version 70013 or later is sent the filter
              filterOf i = do
                result <- newEmptyMVar
                _ <- scripted network q i $ \r -> do
                  v <- remoteVersion network 0 =<< randomIO
                  remoteSend r . MVersion $ case v of Version {..} -> Version {version = 70016, ..}
                  remoteReceiveMatch 10 "the verack of the node" r $ \case
                    MVerAck -> Just ()
                    _ -> Nothing
                  remoteSend r MVerAck
                  remoteReceiveMatch 10 "the fee filter of the node" r (\case
                    MFeeFilter (FeeFilter x) -> Just x
                    _ -> Nothing) >>= putMVar result
                  hold r
                within 30 "the scripted peer" (takeMVar result)
          filters <- withTestNode network [] withConnection cfg $ \_ -> forM [1 .. 12] filterOf
          (network.name, filters) `shouldBe` (network.name, replicate 12 relayMin)

  describe "bytes that are a transaction with a witness on Bitcoin, on Bitcoin Cash" $ do
    -- Bitcoin Cash Node reads the marker of the witness format as a count
    -- of no inputs. A reader that knows no network takes the bytes for a
    -- transaction with a witness, and gives it its Bitcoin id.
    let dressed = (coinbaseTx 31 1) {witness = [["witness"]]}
        bytes = encode dressed
        frame network command payload =
          encode (MessageHeader network.magic command (fromIntegral (B.length payload)) (checkSum32 payload))
            <> payload
        read' network = runGet (getMessage network) (frame network MCTx bytes)
    it "are read with a witness only on a network that has SegWit" $ do
      fmap (\case MTx tx -> tx.witness; _ -> []) (read' btcRegTest) `shouldBe` Right [["witness"]]
      case read' bchRegTest of
        Left _ -> return ()
        Right (MTx tx) -> (tx.witness, tx.inputs) `shouldBe` ([], [])
        Right other -> expectationFailure ("read as " <> show (msgType other))
    it "are no block with a witness for the bytes that an application stores" $ do
      blocks <- chainOf bchRegTest 1
      let stored = encode ((last blocks) {txs = map (\tx -> tx {witness = [["witness"]]}) (last blocks).txs})
      fmap (map (.witness) . (.txs)) (decodeBlock btcRegTest stored) `shouldBe` Just [[["witness"]]]
      case decodeBlock bchRegTest stored of
        Nothing -> return ()
        Just b -> concatMap (.witness) b.txs `shouldBe` []
    it "never reach the application under the Bitcoin id, from a peer" $ do
      q <- newTQueueIO
      mem <- newMemory bchRegTest
      let cfg c = c {NC.listen = [queueListener q], NC.maxInbound = 4, NC.application = memoryApplication mem}
          good = coinbaseTx 32 2
      withTestNode bchRegTest [] withConnection cfg $ \_ -> do
        _ <- scripted bchRegTest q 1 . afterHandshake bchRegTest $ \r -> do
          remoteSendRaw r (frame bchRegTest MCTx bytes)
          remoteSend r (MTx good)
        -- the transaction sent after it arrives: the first was dealt with
        eventually 10 "the second transaction" (elem (txHash good) <$> memoryMempool mem)
        pool <- memoryMempool mem
        (txHash dressed `elem` pool, txWitnessHash dressed `elem` pool) `shouldBe` (False, False)

  describe "addresses" $ do
    it "learns them from a peer it asked, gives some to a peer that asks, and passes news on" $ do
      now <- nowTimestamp
      q <- newTQueueIO
      toOutbound <- newTVarIO []
      toInbound <- newTVarIO []
      let address i =
            ( now,
              NetworkAddress (fullNodeServices net) (inetHostAddress 8333 (tupleToHostAddress (45, 1, 1, i)))
            )
          book = map address [1 .. 12]
          news = address 100
          addresses = \case
            MAddr (Addr as) -> map snd as
            MAddrV2 (AddrV2 as) -> [a | Just (_, a) <- map fromNetworkAddressV2 as]
            _ -> []
          record v m = atomically (modifyTVar' v (<> addresses m))
          -- the peer that the node connects to answers its getaddr
          outbound r = do
            v <- remoteVersion net (fullNodeServices net) =<< randomIO
            remoteSend r (MVersion v)
            let go =
                  remoteReceive r >>= \case
                    Nothing -> return ()
                    Just m -> do
                      case m of
                        MVersion _ -> remoteSend r MVerAck
                        MPing (Ping n) -> remoteSend r (MPong (Pong n))
                        MGetAddr -> remoteSend r (MAddr (Addr book))
                        MGetHeaders _ -> remoteSend r (headersMessage [])
                        _ -> record toOutbound m
                      go
            go
          cfg c = c {NC.listen = [queueListener q], NC.maxInbound = 4, NC.discover = True}
      withTestNode net ["10.1.1.1"] (\_ -> memoryConnection net outbound) cfg $ \t -> do
        _ <- waitForPeer t
        -- a peer that asks for addresses, and listens
        _ <- scripted net q 1 . afterHandshake net $ \r -> do
          remoteSend r MGetAddr
          let go = remoteReceive r >>= maybe (return ()) (\m -> record toInbound m >> go)
          go
        _ <- waitForPeer t
        -- a peer with news: one address, seen now
        _ <- scripted net q 2 (afterHandshake net (\r -> remoteSend r (MAddr (Addr [news]))))
        -- the nodes send addresses on a timer of thirty seconds on average
        eventually 240 "the news to reach both other peers" $ do
          o <- readTVarIO toOutbound
          i <- readTVarIO toInbound
          return (snd news `elem` o && snd news `elem` i)
        eventually 240 "the answer to getaddr" $
          any (`elem` map snd book) <$> readTVarIO toInbound
        given <- filter (`elem` map snd book) <$> readTVarIO toInbound
        -- 23 percent of the thirteen addresses that the node knows
        length given `shouldSatisfy` (\n -> n >= 1 && n <= 2)

  describe "a peer that breaks the rules" $ do
    it "is not answered before its version, and not punished for it, on Bitcoin" $
      withListeningNode 4 $ \q t -> do
        result <- newEmptyMVar
        let script r = do
              remoteSend r (MPing (Ping 7))
              early <- timeout 400000 (remoteReceive r)
              v <- remoteVersion net 0 =<< randomIO
              remoteSend r (MVersion v)
              remoteReceiveMatch 10 "the verack of the node" r $ \case
                MVerAck -> Just ()
                _ -> Nothing
              remoteSend r MVerAck
              putMVar result (fmap (fmap msgType) early)
              hold r
        atomically (writeTQueue q (peerAddress 1, memoryConnection net script))
        within 30 "the scripted peer" (takeMVar result) `shouldReturn` Nothing
        _ <- waitForPeer t
        return ()

    it "is dropped after ten messages before its version, on Bitcoin Cash" $ do
      q <- newTQueueIO
      let listening c = c {NC.listen = [queueListener q], NC.maxInbound = 4}
      withTestNode bchRegTest [] withConnection listening $ \_ -> do
        -- nine cost 90 points, and the connection stays
        patient <- scripted bchRegTest q 1 $ \r -> replicateM_ 9 (remoteSend r (MPing (Ping 7))) >> hold r
        threadDelay 1500000
        readTVarIO patient `shouldReturn` False
        -- the tenth makes 100
        gone <- scripted bchRegTest q 2 $ \r -> replicateM_ 10 (remoteSend r (MPing (Ping 7))) >> hold r
        eventually 10 "the connection to close" (readTVarIO gone)

    it "is dropped and discouraged for headers that do not follow one another" $ do
      blocks <- chainOf net 4
      q <- newTQueueIO
      let listening c = c {NC.listen = [queueListener q], NC.maxInbound = 1}
          broken = headersMessage [(blocks !! 0).header, (blocks !! 2).header]
      withTestNode net [] withConnection listening $ \t -> do
        gone <- scripted net q 1 (afterHandshake net (`remoteSend` broken))
        eventually 10 "the connection to close" (readTVarIO gone)
        eventually 10 "the peer to be gone" ((== 0) . length <$> inboundPeers t)
        -- its address is turned away while it would take the last slot
        again <- dial q 1
        eventually 5 "the connection to close" (readTVarIO again.closed)
        readTVarIO again.shook `shouldReturn` False
        -- and another address is welcome
        other <- dial q 2
        eventually 5 "a handshake" (readTVarIO other.shook)

  describe "a banned host" $ do
    it "is turned away, also after the node has started again" $
      withSystemTempDirectory "haskoin-node-bans-" $ \dir -> do
        let run act = withDBAt dir $ \db -> do
              q <- newTQueueIO
              let cfg c = c {NC.db = db, NC.listen = [queueListener q], NC.maxInbound = 4}
              withTestNode net [] withConnection cfg (act q)
            refused q = do
              d <- dial q 1
              eventually 5 "the connection to close" (readTVarIO d.closed)
              readTVarIO d.shook `shouldReturn` False
        run $ \q t -> do
          peerMgrBan t.node.peerMgr (peerAddress 1) 3600
          refused q
        run $ \q _ -> do
          refused q
          -- the ban is of one host
          other <- dial q 2
          eventually 5 "a handshake" (readTVarIO other.shook)

    it "is welcome again when its ban has ended" $
      withListeningNode 4 $ \q t -> do
        peerMgrBan t.node.peerMgr (peerAddress 1) 1
        threadDelay 1200000
        d <- dial q 1
        eventually 5 "a handshake" (readTVarIO d.shook)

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
