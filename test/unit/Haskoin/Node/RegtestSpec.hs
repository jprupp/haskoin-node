-- | Test the library against Bitcoin Core and Bitcoin Cash Node in regtest
-- mode. Nodes run in Podman containers built from @test/regtest/Containerfile@,
-- through podman-test ("Regtest.Podman"), and the node under test reaches
-- them through Unix sockets, as the peers @unix:PATH@. The tests are
-- skipped when Podman cannot run, or when @HASKOIN_NODE_SKIP_REGTEST@ or
-- @PODMAN_TEST_SKIP@ is set.
--
-- They are part of the @spec@ suite, so that @stack test@ and @haskell-dev
-- test@ run every test. Each node implementation has two groups at the top
-- of the module, its chain and its one peer, which @haskell-dev@ (of
-- jprupp/tools) runs each in a process of its own, at the same time as the
-- others (@haskell-dev.toml@): each container is in a pod of its own with
-- its own sockets, so they never meet. The image is built by the first test
-- that needs it, once for every process of the machine.
--
-- These tests replace the mock peers that once stood in for an honest
-- node: what a node does, a real one shows. A peer that hangs is a node
-- stopped with @SIGSTOP@ ('freezeNode'). The tests of peers that break the
-- rules, which no real node does, keep their scripted peers in memory.
{-# LANGUAGE RecordWildCards #-}

module Haskoin.Node.RegtestSpec (spec) where

import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (link, withAsync)
import Control.Concurrent.STM (atomically, modifyTVar', newTVarIO, readTVarIO)
import NQE (receive)
import Control.Exception (finally)
import Control.Monad (forM_, forever, replicateM, replicateM_, void, when)
import Data.ByteString.Char8 qualified as C8
import Data.Char (isDigit, isHexDigit)
import Data.List (find, intercalate, isInfixOf, isPrefixOf, tails)
import Data.Maybe (isJust, mapMaybe)
import Data.Serialize (encode)
import Data.Set qualified as Set
import Data.String (fromString)
import Data.Text qualified as T
import Data.Time.Clock (diffUTCTime, getCurrentTime)
import Network.Socket (SockAddr (..))
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node
import Haskoin.Node qualified as NC (NodeConfig (..))
import Haskoin.Node.Application.Memory
import Haskoin.Node.Peer.Remote (Facts (..), newRemote, predict)
import Haskoin.Node.Peer.Remote qualified as Model (Remote (..))
import Haskoin.Node.Test
import Regtest.Podman
import System.Environment (lookupEnv)
import Test.Hspec

spec :: Spec
spec = do
  skip <- runIO (isJust <$> lookupEnv "HASKOIN_NODE_SKIP_REGTEST")
  usable <- if skip then return (Left "HASKOIN_NODE_SKIP_REGTEST set") else runIO podmanUsable
  case usable of
    Left why -> skipped why
    Right () -> regtests
  where
    skipped why = describe "Regtest" $ it "runs the nodes in Podman" $ pendingWith why

-- | Node connected to the given nodes in the container. The timeout is long
-- so that the stall recovery poll does not hide announcement handling bugs.
withRegtestNode :: Container -> [Int] -> (TestNode -> IO a) -> IO a
withRegtestNode c is f = do
  addrs <- mapM (hostAddress c) is
  withTestNode
    (implNet c.impl)
    addrs
    withConnection
    (setTimeout 600)
    f

-- | Wait until our best header is the tip of node number @i@.
waitForTip :: Container -> Int -> TestNode -> IO BlockNode
waitForTip c i t = do
  tip <- fromString <$> cli c i ["getbestblockhash"]
  waitForBest 60 t ((== tip) . headerHash . (.header))

blockHashAt :: Container -> Int -> Int -> IO BlockHash
blockHashAt c i h = fromString <$> cli c i ["getblockhash", show h]

-- | Node 0 with blocks mined so that it leaves initial block download.
withMinedNode :: Impl -> Int -> (Container -> IO a) -> IO a
withMinedNode impl n f =
  withContainer impl $ \c -> do
    startNode c 0 []
    _ <- mine c 0 n
    f c

-- | The tests of each node implementation, two groups at the top of the
-- module.
regtests :: Spec
regtests = forM_ [BitcoinCore, BitcoinCashNode] $ \impl -> do
  describe (implName impl) (chainTests impl)
  describe (implName impl <> ", one peer") (peerTests impl)
  describe (implName impl <> ", connecting to this node") (listenTests impl)
  describe (implName impl <> ", header sync") (headerSyncTests impl)
  describe (implName impl <> ", as an application that fetches its own blocks") (selfFetchTests impl)
  when (impl == BitcoinCore) $
    describe (implName impl <> ", encrypted transport") transportTests

-- | The encrypted transport of BIP 324 against Bitcoin Core, both ways
-- ("Haskoin.Node.Transport"): Bitcoin Core says @v2@ for the connection in
-- @getpeerinfo@.
transportTests :: Spec
transportTests = do
  let v2 info = "\"transport_protocol_type\": \"v2\"" `isInfixOf` info
  it "speaks it on a connection that it opens" $ withMinedNode BitcoinCore 3 $ \c -> do
    addr <- hostAddress c 0
    withTestNode net [addr] withConnection ((\x -> x {NC.v2Transport = True}) . setTimeout 600) $ \t -> do
      _ <- waitForTip c 0 t
      info <- peerInfo c 0
      info `shouldSatisfy` v2
      misbehaviourLogged c 0 `shouldReturn` False
  it "speaks it on a connection that Bitcoin Core opens" $ withMinedNode BitcoinCore 3 $ \c -> do
    listener <- inboundListener c 0
    let cfg x = x {NC.listen = [listener], NC.maxInbound = 8, NC.v2Transport = True}
    withTestNode net [] withConnection (cfg . setTimeout 600) $ \t -> do
      void $ cli c 0 ["addnode", inboundAddress 0, "onetry"]
      _ <- waitForPeer t
      eventually 30 "a v2 connection in getpeerinfo" (v2 <$> peerInfo c 0)
      misbehaviourLogged c 0 `shouldReturn` False
  where
    net = implNet BitcoinCore

-- | The node under test with a listener that the nodes of the pod can
-- connect to, and no peer of its own.
withListeningNode :: Container -> (TestNode -> IO a) -> IO a
withListeningNode c f = do
  listener <- inboundListener c 0
  let listening cfg = cfg {NC.listen = [listener], NC.maxInbound = 8}
  withTestNode (implNet c.impl) [] withConnection (listening . setTimeout 600) f

-- | The node under test as a full node of the pod: it follows node 0
-- through a connection that it opens, keeps the blocks of node 0 in memory
-- as its application, and listens for the other nodes.
withFullNode :: Container -> (TestNode -> Memory -> IO a) -> IO a
withFullNode c f = do
  mem <- newMemory net
  listener <- inboundListener c 0
  addr <- hostAddress c 0
  let full cfg = cfg {NC.listen = [listener], NC.maxInbound = 8, NC.application = memoryApplication mem}
  withTestNode net [addr] withConnection (full . setTimeout 600) $ \t ->
    withAsync (followPeers t mem) $ \a -> link a >> f t mem
  where
    net = implNet c.impl

-- | The best block of node number @i@: the tip of the blocks it validated.
bestOf :: Container -> Int -> IO BlockHash
bestOf c i = fromString <$> cli c i ["getbestblockhash"]

-- | The peers of node number @i@, as its @getpeerinfo@ prints them.
peerInfo :: Container -> Int -> IO String
peerInfo c i = cli c i ["getpeerinfo"]

-- | What the node under test does for the nodes that connect to it.
listenTests :: Impl -> Spec
listenTests impl = do
  it "completes the handshake with a node that connects to it" $ withMinedNode impl 1 $ \c ->
    withListeningNode c $ \t -> do
      void $ cli c 0 ["addnode", inboundAddress 0, "onetry"]
      p <- waitForPeer t
      Just o <- getOnlinePeer t.node.peerMgr p
      o.inbound `shouldBe` True
      Just v <- return o.version
      let VarString ua = v.userAgent
          expected = case impl of
            BitcoinCore -> "Satoshi"
            BitcoinCashNode -> "Bitcoin Cash Node"
      show ua `shouldSatisfy` (expected `isInfixOf`)
      -- the node took the version of this one, and keeps the connection
      info <- peerInfo c 0
      info `shouldSatisfy` ("haskoin" `isInfixOf`)
      pingPeer 10 p `shouldReturn` True
      threadDelay 3000000
      info' <- peerInfo c 0
      info' `shouldSatisfy` ("haskoin" `isInfixOf`)
      -- Bitcoin Core first tries the encrypted transport of BIP 324, which
      -- this node does not speak: it sees bytes that are no message header
      -- and closes, and Bitcoin Core connects again with the old transport.
      -- That first connection is the one that the node logs as invalid.
      when (impl == BitcoinCore) $ logged c 0 "retrying with v1 transport" `shouldReturn` True

  it "serves its chain to a node that has none, and its new blocks after that" $
    withMinedNode impl 130 $ \c ->
      withFullNode c $ \t mem -> do
        tip <- waitForTip c 0 t
        eventually 60 "the blocks of node 0 in memory" ((== 130) <$> memoryHeight mem)
        -- node 1 knows nobody but the node under test
        startNode c 1 []
        void $ cli c 1 ["addnode", inboundAddress 0, "onetry"]
        eventually 120 "node 1 to have the chain" ((== headerHash tip.header) <$> bestOf c 1)
        -- at the tip: a block found by node 0 reaches node 1 through this node
        _ <- mine c 0 1
        tip' <- bestOf c 0
        eventually 60 "node 1 to have the new block" ((== tip') <$> bestOf c 1)
        _ <- mine c 0 3
        tip'' <- bestOf c 0
        eventually 60 "node 1 to have three more blocks" ((== tip'') <$> bestOf c 1)
        -- and node 1 still has this node for a peer, with nothing against it
        info <- peerInfo c 1
        info `shouldSatisfy` ("haskoin" `isInfixOf`)
        banned <- cli c 1 ["listbanned"]
        filter (`notElem` (" \n\r\t" :: String)) banned `shouldBe` "[]"
        misbehaviourLogged c 1 `shouldReturn` False

  it "relays a transaction to a node that connected to it" $ withContainer impl $ \c -> do
    startNode c 0 []
    let wallet args = cli c 0 ("-rpcwallet=w" : args)
    void $ cli c 0 ["createwallet", "w"]
    addr <- wallet ["getnewaddress"]
    void $ mineTo c 0 101 addr
    withFullNode c $ \t mem -> do
      tip <- waitForTip c 0 t
      eventually 60 "the blocks of node 0 in memory" ((== 101) <$> memoryHeight mem)
      startNode c 1 []
      void $ cli c 1 ["addnode", inboundAddress 0, "onetry"]
      eventually 120 "node 1 to have the chain" ((== headerHash tip.header) <$> bestOf c 1)
      txid <- filter isHexDigit <$> wallet ["sendtoaddress", mineAddress, "1"]
      let wanted = fromString txid
      -- Node 0 announces the transaction; the machine of the connection
      -- asks for it and gives it to the application, which tells the node.
      eventually 60 "the transaction in the mempool of the application" (elem wanted <$> memoryMempool mem)
      Just tx <- memoryTx mem wanted
      nodeTxAccepted t.node tx
      eventually 90 "node 1 to have the transaction" ((txid `isInfixOf`) <$> cli c 1 ["getrawmempool"])
      misbehaviourLogged c 1 `shouldReturn` False

  it "carries the blocks of a node that connected to it to the node it connected to" $
    withContainer impl $ \c -> do
      startNode c 0 []
      let wallet args = cli c 0 ("-rpcwallet=w" : args)
      void $ cli c 0 ["createwallet", "w"]
      addr <- wallet ["getnewaddress"]
      void $ mineTo c 0 101 addr
      withFullNode c $ \t mem -> do
        tip <- waitForTip c 0 t
        eventually 60 "the blocks of node 0 in memory" ((== 101) <$> memoryHeight mem)
        startNode c 1 []
        void $ cli c 1 ["addnode", inboundAddress 0, "onetry"]
        eventually 120 "node 1 to have the chain" ((== headerHash tip.header) <$> bestOf c 1)
        seen <- newTVarIO []
        let watch = forever $ do
              e <- receive t.events
              case e of
                PeerEvent (PeerMessage _ m) -> atomically (modifyTVar' seen (msgType m :))
                _ -> return ()
            heard cmd = elem cmd <$> readTVarIO seen
        withAsync watch $ \_ -> do
          -- Blocks found by node 1 come to this node on the connection that
          -- node 1 opened, and go on to node 0 on the one that this node
          -- opened. The node asks for a single new block as a compact block.
          _ <- mine c 1 1
          one <- bestOf c 1
          eventually 60 "node 0 to have the block of node 1" ((== one) <$> bestOf c 0)
          -- Bitcoin Cash Node leaves the choice of the peer to ask to the
          -- part of the node that downloads blocks, which here is the
          -- application of the test, with a plain getdata.
          heard MCCmpctBlock `shouldReturn` True
          -- A block with a transaction that this node has never seen: the
          -- compact block cannot be rebuilt, and the node asks for the rest.
          -- The transaction is made and mined at once on node 0, which
          -- announces transactions only after a delay; a few tries make sure
          -- that one block wins the race.
          let race n = do
                _ <- wallet ["sendtoaddress", mineAddress, "1"]
                _ <- mine c 0 1
                two <- bestOf c 0
                eventually 60 "node 1 to have the block of node 0" ((== two) <$> bestOf c 1)
                asked <- heard MCGetBlockTxn
                if asked || n <= (1 :: Int) then return asked else race (n - 1)
          asked <- race 5
          -- node 1 took a compact block from this node and asked it for the
          -- transaction it lacked, when it is a node that asks for compact
          -- blocks at once
          when (impl == BitcoinCore) $ asked `shouldBe` True
          misbehaviourLogged c 0 `shouldReturn` False
          misbehaviourLogged c 1 `shouldReturn` False

-- | The node as a store runs it: no block download of the node, and an
-- application that fetches its blocks itself, or none at all, on a
-- connection that the node opened. Node 0 is whitelisted, as the nodes of
-- the tests of haskoin-store are: it then announces transactions at once.
selfFetchTests :: Impl -> Spec
selfFetchTests impl = do
  it "takes the payments of the wallet of its peer after each block" $ withContainer impl $ \c -> do
    wallet <- walletNode c
    withFullNode c $ \t mem -> do
      _ <- waitForTip c 0 t
      eventually 60 "the blocks of node 0 in memory" ((== 101) <$> memoryHeight mem)
      forM_ [1 :: Int .. 3] $ \n -> do
        _ <- mine c 0 4
        eventually 60 "the new blocks in memory" ((== fromIntegral (101 + 4 * n)) <$> memoryHeight mem)
        txids <- replicateM 2 (fromString . filter isHexDigit <$> wallet ["sendtoaddress", mineAddress, "1"])
        eventually 60 ("the payments of round " <> show n <> " in memory") $ do
          pool <- memoryMempool mem
          return (all (`elem` pool) txids)
      -- the application has every block: the node asks for none
      quietFor c 3

  -- The application has no blocks and takes every block that the program
  -- fetches ('noApplication'): its tip stays the genesis block. A block
  -- that the program fetched made the machine of the connection ask node 0
  -- for compact blocks, which it dropped as the tip was old; it kept the
  -- header of the next one as the best block of the peer, and asked for
  -- that block at each tick.
  it "asks for no block by itself when its application keeps none" $ withContainer impl $ \c -> do
    _ <- walletNode c
    withRegtestNode c [0] $ \t -> do
      p <- waitForPeer t
      _ <- waitForTip c 0 t
      h <- blockHashAt c 0 101
      Just [_] <- getBlocks (implNet impl) 10 p [h]
      forM_ [1 :: Int .. 2] $ \_ -> mine c 0 1 >> waitForTip c 0 t
      quietFor c 3
      -- nor does it ask node 0 for compact blocks that it cannot use:
      -- node 0 announces the new blocks with headers
      logged c 0 "sending cmpctblock" `shouldReturn` False
  where
    -- node 0 with a wallet that has coins to spend, and the wallet
    walletNode c = do
      startNode c 0 ["-whitelist=0.0.0.0/0"]
      let wallet args = cli c 0 ("-rpcwallet=w" : args)
      void $ cli c 0 ["createwallet", "w"]
      addr <- wallet ["getnewaddress"]
      void $ mineTo c 0 101 addr
      return wallet
    -- node 0 gets no more than two requests of blocks in so many seconds
    quietFor c secs = do
      asked <- blockRequests c
      threadDelay (secs * 1000000)
      asked' <- blockRequests c
      (asked' - asked) `shouldSatisfy` (<= 2)
    -- the requests of a single block that node 0 got, which it logs with
    -- @-debug=net@
    blockRequests c = do
      out <- shell c "grep -c 'received getdata for: .*block' /data/node0/regtest/debug.log || true"
      return (read (filter isDigit out) :: Int)

-- | How the node under test follows the chain of the nodes.
chainTests :: Impl -> Spec
chainTests impl = do
  let net = implNet impl

  it "completes the handshake" $ withMinedNode impl 1 $ \c ->
    withRegtestNode c [0] $ \t -> do
      p <- waitForPeer t
      Just o <- getOnlinePeer t.node.peerMgr p
      Just v <- return o.version
      v.version `shouldSatisfy` (>= 70012)
      let VarString ua = v.userAgent
          expected = case impl of
            BitcoinCore -> "Satoshi"
            BitcoinCashNode -> "Bitcoin Cash Node"
      show ua `shouldSatisfy` (expected `isInfixOf`)

  it "syncs a chain longer than one header batch" $
    withMinedNode impl 2100 $ \c ->
      withRegtestNode c [0] $ \t -> do
        bn <- receiveWithin 120 "synced" t.events $ \case
          ChainEvent (ChainSynced bn) -> Just bn
          _ -> Nothing
        bn.height `shouldBe` 2100
        void $ waitForTip c 0 t

  it "follows blocks mined one at a time" $ withMinedNode impl 1 $ \c ->
    withRegtestNode c [0] $ \t -> do
      _ <- waitForTip c 0 t
      replicateM_ 5 $ mine c 0 1 >> waitForTip c 0 t

  it "follows bursts of blocks without stalling" $
    withMinedNode impl 1 $ \c ->
      withRegtestNode c [0] $ \t -> do
        _ <- waitForTip c 0 t
        replicateM_ 3 $ mine c 0 99 >> waitForTip c 0 t

  it "follows a burst longer than a header batch" $
    withMinedNode impl 1 $ \c ->
      withRegtestNode c [0] $ \t -> do
        _ <- waitForTip c 0 t
        _ <- mine c 0 2500
        bn <- waitForTip c 0 t
        bn.height `shouldBe` 2501

  it "follows a reorganization" $ withMinedNode impl 10 $ \c ->
    withRegtestNode c [0] $ \t -> do
      old <- waitForTip c 0 t
      h8 <- cli c 0 ["getblockhash", "8"]
      void $ cli c 0 ["invalidateblock", h8]
      _ <- mineTo c 0 5 otherAddress
      new <- waitForTip c 0 t
      new.height `shouldBe` 12
      chainBlockMain t.node.chain (headerHash old.header) `shouldReturn` False
      split <- chainGetSplitBlock t.node.chain old new
      (.height) <$> split `shouldBe` Just 7

  it "follows a reorganization found in a burst" $
    withMinedNode impl 120 $ \c ->
      withRegtestNode c [0] $ \t -> do
        _ <- waitForTip c 0 t
        h <- cli c 0 ["getblockhash", "70"]
        void $ cli c 0 ["invalidateblock", h]
        _ <- mineTo c 0 99 otherAddress
        new <- waitForTip c 0 t
        new.height `shouldBe` 168

  it "downloads blocks" $ withMinedNode impl 5 $ \c ->
    withRegtestNode c [0] $ \t -> do
      p <- waitForPeer t
      _ <- waitForTip c 0 t
      hs <- mapM (blockHashAt c 0) [1 .. 5]
      Just bs <- getBlocks net 10 p hs
      map (headerHash . (.header)) bs `shouldBe` hs
      forM_ bs $ \b ->
        buildMerkleRoot (map txHash b.txs) `shouldBe` Right b.header.merkle
      let unknown = headerHash (mkHeaders net 9 net.genesisHeader 0 1 !! 0)
      getBlocks net 10 p [unknown] `shouldReturn` Nothing

  it "downloads announced transactions" $ withContainer impl $ \c -> do
    startNode c 0 []
    -- Bitcoin Cash Node also loads a default wallet, so name ours
    let wallet args = cli c 0 ("-rpcwallet=w" : args)
    void $ cli c 0 ["createwallet", "w"]
    addr <- wallet ["getnewaddress"]
    void $ mineTo c 0 101 addr
    withRegtestNode c [0] $ \t -> do
      p <- waitForPeer t
      _ <- waitForTip c 0 t
      txid <- fromString <$> wallet ["sendtoaddress", mineAddress, "1"]
      -- The node negotiated wtxidrelay with Bitcoin Core, as Bitcoin Core
      -- does, so the announcement names the id of the witness form.
      receiveWithin 60 "transaction announcement" t.events $ \case
        PeerEvent (PeerMessage p' (MInv (Inv ivs)))
          | p == p' && any ((`elem` [InvTx, InvWTx, InvWitnessTx]) . (.invType)) ivs -> Just ()
        _ -> Nothing
      Just [tx] <- getTxs net 10 p [txid]
      txHash tx `shouldBe` txid

  it "pings a peer" $ withMinedNode impl 1 $ \c ->
    withRegtestNode c [0] $ \t -> do
      p <- waitForPeer t
      pingPeer 10 p `shouldReturn` True

  it "reconnects to a restarted peer and catches up" $
    withMinedNode impl 5 $ \c ->
      withRegtestNode c [0] $ \t -> do
        p <- waitForPeer t
        _ <- waitForTip c 0 t
        stopNode c 0
        waitForDisconnect t p
        startNode c 0 []
        _ <- mine c 0 3
        _ <- waitForPeer t
        bn <- waitForTip c 0 t
        bn.height `shouldBe` 8

  it "keeps following the chain when a peer goes away" $
    withMinedNode impl 5 $ \c -> do
      startNode c 1 ["-addnode=" <> nodeAddress c 0]
      eventually 60 "nodes in sync" $
        (== "5") <$> cli c 1 ["getblockcount"]
      withRegtestNode c [0, 1] $ \t -> do
        _ <- waitForPeer t
        _ <- waitForPeer t
        _ <- waitForTip c 0 t
        stopNode c 0
        _ <- mine c 1 5
        bn <- waitForTip c 1 t
        bn.height `shouldBe` 10

  it "follows bursts announced by several peers" $
    withMinedNode impl 1 $ \c -> do
      startNode c 1 ["-addnode=" <> nodeAddress c 0]
      withRegtestNode c [0, 1] $ \t -> do
        _ <- waitForPeer t
        _ <- waitForPeer t
        _ <- waitForTip c 0 t
        replicateM_ 3 $ mine c 0 99 >> waitForTip c 0 t
        eventually 60 "nodes in sync" $
          (== "298") <$> cli c 1 ["getblockcount"]
        expectNothingWithin 1 "peer disconnection" t.events $ \case
          PeerEvent (PeerDisconnected _) -> Just ()
          _ -> Nothing

-- | The commands of the messages that the first peer sent, up to its
-- verack, as the node heard them.
handshakeHeard :: TestNode -> IO [MessageCommand]
handshakeHeard t = go []
  where
    go acc =
      receiveWithin 30 "the handshake of the peer" t.events Just >>= \case
        PeerEvent (PeerMessage _ m)
          | MVerAck <- m -> return (reverse (msgType m : acc))
          | otherwise -> go (msgType m : acc)
        _ -> go acc

-- | The commands up to the first verack.
upToVerAck :: [MessageCommand] -> [MessageCommand]
upToVerAck cmds = case break (== MCVerAck) cmds of
  (early, v : _) -> early <> [v]
  (early, []) -> early

isRefused :: Judgement -> Bool
isRefused = \case
  Refused _ _ -> True
  _ -> False

-- | The bytes of @getheaders@ messages that node 0 has had from its peers,
-- from what @getpeerinfo@ says it received. A count that does not grow
-- means no new request.
headerRequests :: Container -> IO Int
headerRequests c = do
  info <- cli c 0 ["getpeerinfo"]
  let received = drop 1 (splitOn "\"bytesrecv_per_msg\"" info)
      counts = [count r | r <- received]
  return (sum counts)
  where
    count section = case [rest | rest <- tails section, "\"getheaders\":" `isPrefixOf` rest] of
      rest : _ -> read (takeWhile (`elem` ['0' .. '9']) (dropWhile (== ' ') (drop 13 rest)))
      [] -> 0
    splitOn sep s = case breakOn sep s of
      (first, Just rest) -> first : splitOn sep rest
      (first, Nothing) -> [first]
    breakOn sep s = go "" s
      where
        go acc rest
          | sep `isPrefixOf` rest = (reverse acc, Just (drop (length sep) rest))
          | otherwise = case rest of
              x : xs -> go (x : acc) xs
              [] -> (reverse acc, Nothing)

-- | Outputs of 1000 satoshis to so many addresses, as @sendmany@ takes them:
-- a JSON object from address to amount. The addresses hash numbers that
-- differ from one transaction to the next, so no two are alike; nobody can
-- spend them, which a test does not need.
manyOutputs :: Network -> Int -> Int -> String
manyOutputs net k n =
  "{" <> intercalate "," [show (addressOf i) <> ":0.00001" | i <- [1 .. n]] <> "}"
  where
    addressOf i =
      maybe (error "No address") T.unpack $
        addrToText net (PubKeyAddress (ripemd160 (C8.pack (show (k, i)))))

-- | Mine one block on node 0, and give its hash.
lastMined :: Container -> IO String
lastMined c =
  mine c 0 1 >>= \case
    [h] -> return h
    hs -> fail ("Mined " <> show (length hs) <> " blocks, not one")

-- | How the node under test treats one peer, and how the model of the
-- peer agrees with it ("Haskoin.Node.Peer.Remote"). A group of its own,
-- so that it runs at the same time as the chain tests.
peerTests :: Impl -> Spec
peerTests impl = do
  let net = implNet impl

  -- The model of the node ("Haskoin.Node.Peer.Remote") is read from the
  -- upstream source; these tests check it against the node itself.
  it "hears the handshake that the model predicts" $ withMinedNode impl 1 $ \c ->
    withRegtestNode c [0] $ \t -> do
      heard <- handshakeHeard t
      let zero = NetworkAddress 0 (inetHostAddress 0 0)
          -- the version of the machine of this node: that of the reference
          -- node, which brings the newer handshake messages
          ours = case buildVersion net 0 0 zero zero 0 of
            Version {..} -> Version {version = 70016, ..}
          facts = Facts {now = 0, best = genesisNode net, known = mempty}
          predicted = case newRemote net mempty AddrIPv4 True 0 0 of
            Model.Remote model -> mapMaybe sent (fst (predict facts (MVersion ours) model))
          sent e = case e.action of
            P.Send m -> Just (msgType m)
            _ -> Nothing
      heard `shouldBe` upToVerAck predicted

  it "asks for the mempool only where the node allows it" $
    withMinedNode impl 1 $ \c ->
      withRegtestNode c [0] $ \t -> do
        p <- waitForPeer t
        j <- judgeMessage p MMempool
        -- Bitcoin Core offers no Bloom filters by default, and closes the
        -- connection of a peer that asks for its mempool without them;
        -- Bitcoin Cash Node offers them
        case impl of
          BitcoinCore -> j `shouldSatisfy` isRefused
          BitcoinCashNode -> j `shouldBe` Allowed
        MMempool `sendMessage` p
        pingPeer 10 p `shouldReturn` True

  it "asks a node that whitelisted it for its mempool" $ withContainer impl $ \c -> do
    startNode c 0 ["-whitelist=mempool@0.0.0.0/0"]
    _ <- mine c 0 1
    addr <- hostAddress c 0
    let granted cfg = cfg {NC.permissions = grants (Set.singleton PermMempool)}
    withTestNode net [addr] withConnection (granted . setTimeout 600) $ \t -> do
      p <- waitForPeer t
      judgeMessage p MMempool `shouldReturn` Allowed
      MMempool `sendMessage` p
      pingPeer 10 p `shouldReturn` True

  it "downloads a block as the node keeps it, witness and all" $ withContainer impl $ \c -> do
    startNode c 0 []
    let wallet args = cli c 0 ("-rpcwallet=w" : args)
    void $ cli c 0 ["createwallet", "w"]
    -- on Bitcoin Core a new address of the wallet is a SegWit one, so the
    -- payment to it is spent with a witness later; here it is the input
    -- of the payment that has one, from a coinbase paid to such an address
    addr <- wallet ["getnewaddress"]
    void $ mineTo c 0 101 addr
    void $ wallet ["sendtoaddress", addr, "1"]
    h <- lastMined c
    raw <- cli c 0 ["getblock", h, "0"]
    withRegtestNode c [0] $ \t -> do
      p <- waitForPeer t
      _ <- waitForTip c 0 t
      Just [b] <- getBlocks net 10 p [fromString h]
      encodeHex (encode b) `shouldBe` T.strip (T.pack raw)
      length b.txs `shouldBe` 2
      when (impl == BitcoinCore) $
        any (any (not . null) . (.witness)) b.txs `shouldBe` True

  it "gives nothing for blocks or pings that a frozen peer leaves unanswered" $
    withMinedNode impl 1 $ \c ->
      withRegtestNode c [0] $ \t -> do
        p <- waitForPeer t
        _ <- waitForTip c 0 t
        h <- blockHashAt c 0 1
        freezeNode c 0
        flip finally (thawNode c 0) $ do
          getBlocks net 2 p [h] `shouldReturn` Nothing
          pingPeer 2 p `shouldReturn` False

  it "drops a peer that stops answering" $ withMinedNode impl 1 $ \c -> do
    addr <- hostAddress c 0
    withTestNode net [addr] withConnection (setTimeout 3) $ \t -> do
      p <- waitForPeer t
      freezeNode c 0
      waitForDisconnect t p `finally` thawNode c 0

  -- Rotation is for peers that nobody chose ("Haskoin.Node.PeerMgr"). This
  -- test once said that the peer was dropped after two seconds, and it was.
  it "keeps a configured peer past the longest life that it allows a connection" $
    withMinedNode impl 1 $ \c -> do
      addr <- hostAddress c 0
      withTestNode net [addr] withConnection (setMaxPeerLife 2 . setTimeout 4) $ \t -> do
        p <- waitForPeer t
        expectNothingWithin 8 "the disconnection of a configured peer" t.events $ \case
          PeerEvent (PeerDisconnected p') | p == p' -> Just ()
          _ -> Nothing

  it "answers the pings of the node" $ withMinedNode impl 1 $ \c ->
    withRegtestNode c [0] $ \t -> do
      _ <- waitForPeer t
      void $ cli c 0 ["ping"]
      -- the node shows the time of a ping only once it has its pong
      eventually 30 "the time of a ping of the node" $
        ("\"pingtime\"" `isInfixOf`) <$> cli c 0 ["getpeerinfo"]

  it "refuses a node that does not keep the whole chain" $ withContainer impl $ \c -> do
    -- a pruned node offers NODE_NETWORK_LIMITED and not NODE_NETWORK
    startNode c 0 ["-prune=550"]
    _ <- mine c 0 1
    addr <- hostAddress c 0
    attempts <- newTVarIO (0 :: Int)
    let counted sa g = atomically (modifyTVar' attempts (+ 1)) >> withConnection sa g
    withTestNode net [addr] counted (setTimeout 600) $ \t -> do
      eventually 30 "a connection" $ (>= 1) <$> readTVarIO attempts
      expectNothingWithin 5 "peer connection" t.events $ \case
        PeerEvent (PeerConnected _) -> Just ()
        _ -> Nothing

  it "waits before trying again a peer that failed" $ withContainer impl $ \c -> do
    -- node 0 is not started: its socket is there, and nothing answers
    -- behind it
    addr <- hostAddress c 0
    times <- newTVarIO []
    let timed sa g = do
          now <- getCurrentTime
          atomically (modifyTVar' times (now :))
          withConnection sa g
    withTestNode net [addr] timed id $ \_ -> do
      eventually 20 "two attempts" $ (>= 2) . length <$> readTVarIO times
      -- the first failure waits two seconds; the connect loop alone could
      -- try again within a tenth of a second
      newestFirst <- readTVarIO times
      case reverse newestFirst of
        first : second : _ -> (second `diffUTCTime` first) `shouldSatisfy` (>= 1.9)
        _ -> expectationFailure "fewer than two attempts"

  it "says the headers are synced only with the minimum chain work" $
    -- every regtest header has a work of 2: genesis and the block on top
    -- of it have 4
    withMinedNode impl 1 $ \c -> do
      addr <- hostAddress c 0
      forM_ [(4, True), (5, False)] $ \(least, synced) ->
        withTestNode net {minimumChainWork = least} [addr] withConnection (setTimeout 600) $ \t -> do
          -- Bitcoin Core stores no header of a chain below the minimum work
          -- (its anti-DoS threshold); Bitcoin Cash Node stores it
          if synced || impl == BitcoinCashNode
            then void (waitForTip c 0 t)
            else do
              _ <- waitForPeer t
              threadDelay 2000000
              (.height) <$> chainGetBest t.node.chain `shouldReturn` 0
          chainSync t.node.chain
          chainIsSynced t.node.chain `shouldReturn` synced

  it "gives the parents of a block" $ withMinedNode impl 15 $ \c ->
    withRegtestNode c [0] $ \t -> do
      bn <- waitForTip c 0 t
      ps <- chainGetParents t.node.chain 12 bn
      hs <- mapM (blockHashAt c 0) [12, 13, 14]
      map (headerHash . (.header)) ps `shouldBe` hs

  it "stops asking for headers once it has them all" $ withMinedNode impl 5 $ \c ->
    withRegtestNode c [0] $ \t -> do
      _ <- waitForTip c 0 t
      threadDelay 1000000
      asked <- headerRequests c
      threadDelay 3000000
      headerRequests c `shouldReturn` asked

  when (impl == BitcoinCashNode) $
    it "downloads a block larger than 2 MiB" $
      withContainer impl $ \c -> do
        -- on Bitcoin Cash a block message may be up to twice the block size,
        -- while every other message is limited to 2 MiB (2097152 bytes)
        startNode c 0 []
        let wallet args = cli c 0 ("-rpcwallet=w" : args)
        void $ cli c 0 ["createwallet", "w"]
        addr <- wallet ["getnewaddress"]
        void $ mineTo c 0 140 addr
        -- 40 transactions of 1800 outputs each, about 61 kB each, under the
        -- largest standard transaction and the largest argument of a command
        forM_ [1 .. 40 :: Int] $ \k ->
          void $ wallet ["sendmany", "", manyOutputs net k 1800]
        h <- lastMined c
        withRegtestNode c [0] $ \t -> do
          p <- waitForPeer t
          _ <- waitForTip c 0 t
          Just [b] <- getBlocks net 30 p [fromString h]
          C8.length (encode b) `shouldSatisfy` (> 2097152)
          length b.txs `shouldBe` 41

-- | The header sync of the reference nodes against real ones: the low-work
-- sync of Bitcoin Core, with a network whose minimum chain work is above
-- zero; a peer whose chain has too little work beside an honest one; a
-- syncing peer that stalls; a heavier branch from a second peer; and a block
-- that the application marks invalid.
--
-- The minimum chain work of regtest is zero, so no chain is ever below it,
-- and Bitcoin Core never starts a low-work sync there. These tests use a
-- copy of the network of the node with the work of 2400 headers as its
-- minimum, more than a full message has (each regtest header has a work of 2, the genesis block too),
-- under the same name, so that the parameters of the low-work sync are those
-- of regtest. The real nodes do not know of it: only the node under test
-- refuses to store a chain before it has that work.
headerSyncTests :: Impl -> Spec
headerSyncTests impl = do
  let net0 = implNet impl
      net = net0 {minimumChainWork = 2 * 2401}
      withNet c is f = do
        addrs <- mapM (hostAddress c) is
        withTestNode net addrs withConnection (setTimeout 600) f
      waitTipOf c i t = do
        tip <- fromString <$> cli c i ["getbestblockhash"]
        waitForBest 120 t ((== tip) . headerHash . (.header))
      -- the headers messages that the node under test took from its peers
      counting t f = do
        n <- newTVarIO (0 :: Int)
        let go = forever $
              receive t.events >>= \case
                PeerEvent (PeerMessage _ (MHeaders (Headers (_ : _)))) -> atomically (modifyTVar' n (+ 1))
                _ -> return ()
        withAsync go $ \a -> link a >> f n

  it "syncs a chain above the minimum work, downloading it twice on Bitcoin" $
    withMinedNode impl 2500 $ \c ->
      withNet c [0] $ \t -> counting t $ \n -> do
        bn <- waitTipOf c 0 t
        bn.height `shouldBe` 2500
        threadDelay 500000
        -- Bitcoin Core: 2000 and 500 headers of presync, which reach the
        -- work, then the same again, given out once the work is reached;
        -- Bitcoin Cash Node: 2000, then 500
        readTVarIO n `shouldReturn` case impl of
          BitcoinCore -> 4
          BitcoinCashNode -> 2

  -- The machine of a connection that a peer opened starts the low-work
  -- sync; the driver keeps its commitments and asks for the second pass
  -- (Haskoin.Node.Driver.lowWorkStep).
  when (impl == BitcoinCore) $
    it "syncs a chain above the minimum work from a node that connected, downloading it twice" $
      withMinedNode impl 2500 $ \c -> do
        listener <- inboundListener c 0
        let listening cfg = cfg {NC.listen = [listener], NC.maxInbound = 8}
        withTestNode net [] withConnection (listening . setTimeout 600) $ \t -> counting t $ \n -> do
          void $ cli c 0 ["addnode", inboundAddress 0, "onetry"]
          bn <- waitTipOf c 0 t
          bn.height `shouldBe` 2500
          threadDelay 500000
          readTVarIO n `shouldReturn` 4
          misbehaviourLogged c 0 `shouldReturn` False

  it "does not store the chain of a peer below the minimum work while it syncs from an honest node" $
    withMinedNode impl 2500 $ \c -> do
      real <- hostAddress c 0
      t0 <- nowTimestamp
      let lowBlocks = mkBlocks net 7 net.genesisHeader (t0 - 100000) 2300
          fake = "/nonexistent/low-work-peer"
          conn = \case
            SockAddrUnix path | path == fake -> memoryConnection net (\r -> newTVarIO lowBlocks >>= (`honestRemote` r))
            sa -> withConnection sa
      withTestNode net ["unix:" <> fake, real] conn (setTimeout 600) $ \t -> do
        bn <- waitTipOf c 0 t
        bn.height `shouldBe` 2500
        stored <- mapM (chainGetBlock t.node.chain . headerHash . (.header)) lowBlocks
        -- Bitcoin Core stores no header of a chain below the threshold;
        -- Bitcoin Cash Node has no such rule and keeps the fork, valid
        -- but lighter
        length (filter isJust stored) `shouldBe` case impl of
          BitcoinCore -> 0
          BitcoinCashNode -> 2300

  it "replaces a syncing peer that stalls" $ withMinedNode impl 2500 $ \c -> do
    startNode c 1 ["-connect=" <> nodeAddress c 0]
    eventually 120 "node 1 to have the chain" ((==) <$> bestOf c 0 <*> bestOf c 1)
    a0 <- hostAddress c 0
    a1 <- hostAddress c 1
    withTestNode net [a0, a1] withConnection (setTimeout 5) $ \t -> do
      _ <- waitForPeer t
      _ <- waitForPeer t
      freezeNode c 0
      flip finally (thawNode c 0) $ do
        bn <- waitTipOf c 1 t
        bn.height `shouldBe` 2500

  it "follows a heavier branch that a second peer has" $ withContainer impl $ \c -> do
    startNode c 0 []
    startNode c 1 []
    _ <- mine c 0 10
    _ <- mineTo c 1 15 otherAddress
    withRegtestNode c [0, 1] $ \t -> do
      bn <- waitTipOf c 1 t
      bn.height `shouldBe` 15

  it "abandons the branch of a block marked invalid, and follows another" $ withContainer impl $ \c -> do
    startNode c 0 []
    startNode c 1 []
    _ <- mine c 0 20
    withRegtestNode c [0, 1] $ \t -> do
      _ <- waitTipOf c 0 t
      h15 <- blockHashAt c 0 15
      chainMarkInvalid t.node.chain h15 `shouldReturn` True
      bn <- waitForBest 30 t ((== 14) . (.height))
      bn.height `shouldBe` 14
      -- node 0 goes on on its branch: its announcement builds on the mark
      a0 <- drop (length ("unix:" :: String)) <$> hostAddress c 0
      Just p0 <- find (\o -> o.address == SockAddrUnix a0) <$> getPeers t.node.peerMgr
      _ <- mine c 0 1
      waitForDisconnect t p0.mailbox
      (.height) <$> chainGetBest t.node.chain `shouldReturn` 14
      -- node 1 finds a longer chain without the marked block
      _ <- mineTo c 1 21 otherAddress
      bn' <- waitTipOf c 1 t
      bn'.height `shouldBe` 21
