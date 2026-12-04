{-# OPTIONS_GHC -Wno-deprecations #-}

-- | Header chain process driven by fake peers.
module Haskoin.Node.ChainSpec (spec) where

import Control.Concurrent.Async (link, withAsync)
import Control.Concurrent.STM
import Control.Exception (ErrorCall (..), evaluate)
import Control.Monad (foldM, forM, forM_, forever, replicateM_, void)
import Data.List (isInfixOf)
import Data.Maybe (isJust, isNothing)
import Data.Text (Text)
import Data.Time.Clock (NominalDiffTime)
import Database.RocksDB (DB)
import Haskoin
import Haskoin.Node
import Haskoin.Node.Peer.Lock (Lock (..))
import Haskoin.Node.Test
import NQE
import Test.HUnit (assertFailure)
import GHC.Stats (GCDetails (..), RTSStats (..), getRTSStats, getRTSStatsEnabled)
import System.Mem (getAllocationCounter, performMajorGC)
import System.Timeout (timeout)
import Test.Hspec hiding (pending)

data ChainTest = ChainTest
  { chain :: !Chain,
    events :: !(Inbox ChainEvent),
    peerPub :: !(Publisher PeerEvent),
    net :: !Network
  }

-- | Peer whose outgoing messages are captured instead of sent.
data FakePeer = FakePeer
  { peer :: !Peer,
    inbox :: !(Inbox PeerMessage)
  }

withChainTest :: Network -> NominalDiffTime -> (ChainTest -> IO a) -> IO a
withChainTest net to f = withTestDB $ \db -> withChainOn net to db f

withChainOn ::
  Network -> NominalDiffTime -> DB -> (ChainTest -> IO a) -> IO a
withChainOn net to db f =
  withTestLogger $ \logger ->
    withPublisher $ \pub ->
      withSubscription pub $ \events ->
        withPublisher $ \peerPub ->
          withChain (ChainConfig db Nothing net pub to logger) $ \chain ->
            f ChainTest {chain, events, peerPub, net}

newFakePeer :: ChainTest -> Text -> IO FakePeer
newFakePeer ct label = do
  (inbox, mailbox) <- newMailbox
  busy <- newTVarIO Free
  pending <- newTVarIO 0
  remote <- newTVarIO (testRemote ct.net)
  closing <- newTVarIO False
  requestLock <- newTMVarIO ()
  owed <- newTVarIO Nothing
  let facts = testFacts ct.net
  return
    FakePeer
      { peer =
          Peer
            { mailbox,
              pub = ct.peerPub,
              label,
              busy,
              pending,
              remote,
              facts,
              closing,
              requestLock,
              owed,
              driven = False,
              chained = True
            },
        inbox
      }

connectPeer :: ChainTest -> Text -> IO FakePeer
connectPeer ct label = do
  fp <- newFakePeer ct label
  chainPeerConnected ct.chain fp.peer
  return fp

describeMessage :: PeerMessage -> String
describeMessage (Tell _) = "news for the protocol machine"
describeMessage (Faulted _) = "an error of the model of the peer"
describeMessage KillPeer = "disconnection"
describeMessage (SendMessage m) = show (commandToString (msgType m))
describeMessage (NotSent m _) = "refused " <> show (commandToString (msgType m))

-- | Next header request sent to the peer, skipping 'MSendHeaders'.
expectGetHeaders :: FakePeer -> IO GetHeaders
expectGetHeaders fp =
  within 10 ("header request to " <> show fp.peer) go
  where
    go =
      receive fp.inbox >>= \case
        SendMessage (MGetHeaders g) -> return g
        SendMessage MSendHeaders -> go
        m -> assertFailure $ "Expected header request, got " <> describeMessage m

expectSendHeaders :: FakePeer -> IO ()
expectSendHeaders fp =
  receiveWithin 10 "sendheaders" fp.inbox $ \case
    SendMessage MSendHeaders -> Just ()
    _ -> Nothing

expectKilled :: FakePeer -> IO ()
expectKilled fp =
  receiveWithin 10 ("disconnection of " <> show fp.peer) fp.inbox $ \case
    KillPeer -> Just ()
    _ -> Nothing

-- | Send a peer's offending message until it is disconnected: once under the
-- rules of Bitcoin Core, which disconnects at the first offence; under those
-- of Bitcoin Cash Node as many times as it takes the score of the offence to
-- reach 100, and not once fewer.
offend :: ChainTest -> FakePeer -> Int -> [BlockHeader] -> IO ()
offend ct fp score hs = do
  let times = case ct.net.chain of
        Bitcoin -> 1
        BitcoinCash -> (100 + score - 1) `div` score
  forM_ [2 .. times] $ \_ -> do
    sendHeaders ct fp hs
    chainSync ct.chain
    expectNoKill fp
  sendHeaders ct fp hs
  expectKilled fp
  where
    expectNoKill p =
      expectNothingWithin 0.2 ("disconnection of " <> show p.peer) p.inbox $ \case
        KillPeer -> Just ()
        _ -> Nothing

-- | Fail if the peer is asked for headers or disconnected in time window.
expectNoRequest :: Double -> FakePeer -> IO ()
expectNoRequest s fp =
  expectNothingWithin s ("request to " <> show fp.peer) fp.inbox $ \case
    SendMessage (MGetHeaders _) -> Just ()
    KillPeer -> Just ()
    _ -> Nothing

sendHeaders :: ChainTest -> FakePeer -> [BlockHeader] -> IO ()
sendHeaders ct fp = chainHeaders ct.chain fp.peer

-- | Wait for a header request and answer it from the provided chain.
answer :: ChainTest -> FakePeer -> [BlockHeader] -> IO [BlockHeader]
answer ct fp hs = do
  g <- expectGetHeaders fp
  let r = serveHeaders ct.net hs g
  sendHeaders ct fp r
  return r

-- | Answer all header requests from the chain in the variable. Counts the
-- requests.
withServer ::
  ChainTest -> FakePeer -> TVar [BlockHeader] -> (TVar Int -> IO a) -> IO a
withServer ct fp var f = do
  count <- newTVarIO 0
  let go = forever $ do
        g <- receiveMatch fp.inbox $ \case
          SendMessage (MGetHeaders g) -> Just g
          _ -> Nothing
        atomically $ modifyTVar count (+ 1)
        hs <- readTVarIO var
        sendHeaders ct fp (serveHeaders ct.net hs g)
  withAsync go $ \a -> link a >> f count

waitHeight :: ChainTest -> BlockHeight -> IO BlockNode
waitHeight ct h = do
  eventually 30 ("best height " <> show h) $
    (== h) . (.height) <$> chainGetBest ct.chain
  chainGetBest ct.chain

bestHash :: ChainTest -> IO BlockHash
bestHash ct = headerHash . (.header) <$> chainGetBest ct.chain

-- | Sync a fresh peer to the provided chain.
syncPeer :: ChainTest -> Text -> [BlockHeader] -> IO FakePeer
syncPeer ct label hs = do
  fp <- connectPeer ct label
  _ <- answer ct fp hs
  _ <- waitHeight ct (fromIntegral (length hs))
  return fp

-- | What the chain keeps of the headers that it took does not grow with
-- them: a peer sends 20,000 headers, 2000 a message, and the live heap is
-- no larger after the last message than after the first. The record of the
-- arrivals of the finalization of Bitcoin Cash Node once held, lazily,
-- every message of headers that it was built from, some 330 bytes a
-- header, for as long as the chain ran.
heapSpec :: Spec
heapSpec = forM_ [btcRegTest, bchRegTest] $ \net ->
  describe ("header chain on " <> net.name) $
    it "keeps no heap for the headers that it took" $ withChainTest net 600 $ \ct -> do
      enabled <- getRTSStatsEnabled
      if not enabled
        then expectationFailure "the test suite runs with +RTS -T"
        else do
          t0 <- subtract 40000 <$> nowTimestamp
          let live = performMajorGC >> ((.gc.gcdetails_live_bytes) <$> getRTSStats)
              -- each message made from the last header of the one before,
              -- so that the test holds no header that it sent
              next (parent, t) = mkHeaders net 0 parent t 2000
          fp <- connectPeer ct "a"
          (_, sizes) <-
            foldM
              ( \(from, acc) i -> do
                  let chunk = next from
                  sendHeaders ct fp chunk
                  _ <- waitHeight ct (fromIntegral (2000 * i))
                  size <- live
                  top <- (.header) <$> chainGetBest ct.chain
                  return ((top, top.timestamp + 1), acc <> [size])
              )
              ((net.genesisHeader, t0), [])
              [1 :: Int .. 10]
          case sizes of
            first : rest -> do
              let growth = toInteger (maximum rest) - toInteger first
              -- 18,000 headers: a leak of 30 bytes a header fails
              growth `shouldSatisfy` (< 512 * 1024)
            [] -> expectationFailure "no sizes"

-- | What the chain keeps of headers announced one at a time, as a store
-- that catches up on the announcements of its node hears of them, does not
-- grow with them: 5000 announcements, and the live heap after the last
-- thousand is no larger than after the first. The chain kept a list of
-- receivers that each message built lazily on the one before, and on
-- Bitcoin Cash an entry of the arrivals of the finalization for each
-- message, together some 500 bytes a block.
announcedHeapSpec :: Spec
announcedHeapSpec = forM_ [btcRegTest, bchRegTest] $ \net ->
  describe ("header chain on " <> net.name) $
    it "keeps no heap for headers announced one at a time" $ withChainTest net 600 $ \ct -> do
      t0 <- subtract 40000 <$> nowTimestamp
      fp <- connectPeer ct "a"
      let live = performMajorGC >> ((.gc.gcdetails_live_bytes) <$> getRTSStats)
          -- the events, which the test does not read otherwise
          drain = timeout 1000 (receive ct.events) >>= maybe (return ()) (const drain)
          announce ((parent, t), acc) i = case mkHeaders net 0 parent t 1 of
            [h] -> do
              sendHeaders ct fp [h]
              acc' <-
                if i `mod` 1000 == 0
                  then do
                    _ <- waitHeight ct (fromIntegral i)
                    drain
                    (\x -> acc <> [x]) <$> live
                  else return acc
              return ((h, t + 1), acc')
            _ -> error "announce: not one header"
      (_, sizes) <- foldM announce ((net.genesisHeader, t0), []) [1 :: Int .. 5000]
      case sizes of
        first : rest -> (toInteger (maximum rest) - toInteger first) `shouldSatisfy` (< 256 * 1024)
        [] -> expectationFailure "no sizes"

-- | The header with the first nonce for which its hash is above its target.
-- Only its proof of work is wrong: its bits, time and parent are those of a
-- valid header.
invalidPow :: BlockHeader -> BlockHeader
invalidPow h =
  case [h' | n <- [0 ..], let h' = withNonce n, blockPOW (headerHash h') > target] of
    h' : _ -> h'
    [] -> h
  where
    (target, _) = decodeCompact h.bits
    withNonce n =
      BlockHeader
        { version = h.version,
          prev = h.prev,
          merkle = h.merkle,
          timestamp = h.timestamp,
          bits = h.bits,
          nonce = n
        }

spec :: Spec
spec = do
  chainSpec
  heapSpec
  announcedHeapSpec
  referenceSpec
  costSpec
  tipCostSpec

chainSpec :: Spec
chainSpec = forM_ [btcRegTest, bchRegTest] $ \net ->
  describe ("header chain on " <> net.name) $ do
    t0 <- runIO $ subtract 6000 <$> nowTimestamp
    let main = mkHeaders net 0 net.genesisHeader t0 4500
        short = take 20 main
        hashAt i = headerHash (main !! (i - 1))
        nodeHash = headerHash . (.header)
        fast = withChainTest net 1
        slow = withChainTest net 600

    describe "initial sync" $ do
      it "requests headers in batches until the peer runs out" $ slow $ \ct -> do
        a <- connectPeer ct "a"
        g1 <- expectGetHeaders a
        take 1 g1.locator `shouldBe` [headerHash net.genesisHeader]
        sendHeaders ct a (serveHeaders net main g1)
        g2 <- expectGetHeaders a
        take 1 g2.locator `shouldBe` [hashAt 2000]
        sendHeaders ct a (serveHeaders net main g2)
        g3 <- expectGetHeaders a
        take 1 g3.locator `shouldBe` [hashAt 4000]
        r3 <- return (serveHeaders net main g3)
        length r3 `shouldBe` 500
        sendHeaders ct a r3
        expectNoRequest 0.5 a
        best <- waitHeight ct 4500
        nodeHash best `shouldBe` hashAt 4500

      it "publishes best block and synced events once" $ slow $ \ct -> do
        a <- connectPeer ct "a"
        var <- newTVarIO main
        withServer ct a var $ \count -> do
          bn <- receiveWithin 30 "synced event" ct.events $ \case
            ChainSynced bn -> Just bn
            _ -> Nothing
          bn.height `shouldBe` 4500
          chainIsSynced ct.chain `shouldReturn` True
          readTVarIO count `shouldReturn` 3
          expectNothingWithin 0.5 "second synced event" ct.events $ \case
            ChainSynced _ -> Just ()
            _ -> Nothing

      it "does not consider old headers synced" $ slow $ \ct -> do
        let old = mkHeaders net 0 net.genesisHeader 1500000000 10
        _ <- syncPeer ct "a" old
        chainIsSynced ct.chain `shouldReturn` False

      it "has the headers of its peers when none is awaited, however old they are, and not without a peer" $
        slow $ \ct -> do
          -- nobody to have the headers of
          chainHasHeaders ct.chain `shouldReturn` False
          let old = mkHeaders net 0 net.genesisHeader 1500000000 10
          _ <- syncPeer ct "a" old
          chainHasHeaders ct.chain `shouldReturn` True
          chainIsSynced ct.chain `shouldReturn` False

      it "does not have the headers of its peers while a peer still sends them" $ slow $ \ct -> do
        a <- connectPeer ct "a"
        var <- newTVarIO main
        -- the peer is asked, and has not answered
        chainHasHeaders ct.chain `shouldReturn` False
        withServer ct a var $ \_ -> do
          _ <- waitHeight ct 4500
          eventually 10 "the chain to have the headers of its peer" (chainHasHeaders ct.chain)

      it "stops asking a peer that sends no headers" $ slow $ \ct -> do
        a <- connectPeer ct "a"
        _ <- expectGetHeaders a
        sendHeaders ct a []
        expectNoRequest 1 a

      it "syncs against every peer that connects" $ slow $ \ct -> do
        _ <- syncPeer ct "a" (take 10 main)
        b <- connectPeer ct "b"
        _ <- answer ct b (take 30 main)
        void $ waitHeight ct 30

      it "ignores duplicate connection events" $ slow $ \ct -> do
        a <- connectPeer ct "a"
        chainPeerConnected ct.chain a.peer
        _ <- answer ct a short
        expectNoRequest 1 a

      it "keeps headers across restarts" $ withTestDB $ \db -> do
        withChainOn net 600 db $ \ct -> void $ syncPeer ct "a" short
        withChainOn net 600 db $ \ct -> do
          bn <- receiveWithin 10 "best block" ct.events $ \case
            ChainBestBlock bn -> Just bn
            _ -> Nothing
          bn.height `shouldBe` 20
          bestHash ct `shouldReturn` hashAt 20

    describe "announcements" $ do
      it "requests headers when an unknown block is announced by inventory" $
        slow $ \ct -> do
          a <- syncPeer ct "a" (take 10 main)
          chainBlocksAnnounced ct.chain a.peer [hashAt 109]
          _ <- answer ct a (take 109 main)
          void $ waitHeight ct 109

      it "ignores inventory announcements of known blocks" $ slow $ \ct -> do
        a <- syncPeer ct "a" (take 10 main)
        chainBlocksAnnounced ct.chain a.peer [hashAt 5, hashAt 10]
        expectNoRequest 1 a

      it "imports announced headers that connect" $ slow $ \ct -> do
        a <- syncPeer ct "a" (take 10 main)
        sendHeaders ct a [main !! 10]
        _ <- waitHeight ct 11
        expectNoRequest 0.5 a

      it "requests headers when announced headers do not connect" $
        slow $ \ct -> do
          a <- syncPeer ct "a" (take 10 main)
          sendHeaders ct a (take 5 (drop 49 main))
          _ <- answer ct a (take 54 main)
          void $ waitHeight ct 54

      it "continues syncing a peer that sends a full batch unsolicited" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          b <- connectPeer ct "b"
          _ <- expectGetHeaders a
          sendHeaders ct b (take 2000 main)
          _ <- waitHeight ct 2000
          sendHeaders ct a []
          g <- expectGetHeaders b
          take 1 g.locator `shouldBe` [hashAt 2000]

      it "asks a peer that announces an unknown block while another peer syncs" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          b <- connectPeer ct "b"
          -- a holds the turn and never answers
          _ <- expectGetHeaders a
          chainBlocksAnnounced ct.chain b.peer [hashAt 100]
          g <- expectGetHeaders b
          take 1 g.locator `shouldBe` [headerHash net.genesisHeader]

      it "asks an announcing peer only once until it answers" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          b <- connectPeer ct "b"
          _ <- expectGetHeaders a
          chainBlocksAnnounced ct.chain b.peer [hashAt 100]
          _ <- expectGetHeaders b
          chainBlocksAnnounced ct.chain b.peer [hashAt 101]
          sendHeaders ct b (take 5 (drop 49 main))
          -- Bitcoin Cash Node answers an unconnected announcement at once,
          -- whatever is in flight
          case net.chain of
            Bitcoin -> expectNoRequest 1 b
            BitcoinCash -> void (expectGetHeaders b)
          -- headers that connect answer the request
          sendHeaders ct b (take 5 main)
          _ <- waitHeight ct 5
          chainBlocksAnnounced ct.chain b.peer [hashAt 102]
          void $ expectGetHeaders b

      it "keeps syncing peer when another peer announces headers" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          b <- connectPeer ct "b"
          g <- expectGetHeaders a
          sendHeaders ct b (take 5 main)
          _ <- waitHeight ct 5
          sendHeaders ct a (serveHeaders net short g)
          _ <- waitHeight ct 20
          -- b gets its turn once a is done
          void $ answer ct b (take 5 main)

      it "ignores messages from peers that are not connected" $
        slow $ \ct -> do
          x <- newFakePeer ct "x"
          sendHeaders ct x (take 5 main)
          chainBlocksAnnounced ct.chain x.peer [hashAt 5]
          expectNoRequest 1 x
          (.height) <$> chainGetBest ct.chain `shouldReturn` 0

    describe "reorganizations" $ do
      let fork n = mkHeaders net 1 (main !! 14) (t0 + 100) n
      it "keeps the first chain it saw when a fork has the same work" $ slow $ \ct -> do
        a <- syncPeer ct "a" short
        -- five headers on block 15 reach height 20, with the same work
        sendHeaders ct a (fork 5)
        let tip = headerHash (last (fork 5))
        eventually 10 "fork stored" $
          (/= Nothing) <$> chainGetBlock ct.chain tip
        bestHash ct `shouldReturn` hashAt 20

      it "switches to a fork with more work" $ slow $ \ct -> do
        a <- syncPeer ct "a" short
        sendHeaders ct a (fork 10)
        best <- waitHeight ct 25
        nodeHash best `shouldBe` headerHash (last (fork 10))
        chainBlockMain ct.chain (hashAt 20) `shouldReturn` False
        chainBlockMain ct.chain (hashAt 15) `shouldReturn` True
        Just old <- chainGetBlock ct.chain (hashAt 20)
        split <- chainGetSplitBlock ct.chain old best
        nodeHash <$> split `shouldBe` Just (hashAt 15)

      it "stays on the chain with more work" $ slow $ \ct -> do
        a <- syncPeer ct "a" short
        sendHeaders ct a (fork 3)
        let tip = headerHash (last (fork 3))
        eventually 10 "fork stored" $
          (/= Nothing) <$> chainGetBlock ct.chain tip
        bestHash ct `shouldReturn` hashAt 20
        chainBlockMain ct.chain tip `shouldReturn` False

    describe "misbehaving peers" $ do
      -- Bitcoin Cash Node charges 50 for it (@high-hash@)
      it "disconnects a peer that sends headers with invalid proof of work" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          _ <- expectGetHeaders a
          offend ct a 50 [invalidPow (main !! 0)]

      -- Bitcoin Core checks the proof of work of every header of the
      -- message before it stores any (@CheckHeadersPoW@); Bitcoin Cash Node
      -- stores the headers before the one that fails
      it "keeps the valid headers before one of bad proof of work only on Bitcoin Cash" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          _ <- expectGetHeaders a
          sendHeaders ct a (take 5 main <> [invalidPow (main !! 5)])
          case net.chain of
            BitcoinCash -> do
              bn <- receiveWithin 10 "best block at height 5" ct.events $ \case
                ChainBestBlock bn | bn.height == 5 -> Just bn
                _ -> Nothing
              nodeHash bn `shouldBe` hashAt 5
            Bitcoin -> do
              expectKilled a
              (.height) <$> chainGetBest ct.chain `shouldReturn` 0

      it "ends the turn of a peer whose full batch brings no new header" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          b <- connectPeer ct "b"
          _ <- answer ct a main
          _ <- waitHeight ct 2000
          -- asked for the headers after 2000, a sends the first 2000 again
          _ <- expectGetHeaders a
          sendHeaders ct a (take 2000 main)
          g <- expectGetHeaders b
          -- from the parent of the best header, as the reference nodes start
          take 1 g.locator `shouldBe` [hashAt 1999]

      -- Bitcoin Cash Node charges 20 for it (@disconnected-header@)
      it "disconnects a peer that sends headers that do not form a chain" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          _ <- expectGetHeaders a
          offend ct a 20 [main !! 0, main !! 2]

      it "syncs from another peer after disconnecting a misbehaving one" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          b <- connectPeer ct "b"
          _ <- expectGetHeaders a
          offend ct a 50 [invalidPow (main !! 0)]
          _ <- answer ct b short
          void $ waitHeight ct 20

      it "disconnects an unresponsive syncing peer and moves on" $
        fast $ \ct -> do
          a <- connectPeer ct "a"
          b <- connectPeer ct "b"
          _ <- expectGetHeaders a
          expectKilled a
          _ <- answer ct b short
          void $ waitHeight ct 20

      it "moves on when the syncing peer disconnects" $ slow $ \ct -> do
        a <- connectPeer ct "a"
        b <- connectPeer ct "b"
        _ <- expectGetHeaders a
        chainPeerDisconnected ct.chain a.peer
        _ <- answer ct b short
        void $ waitHeight ct 20

      it "never asks a peer for headers after it disconnects" $
        slow $ \ct -> do
          a <- connectPeer ct "a"
          b <- connectPeer ct "b"
          _ <- expectGetHeaders a
          -- queue a again while it is syncing
          chainBlocksAnnounced ct.chain a.peer [hashAt 5]
          -- Bitcoin Cash Node answers the announcement at once while the
          -- peer is connected (ProcessMessage, INV); that request is not
          -- one sent after the disconnection
          case net.chain of
            Bitcoin -> return ()
            BitcoinCash -> void (expectGetHeaders a)
          chainPeerDisconnected ct.chain a.peer
          _ <- answer ct b short
          _ <- waitHeight ct 20
          expectNoRequest 1 a

      it "waits for a peer reserved by someone else" $ fast $ \ct -> do
        other <- newOwner "other"
        a <- newFakePeer ct "a"
        True <- reservePeer other a.peer
        chainPeerConnected ct.chain a.peer
        expectNoRequest 1 a
        True <- releasePeer other a.peer
        void $ answer ct a short

      it "keeps its reservation when others try to release the peer" $
        slow $ \ct -> do
          other <- newOwner "other"
          a <- connectPeer ct "a"
          _ <- expectGetHeaders a
          False <- releasePeer other a.peer
          setFree a.peer
          fmap ownerName <$> peerHolder a.peer `shouldReturn` Just "Chain"
          False <- reservePeer other a.peer
          sendHeaders ct a []
          eventually 10 "peer released" $ (== Nothing) . fmap ownerName <$> peerHolder a.peer

    describe "stall recovery" $ do
      it "asks peers for headers when nothing happens for a while" $
        fast $ \ct -> do
          a <- syncPeer ct "a" (take 10 main)
          -- the peer finds blocks but never announces them
          var <- newTVarIO (take 30 main)
          withServer ct a var $ \_ -> void (waitHeight ct 30)

      it "recovers when the syncing peer stops responding" $ fast $ \ct -> do
        a <- connectPeer ct "a"
        _ <- expectGetHeaders a
        expectKilled a
        chainPeerDisconnected ct.chain a.peer
        b <- connectPeer ct "b"
        void $ answer ct b short

    describe "queries" $ do
      it "answers questions about the chain" $ slow $ \ct -> do
        _ <- syncPeer ct "a" short
        tip <- chainGetBest ct.chain
        Just anc <- chainGetAncestor ct.chain 10 tip
        nodeHash anc `shouldBe` hashAt 10
        ps <- chainGetParents ct.chain 15 tip
        map (.height) ps `shouldBe` [15 .. 19]
        map nodeHash ps `shouldBe` map hashAt [15 .. 19]
        chainGetBlock ct.chain (headerHash (main !! 100)) `shouldReturn` Nothing
        chainBlockMain ct.chain (headerHash (main !! 100)) `shouldReturn` False
        chainBlockMain ct.chain (hashAt 20) `shouldReturn` True
        Just n5 <- chainGetBlock ct.chain (hashAt 5)
        split <- chainGetSplitBlock ct.chain n5 tip
        nodeHash <$> split `shouldBe` Just (hashAt 5)

      it "names the missing block of a node that the store lacks the ancestors of" $ slow $ \ct -> do
        _ <- syncPeer ct "a" short
        tip <- chainGetBest ct.chain
        -- the node of header 101, whose skip block (at height 64) and
        -- parent the store, which has 20 headers, lacks; the walk down to
        -- height 10 takes the skip block first
        let stray = tip {header = main !! 100, height = 101, skip = hashAt 64}
            missing = show (hashAt 64)
        chainGetAncestorEither ct.chain 102 stray `shouldReturn` Right Nothing
        fmap (fmap nodeHash) <$> chainGetAncestorEither ct.chain 10 tip `shouldReturn` Right (Just (hashAt 10))
        chainGetAncestorEither ct.chain 10 stray >>= \case
          Left e -> e `shouldContain` missing
          Right a -> expectationFailure ("an answer from a store without the block: " <> show (nodeHash <$> a))
        (chainGetAncestor ct.chain 10 stray >>= evaluate)
          `shouldThrow` (\(ErrorCall e) -> missing `isInfixOf` e)

-- | The rules of the reference nodes for a headers sync: the low-work sync
-- of Bitcoin Core, the scores of Bitcoin Cash Node, the blocks that the
-- application marks invalid, and when each node asks for headers
-- announcements.
referenceSpec :: Spec
referenceSpec = describe "headers sync of the reference nodes" $ do
  t0 <- runIO $ subtract 6000 <$> nowTimestamp
  let main net = mkHeaders net 0 net.genesisHeader t0 4500
      -- regtest with the work of 3000 headers as the minimum: a regtest
      -- header has a work of 2, as the genesis block
      lowNet = btcRegTest {minimumChainWork = 2 * 3001, name = "btcreg"}
      low = mkHeaders lowNet 1 lowNet.genesisHeader t0 2500
      hashOf = headerHash
  describe "low-work sync of Bitcoin Core" $ do
    it "takes a chain above the minimum work only after it was downloaded twice" $
      withChainTest lowNet 600 $ \ct -> do
        let chain = main lowNet
        a <- connectPeer ct "a"
        g1 <- expectGetHeaders a
        g1.locator `shouldBe` [hashOf lowNet.genesisHeader]
        sendHeaders ct a (serveHeaders lowNet chain g1)
        -- the presync goes on from the last header, which is not stored
        g2 <- expectGetHeaders a
        take 1 g2.locator `shouldBe` [hashOf (chain !! 1999)]
        chainGetBlock ct.chain (hashOf (chain !! 1999)) `shouldReturn` Nothing
        sendHeaders ct a (serveHeaders lowNet chain g2)
        -- the work is reached: download again from the start
        g3 <- expectGetHeaders a
        take 1 g3.locator `shouldBe` [hashOf lowNet.genesisHeader]
        chainGetBlock ct.chain (hashOf (chain !! 0)) `shouldReturn` Nothing
        var <- newTVarIO chain
        sendHeaders ct a (serveHeaders lowNet chain g3)
        withServer ct a var $ \_ -> do
          best <- waitHeight ct 4500
          headerHash best.header `shouldBe` hashOf (last chain)

    it "stores no header of a chain below the minimum work, and syncs from an honest peer next" $
      withChainTest lowNet 600 $ \ct -> do
        m <- connectPeer ct "m"
        b <- connectPeer ct "b"
        g1 <- expectGetHeaders m
        sendHeaders ct m (serveHeaders lowNet low g1)
        g2 <- expectGetHeaders m
        sendHeaders ct m (serveHeaders lowNet low g2)
        var <- newTVarIO (main lowNet)
        withServer ct b var $ \_ -> void (waitHeight ct 4500)
        stored <- mapM (chainGetBlock ct.chain . hashOf) low
        length (filter (/= Nothing) stored) `shouldBe` 0

    it "ignores a short message of a chain below the minimum work" $
      withChainTest lowNet 600 $ \ct -> do
        m <- connectPeer ct "m"
        _ <- expectGetHeaders m
        sendHeaders ct m (take 100 low)
        expectNoRequest 0.5 m
        chainGetBlock ct.chain (hashOf (low !! 0)) `shouldReturn` Nothing

  forM_ [btcRegTest, bchRegTest] $ \net -> describe ("invalid blocks on " <> net.name) $ do
    let chain = main net
        short = take 20 chain
        fork n = mkHeaders net 1 (chain !! 14) (t0 + 100) n
        forkHash i = hashOf (fork 11 !! i)
    it "follows the best chain without a marked block, tells of it, and refuses headers on it" $
      withChainTest net 600 $ \ct -> do
        a <- syncPeer ct "a" short
        sendHeaders ct a (fork 10)
        _ <- waitHeight ct 25
        chainMarkInvalid ct.chain (forkHash 0) `shouldReturn` True
        receiveWithin 10 "invalidated" ct.events (\case ChainInvalidated n -> Just n.height; _ -> Nothing)
          `shouldReturn` 16
        bestHash ct `shouldReturn` hashOf (chain !! 19)
        chainIsInvalid ct.chain (forkHash 9) `shouldReturn` True
        chainIsInvalid ct.chain (hashOf (chain !! 19)) `shouldReturn` False
        tips <- chainTips ct.chain
        map (\t -> (t.node.height, t.invalid, t.valid.height)) tips
          `shouldMatchList` [(20, False, 20), (25, True, 15)]
        -- a new header on the marked branch
        sendHeaders ct a [fork 11 !! 10]
        expectKilled a
        chainGetBlock ct.chain (forkHash 10) `shouldReturn` Nothing

    it "disconnects a peer that sends the marked header itself" $
      withChainTest net 600 $ \ct -> do
        a <- syncPeer ct "a" short
        sendHeaders ct a (fork 10)
        _ <- waitHeight ct 25
        True <- chainMarkInvalid ct.chain (forkHash 0)
        b <- connectPeer ct "b"
        sendHeaders ct b [fork 10 !! 0]
        expectKilled b

    it "takes the marks off and follows the branch again" $
      withChainTest net 600 $ \ct -> do
        a <- syncPeer ct "a" short
        sendHeaders ct a (fork 10)
        _ <- waitHeight ct 25
        True <- chainMarkInvalid ct.chain (forkHash 0)
        _ <- waitHeight ct 20
        chainReconsider ct.chain (forkHash 5) `shouldReturn` True
        _ <- waitHeight ct 25
        bestHash ct `shouldReturn` forkHash 9
        chainReconsider ct.chain (forkHash 5) `shouldReturn` False

    it "keeps the marks across restarts and refuses to mark genesis or an unknown block" $ withTestDB $ \db -> do
      withChainOn net 600 db $ \ct -> do
        a <- syncPeer ct "a" short
        sendHeaders ct a (fork 10)
        _ <- waitHeight ct 25
        chainMarkInvalid ct.chain (hashOf net.genesisHeader) `shouldReturn` False
        chainMarkInvalid ct.chain (hashOf (chain !! 100)) `shouldReturn` False
        void (chainMarkInvalid ct.chain (forkHash 0))
      withChainOn net 600 db $ \ct -> do
        chainIsInvalid ct.chain (forkHash 9) `shouldReturn` True
        bestHash ct `shouldReturn` hashOf (chain !! 19)

  describe "unconnected announcements" $ do
    it "costs 20 for each tenth in a row on Bitcoin Cash, and drops the peer at 100" $
      withChainTest bchRegTest 600 $ \ct -> do
        let chain = main bchRegTest
        a <- syncPeer ct "a" (take 20 chain)
        forM_ [1 .. 49 :: Int] $ \i -> do
          sendHeaders ct a [chain !! (100 + i)]
          void (expectGetHeaders a)
        expectNothingWithin 0.3 "disconnection" a.inbox $ \case
          KillPeer -> Just ()
          _ -> Nothing
        sendHeaders ct a [chain !! 200]
        expectKilled a

    it "costs nothing on Bitcoin, and gets one request every two minutes" $
      withChainTest btcRegTest 600 $ \ct -> do
        let chain = main btcRegTest
        a <- syncPeer ct "a" (take 20 chain)
        replicateM_ 60 $ sendHeaders ct a [chain !! 300]
        _ <- expectGetHeaders a
        expectNoRequest 0.5 a

  describe "headers announcements" $ do
    it "are asked for by Bitcoin Core once the peer shows a chain above the minimum work" $
      withChainTest btcRegTest 600 $ \ct -> do
        a <- connectPeer ct "a"
        g <- receiveWithin 10 "getheaders" a.inbox $ \case
          SendMessage (MGetHeaders g) -> Just g
          SendMessage MSendHeaders -> error "sendheaders before any header"
          _ -> Nothing
        sendHeaders ct a (serveHeaders btcRegTest (take 10 (main btcRegTest)) g)
        expectSendHeaders a

    it "are asked for by Bitcoin Cash Node right after the handshake" $
      withChainTest bchRegTest 600 $ \ct -> do
        a <- connectPeer ct "a"
        receiveWithin 10 "first message" a.inbox (\case SendMessage m -> Just (msgType m); _ -> Nothing)
          `shouldReturn` MCSendHeaders

-- | What validating and storing a message of headers costs, as the chain
-- process does it ('chainRunHeaders' of 'connectBlocks', as
-- 'Haskoin.Node.Chain.importHeaders' runs it), in bytes allocated for each
-- header, at three heights of the chain. A cost that grew with the headers
-- already stored would make the sync of a chain of a million headers
-- quadratic: the cost at 100,000 headers must be within half of that at
-- 10,000. The bound on the cost itself fails the earlier store, which read
-- each node through the builder of cereal and read again the nodes that
-- the same message had just stored: about 780 kB a header on Bitcoin's
-- regtest and 150 kB on Bitcoin Cash's without optimisation (740 and 140
-- with it), against 210 and 35 now (170 and 25). Bytes allocated do not
-- depend on the load of the machine, so the margin can be smaller than for
-- a time. The rest on Bitcoin's regtest is haskoin-core's walk back to the
-- last block of normal difficulty, up to 143 blocks on this network.
costSpec :: Spec
costSpec = describe "cost of a header" $
  forM_ [(btcRegTest, 300000), (bchRegTest, 50000)] $ \(net, bound) ->
    it ("is the same at 10,000, 50,000 and 100,000 headers on " <> net.name) $
      withChainTest net 600 $ \ct -> do
        t0 <- subtract 200000 <$> nowTimestamp
        now <- nowTimestamp
        let hs = mkHeaders net 0 net.genesisHeader t0 100000
            batches = zip [1 :: Int ..] (chunksOf 2000 hs)
        costs <- fmap concat . forM batches $ \(i, b) -> do
          _ <- evaluate (sum (map (.nonce) b))
          a0 <- getAllocationCounter
          r <- chainRunHeaders ct.chain (connectBlocks net now b)
          either (const (return ())) (void . evaluate . length) r
          a1 <- getAllocationCounter
          return [(i * 2000, (a0 - a1) `div` fromIntegral (length b)) | i `elem` [5, 25, 50]]
        (.height) <$> chainGetBest ct.chain `shouldReturn` 100000
        let at h = maybe 0 id (lookup h costs)
        -- small projections only: the costs, not the headers
        costs `shouldSatisfy` (\cs -> length cs == 3 && all ((< bound) . snd) cs)
        (at 100000, at 10000) `shouldSatisfy` (\(far, near) -> far < near * 3 `div` 2)
  where
    chunksOf n xs = case splitAt n xs of
      ([], _) -> []
      (a, rest) -> a : chunksOf n rest

-- | The cost of a new tip of the application on Bitcoin Cash, where it may
-- finalize a block. Bitcoin Cash Node's @FindBlockToFinalize@ returns before
-- it walks in the first two hours after the start, and its walk stops at
-- the first header received two hours ago; the chain of 2.x walked from ten
-- below the tip down to the genesis block at each tip, with lookups in the
-- store, as long as every header was new. Here 3,000 headers come from a
-- peer, all new, and the chain started a moment ago: 50 tips must not walk.
-- Built without optimisation, the 50 tips take under a millisecond; with
-- the walk to genesis (the check of the start removed), 7 seconds. The
-- limit is one second. The pure count of the lookups is in
-- "Haskoin.Node.Chain.FinalizationSpec".
tipCostSpec :: Spec
tipCostSpec = describe "cost of a new tip" $
  it "is no walk down 3,000 new headers on Bitcoin Cash in the first two hours" $
    withChainTest bchRegTest 600 $ \ct -> do
      t0 <- subtract 6000 <$> nowTimestamp
      let hs = mkHeaders bchRegTest 0 bchRegTest.genesisHeader t0 3000
      var <- newTVarIO hs
      fp <- connectPeer ct "a"
      withServer ct fp var $ \_ -> void (waitHeight ct 3000)
      r <- timeout 1000000 $ do
        forM_ (drop 2950 hs) $ \h -> chainNewTip ct.chain (headerHash h)
        chainSync ct.chain
      r `shouldSatisfy` isJust
      (.height) <$> chainActiveTip ct.chain `shouldReturn` 3000
      isNothing <$> chainFinalized ct.chain `shouldReturn` True
