-- | What a step of a connection reads of the header store
-- ("Haskoin.Node.Driver"): a real chain of headers in a temporary
-- database, read through a backend that counts every read of a header.
module Haskoin.Node.Driver.ReadsSpec (spec) where

import Control.Exception (throwIO)
import Control.Monad (foldM, forM, forM_)
import Data.IORef
import Data.Set qualified as Set
import Data.Time.Clock.POSIX (getPOSIXTime)
import Haskoin
import Haskoin.Node
import Haskoin.Node.Application.Memory
import Haskoin.Node.Driver
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node.Test
import NQE (withPublisher)
import Test.Hspec
import Test.QuickCheck

spec :: Spec
spec = describe "Haskoin.Node.Driver reads" $ do
  forM_ [("Bitcoin Core", btcRegTest), ("Bitcoin Cash Node", bchRegTest)] $ \(name, net) ->
    describe name $ do
      -- On a network as quiet as a test network with a few peers, these
      -- steps are nearly all that a node does: each connection ticks ten
      -- times a second. Each of them read some eighty headers on this chain
      -- of a hundred (two locators), and some four hundred on a public test
      -- network. The best header is read from the memory of the chain.
      it "reads no header for a tick, a ping or a transaction while the tip and the best header stay" $
        withCounted net $ \_ counts feed start -> do
          s <- handshake net feed start
          quietSteps counts feed s
      -- A peer that has the chain of the node and announced its tip: the
      -- block download looks at the peer on every tick, and finds nothing
      -- to ask.
      it "reads no header for those steps from a peer that announced the tip" $
        withCounted net $ \chain counts feed start -> do
          s0 <- handshake net feed start
          bestNow <- chainGetBest chain
          (s, _) <- feed s0 [InMessage (MInv (Inv [InvVector InvBlock (headerHash bestNow.header).get])), InTick]
          quietSteps counts feed s
      -- A new header that becomes the tip and the best header: the step of
      -- the message reads its parent; the next step the locator of the new
      -- best header, for all the connections at once; the one after nothing.
      it "reads a new best header once, and then nothing" $
        withCounted net $ \chain counts feed start -> do
          s <- handshake net feed start
          bestNow <- chainGetBest chain
          t <- nowTimestamp
          let new = mkHeaders net 3 bestNow.header t 1
              counting i s0 = do
                writeIORef counts mempty
                (s1, _) <- feed s0 [i]
                c <- readIORef counts
                return (s1, c)
          (s1, onHeaders) <- counting (InMessage (headersMessage new)) s
          (s2, next) <- counting InTick s1
          (_, later) <- counting InTick s2
          (onHeaders.nLocator, onHeaders.nHeader <= 2, onHeaders.nAncestor) `shouldBe` (0, True, 0)
          (next.nLocator <= 1, next.nAncestor) `shouldBe` (True, 0)
          later {nBest = 0} `shouldBe` mempty
      -- The initial getheaders to a peer that connected, from the parent
      -- of the best header (@GetLocator@ of both nodes): every entry, down
      -- to the genesis block. A locator cut short is answered from the
      -- genesis block by a peer that knows none of what is left of it.
      it "sends the whole locator of the parent of the best header in its first getheaders" $
        withCounted net $ \chain _ feed start -> do
          -- The machine of Bitcoin Cash Node of haskoin-core before
          -- 9d607aad walked the blocks that the step looked up, and sent the
          -- best header alone, where it meant the parent with 17 more
          -- entries down to the genesis block.
          ver <- remoteVersion net (fullNodeServices net) 42
          (_, out) <- feed start [InMessage (MVersion ver), InMessage MVerAck, InTick]
          bestNow <- chainGetBest chain
          parent <- chainGetBlock chain bestNow.header.prev >>= maybe (fail "no parent of the best header") return
          expected <- chainLocator chain parent
          [gh.locator | OutMessage (MGetHeaders gh) <- out] `shouldBe` [expected]
      -- After a full message of headers the machine asks for more from
      -- its last header, which the store did not have when the step began:
      -- the entries above the parent of the first header come from the
      -- message, and those below it from the driver (@locatorBelow@).
      it "sends the whole locator of the last header after a full headers message" $
        withCounted net $ \chain counts feed start -> do
          s <- handshake net feed start
          bestNow <- chainGetBest chain
          t <- nowTimestamp
          let new = mkHeaders net 4 bestNow.header (t - 900) 2000
          writeIORef counts mempty
          (_, out) <- feed s [InMessage (headersMessage new)]
          c <- readIORef counts
          lastNode <- case reverse new of
            h : _ -> chainGetBlock chain (headerHash h) >>= maybe (fail "the headers were not stored") return
            [] -> fail "no headers"
          expected <- chainLocator chain lastNode
          [gh.locator | OutMessage (MGetHeaders gh) <- out] `shouldBe` [expected]
          -- each header of the message is looked up (2000 reads that find
          -- nothing), then its parent and the entries below it, a walk of
          -- the store each: 2015
          c.nLocator `shouldBe` 0
          c.nHeader `shouldSatisfy` (< 2050)
  sameAnswersSpec

-- | A tick, a ping, the inv of a transaction and the transaction, each
-- read no header.
quietSteps :: IORef Counts -> Feed -> Session -> Expectation
quietSteps counts feed s = do
  let tx = coinbaseTx 9 1
      inputs =
        [ ("tick", InTick),
          ("ping", InMessage (MPing (Ping 7))),
          ("inv of a transaction", InMessage (MInv (Inv [InvVector InvTx (txHash tx).get]))),
          ("tx", InMessage (MTx tx))
        ]
  seen <- forM inputs $ \(what, i) -> do
    writeIORef counts mempty
    _ <- feed s [i]
    c <- readIORef counts
    return (what :: String, c {nBest = 0})
  seen `shouldBe` [(what, mempty) | (what, _) <- inputs]

-- | The memo of the connections against the reads of the backend. A chain
-- of two branches in a temporary database grows, its best header moves
-- from one branch to the other, the tip of the application goes anywhere,
-- and the status of blocks changes; at every turn the gather of a step,
-- with what it may want, must give the same answers both ways. The memo
-- lives through the whole run, as it does in a node.
sameAnswersSpec :: Spec
sameAnswersSpec =
  describe "the memo" $
    forM_ [btcRegTest, bchRegTest] $ \net ->
      it ("gives the answers of the backend across new best headers and reorganisations on " <> net.name) $
        withMaxSuccess 50 $ \(Events evs) -> ioProperty $ withChainOf net $ \chain -> do
          t <- subtract 100000 <$> nowTimestamp
          let mainHs = mkHeaders net 1 net.genesisHeader t 60
              forkHs = case drop 9 mainHs of
                fork : _ -> mkHeaders net 2 fork (t + 50) 70
                [] -> []
              commit hs = chainCheckHeaders chain hs >>= chainCommitHeaders chain
          commit (take 30 mainHs)
          tipRef <- newIORef (headerHash net.genesisHeader)
          statusRef <- newIORef Set.empty
          shared <- newShared
          sizes <- newIORef (30 :: Int, 0 :: Int)
          let backend = plainBackend net chain shared tipRef statusRef
          results <- forM evs $ \ev -> do
            (nm, nf) <- readIORef sizes
            let stored = take nm mainHs <> take nf forkHs
                -- the genesis block is the first position
                pick i = case drop (i `mod` (length stored + 1)) (net.genesisHeader : stored) of
                  h : _ -> headerHash h
                  [] -> headerHash net.genesisHeader
            case ev of
              GrowMain k -> do
                commit (take k (drop nm mainHs))
                writeIORef sizes (min 60 (nm + k), nf)
                return True
              GrowFork k -> do
                commit (take k (drop nf forkHs))
                writeIORef sizes (nm, min 70 (nf + k))
                return True
              MoveTip i -> writeIORef tipRef (pick i) >> return True
              TipAtBest -> do
                b <- chainGetBest chain
                writeIORef tipRef (headerHash b.header)
                return True
              Toggle i -> do
                let h = pick i
                    flipped st = if Set.member h st then Set.delete h st else Set.insert h st
                modifyIORef' statusRef flipped
                return True
              Gather g -> do
                let w =
                      Wanted
                        { lookups = map pick g.lookupsAt <> [unknown],
                          after = (\(is, n) -> (map pick is, n)) <$> g.afterAt,
                          locators = map pick g.locatorsAt,
                          locating = g.locate,
                          below = Nothing,
                          fresh = Nothing,
                          tops = map pick g.topsAt,
                          common = pick <$> g.commonAt,
                          announced = map pick g.announcedAt,
                          flyingHere = [],
                          limited = False,
                          cashNode = g.locate,
                          bodies = [],
                          compacts = [],
                          txids = [],
                          pool = False
                        }
                withApp backend $ \app -> do
                  memo <- gather backend app 0 w
                  plain <- gatherDirect backend app 0 w
                  -- small projections only: equal or not
                  return (sameAnswers memo plain)
          return (and results)
  where
    unknown = "00000000000000000000000000000000000000000000000000000000000000ff"

-- | What happens between two steps of the property, or a step.
data Event
  = GrowMain !Int
  | GrowFork !Int
  | MoveTip !Int
  | TipAtBest
  | Toggle !Int
  | Gather !Asked
  deriving stock (Show)

-- | What a step wants, as positions among the stored headers.
data Asked = Asked
  { lookupsAt :: ![Int],
    topsAt :: ![Int],
    commonAt :: !(Maybe Int),
    announcedAt :: ![Int],
    afterAt :: !(Maybe ([Int], Int)),
    locatorsAt :: ![Int],
    locate :: !Bool
  }
  deriving stock (Show)

newtype Events = Events [Event]
  deriving stock (Show)

instance Arbitrary Events where
  arbitrary = Events <$> resize 40 (listOf event)
    where
      position = choose (0, 200)
      event =
        frequency
          [ (2, GrowMain <$> choose (1, 8)),
            (2, GrowFork <$> choose (1, 10)),
            (2, MoveTip <$> position),
            (2, return TipAtBest),
            (2, Toggle <$> position),
            ( 8,
              fmap Gather $
                Asked
                  <$> resize 4 (listOf position)
                  <*> resize 2 (listOf position)
                  <*> oneof [return Nothing, Just <$> position]
                  <*> resize 2 (listOf position)
                  <*> oneof [return Nothing, (\a b -> Just (a, b)) <$> resize 3 (listOf position) <*> choose (1, 30)]
                  <*> resize 3 (listOf position)
                  <*> arbitrary
            )
          ]

-- | A chain in a temporary database.
withChainOf :: Network -> (Chain -> IO a) -> IO a
withChainOf net f =
  withTestDB $ \db -> withTestLogger $ \logger -> withPublisher $ \pub ->
    withChain (ChainConfig db Nothing net pub 600 logger) f

-- | The backend of a chain, with an application whose tip and statuses the
-- property sets: a block has its data when it is in the set.
plainBackend :: Network -> Chain -> Shared -> IORef BlockHash -> IORef (Set.Set BlockHash) -> Backend
plainBackend net chain shared tipRef statusRef =
  Backend
    { net = net,
      best = chainGetBest chain,
      header = chainGetBlock chain,
      ancestor = chainGetAncestor chain,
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
                st <- readIORef statusRef
                return (if Set.member h st then P.HaveData else P.HeaderOnly)
            },
      ownNonce = const (return False),
      addresses = return [],
      shared = shared,
      clock = getPOSIXTime
    }

-- | The application of a backend, for the machine of its network.
withApp :: Backend -> (forall n. Application n -> IO a) -> IO a
withApp b f = case P.machine b.net of
  P.SomeMachine m -> case b.application of
    ApplicationFor g -> f (g m)

-- | Reads of the header store, by the function of the backend that asked.
data Counts = Counts
  { -- | the best header
    nBest :: !Int,
    -- | a header, for itself or on the way to an ancestor or a locator
    nHeader :: !Int,
    -- | calls of 'ancestor', each a walk of 'headers'
    nAncestor :: !Int,
    -- | calls of 'locator', each a walk of 'headers'
    nLocator :: !Int
  }
  deriving stock (Eq, Show)

instance Semigroup Counts where
  a <> b =
    Counts
      { nBest = a.nBest + b.nBest,
        nHeader = a.nHeader + b.nHeader,
        nAncestor = a.nAncestor + b.nAncestor,
        nLocator = a.nLocator + b.nLocator
      }

instance Monoid Counts where
  mempty = Counts 0 0 0 0

-- | A reader of headers that counts.
data Reader = Reader !Chain !(IORef Counts)

-- | Run a function of haskoin-core whose reads are counted, by reading
-- headers through the reader.
counted :: forall a. Reader -> (forall m. (BlockHeaders m) => m a) -> IO a
counted (Reader ch r) act = case act :: Via a of Via f -> f readOne
  where
    readOne h = do
      modifyIORef' r (<> mempty {nHeader = 1})
      chainGetBlock ch h

-- | A monad of header functions that reads through a given function.
newtype Via a = Via ((BlockHash -> IO (Maybe BlockNode)) -> IO a)

instance Functor Via where
  fmap f (Via g) = Via (fmap f . g)

instance Applicative Via where
  pure a = Via (\_ -> pure a)
  Via f <*> Via a = Via (\r -> f r <*> a r)

instance Monad Via where
  Via a >>= k = Via (\r -> a r >>= \x -> case k x of Via b -> b r)

instance BlockHeaders Via where
  getBlockHeader h = Via ($ h)
  getBestBlockHeader = Via (\_ -> throwIO (userError "Via: no best header"))
  addBlockHeader _ = Via (\_ -> throwIO (userError "Via: read only"))
  setBestBlockHeader _ = Via (\_ -> throwIO (userError "Via: read only"))
  addBlockHeaders _ = Via (\_ -> throwIO (userError "Via: read only"))

type Feed = Session -> [In] -> IO (Session, [Outgoing])

-- | A connection opened by a peer, with a chain of a hundred headers and an
-- application whose tip is the best header, read through a backend that
-- counts.
withCounted :: Network -> (Chain -> IORef Counts -> Feed -> Session -> IO a) -> IO a
withCounted net f =
  withTestDB $ \db -> withTestLogger $ \logger -> withPublisher $ \pub ->
    withChain (ChainConfig db Nothing net pub 600 logger) $ \chain -> do
      t <- nowTimestamp
      let hs = mkHeaders net 7 net.genesisHeader (t - 1000) 100
      chainCheckHeaders chain hs >>= chainCommitHeaders chain
      mem <- newMemory net
      shared <- newShared
      counts <- newIORef mempty
      now <- getPOSIXTime
      let rd = Reader chain counts
          bump c = modifyIORef' counts (<> c)
          backend =
            Backend
              { net = net,
                best = bump mempty {nBest = 1} >> chainGetBest chain,
                header = \h -> bump mempty {nHeader = 1} >> chainGetBlock chain h,
                ancestor = \h bn -> do
                  bump mempty {nAncestor = 1}
                  counted rd (getAncestor h bn),
                locator = \bn -> do
                  bump mempty {nLocator = 1}
                  counted rd (blockLocator bn) >>= either fail return,
                checkHeaders = chainCheckHeaders chain,
                commitHeaders = chainCommitHeaders chain,
                newLowWork = chainNewHeadersSync chain,
                encrypted = False,
                application = atBest chain (memoryApplication mem),
                ownNonce = const (return False),
                addresses = return [],
                shared = shared,
                clock = getPOSIXTime
              }
      f chain counts (feedWith backend) (openSession backend RoleInbound AddrIPv4 False (floor (now * 1000000)) 1)
  where
    atBest chain (ApplicationFor g) =
      ApplicationFor (\m -> (g m) {tip = headerHash . (.header) <$> chainGetBest chain})

feedWith :: Backend -> Feed
feedWith b = go
  where
    go s0 = foldM one (s0, [])
    one (s, out) i = do
      (s', st) <- advance b 0 s i
      (s'', more) <- go s' st.more
      return (s'', out <> st.out <> more)

-- | The version and verack of the peer, and a tick.
handshake :: Network -> Feed -> Session -> IO Session
handshake net feed s0 = do
  ver <- remoteVersion net (fullNodeServices net) 42
  fst <$> feed s0 [InMessage (MVersion ver), InMessage MVerAck, InTick]
