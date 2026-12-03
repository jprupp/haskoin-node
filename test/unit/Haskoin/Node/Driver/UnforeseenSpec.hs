-- | A hunt for the questions that the driver does not foresee
-- ("Haskoin.Node.Driver"): the environment of a machine is pure, so the
-- driver reads before each step what the step can ask, and a question it
-- did not read raises. The list follows the code of the machines, and drifts
-- when that code changes. Here random sequences of inputs run through the
-- driver on both networks, on a connection that a peer opened and one that
-- this node opened, side by side: headers of our chain and of forks, @inv@
-- and @getdata@ of blocks known and unknown, @getheaders@ and @getblocks@
-- with random locators, blocks and compact blocks, ticks with the clock
-- moved past the timeouts, and the tip and the best header of the node
-- moving and reorganising between the steps. No step may raise.
module Haskoin.Node.Driver.UnforeseenSpec (spec) where

import Control.Exception (SomeException, displayException, try)
import Control.Monad (foldM, forM, forM_, join, when)
import Data.IORef
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, mapMaybe)
import Data.Serialize (encode)
import Data.Set qualified as Set
import Data.Word (Word32)
import Data.Time.Clock.POSIX (POSIXTime, getPOSIXTime)
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node
import Haskoin.Node.Driver
import Haskoin.Node.Test
import NQE (withPublisher)
import Test.Hspec
import Test.QuickCheck

spec :: Spec
spec =
  describe "Haskoin.Node.Driver unforeseen questions" $
    forM_ [btcRegTest, bchRegTest] $ \net -> do
      world <- runIO (worldOf net)
      it ("no step raises, whatever the inputs, on " <> net.name) $
        withMaxSuccess 40 $
          property $ \(Events evs) -> ioProperty $ do
            (r, asked) <- runEvents net world evs
            return . cover 10 asked "a getdata of blocks went out" $ case r of
              Nothing -> property True
              Just why -> counterexample why False

-- | The branches of the chains of a test: the main chain, two forks that the
-- node may store, and one more that it learns only from a peer.
data Branch = Main | ForkA | ForkB | ForkC
  deriving stock (Eq, Show, Enum, Bounded)

-- | The blocks of each branch, and the height of the block of the main
-- chain that each fork leaves.
data World = World
  { blocks :: !(Map.Map BlockHash Block),
    branch :: Branch -> [Block],
    parentHeight :: Branch -> BlockHeight
  }

worldOf :: Network -> IO World
worldOf net = do
  t <- subtract 300000 <$> nowTimestamp
  let main = mkBlocks net 1 net.genesisHeader t 120
      off h tag n = mkBlocks net tag (main !! (h - 1)).header (t + 100 + tag) n
      forkA = off 40 2 60
      forkB = off 90 3 40
      forkC = off 20 4 30
      branch = \case
        Main -> main
        ForkA -> forkA
        ForkB -> forkB
        ForkC -> forkC
      parentHeight = \case
        Main -> 0
        ForkA -> 40
        ForkB -> 90
        ForkC -> 20
  return
    World
      { blocks = Map.fromList [(headerHash b.header, b) | b <- main <> forkA <> forkB <> forkC],
        branch = branch,
        parentHeight = parentHeight
      }

-- | The block of a branch at a height, if the branch has one there.
blockAt :: World -> Branch -> Int -> Maybe Block
blockAt w b h
  | h <= fromIntegral (w.parentHeight b) = if b == Main then Nothing else blockAt w Main h
  | otherwise = case drop (h - fromIntegral (w.parentHeight b) - 1) (w.branch b) of
      x : _ -> Just x
      [] -> Nothing

-- | The blocks of a branch up to a height, the oldest first, from the
-- genesis block on.
chainTo :: World -> Branch -> Int -> [Block]
chainTo w b h = mapMaybe (blockAt w b) [1 .. h]

-- | A connection: 0 is the one that the peer opened, 1 the one that this
-- node opened.
type Who = Int

data Event
  = -- | the node stores the headers of a branch up to a height, as from
    -- another peer
    Store !Branch !Int
  | -- | the tip of the application moves to a branch at a height, and the
    -- connections hear of it
    Tip !Branch !Int
  | -- | a peer sends the headers of a branch from a height, so many
    PeerHeaders !Who !Branch !Int !Int
  | PeerInv !Who !Branch !Int
  | PeerGetData !Who ![(Branch, Int)]
  | -- | getheaders, or getblocks, with a locator and a stop
    PeerGetHeaders !Who !Bool ![(Branch, Int)] !(Maybe (Branch, Int))
  | PeerCompact !Who !Branch !Int
  | PeerBlock !Who !Branch !Int
  | -- | the rest of the node asks a peer for a block
    Request !Who !Branch !Int
  | -- | so many seconds pass, then a tick
    Tick !Who !POSIXTime
  deriving stock (Show)

newtype Events = Events [Event]
  deriving stock (Show)

instance Arbitrary Events where
  arbitrary = Events <$> resize 30 (listOf event)
    where
      br = elements [minBound .. maxBound]
      height = choose (0, 130)
      who = elements [0, 1]
      at = (,) <$> br <*> height
      event =
        frequency
          [ (2, Store <$> br <*> height),
            (2, Tip <$> br <*> height),
            (3, PeerHeaders <$> who <*> br <*> height <*> choose (1, 20)),
            (3, PeerInv <$> who <*> br <*> height),
            (1, PeerGetData <$> who <*> resize 4 (listOf at)),
            (2, PeerGetHeaders <$> who <*> arbitrary <*> resize 6 (listOf at) <*> oneof [return Nothing, Just <$> at]),
            (1, PeerCompact <$> who <*> br <*> height),
            (1, PeerBlock <$> who <*> br <*> height),
            (1, Request <$> who <*> br <*> height),
            (4, Tick <$> who <*> elements [0.1, 1, 5, 61, 601, 1201, 3601, 86401])
          ]

-- | Run the events on the two connections of a node; the first exception
-- that a step raised, with the event, if one did, and whether a connection
-- asked its peer for blocks: the block download ran.
runEvents :: Network -> World -> [Event] -> IO (Maybe String, Bool)
runEvents net w evs =
  withTestDB $ \db -> withTestLogger $ \logger -> withPublisher $ \pub ->
    withChain (ChainConfig db Nothing net pub 600 logger) $ \chain -> do
      let genesis = headerHash net.genesisHeader
          commit hs = chainCheckHeaders chain hs >>= chainCommitHeaders chain
      commit (map (.header) (chainTo w Main 30))
      tipRef <- newIORef genesis
      haveRef <- newIORef (Set.singleton genesis)
      clockRef <- newIORef =<< getPOSIXTime
      shared <- newShared
      askedRef <- newIORef False
      let app =
            ApplicationFor $ \_ ->
              (nullApplication net)
                { serves = fullNodeServices net,
                  tip = readIORef tipRef,
                  blockStatus = \h -> do
                    have <- readIORef haveRef
                    return (if Set.member h have then P.HaveData else P.HeaderOnly),
                  acceptBlock = \b -> do
                    modifyIORef' haveRef (Set.insert (headerHash b.header))
                    return P.BlockAccepted,
                  reconstruct = \cb -> return $ case Map.lookup (headerHash cb.header) w.blocks of
                    Just b -> P.CompactComplete b
                    Nothing -> P.CompactFailed
                }
          backend =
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
                application = app,
                ownNonce = const (return False),
                addresses = return [],
                shared = shared,
                clock = readIORef clockRef
              }
          roleOf 0 = RoleInbound
          roleOf _ = RoleOutbound
          hashAt b h = headerHash . (.header) <$> blockAt w b h
          -- a block that the world lacks: a random hash
          hashOr b h = fromMaybe (unknownAt h) (hashAt b h)
          unknownAt h = BlockHash (sha256 (encode (fromIntegral h :: Word32)))
          -- give inputs to a connection, and the inputs that its steps add;
          -- Left the first exception
          feed :: Who -> Event -> Maybe Session -> [In] -> IO (Either String (Maybe Session))
          feed _ _ Nothing _ = return (Right Nothing)
          feed _ _ (Just s) [] = return (Right (Just s))
          feed k ev (Just s) (i : is) =
            try (advance backend k s i) >>= \case
              Left (e :: SomeException) ->
                return (Left (unwords ["connection", show k, "on", show ev, "raised:", displayException e]))
              Right (s', st) -> do
                when (any isBlockRequest st.out) (writeIORef askedRef True)
                if st.done then return (Right Nothing) else feed k ev (Just s') (st.more <> is)
          isBlockRequest = \case
            OutMessage (MGetData (GetData ivs)) -> any ((`elem` [InvBlock, InvWitnessBlock]) . (.invType)) ivs
            _ -> False
          message k m = maybe [] (pure . InMessage) (forMachine (roleOf k) False m)
          inputsOf = \case
            Store _ _ -> []
            Tip _ _ -> []
            PeerHeaders k b from n ->
              [ (k, message k (headersMessage [x.header | Just x <- map (blockAt w b) [from .. from + n - 1]]))
              ]
            PeerInv k b h -> [(k, message k (MInv (Inv [InvVector InvBlock (hashOr b h).get])))]
            PeerGetData k xs ->
              [(k, message k (MGetData (GetData [InvVector InvBlock (hashOr b h).get | (b, h) <- xs])))]
            PeerGetHeaders k blocksToo xs stop ->
              let loc = [hashOr b h | (b, h) <- xs]
                  zero = "0000000000000000000000000000000000000000000000000000000000000000"
                  st = maybe zero (uncurry hashOr) stop
               in [ ( k,
                      message k $
                        if blocksToo
                          then MGetBlocks (GetBlocks 70016 loc st)
                          else MGetHeaders (GetHeaders 70016 loc st)
                    )
                  ]
            PeerCompact k b h ->
              [(k, message k (MCompactBlock (compactBlock (shortIdKind net) 1 x))) | Just x <- [blockAt w b h]]
            PeerBlock k b h -> [(k, message k (MBlock x)) | Just x <- [blockAt w b h]]
            Request k b h -> [(k, [InNotice (RequestBlock (hashOr b h))])]
            Tick k _ -> [(k, [InTick])]
          -- what the event changes in the node before the inputs
          change = \case
            Store b h -> commit (map (.header) (chainTo w b h))
            Tip b h -> do
              let path = chainTo w b h
              case reverse path of
                [] -> return ()
                top : _ -> do
                  commit (map (.header) path)
                  modifyIORef' haveRef (Set.union (Set.fromList (map (headerHash . (.header)) path)))
                  writeIORef tipRef (headerHash top.header)
            Tick _ dt -> modifyIORef' clockRef (+ dt)
            _ -> return ()
          notices = \case
            Tip b h -> case reverse (chainTo w b h) of
              top : _ -> [(k, [InNotice (NewTip [top.header])]) | k <- [0, 1]]
              [] -> []
            _ -> []
      now <- readIORef clockRef
      ver <- remoteVersion net (fullNodeServices net) 42
      let open k = Just (openSession backend (roleOf k) AddrIPv4 False (floor (now * 1000000)) (fromIntegral k + 1))
          hello = [InMessage (MVersion ver), InMessage MVerAck, InTick]
      start <- forM [0, 1] $ \k -> fmap (k,) <$> feed k (Tick k 0) (open k) hello
      result <- case sequence start of
        Left why -> return (Just why)
        Right sessions0 -> do
          let go _ [] = return Nothing
              go sessions (ev : more) = do
                change ev
                let ins = notices ev <> inputsOf ev
                r <-
                  foldM
                    ( \acc (k, is) -> case acc of
                        Left why -> return (Left why)
                        Right ss -> do
                          out <- feed k ev (join (lookup k ss)) is
                          return ((\s -> (k, s) : filter ((/= k) . fst) ss) <$> out)
                    )
                    (Right sessions)
                    ins
                case r of
                  Left why -> return (Just why)
                  Right ss -> go ss more
          go sessions0 evs
      asked <- readIORef askedRef
      return (result, asked)
