-- | The block download machine against a simulated network: peers with
-- their own latency and bandwidth, that stall, disconnect, withhold blocks
-- or lie about the blocks they have, and an application that takes time to
-- store what it is handed. The stalling scenario of Bitcoin Core's
-- @p2p_ibd_stalling.py@ is replayed step by step.
module Haskoin.Node.Download.MachineSpec (spec) where

import Data.ByteString.Char8 qualified as C8
import Data.Int (Int64)
import Data.List (sort)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe)
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Word (Word64)
import Haskoin
  ( BlockHash (..),
    bchRegTest,
    btc,
    btcRegTest,
    nodeNetwork,
    nodeNetworkLimited,
    nodeWitness,
    sha256,
  )
import Haskoin.Node.Download.Machine
import Test.Hspec
import Test.Hspec.QuickCheck (modifyMaxSuccess, prop)
import Test.QuickCheck hiding (Discard)

spec :: Spec
spec = describe "Haskoin.Node.Download.Machine" $ do
  describe "parameters" paramSpec
  describe "choosing blocks" chooseSpec
  describe "stalling, as p2p_ibd_stalling.py" stallingSpec
  describe "bulk mode against a simulated network" bulkSpec
  describe "tip mode against a simulated network" tipSpec
  describe "throughput in simulation" throughputSpec
  describe "compact blocks" compactSpec

-- * Helpers

hashOf :: Int -> BlockHash
hashOf i = BlockHash (sha256 (C8.pack (show i)))

chainOf :: Int -> [BlockHash]
chainOf n = map hashOf [1 .. n]

full :: Word64
full = nodeNetwork + nodeWitness

outboundPeer :: PeerInfo
outboundPeer = PeerInfo {services = full, outbound = True, compact = False}

-- | A download of a chain of @n@ blocks above the genesis block.
withChain :: Params -> Int -> Download Int Int
withChain prm n = fst (step 0 (NewChain 0 (chainOf n)) (newDownload prm (hashOf 0)))

feed :: Int64 -> [Input Int Int] -> Download Int Int -> (Download Int Int, [Output Int Int])
feed t is d0 = foldl' (\(d, os) i -> let (d', o) = step t i d in (d', os <> o)) (d0, []) is

requests :: [Output Int Int] -> [(Int, BlockHash)]
requests os = [(p, h) | Request p fs <- os, Full h <- fs]

regtest :: Params
regtest = params btcRegTest

paramSpec :: Spec
paramSpec = do
  it "has the values of Bitcoin Core on Bitcoin" $ do
    let p = params btc
    p.reference `shouldBe` Core
    (p.window, p.perPeer, p.stallDefault, p.stallMax) `shouldBe` (1024, 16, 2, 64)
    (p.timeoutBase, p.timeoutPerPeer, p.limitedBlocks, p.compactPerBlock) `shouldBe` (100, 50, 288, 3)
    p.spacing `shouldBe` 600000000
    p.witnessFrom `shouldBe` Just 481824
  it "has the values of Bitcoin Cash Node on Bitcoin Cash, with no adaptive stalling timeout" $ do
    let p = params bchRegTestNet
    p.reference `shouldBe` BitcoinCashNode
    (p.stallDefault, p.stallMax) `shouldBe` (2, 2)
    p.witnessFrom `shouldBe` Nothing
  where
    bchRegTestNet = bchRegTest

-- * Choosing blocks

chooseSpec :: Spec
chooseSpec = do
  it "asks a peer for at most 16 blocks in tip mode, the lowest first" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 100))
        (_, os) = feed 0 [Connected 1 outboundPeer, Availability 1 (Avail 100 100 True)] d
    map snd (requests os) `shouldBe` map hashOf [1 .. 16]
  it "asks nothing of a peer whose chain has too little work" $ do
    let d = withChain regtest 100
        (_, os) = feed 0 [Connected 1 outboundPeer, Availability 1 (Avail 100 100 False)] d
    requests os `shouldBe` []
  it "never asks two peers for the same block" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 100))
        (_, os) = feed 0 (concat [[Connected p outboundPeer, Availability p (Avail 100 100 True)] | p <- [1 .. 5]]) d
        hs = map snd (requests os)
    length hs `shouldBe` 80
    Set.size (Set.fromList hs) `shouldBe` 80
  it "asks a peer for no block above its chain" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 100))
        (_, os) = feed 0 [Connected 1 outboundPeer, Availability 1 (Avail 5 5 True)] d
    map snd (requests os) `shouldBe` map hashOf [1 .. 5]
  it "asks no peer without the witness service for a block with witness data" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 100))
        old = outboundPeer {services = nodeNetwork}
        (_, os) = feed 0 [Connected 1 old, Availability 1 (Avail 100 100 True)] d
    requests os `shouldBe` []
  it "asks a limited peer only for its last 286 blocks, after initial block download" $ do
    let d0 = fst (step 0 (SetMode Tip) (withChain regtest 1000))
        d = fst (step 0 (SetTip 600 False) d0)
        limited = outboundPeer {services = nodeNetworkLimited + nodeWitness}
        (_, os) = feed 0 [Connected 1 limited, Availability 1 (Avail 1000 1000 True)] d
    map snd (requests os) `shouldBe` map hashOf [715 .. 730]
  it "asks a limited peer for nothing during initial block download" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 1000))
        limited = outboundPeer {services = nodeNetworkLimited + nodeWitness}
        (_, os) = feed 0 [Connected 1 limited, Availability 1 (Avail 1000 1000 True)] d
    requests os `shouldBe` []
  it "re-requests the blocks of a peer that disconnects from another peer" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 20))
        (d1, os1) = feed 0 [Connected 1 outboundPeer, Availability 1 (Avail 20 20 True)] d
        (d2, os2) = feed 0 [Connected 2 outboundPeer, Availability 2 (Avail 20 20 True)] d1
        (_, os3) = feed 1 [Disconnected 1] d2
    map snd (requests os1) `shouldBe` map hashOf [1 .. 16]
    map snd (requests os2) `shouldBe` map hashOf [17 .. 20]
    map snd (requests os3) `shouldBe` map hashOf [1 .. 12]
  it "drops a peer whose first block is in flight longer than the download timeout" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 20))
        (d1, _) = feed 0 [Connected 1 outboundPeer, Availability 1 (Avail 20 20 True)] d
        -- one peer downloading: one block interval
        (_, early) = step 600000000 Tick d1
        (_, late) = step 600000001 Tick d1
    [r | Drop _ r <- early] `shouldBe` []
    [r | Drop _ r <- late] `shouldBe` [DownloadTimeout]
  it "gives the timeout half a block interval more for each other peer downloading" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 40))
        (d1, _) = feed 0 (concat [[Connected p outboundPeer, Availability p (Avail 40 40 True)] | p <- [1, 2]]) d
        (_, early) = step 900000000 Tick d1
        (_, late) = step 900000001 Tick d1
    [r | Drop _ r <- early] `shouldBe` []
    sort [p | Drop p DownloadTimeout <- late] `shouldBe` [1, 2]
  it "takes an unrequested block of the chain no more than 288 blocks above the tip" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 400))
        (d1, _) = step 0 (Connected 1 outboundPeer) d
        (_, near) = step 0 (Received 1 (hashOf 288) (Just 288) 100 288) d1
        (_, far) = step 0 (Received 1 (hashOf 289) (Just 289) 100 289) d1
        (_, off) = step 0 (Received 1 (hashOf 9999) Nothing 100 0) d1
    [() | Validate {} <- near] `shouldBe` [] -- waits for its parents
    pendingBytes (fst (step 0 (Received 1 (hashOf 288) (Just 288) 100 288) d1)) `shouldBe` 100
    pendingBytes (fst (step 0 (Received 1 (hashOf 289) (Just 289) 100 289) d1)) `shouldBe` 0
    far `shouldBe` [Discard (hashOf 289)]
    off `shouldBe` [Discard (hashOf 9999)]
  it "ignores notfound in tip mode, and takes the block off the peer in bulk mode" $ do
    let base = withChain regtest 20
        start m = feed 0 [SetMode m, Connected 1 outboundPeer, Availability 1 (Avail 20 20 True)] base
        (dt, _) = start Tip
        (db, _) = start Bulk
    inFlight 1 (fst (step 1 (NotFound 1 [hashOf 3]) dt)) `shouldBe` 16
    let (db', os) = step 1 (NotFound 1 [hashOf 3]) db
    hashOf 3 `elem` peerFlights 1 db' `shouldBe` False
    -- nothing at or above the block is asked again of that peer
    [h | (_, h) <- requests os, h `elem` map hashOf [3 .. 20]] `shouldBe` []
  it "re-requests nothing that the application has" $ do
    let d0 = withChain regtest 50
        d = fst (step 0 (Have [1 .. 40]) d0)
        (_, os) = feed 0 [Connected 1 outboundPeer, Availability 1 (Avail 50 50 True)] d
    map snd (requests os) `shouldBe` map hashOf [41 .. 50]
  it "hands blocks over in order in tip mode" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 5))
        (d1, _) = feed 0 [Connected 1 outboundPeer, Availability 1 (Avail 5 5 True)] d
        (d2, o1) = step 1 (Received 1 (hashOf 2) (Just 2) 10 2) d1
        (_, o2) = step 1 (Received 1 (hashOf 1) (Just 1) 10 1) d2
    [ht | Validate ht _ _ <- o1] `shouldBe` []
    [ht | Validate ht _ _ <- o2] `shouldBe` [1, 2]
  it "hands blocks over as they arrive in bulk mode" $ do
    let d = withChain regtest 5
        (d1, _) = feed 0 [Connected 1 outboundPeer, Availability 1 (Avail 5 5 True)] d
        (_, o1) = step 1 (Received 1 (hashOf 4) (Just 4) 10 4) d1
    [ht | Store ht _ _ <- o1] `shouldBe` [4]
  it "forgets the requests for a block marked invalid and for its descendants" $ do
    let d = withChain regtest 40
        (d1, _) = feed 0 (concat [[Connected p outboundPeer, Availability p (Avail 40 40 True)] | p <- [1, 2]]) d
        (d2, os) = step 1 (Invalidated 10 (hashOf 10)) d1
        left = peerFlights 1 d2 <> peerFlights 2 d2
    os `shouldBe` []
    left `shouldSatisfy` all (`elem` map hashOf [1 .. 9])
    length left `shouldBe` 9
    -- a block of the chain that was cut arrives: it is discarded
    snd (step 2 (Received 1 (hashOf 12) Nothing 100 12) d2) `shouldSatisfy` elem (Discard (hashOf 12))
    -- an invalidation of a block that is not on the chain changes nothing
    map (`inFlight` fst (step 1 (Invalidated 10 (hashOf 99)) d1)) [1, 2] `shouldBe` [16, 16]
  it "drops the chain from a block that the application found invalid" $ do
    let d = fst (step 0 (SetMode Tip) (withChain regtest 5))
        (d1, _) = feed 0 [Connected 1 outboundPeer, Availability 1 (Avail 5 5 True)] d
        (d2, _) = step 1 (Received 1 (hashOf 1) (Just 1) 10 1) d1
        (d3, os) = step 1 (Validated 1 False) d2
    os `shouldBe` [Invalid 1 (hashOf 1)]
    -- the chain had five blocks: the four others stay in flight
    (inFlight 1 d3, prefixHeight d3) `shouldBe` (4, 0)

-- * Stalling

-- | @p2p_ibd_stalling.py@ of Bitcoin Core: five peers that withhold the
-- blocks at heights 1 and 501, and a chain of 1025 blocks.
stallingSpec :: Spec
stallingSpec = do
  let n = 1025
      withheld = [hashOf 1, hashOf 501]
      peers = [0 .. 4] :: [Int]
      -- every peer sends every block it is asked for but the withheld ones
      answer t (d, acc) =
        let go dd [] = (dd, [])
            go dd ((p, h) : rest)
              | h `elem` withheld = go dd rest
              | otherwise =
                  let ht = fromMaybe 0 (lookup h (zip (chainOf n) [1 ..]))
                      (dd', os) = step t (Received p h (Just ht) 100 ht) dd
                      (dd'', os') = go dd' (rest <> requests os)
                   in (dd'', os <> os')
         in go d acc
      settle t (d, os) = let (d', os') = answer t (d, requests os) in validateAll t (d', os')
      validateAll t (d, os) = case [ht | Validate ht _ _ <- os] of
        [] -> (d, os)
        hts ->
          let (d', os') = feed t [Validated ht True | ht <- hts] d
           in validateAll t (d', [o | o@(Validate {}) <- os'] <> [o | o@(Request {}) <- os'])
      start = fst (step 0 (SetMode Tip) (withChain (params btcRegTest) n))
      announce top d = feed 0 [Availability p (Avail top top True) | p <- peers] d
      connected = fst (feed 0 [Connected p outboundPeer | p <- peers] start)
      holderOf d = case [p | p <- peers, hashOf 1 `elem` peerFlights p d] of
        p : _ -> p
        [] -> -1
      (d1, _) = settle 0 (announce (n - 1) connected)
  it "does not disconnect a staller while the window is not full" $ do
    Map.size (Map.filter (> 0) (Map.fromList [(p, inFlight p d1) | p <- peers])) `shouldBe` 2
    let (_, os) = step 3000000 Tick d1
    [p | Drop p _ <- os] `shouldBe` []
  it "disconnects the staller 2 seconds after the window is full, then 4, then 8, and decays to 2" $ do
    let (d2, _) = announce n d1
        holder = holderOf d2
        (_, none) = step 2000000 Tick d2
        (d3, os3) = step 2000001 Tick d2
    [p | Drop p _ <- none] `shouldBe` []
    [(p, r) | Drop p r <- os3] `shouldBe` [(holder, Stalling)]
    stallTimeout d3 `shouldBe` 4
    -- the block went to another peer at once, which withholds it too: its
    -- stall started with the same pass
    let holder2 = holderOf d3
        (_, none4) = step 6000001 Tick d3
        (d5, os5) = step 6000002 Tick d3
    holder2 `shouldNotBe` holder
    [p | Drop p _ <- none4] `shouldBe` []
    [(p, r) | Drop p r <- os5] `shouldBe` [(holder2, Stalling)]
    stallTimeout d5 `shouldBe` 8
    let holder3 = holderOf d5
        (_, none6) = step 14000002 Tick d5
        (d7, os7) = step 14000003 Tick d5
    [p | Drop p _ <- none6] `shouldBe` []
    [(p, r) | Drop p r <- os7] `shouldBe` [(holder3, Stalling)]
    -- the withheld block arrives: the blocks up to the second withheld one
    -- are validated, and the timeout decays back to 2
    let holder4 = holderOf d7
        (d8, os8) = step 14300000 (Received holder4 (hashOf 1) (Just 1) 100 1) d7
        (d9, _) = settle 14300000 (validateAll 14300000 (d8, os8))
    holder4 `shouldNotBe` (-1)
    stallTimeout d9 `shouldBe` 2
    tipHeight d9 `shouldBe` 500

-- * The simulated network

-- | What a simulated peer does.
data Behaviour
  = -- | sends every block it has, in order of the requests
    Honest
  | -- | sends this many blocks, then nothing more, staying connected
    StallAfter !Int
  | -- | disconnects at this time
    LeaveAt !Int64
  | -- | never sends these heights
    Withhold !(Set Int)
  | -- | claims a chain longer than it has, and answers @notfound@ (or
    -- nothing) for the blocks it lacks
    Lies !Bool
  deriving stock (Eq, Show)

data SimPeer = SimPeer
  { -- | microseconds each way
    latency :: !Int64,
    -- | bytes per second
    bandwidth :: !Int64,
    behaviour :: !Behaviour,
    -- | the height of the last block it really has
    has :: !Int
  }
  deriving stock (Eq, Show)

data Scenario = Scenario
  { blocks :: !Int,
    sizes :: ![Int],
    simPeers :: ![SimPeer],
    memBudget :: !Int,
    -- | bytes per second that the application stores
    appSpeed :: !Int64
  }
  deriving stock (Eq, Show)

data Event
  = EvTick
  | EvDeliver !Int !BlockHash
  | EvNotFound !Int !BlockHash
  | EvLeave !Int
  | EvStored !BlockHash
  | EvValidated !Int
  | EvConnect !Int
  deriving stock (Eq, Show)

data Sim = Sim
  { machine :: !(Download Int Int),
    events :: !(Map (Int64, Int) Event),
    seqNo :: !Int,
    -- | connection ids to the simulated peer they reach
    conns :: !(Map Int Int),
    nextConn :: !Int,
    busy :: !(Map Int Int64),
    -- | when the last block a connection sends arrives
    lastSend :: !(Map Int Int64),
    served :: !(Map Int Int),
    appBusy :: !Int64,
    handed :: !(Map Int Int),
    order :: ![Int],
    violations :: ![String],
    -- | when each connection last delivered or had nothing in flight
    stuck :: !(Map Int Int64),
    drops :: ![(Int, Reason)],
    finished :: !(Maybe Int64)
  }

simulate :: Mode -> Scenario -> Sim
simulate m sc = loop sim0
  where
    n = sc.blocks
    hashes = chainOf n
    heightOfHash = Map.fromList (zip hashes [1 ..])
    sizeAt ht = sc.sizes !! ((ht - 1) `mod` length sc.sizes)
    prm = regtest {bulk = defaultBulk {budget = sc.memBudget}}
    d0 = fst (feed 0 [SetMode m, NewChain 0 hashes] (newDownload prm (hashOf 0)))
    sim0 =
      foldl'
        (\s (i, _) -> schedule' 0 (EvConnect i) s)
        (schedule' 0 EvTick (emptySim d0))
        (zip [0 ..] sc.simPeers)
    emptySim d =
      Sim d Map.empty 0 Map.empty 0 Map.empty Map.empty Map.empty 0 Map.empty [] [] Map.empty [] Nothing
    limitTime = 4 * 3600 * 1000000 :: Int64
    schedule' t ev s = s {events = Map.insert (t, s.seqNo) ev s.events, seqNo = s.seqNo + 1}
    loop s
      | Just _ <- s.finished = s
      | otherwise = case Map.minViewWithKey s.events of
          Nothing -> s
          Just (((t, _), ev), q')
            | t > limitTime -> s
            | otherwise -> loop (check t (event t ev s {events = q'}))
    peerOf s c = Map.lookup c s.conns >>= \i -> Just (i, sc.simPeers !! i)
    input t i s =
      let (d', os) = step t i s.machine
       in foldl' (output t) s {machine = d'} os
    event t ev s = case ev of
      EvTick
        | Map.size s.handed >= n && (m == Bulk || tipHeight s.machine >= n) -> s {finished = Just t}
        | otherwise -> schedule' (t + 100000) EvTick (input t Tick s)
      EvConnect i ->
        let c = s.nextConn
            sp = sc.simPeers !! i
            claims = case sp.behaviour of
              Lies _ -> n
              _ -> sp.has
            s' = s {conns = Map.insert c i s.conns, nextConn = c + 1}
            s'' = foldl' (flip (input t)) s' [Connected c outboundPeer, Availability c (Avail claims claims True)]
         in case sp.behaviour of
              LeaveAt l | l > t -> schedule' l (EvLeave c) s''
              LeaveAt _ -> s
              _ -> s''
      EvLeave c
        | Map.member c s.conns -> input t (Disconnected c) s {conns = Map.delete c s.conns}
        | otherwise -> s
      EvDeliver c h
        | Map.member c s.conns ->
            let ht = heightOfHash Map.! h
             in input t (Received c h (Just ht) (sizeAt ht) ht) s
        | otherwise -> s
      EvNotFound c h
        | Map.member c s.conns -> input t (NotFound c [h]) s
        | otherwise -> s
      EvStored h -> input t (Stored h) s
      EvValidated ht -> input t (Validated ht True) s
    output t s = \case
      Request c fs -> foldl' (request t c) s [h | Full h <- fs]
      Drop c r
        | Just (i, _) <- peerOf s c ->
            -- the node finds another peer of the same kind a little later
            schedule' (t + 5000000) (EvConnect i) $
              input t (Disconnected c) s {conns = Map.delete c s.conns, drops = (c, r) : s.drops}
        | otherwise -> s
      Store ht h _ ->
        let size = sizeAt ht
            done = max t s.appBusy + fromIntegral size * 1000000 `div` sc.appSpeed
         in schedule' done (EvStored h) s {handed = Map.insertWith (+) ht 1 s.handed, appBusy = done}
      Validate ht _ _ ->
        let ok = case s.order of
              prev : _ -> ht == prev + 1
              [] -> ht == 1
         in schedule'
              t
              (EvValidated ht)
              s
                { handed = Map.insertWith (+) ht 1 s.handed,
                  order = ht : s.order,
                  violations = ["out of order: " <> show ht | not ok] <> s.violations
                }
      _ -> s
    request t c s h = case peerOf s c of
      Nothing -> s
      Just (_, sp) ->
        let ht = heightOfHash Map.! h
            count = Map.findWithDefault 0 c s.served
            withholds = case sp.behaviour of
              StallAfter k -> count >= k
              Withhold hs -> Set.member ht hs
              _ -> False
            arrive = t + sp.latency
         in if
              | ht > sp.has -> case sp.behaviour of
                  Lies True -> schedule' (arrive + sp.latency) (EvNotFound c h) s
                  _ -> s
              | withholds -> s
              | otherwise ->
                  let start = max arrive (Map.findWithDefault 0 c s.busy)
                      done = start + fromIntegral (sizeAt ht) * 1000000 `div` sp.bandwidth
                   in schedule'
                        (done + sp.latency)
                        (EvDeliver c h)
                        s
                          { busy = Map.insert c done s.busy,
                            lastSend = Map.insert c (done + sp.latency) s.lastSend,
                            served = Map.insert c (count + 1) s.served
                          }
    -- the invariants, after every event
    check t s =
      let d = s.machine
          cap = if m == Bulk then prm.bulk.most else prm.perPeer
          over = [c | c <- Map.keys s.conns, inFlight c d > cap]
          dup = duplicateFlights d
          biggest = maximum sc.sizes
          memory = pendingBytes d > sc.memBudget + 2 * biggest && m == Bulk
          twice = [ht | (ht, k) <- Map.toList s.handed, k > 1]
          -- a connection that sends nothing while it has blocks in flight
          stuck' =
            Map.fromList
              -- from the later of when it stopped and its last block
              [ (c, max (Map.findWithDefault t c s.stuck) (Map.findWithDefault 0 c s.lastSend))
              | c <- Map.keys s.conns,
                inFlight c d > 0,
                Just (_, sp) <- [peerOf s c],
                not (servingNow c sp s)
              ]
          tooLong = [c | (c, since) <- Map.toList stuck', t - since > stallBound]
          vs =
            ["peer over its limit: " <> show over | not (null over)]
              <> ["block asked twice: " <> show dup | dup > 0]
              <> ["memory over budget: " <> show (pendingBytes d) | memory]
              <> ["handed twice: " <> show twice | not (null twice)]
              <> ["stalled peer kept: " <> show tooLong | not (null tooLong)]
              <> ["free heights skipped: " <> show (take 5 skipped) | not (null skipped)]
          skipped = untakenBelowFree d
       in s {violations = vs <> s.violations, stuck = stuck'}
    -- a peer that stopped answering is dropped within the quiet limit of
    -- bulk mode, or the download timeout of tip mode, and a tick
    stallBound = case m of
      Bulk -> defaultBulk.quietMost + 200000
      Tip -> prm.spacing * (100 + 50 * fromIntegral (length sc.simPeers - 1)) `div` 100 + 200000
    servingNow c sp s = case sp.behaviour of
      StallAfter k -> Map.findWithDefault 0 c s.served < k
      Withhold _ -> True -- judged by progress, not here
      Lies _ -> True
      _ -> True

-- | A scenario with at least one honest peer that has the whole chain.
genScenario :: Gen Scenario
genScenario = do
  n <- choose (30, 300)
  sizes <- vectorOf 17 (frequency [(3, choose (200, 20000)), (1, choose (100000, 1500000))])
  honest <- genPeer n Honest
  others <- listOf1 (genBehaviour n >>= genPeer n) >>= return . take 5
  budget <- choose (4 * 1024 * 1024, 64 * 1024 * 1024)
  appSpeed <- choose (2000000, 200000000)
  peers <- shuffle (honest : others)
  return Scenario {blocks = n, sizes = sizes, simPeers = peers, memBudget = budget, appSpeed = appSpeed}
  where
    genBehaviour n =
      oneof
        [ return Honest,
          StallAfter <$> choose (0, 50),
          LeaveAt <$> choose (0, 20000000),
          Withhold . Set.fromList <$> listOf1 (choose (1, n)),
          Lies <$> arbitrary
        ]
    genPeer n b = do
      lat <- choose (1000, 400000)
      bw <- choose (500000, 20000000)
      has <- case b of
        Lies _ -> choose (0, n - 1)
        _ -> return n
      return SimPeer {latency = lat, bandwidth = bw, behaviour = b, has = has}

completes :: Mode -> Scenario -> Property
completes m sc =
  let s = simulate m sc
      missing = [ht | ht <- [1 .. sc.blocks], not (Map.member ht s.handed)]
   in counterexample (unlines (take 5 s.violations))
        . counterexample ("missing: " <> show (take 10 missing))
        . counterexample ("held by: " <> show [(ht, flightsOf (hashOf ht) s.machine) | ht <- take 3 missing])
        . counterexample
          ( "connections: "
              <> show [(c, i, describePeer c s.machine) | (c, i) <- Map.toList s.conns]
          )
        . counterexample ("drops: " <> show (take 10 s.drops))
        $ null s.violations && null missing

bulkSpec :: Spec
bulkSpec = modifyMaxSuccess (const 100) $ do
  prop "hands over every block exactly once, within the limits, whatever the peers do" $
    forAll genScenario (completes Bulk)
  it "drops a peer that stops sending, within the quiet limit" $ do
    let sc =
          Scenario
            { blocks = 300,
              sizes = [1000],
              simPeers = [SimPeer 10000 1000000 (StallAfter 5) 300, SimPeer 10000 1000000 Honest 300],
              memBudget = 64 * 1024 * 1024,
              appSpeed = 100000000
            }
        s = simulate Bulk sc
    [r | (_, r) <- s.drops] `shouldContain` [Quiet]
    s.violations `shouldBe` []
  it "keeps the bytes handed over and not stored within the budget" $ do
    let sc =
          Scenario
            { blocks = 200,
              sizes = [1000000],
              simPeers = replicate 4 (SimPeer 1000 50000000 Honest 200),
              memBudget = 8 * 1024 * 1024,
              -- the application is the bottleneck
              appSpeed = 2000000
            }
        s = simulate Bulk sc
    s.violations `shouldBe` []
    Map.size s.handed `shouldBe` 200

tipSpec :: Spec
tipSpec = modifyMaxSuccess (const 50) $ do
  prop "hands over every block exactly once and in order, whatever the peers do" $
    forAll genScenario $ \sc ->
      -- tip mode does not shed quiet peers early, and ignores notfound: a
      -- peer that holds a block keeps it until the download timeout, as in
      -- the reference nodes, so the scenarios are kept to peers that
      -- answer, stall or leave
      let sc' = sc {simPeers = [p | p <- sc.simPeers, keep p.behaviour]}
          keep = \case
            Withhold _ -> False
            Lies _ -> False
            _ -> True
       in completes Tip sc'

-- * Throughput

-- | The seconds of simulated time to download a chain of 2000 blocks of
-- 500 kB from @k@ peers of 2 MB/s and 50 ms each way.
downloadTime :: Int -> Int -> Double
downloadTime budgetMiB k =
  let sc =
        Scenario
          { blocks = 2000,
            sizes = [500000],
            simPeers = replicate k (SimPeer 50000 2000000 Honest 2000),
            memBudget = budgetMiB * 1024 * 1024,
            appSpeed = 1000000000
          }
      s = simulate Bulk sc
   in maybe 1e9 (\t -> fromIntegral t / 1e6) s.finished

throughputSpec :: Spec
throughputSpec = do
  it "scales with the number of peers" $ do
    let ts = map (downloadTime 256) [1, 2, 4, 8]
    -- one peer: 2000 blocks of 500 kB at 2 MB/s is 500 seconds
    take 1 ts `shouldSatisfy` all (< 520)
    zipWith (\a b -> a / b) ts (drop 1 ts) `shouldSatisfy` all (> 1.8)
  it "stops scaling at the budget" $ do
    -- 1 MiB is two blocks in flight in all: 8 peers are no faster than 2
    let t2 = downloadTime 1 2
        t8 = downloadTime 1 8
    t8 / t2 `shouldSatisfy` (> 0.6)

-- * Compact blocks

compactSpec :: Spec
compactSpec = do
  let hbPeer = outboundPeer {compact = True}
      atTip = fst (feed 0 [SetMode Tip, SetTip 10 False] (withChain regtest 10))
      connected = fst (feed 0 (concat [[Connected p hbPeer, Availability p (Avail 10 10 True)] | p <- [1 .. 4]]) atTip)
  it "asks for one new block at the tip as a compact block" $ do
    let d = fst (step 0 (NewChain 10 [hashOf 11]) connected)
        (_, os) = step 0 (Availability 1 (Avail 11 11 True)) d
    [fs | Request 1 fs <- os] `shouldBe` [[AsCompact (hashOf 11)]]
  it "makes the peer that delivered a new block a high-bandwidth peer, three at most" $ do
    let deliver d (p, ht) =
          let e1 = fst (step 0 (NewChain (ht - 1) [hashOf ht]) d)
              e2 = fst (step 0 (Received p (hashOf ht) (Just ht) 100 ht) e1)
           in step 0 (Validated ht True) e2
        (d1, o1) = deliver connected (1, 11)
        (d2, _) = deliver d1 (2, 12)
        (d3, _) = deliver d2 (3, 13)
        (d4, o4) = deliver d3 (4, 14)
    [x | x@(HighBandwidth {}) <- o1] `shouldBe` [HighBandwidth 1 True]
    highBandwidthPeers d3 `shouldBe` [1, 2, 3]
    [x | x@(HighBandwidth {}) <- o4] `shouldBe` [HighBandwidth 4 True, HighBandwidth 1 False]
    highBandwidthPeers d4 `shouldBe` [2, 3, 4]
  it "rebuilds a compact block, asks for the missing transactions, and takes the filled block" $ do
    let d = fst (step 0 (NewChain 10 [hashOf 11]) connected)
        (d1, _) = step 0 (Availability 1 (Avail 11 11 True)) d
        (d2, o2) = step 0 (CompactArrived 1 (hashOf 11) 11) d1
        (d3, o3) = step 0 (Rebuilt 1 (hashOf 11) 11 (CompactMissing [1, 2])) d2
        (_, o4) = step 0 (Filled 1 (hashOf 11) 11 (CompactComplete 500 11)) d3
    o2 `shouldBe` [Rebuild 1 (hashOf 11) 11]
    o3 `shouldBe` [GetBlockTxn 1 (hashOf 11) [1, 2]]
    [ht | Validate ht _ _ <- o4] `shouldBe` [11]
  it "falls back to the full block when a rebuild fails for the first peer" $ do
    let d = fst (step 0 (NewChain 10 [hashOf 11]) connected)
        (d1, _) = step 0 (Availability 1 (Avail 11 11 True)) d
        (d2, _) = step 0 (CompactArrived 1 (hashOf 11) 11) d1
        (_, o3) = step 0 (Rebuilt 1 (hashOf 11) 11 CompactFailed) d2
        (_, o4) = step 0 (Filled 1 (hashOf 11) 11 CompactFailed) d2
    o3 `shouldBe` [Request 1 [Full (hashOf 11)]]
    o4 `shouldBe` [Request 1 [Full (hashOf 11)]]
  it "drops a peer that sends an invalid compact block" $ do
    let d = fst (step 0 (NewChain 10 [hashOf 11]) connected)
        (d1, _) = step 0 (Availability 1 (Avail 11 11 True)) d
        (d2, _) = step 0 (CompactArrived 1 (hashOf 11) 11) d1
        (d3, o3) = step 0 (Rebuilt 1 (hashOf 11) 11 CompactInvalid) d2
    [p | Drop p (Misbehaving _) <- o3] `shouldBe` [1]
    isConnected 1 d3 `shouldBe` False
  it "fetches a compact block from three peers in parallel, and rebuilds a fourth without a request" $ do
    let d0 = asAnnouncers connected
        (d1, o1) = step 0 (NewChain 14 [hashOf 15]) d0
        (d2, o2) = step 0 (Availability 1 (Avail 15 15 True)) d1
        (d3, o3) = feed 0 [CompactArrived p (hashOf 15) 15 | p <- [1 .. 4]] d2
    highBandwidthPeers d0 `shouldBe` [2, 3, 4]
    requests o1 `shouldBe` []
    [fs | Request 1 fs <- o2] `shouldBe` [[AsCompact (hashOf 15)]]
    o3 `shouldBe` [Rebuild p (hashOf 15) 15 | p <- [1 .. 4]]
    flightsOf (hashOf 15) d3 `shouldBe` [1, 2, 3]
  it "keeps an outbound peer among the high-bandwidth peers when an inbound one comes" $ do
    let inbound = hbPeer {outbound = False}
        joined = concat [[Connected p inbound, Availability p (Avail 10 10 True)] | p <- [5, 6, 7]]
        d0 = fst (feed 0 joined connected)
        deliver d (p, ht) =
          let e1 = fst (step 0 (NewChain (ht - 1) [hashOf ht]) d)
              e2 = fst (step 0 (Received p (hashOf ht) (Just ht) 100 ht) e1)
           in step 0 (Validated ht True) e2
        (d1, _) = deliver d0 (1, 11)
        (d2, _) = deliver d1 (5, 12)
        (d3, _) = deliver d2 (6, 13)
        (d4, o4) = deliver d3 (7, 14)
    highBandwidthPeers d3 `shouldBe` [1, 5, 6]
    [x | x@(HighBandwidth {}) <- o4] `shouldBe` [HighBandwidth 7 True, HighBandwidth 5 False]
    highBandwidthPeers d4 `shouldBe` [1, 6, 7]
  it "ignores an unsolicited compact block from a peer that is not high-bandwidth" $ do
    let d = fst (step 0 (NewChain 10 [hashOf 11]) connected)
        (_, os) = step 0 (CompactArrived 2 (hashOf 11) 11) d
    os `shouldBe` []
  where
    -- peers 1 to 4 deliver blocks 11 to 14 in turn, and the last three
    -- are the high-bandwidth peers
    asAnnouncers d0 =
      let deliver d (p, ht) =
            let d1 = fst (step 0 (NewChain (ht - 1) [hashOf ht]) d)
                d2 = fst (step 0 (Received p (hashOf ht) (Just ht) 100 ht) d1)
             in fst (step 0 (Validated ht True) d2)
       in foldl' deliver d0 [(1, 11), (2, 12), (3, 13), (4, 14)]
