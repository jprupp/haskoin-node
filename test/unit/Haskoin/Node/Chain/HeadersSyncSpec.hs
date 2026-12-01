-- | The two-phase headers sync of Bitcoin Core: its own unit tests
-- (@src\/test\/headers_sync_chainwork_tests.cpp@ of 32.1), ported whole with
-- their exact expectations, then properties and the edges that they miss.
module Haskoin.Node.Chain.HeadersSyncSpec (spec) where

import Data.ByteString qualified as B
import Data.Int (Int64)
import Data.Serialize (decode)
import Data.Word (Word32, Word64)
import Haskoin
import Haskoin.Node.Chain.HeadersSync
import Test.Hspec
import Test.Hspec.QuickCheck (modifyMaxSuccess)
import Test.QuickCheck

-- | Headers mined on a parent, one second apart, with a fixed Merkle root
-- (@HeadersGeneratorSetup::GenerateHeaders@): each takes the first nonce
-- that meets its target.
generateHeaders :: Network -> Int -> BlockHash -> Word32 -> Word32 -> Hash256 -> Word32 -> [BlockHeader]
generateHeaders n0 count prev0 ver time0 root bits = go count prev0 time0
  where
    go 0 _ _ = []
    go n p t =
      let h = findPow p (t + 1) 0
       in h : go (n - 1) (headerHash h) (t + 1)
    findPow p t n
      | isValidPOW n0 h = h
      | otherwise = findPow p t (n + 1)
      where
        h = BlockHeader ver p root t bits n

-- | A 32-byte value whose first byte is the given one: @uint256::ZERO@ and
-- @uint256::ONE@.
rootOf :: Word32 -> Hash256
rootOf b = either error id (decode (B.cons (fromIntegral b) (B.replicate 31 0)))

targetBlocks :: Int
targetBlocks = 15000

chainWork :: Integer
chainWork = fromIntegral targetBlocks * 2

-- | Below the blocks needed for the work by a full message and 123 more.
redownloadBufferSize' :: Word64
redownloadBufferSize' = fromIntegral (targetBlocks - (2000 + 123))

commitmentPeriod' :: Word64
commitmentPeriod' = 600

net :: Network
net = btcRegTest

genesis :: BlockHeader
genesis = net.genesisHeader

genesisHash :: BlockHash
genesisHash = headerHash genesis

-- | The genesis block contributes work too, so one fewer reaches the work.
firstChain :: [BlockHeader]
firstChain = fromGenesis (targetBlocks - 1) (rootOf 0)

-- | Two fewer: the work falls short.
secondChain :: [BlockHeader]
secondChain = fromGenesis (targetBlocks - 2) (rootOf 1)

-- | Headers on the genesis block, with its version, time and bits.
fromGenesis :: Int -> Hash256 -> [BlockHeader]
fromGenesis n root = generateHeaders net n genesisHash genesis.version genesis.timestamp root genesis.bits

testParams :: HeadersSyncParams
testParams = HeadersSyncParams commitmentPeriod' redownloadBufferSize'

testSeed :: SyncSeed
testSeed = SyncSeed {offset = 271, key0 = 0x0706050403020100, key1 = 0x0f0e0d0c0b0a0908}

micros :: Word32 -> Int64
micros t = fromIntegral t * 1000000

-- | A state at genesis, at a time long after it (@CreateState@).
createState :: SyncSeed -> HeadersSyncState
createState s = createAt s (micros genesis.timestamp + 86400 * 1000000 * 365)

createAt :: SyncSeed -> Int64 -> HeadersSyncState
createAt s now =
  either (error . show) id $
    newHeadersSync net testParams s (genesisNode net) genesis.timestamp [genesisHash] chainWork now

-- | @CHECK_RESULT@: the phase, the flags, how many headers came out, the
-- parent of the first, and the first hash of the next locator.
checkResult ::
  (ProcessingResult, HeadersSyncState) ->
  Phase ->
  Bool ->
  Bool ->
  Int ->
  Maybe BlockHash ->
  Maybe BlockHash ->
  IO HeadersSyncState
checkResult (r, s) expPhase expSuccess expMore expSize expPrev expLocator = do
  phase s `shouldBe` expPhase
  r.success `shouldBe` expSuccess
  r.requestMore `shouldBe` expMore
  length r.powValidatedHeaders `shouldBe` expSize
  case expPrev of
    Just p -> map (.prev) (take 1 r.powValidatedHeaders) `shouldBe` [p]
    Nothing -> expSize `shouldBe` 0
  case expLocator of
    Just l -> take 1 (nextHeadersRequestLocator s) `shouldBe` [l]
    Nothing -> expPhase `shouldBe` Final
  return s

spec :: Spec
spec = do
  describe "headers_sync_chainwork_tests of Bitcoin Core 32.1" $ do
    it "sneaky_redownload" $ do
      let s0 = createState testSeed
      s1 <-
        checkResult (processNextHeaders net (take 1 firstChain) True s0) Presync True True 0 Nothing $
          Just (headerHash (firstChain !! 0))
      s2 <-
        checkResult (processNextHeaders net (drop 1 firstChain) True s1) Redownload True True 0 Nothing $
          Just genesisHash
      -- 1 in 2^25 that the bits of the two chains all match
      (targetBlocks `div` fromIntegral commitmentPeriod') `shouldBe` 25
      (r, _) <- return (processNextHeaders net secondChain True s2)
      _ <- checkResult (processNextHeaders net secondChain True s2) Final False False 0 Nothing Nothing
      r.aborted `shouldBe` Just AbortMismatch

    it "happy_path" $
      mapM_
        ( \full -> do
            let s0 = createState testSeed
            s1 <-
              checkResult (processNextHeaders net firstChain full s0) Redownload True True 0 Nothing $
                Just genesisHash
            let buf = fromIntegral redownloadBufferSize'
            s2 <-
              checkResult (processNextHeaders net (take buf firstChain) True s1) Redownload True True 0 Nothing $
                Just (headerHash (firstChain !! (buf - 1)))
            s3 <-
              checkResult
                (processNextHeaders net [firstChain !! buf] True s2)
                Redownload
                True
                True
                1
                (Just genesisHash)
                $
                Just (headerHash (firstChain !! buf))
            _ <-
              checkResult
                (processNextHeaders net (drop (buf + 1) firstChain) full s3)
                Final
                True
                False
                (length firstChain - 1)
                (Just (headerHash (firstChain !! 0)))
                Nothing
            return ()
        )
        [False, True]

    it "too_little_work" $ do
      let s0 = createState testSeed
      phase s0 `shouldBe` Presync
      s1 <-
        checkResult (processNextHeaders net (take 1 secondChain) True s0) Presync True True 0 Nothing $
          Just (headerHash (secondChain !! 0))
      _ <- checkResult (processNextHeaders net (drop 1 secondChain) False s1) Final True False 0 Nothing Nothing
      return ()

    it "system_clock_lagging_behind_chain_start" $ do
      let at t = newHeadersSync net testParams testSeed (genesisNode net) genesis.timestamp [] chainWork t
          lag = micros genesis.timestamp - maxFutureBlockTime * 1000000
      either (const False) (const True) (at lag) `shouldBe` True
      either (const True) (const False) (at (lag - 1000000)) `shouldBe` True

  -- each example feeds some 30,000 headers: ten of them are enough
  describe "properties" . modifyMaxSuccess (const 10) $ do
    it "gives back the honest chain, in order, whatever the seed and the size of the messages" $
      property $ \(SeedArb s) (Positive n) -> do
        let batches = chunks (1 + n `mod` 2000) firstChain
            (released1, s1) = feed batches ([], createState s)
            (released2, s2) = feed batches (released1, s1)
        phase s1 `shouldBe` Redownload
        phase s2 `shouldBe` Final
        map headerHash released2 `shouldBe` map headerHash firstChain

    it "keeps no header from a chain with too little work, and a bit per period at most" $
      property $ \(SeedArb s) (Positive n) -> do
        let batches = chunks (1 + n `mod` 2000) secondChain
            step (_, x) (b, more) = processNextHeaders net b more x
            states = scanl step (emptyResult, createState s) (flagged batches)
            most = fromIntegral (length secondChain) `div` commitmentPeriod' + 1
        concatMap ((.powValidatedHeaders) . fst) states `shouldBe` []
        phase (snd (last states)) `shouldBe` Final
        maximum (map (commitmentCount . snd) states) `shouldSatisfy` (<= most)
        maximum (map (bufferedCount . snd) states) `shouldBe` 0

    it "refuses a different chain in the redownload as soon as a bit differs" $
      property $ \(SeedArb s) -> do
        let (_, s1) = processNextHeaders net firstChain True (createState s)
            (r, s2) = processNextHeaders net secondChain True s1
        phase s1 `shouldBe` Redownload
        phase s2 `shouldBe` Final
        r.success `shouldBe` False
        r.powValidatedHeaders `shouldBe` []

  describe "edges" $ do
    it "ends a presync whose headers do not follow the last one" $ do
      let (r, s) = processNextHeaders net (drop 1 firstChain) True (createState testSeed)
      (r.success, r.aborted, phase s) `shouldBe` (False, Just AbortNonContinuous, Final)

    it "ends a redownload whose headers do not follow the buffer" $ do
      let (_, s1) = processNextHeaders net firstChain True (createState testSeed)
          (r, s) = processNextHeaders net (drop 1 firstChain) True s1
      (r.success, r.aborted, phase s) `shouldBe` (False, Just AbortNonContinuous, Final)

    it "ends a redownload that is not full and has not reached the work" $ do
      let (_, s1) = processNextHeaders net firstChain True (createState testSeed)
          (r, s) = processNextHeaders net (take 100 firstChain) False s1
      (r.success, r.requestMore, r.aborted, phase s) `shouldBe` (True, False, Just AbortIncomplete, Final)

    it "takes no headers, and changes nothing once over" $ do
      let s0 = createState testSeed
          (r0, s0') = processNextHeaders net [] True s0
          (_, done) = processNextHeaders net secondChain False s0
          (r1, done') = processNextHeaders net firstChain True done
      (r0.success, phase s0') `shouldBe` (False, Presync)
      (r1.success, phase done', nextHeadersRequestLocator done') `shouldBe` (False, Final, [])

    it "gives up past the most bits a chain could have now, and not at the limit" $ do
      -- a clock 1000 seconds past the earliest the start allows: 6 blocks a
      -- second for 1000 seconds, one bit for each 600
      let s0 = createAt testSeed (micros genesis.timestamp + (1000 - maxFutureBlockTime) * 1000000)
          most = fromIntegral (maxCommitments s0)
          -- the bit of the last header of the first run is the last allowed
          atLimit = take (most * 600 + 271 - 600) firstChain
          (r1, s1) = processNextHeaders net atLimit True s0
          (r2, s2) = processNextHeaders net (take (most * 600 + 271) firstChain) True s0
      most `shouldBe` 10
      (r1.success, phase s1, commitmentCount s1) `shouldBe` (True, Presync, fromIntegral most)
      (r2.success, r2.aborted, phase s2) `shouldBe` (False, Just AbortTooLong, Final)

    it "runs out of bits when the redownload reaches the work later than the presync" $ do
      -- the first 300 headers are those of the presync, so that the one bit,
      -- at height 300, matches; the rest have less work, and the next height
      -- with a bit, 900, comes before the work
      let a = generateHeaders net 400 genesisHash genesis.version genesis.timestamp (rootOf 2) 0x200fffff
          fork = a !! 299
          tailB = generateHeaders net 600 (headerHash fork) genesis.version fork.timestamp (rootOf 3) genesis.bits
          b = take 300 a <> tailB
          minWork = (genesisNode net).work + sum (map headerWork a)
          s0 =
            either (error . show) id $
              newHeadersSync net testParams testSeed {offset = 300} (genesisNode net) genesis.timestamp [] minWork $
                farFuture
          (_, s1) = processNextHeaders net a False s0
          (r, s2) = processNextHeaders net b True s1
      phase s1 `shouldBe` Redownload
      (r.success, r.aborted, phase s2) `shouldBe` (False, Just AbortOverrun, Final)

    it "ends on a difficulty that changes where it may not" $ do
      -- the main network allows no change between retargets
      let h = BlockHeader 1 (headerHash btc.genesisHeader) (rootOf 0) (btc.genesisHeader.timestamp + 1) 0x1c7fffff 0
          s0 =
            either (error . show) id $
              newHeadersSync btc testParams testSeed (genesisNode btc) btc.genesisHeader.timestamp [] 1 farFuture
          (r, s) = processNextHeaders btc [h] True s0
      (r.success, r.aborted, phase s) `shouldBe` (False, Just AbortDifficulty, Final)

    it "puts the parameters of Bitcoin Core on each network" $ do
      headersSyncParams btc `shouldBe` Just (HeadersSyncParams 649 15400)
      (netByName "btctest" >>= headersSyncParams) `shouldBe` Just (HeadersSyncParams 682 14613)
      headersSyncParams btcTest4 `shouldBe` Just (HeadersSyncParams 616 16199)
      headersSyncParams btcRegTest `shouldBe` Just (HeadersSyncParams 275 7017)
      headersSyncParams bch `shouldBe` Nothing
      headersSyncParams bchRegTest `shouldBe` Nothing

    describe "permittedDifficultyTransition" $ do
      let mainBits = 0x1d00ffff
      it "allows anything on a network of minimum difficulty" $
        permittedDifficultyTransition btcTest4 1 mainBits 0x1c00ffff `shouldBe` True
      it "allows no change between retargets" $ do
        permittedDifficultyTransition btc 1 mainBits mainBits `shouldBe` True
        permittedDifficultyTransition btc 1 mainBits 0x1c7fffff `shouldBe` False
      it "allows a factor of four at a retarget and no more" $ do
        let target = setCompact 0x1b0404cb
            bitsOf t = getCompact t
        permittedDifficultyTransition btc 2016 0x1b0404cb (bitsOf (target * 4)) `shouldBe` True
        permittedDifficultyTransition btc 2016 0x1b0404cb (bitsOf (target * 4) + 1) `shouldBe` False
        permittedDifficultyTransition btc 2016 0x1b0404cb (bitsOf (target `div` 4)) `shouldBe` True
        permittedDifficultyTransition btc 2016 0x1b0404cb (bitsOf (target `div` 4) - 1) `shouldBe` False
      it "caps the target at the limit of proof of work" $
        permittedDifficultyTransition btc 2016 mainBits mainBits `shouldBe` True
      it "encodes as the compact numbers of Bitcoin Core" $ do
        getCompact (setCompact 0x1d00ffff) `shouldBe` 0x1d00ffff
        getCompact 0x80 `shouldBe` 0x02008000
        getCompact 0 `shouldBe` 0
        setCompact 0x01003456 `shouldBe` 0
        setCompact 0x02123456 `shouldBe` 0x1234
        setCompact 0x04923456 `shouldBe` 0x12345600
  where
    -- every message but the last is full: the peer has more
    flagged bs = zip bs (map (const True) (drop 1 bs) <> [False])
    emptyResult = ProcessingResult [] False False Nothing
    farFuture = micros genesis.timestamp + 86400 * 1000000 * 365
    feed batches (acc, st) =
      foldl'
        ( \(rs, x) (b, more) ->
            let (r, x') = processNextHeaders net b more x
             in (rs <> r.powValidatedHeaders, x')
        )
        (acc, st)
        (flagged batches)
    chunks k xs = case splitAt k xs of
      (a, []) -> [a | not (null a)]
      (a, rest) -> a : chunks k rest

newtype SeedArb = SeedArb SyncSeed
  deriving stock (Show)

instance Arbitrary SeedArb where
  arbitrary = do
    o <- choose (0, commitmentPeriod' - 1)
    SeedArb <$> (SyncSeed o <$> arbitrary <*> arbitrary)
