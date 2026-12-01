-- | SipHash against the vectors of its authors, as Bitcoin Core tests it
-- (@siphash@ of @src\/test\/hash_tests.cpp@), and compact blocks made and
-- rebuilt.
module Haskoin.Node.CompactSpec (spec) where

import Data.ByteString qualified as B
import Data.List (nub)
import Data.Word (Word64)
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node.Compact
import Haskoin.Node.Test
import Test.Hspec
import Test.Hspec.QuickCheck (prop)
import Test.QuickCheck

-- | The vectors of the specification of SipHash-2-4
-- (@siphash_4_2_testvec@ of Bitcoin Core): for each length up to 63, the
-- hash of the bytes 0, 1, 2 and so on, with the key 00 01 ... 0f.
vectors :: [Word64]
vectors =
  [ 0x726fdb47dd0e0e31, 0x74f839c593dc67fd, 0x0d6c8009d9a94f5a, 0x85676696d7fb7e2d,
    0xcf2794e0277187b7, 0x18765564cd99a68d, 0xcbc9466e58fee3ce, 0xab0200f58b01d137,
    0x93f5f5799a932462, 0x9e0082df0ba9e4b0, 0x7a5dbbc594ddb9f3, 0xf4b32f46226bada7,
    0x751e8fbc860ee5fb, 0x14ea5627c0843d90, 0xf723ca908e7af2ee, 0xa129ca6149be45e5,
    0x3f2acc7f57c29bdb, 0x699ae9f52cbe4794, 0x4bc1b3f0968dd39c, 0xbb6dc91da77961bd,
    0xbed65cf21aa2ee98, 0xd0f2cbb02e3b67c7, 0x93536795e3a33e88, 0xa80c038ccd5ccec8,
    0xb8ad50c6f649af94, 0xbce192de8a85b8ea, 0x17d835b85bbb15f3, 0x2f2e6163076bcfad,
    0xde4daaaca71dc9a5, 0xa6a2506687956571, 0xad87a3535c49ef28, 0x32d892fad841c342,
    0x7127512f72f27cce, 0xa7f32346f95978e3, 0x12e0b01abb051238, 0x15e034d40fa197ae,
    0x314dffbe0815a3b4, 0x027990f029623981, 0xcadcd4e59ef40c4d, 0x9abfd8766a33735c,
    0x0e3ea96b5304a7d0, 0xad0c42d6fc585992, 0x187306c89bc215a9, 0xd4a60abcf3792b95,
    0xf935451de4f21df2, 0xa9538f0419755787, 0xdb9acddff56ca510, 0xd06c98cd5c0975eb,
    0xe612a3cb9ecba951, 0xc766e62cfcadaf96, 0xee64435a9752fe72, 0xa192d576b245165a,
    0x0a8787bf8ecb74b2, 0x81b3e73d20b49b6f, 0x7fa8220ba3b2ecea, 0x245731c13ca42499,
    0xb78dbfaf3a8d83bd, 0xea1ad565322a1a0b, 0x60e61c23a3795013, 0x6606d7e446282b93,
    0x6ca4ecb15c5f91e1, 0x9f626da15c9625f3, 0xe51b38608ef25f57, 0x958a324ceb064572
  ]

-- | A block of so many transactions with distinct ids, whose header commits
-- to them.
blockOf :: Int -> Block
blockOf n =
  let txs = [coinbaseTx 5 i | i <- [0 .. n - 1]]
      root = either (error . show) id (buildMerkleRoot (map txHash txs))
   in Block (btcRegTest.genesisHeader {merkle = root}) txs

-- | What a verdict says, without the block it may hold.
data Told = Whole [TxHash] | Lacking [Int] | Failed | Malformed
  deriving stock (Eq, Show)

told :: P.CompactVerdict -> Told
told = \case
  P.CompactComplete b -> Whole (map txHash b.txs)
  P.CompactMissing is -> Lacking (map fromIntegral is)
  P.CompactFailed -> Failed
  P.CompactInvalid -> Malformed

spec :: Spec
spec = do
  invariants
  describe "SipHash-2-4" $ do
    it "gives the 64 vectors of its specification" $
      [sipHash24 0x0706050403020100 0x0f0e0d0c0b0a0908 (B.pack (take n [0 ..])) | n <- [0 .. 63]]
        `shouldBe` vectors
    it "gives the hashes of the test of Bitcoin Core for longer runs of bytes" $ do
      let h bs = sipHash24 0x0706050403020100 0x0f0e0d0c0b0a0908 (B.pack bs)
      h [0] `shouldBe` 0x74f839c593dc67fd
      h [0 .. 7] `shouldBe` 0x93f5f5799a932462
      h [0 .. 15] `shouldBe` 0x3f2acc7f57c29bdb
      h [0 .. 17] `shouldBe` 0x4bc1b3f0968dd39c
      h [0 .. 26] `shouldBe` 0x2f2e6163076bcfad
      h [0 .. 31] `shouldBe` 0x7127512f72f27cce
      h [0 .. 39] `shouldBe` 0x0e3ea96b5304a7d0
      h [0 .. 47] `shouldBe` 0xe612a3cb9ecba951
  describe "a compact block" $ do
    prop "carries the coinbase and a short id of six bytes for each other transaction" $
      forAll (choose (1, 40)) $ \n -> \nonce ->
        let blk = blockOf n
            cb = compactBlock ByWitnessId nonce blk
         in conjoin
              [ map (.index) cb.prefilled === [0],
                map (txHash . (.tx)) cb.prefilled === map txHash (take 1 blk.txs),
                length cb.shortIds === n - 1,
                property (all (<= maxShortId) cb.shortIds)
              ]
    prop "is rebuilt into its block from a mempool that has its transactions" $
      forAll (choose (1, 40)) $ \n -> \nonce ->
        forAll (elements [ByTxId, ByWitnessId]) $ \kind ->
          let blk = blockOf n
              others = [coinbaseTx 6 i | i <- [0 .. 9]]
           in told (rebuild kind (others <> drop 1 blk.txs) (compactBlock kind nonce blk))
                === Whole (map txHash blk.txs)
    prop "names the positions that the mempool lacks, and takes them from the peer" $
      forAll (choose (2, 40)) $ \n -> \nonce ->
        forAll (sublistOf [1 .. n - 1]) $ \gone ->
          let blk = blockOf n
              cb = compactBlock ByWitnessId nonce blk
              pool = [tx | (i, tx) <- zip [0 :: Int ..] blk.txs, i `notElem` (0 : gone)]
              sent = [tx | (i, tx) <- zip [0 ..] blk.txs, i `elem` gone]
           in conjoin
                [ told (rebuild ByWitnessId pool cb)
                    === if null gone then Whole (map txHash blk.txs) else Lacking gone,
                  told (fill ByWitnessId pool cb sent) === Whole (map txHash blk.txs)
                ]
    it "refuses transactions that are not those of the header" $ do
      let blk = blockOf 4
          cb = compactBlock ByWitnessId 9 blk
          pool = drop 2 blk.txs
      told (fill ByWitnessId pool cb [coinbaseTx 8 1]) `shouldBe` Failed
      told (fill ByWitnessId pool cb []) `shouldBe` Malformed
      told (fill ByWitnessId pool cb (take 2 (drop 1 blk.txs))) `shouldBe` Malformed
    it "fails without blame when two transactions of the block have one short id" $ do
      let blk = blockOf 4
          cb = compactBlock ByWitnessId 9 blk
          twice = cb {shortIds = take 1 cb.shortIds <> take 1 cb.shortIds <> drop 2 cb.shortIds}
      told (rebuild ByWitnessId (drop 1 blk.txs) twice) `shouldBe` Failed
    it "refuses a compact block with a transaction placed past its end" $ do
      let blk = blockOf 3
          cb = compactBlock ByWitnessId 9 blk
      told (rebuild ByWitnessId [] cb {prefilled = [PrefilledTx 7 tx | tx <- take 1 blk.txs]})
        `shouldBe` Malformed
      told (rebuild ByWitnessId [] cb {shortIds = [], prefilled = []}) `shouldBe` Malformed
    prop "gives distinct short ids to distinct transactions, here" $ \nonce ->
      let cb = compactBlock ByTxId nonce (blockOf 30)
       in length (nub cb.shortIds) === 29

-- | The invariants of "Haskoin.Node.Compact" that @docs\/invariants.md@
-- lists, one property each.
invariants :: Spec
invariants = describe "invariants" $ do
  prop "makes a short id of exactly the numbers that fit in six bytes" $ \w ->
    fmap shortIdWord (toShortId w) === if w < 2 ^ (48 :: Int) then Just w else Nothing
  prop "places the transactions it carries in strictly increasing positions inside the block" $
    forAll (choose (1, 40)) $ \n -> \nonce ->
      let cb = compactBlock ByWitnessId nonce (blockOf n)
          is = map (fromIntegral . (.index)) cb.prefilled :: [Int]
       in conjoin
            [ counterexample "increasing" (and (zipWith (<) is (drop 1 is))),
              counterexample "inside" (all (< n) is),
              length cb.shortIds + length cb.prefilled === n
            ]
  prop "asks for the missing positions in strictly increasing order, each inside the block" $
    forAll (choose (2, 40)) $ \n -> \nonce ->
      forAll (sublistOf [1 .. n - 1]) $ \gone ->
        let blk = blockOf n
            pool = [tx | (i, tx) <- zip [0 :: Int ..] blk.txs, i `notElem` gone]
         in case rebuild ByWitnessId pool (compactBlock ByWitnessId nonce blk) of
              P.CompactMissing is ->
                let js = map fromIntegral is :: [Int]
                 in conjoin
                      [ counterexample "increasing" (and (zipWith (<) js (drop 1 js))),
                        counterexample "inside" (all (\j -> j >= 0 && j < n) js),
                        js === gone
                      ]
              P.CompactComplete b -> gone === [] .&&. length b.txs === n
              other -> counterexample (show (told other)) False
  prop "fills the gaps only with exactly as many transactions as there are gaps" $
    forAll (choose (2, 40)) $ \n -> \nonce ->
      forAll (sublistOf [1 .. n - 1]) $ \gone ->
        \fewer ->
          let blk = blockOf n
              cb = compactBlock ByWitnessId nonce blk
              pool = [tx | (i, tx) <- zip [0 :: Int ..] blk.txs, i `notElem` gone]
              sent = [tx | (i, tx) <- zip [0 ..] blk.txs, i `elem` gone]
              -- one fewer when there is a gap, or one too many
              wrong = if fewer && not (null sent) then drop 1 sent else sent <> take 1 blk.txs
           in conjoin
                [ told (fill ByWitnessId pool cb sent) === Whole (map txHash blk.txs),
                  told (fill ByWitnessId pool cb wrong) === Malformed
                ]
