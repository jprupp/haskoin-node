-- |
-- Module      : Haskoin.Node.Compact
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Stability   : experimental
-- Portability : POSIX
--
-- Compact blocks (BIP 152): making one from a block, and making a block
-- from one and the transactions that are at hand.
--
-- A compact block is a header, a nonce, and for each transaction either the
-- transaction itself or six bytes of a keyed hash of its id. A peer that
-- already has most of the transactions in its mempool rebuilds the block
-- from them, and asks only for those it lacks. At the tip that turns a
-- megabyte into a few kilobytes and one round trip into none.
--
-- haskoin-core has the messages ("Haskoin.Network.CompactBlock"). This
-- module has what they need around them: SipHash-2-4, the keyed hash; the
-- short ids; 'compactBlock', which is @CBlockHeaderAndShortTxIDs@ of the
-- reference nodes; and 'rebuild' and 'fill', which are @InitData@ and
-- @FillBlock@ of their @PartiallyDownloadedBlock@. They are pure functions
-- of the transactions given, so that an application can call them with
-- whatever it keeps its mempool in ('Haskoin.Node.Application.reconstruct').
--
-- The two networks differ in one thing: the short id is that of the id of
-- the witness form of a transaction on Bitcoin (version 2 of the protocol),
-- and of its plain id on Bitcoin Cash (version 1), where the two are the
-- same. 'ShortIdKind' says which.
module Haskoin.Node.Compact
  ( -- * SipHash
    sipHash24,

    -- * Short ids
    ShortId,
    toShortId,
    shortIdWord,
    ShortIdKind (..),
    shortIdKind,
    shortIdKey,
    shortId,

    -- * Compact blocks
    compactBlock,
    rebuild,
    fill,
  )
where

import Data.Bits (rotateL, shiftL, xor, (.&.), (.|.))
import Data.ByteString (ByteString)
import Data.ByteString qualified as B
import Data.Map.Strict qualified as Map
import Data.Serialize (encode, runPut)
import Data.Serialize.Put (putWord64le)
import Data.Word (Word32, Word64)
import Haskoin
import Haskoin.Network.Protocol qualified as P

-- | SipHash-2-4 of some bytes, with the two halves of the key
-- (@CSipHasher@ of the reference nodes). The additions wrap at 64 bits, as
-- they do there.
sipHash24 :: Word64 -> Word64 -> ByteString -> Word64
sipHash24 k0 k1 bytes =
  let v0 = k0 `xor` 0x736f6d6570736575
      v1 = k1 `xor` 0x646f72616e646f6d
      v2 = k0 `xor` 0x6c7967656e657261
      v3 = k1 `xor` 0x7465646279746573
      (whole, rest) = B.splitAt (B.length bytes - B.length bytes `mod` 8) bytes
      st = absorb (St v0 v1 v2 v3) whole
      -- the last word: what is left, and the length in its top byte
      final = word rest .|. (fromIntegral (B.length bytes) `shiftL` 56)
      St a b c d = compress st final
      St e f g h = rounds 4 (St a b (c `xor` 0xff) d)
   in e `xor` f `xor` g `xor` h
  where
    absorb st bs
      | B.length bs < 8 = st
      | otherwise = absorb (compress st (word (B.take 8 bs))) (B.drop 8 bs)
    compress (St a b c d) m =
      let St a' b' c' d' = rounds 2 (St a b c (d `xor` m))
       in St (a' `xor` m) b' c' d'
    -- up to eight bytes as a number, the first byte lowest
    word = B.foldr (\x acc -> acc `shiftL` 8 .|. fromIntegral x) 0

-- | The state of SipHash.
data St = St !Word64 !Word64 !Word64 !Word64

-- | So many rounds of SipHash.
rounds :: Int -> St -> St
rounds n st
  | n <= 0 = st
  | otherwise = rounds (n - 1) (sipRound st)

sipRound :: St -> St
sipRound (St v0 v1 v2 v3) =
  let a0 = v0 + v1
      b1 = rotateL v1 13 `xor` a0
      a0' = rotateL a0 32
      c2 = v2 + v3
      d3 = rotateL v3 16 `xor` c2
      a0'' = a0' + d3
      d3' = rotateL d3 21 `xor` a0''
      c2' = c2 + b1
      b1' = rotateL b1 17 `xor` c2'
      c2'' = rotateL c2' 32
   in St a0'' b1' c2'' d3'

-- | A short id: six bytes, held in the low bits of a 'Word64'. Only
-- 'shortId' and 'toShortId' make one, and both keep it below 2^48
-- ('maxShortId'), so a value of this type always fits the six bytes of
-- the message. The messages of haskoin-core hold plain 'Word64's;
-- 'shortIdWord' gives one.
newtype ShortId = ShortId Word64
  deriving stock (Eq, Ord, Show)

-- | A short id from a number, if it fits in six bytes.
toShortId :: Word64 -> Maybe ShortId
toShortId w
  | w <= maxShortId = Just (ShortId w)
  | otherwise = Nothing

-- | The number of a short id, as the messages hold it.
shortIdWord :: ShortId -> Word64
shortIdWord (ShortId w) = w

-- | Which id of a transaction the short ids are made from.
data ShortIdKind
  = -- | the id of the transaction (version 1, Bitcoin Cash)
    ByTxId
  | -- | the id of its witness form (version 2, Bitcoin)
    ByWitnessId
  deriving stock (Eq, Show)

-- | The short ids of a network: by witness id where there is SegWit.
shortIdKind :: Network -> ShortIdKind
shortIdKind net
  | net.segWit = ByWitnessId
  | otherwise = ByTxId

-- | The key of the short ids of a compact block: the first sixteen bytes of
-- the SHA-256 of its header and its nonce, as two numbers
-- (@FillShortTxIDSelector@).
shortIdKey :: BlockHeader -> Word64 -> (Word64, Word64)
shortIdKey header nonce =
  let digest = encode (sha256 (encode header <> runPut (putWord64le nonce)))
      le bs = B.foldr (\x acc -> acc `shiftL` 8 .|. fromIntegral x) 0 bs
   in (le (B.take 8 digest), le (B.take 8 (B.drop 8 digest)))

-- | The short id of a transaction: six bytes of the SipHash of its id
-- (@GetShortID@).
shortId :: ShortIdKind -> (Word64, Word64) -> Tx -> ShortId
shortId kind (k0, k1) tx =
  let TxHash h = case kind of
        ByTxId -> txHash tx
        ByWitnessId -> txWitnessHash tx
   in ShortId (sipHash24 k0 k1 (encode h) .&. maxShortId)

-- | A block as a compact block with this nonce: the coinbase whole, and the
-- short id of every other transaction (@CBlockHeaderAndShortTxIDs@).
compactBlock :: ShortIdKind -> Word64 -> Block -> CompactBlock
compactBlock kind nonce blk =
  CompactBlock
    { header = blk.header,
      nonce = nonce,
      shortIds = map (shortIdWord . shortId kind (shortIdKey blk.header nonce)) (drop 1 blk.txs),
      prefilled = [PrefilledTx 0 tx | tx <- take 1 blk.txs]
    }

-- | The places of a compact block: a transaction that it carries, or a
-- short id. 'Nothing' when a transaction is placed past the end.
places :: CompactBlock -> Maybe [Either Word64 Tx]
places cb = go 0 cb.shortIds (Map.fromList [(p.index, p.tx) | p <- cb.prefilled])
  where
    total = fromIntegral (length cb.shortIds + length cb.prefilled) :: Word32
    go :: Word32 -> [Word64] -> Map.Map Word32 Tx -> Maybe [Either Word64 Tx]
    go i ids given
      | i >= total = if Map.null given && null ids then Just [] else Nothing
      | otherwise = case Map.lookup i given of
          Just tx -> (Right tx :) <$> go (i + 1) ids (Map.delete i given)
          Nothing -> case ids of
            sid : rest -> (Left sid :) <$> go (i + 1) rest given
            [] -> Nothing

-- | The block of a list of transactions, if they are those of the header.
finish :: CompactBlock -> [Tx] -> P.CompactVerdict
finish cb txs
  | buildMerkleRoot (map txHash txs) == Right cb.header.merkle = P.CompactComplete (Block cb.header txs)
  | otherwise = P.CompactFailed

-- | Rebuild a block from a compact block and some transactions, those of a
-- mempool (@PartiallyDownloadedBlock::InitData@). The verdict: the block;
-- the positions that no transaction fits; a failure that is nobody's fault,
-- when two transactions of the block have one short id; or a malformed
-- message. A short id that two of the transactions given share fits none
-- of them, as in the reference nodes.
rebuild :: ShortIdKind -> [Tx] -> CompactBlock -> P.CompactVerdict
rebuild kind pool cb = case places cb of
  Nothing -> P.CompactInvalid
  Just slots
    | null cb.shortIds && null cb.prefilled -> P.CompactInvalid
    | Map.size wanted /= length cb.shortIds -> P.CompactFailed
    | otherwise ->
        let found = map (either (\sid -> Map.lookup sid candidates >>= id) Just) slots
            missing = [i | (i, Nothing) <- zip [0 ..] found]
         in if null missing
              then finish cb [tx | Just tx <- found]
              else P.CompactMissing missing
  where
    key = shortIdKey cb.header cb.nonce
    wanted = Map.fromList [(sid, ()) | sid <- cb.shortIds]
    -- the transaction of each short id of the block; none when two fit
    candidates =
      Map.fromListWith
        (\_ _ -> Nothing)
        [(sid, Just tx) | tx <- pool, let sid = shortIdWord (shortId kind key tx), Map.member sid wanted]

-- | Finish a block with the transactions that were missing, in the order of
-- their positions (@PartiallyDownloadedBlock::FillBlock@). The transactions
-- of the mempool are found again, as 'rebuild' found them.
fill :: ShortIdKind -> [Tx] -> CompactBlock -> [Tx] -> P.CompactVerdict
fill kind pool cb sent = case places cb of
  Nothing -> P.CompactInvalid
  Just slots ->
    let found = map (either (\sid -> Map.lookup sid candidates >>= id) Just) slots
     in case merge found sent of
          Just txs -> finish cb txs
          Nothing -> P.CompactInvalid
  where
    key = shortIdKey cb.header cb.nonce
    wanted = Map.fromList [(sid, ()) | sid <- cb.shortIds]
    candidates =
      Map.fromListWith
        (\_ _ -> Nothing)
        [(sid, Just tx) | tx <- pool, let sid = shortIdWord (shortId kind key tx), Map.member sid wanted]
    -- each gap takes the next transaction sent; none may be left over
    merge [] [] = Just []
    merge [] (_ : _) = Nothing
    merge (Just tx : rest) more = (tx :) <$> merge rest more
    merge (Nothing : rest) (tx : more) = (tx :) <$> merge rest more
    merge (Nothing : _) [] = Nothing
