-- | A regtest chain of blocks full of transactions, made here rather than
-- mined by a node, for measuring a bulk download.
--
-- A node's wallet makes a full block in seconds, so a chain of thousands of
-- them takes hours. This module makes one in seconds instead: blocks that a
-- real node takes as valid, with hundreds of small transactions each, as a
-- block of the main network has, written in the format of the block files
-- of the reference nodes, which they import with @-loadblock@. Each node of
-- a measurement imports the same file, so they need not sync with one
-- another either.
--
-- The blocks are valid by consensus, not by the relay rules, which a block
-- need not follow. Every value is zero. The coinbase of each block pays to
-- @OP_DROP OP_TRUE@; from height 101, when the coinbase of 100 blocks below
-- has matured, the block spends it with a chain of transactions, each
-- spending the first output of the one before. Each transaction has one
-- input, whose script pushes 72 bytes, as a signature does, and which the
-- output it spends drops; and ten outputs, the first to spend next, nine
-- @OP_RETURN@ of 20 bytes, which are never spent and stay out of the
-- unspent outputs of the nodes. A transaction is about 400 bytes. On
-- Bitcoin Cash the transactions are in the order of their hashes as numbers
-- (as their hexadecimal is written), as its rules want; on Bitcoin in the order of the chain. The block times are one
-- second apart and end a few minutes before now, so that the nodes are not
-- in their initial download when they have them.
module Regtest.Bulk
  ( writeBulkChain,
  )
where

import Data.ByteString qualified as B
import Data.ByteString.Builder qualified as BB
import Data.List (sortOn)
import Data.Maybe (fromMaybe)
import Data.Sequence (Seq, (|>))
import Data.Sequence qualified as Seq
import Data.Serialize (encode)
import Data.Word (Word32, Word64)
import Haskoin
import System.IO (IOMode (WriteMode), hFlush, withBinaryFile)

-- | Write a chain of so many blocks after the first 100, of about so many
-- bytes each, to a file in the format of the block files of the nodes; the
-- first 100 hold only their coinbase. The blocks end at the given time.
-- Gives the number of blocks after the genesis block and their bytes.
writeBulkChain :: Network -> FilePath -> Word32 -> Int -> Int -> IO (Int, Int)
writeBulkChain net file end full size =
  withBinaryFile file WriteMode $ \h -> do
    let total = 100 + full
        t0 = end - fromIntegral total
        put b = do
          let raw = encode b
          B.hPut h . B.toStrict . BB.toLazyByteString $
            BB.word32BE diskMagic <> BB.word32LE (fromIntegral (B.length raw))
          B.hPut h raw
          return (B.length raw)
        go parent coinbases ht !bytes
          | ht > total = return bytes
          | otherwise = do
              let b = bulkBlock net parent coinbases (t0 + fromIntegral ht) ht size
              n <- put b
              let cb = case b.txs of
                    c : _ -> txHash c
                    [] -> txHash (coinbase ht)
                  -- the coinbases that are not yet spent, the oldest first
                  coinbases' = Seq.drop (if ht > 100 then 1 else 0) (coinbases |> cb)
              go b.header coinbases' (ht + 1) (bytes + n)
    -- the file starts with the genesis block, as a node's own files do: a
    -- node that imports it takes the blocks that follow only after it
    _ <- put (genesisBlock net)
    bytes <- go net.genesisHeader Seq.empty 1 0
    hFlush h
    return (total, bytes)
  where
    -- Bitcoin Cash Node marks its files with the magic of Bitcoin, which on
    -- regtest is not that of its messages (@diskMagic@ of its chainparams)
    diskMagic
      | net.chain == BitcoinCash = btcRegTest.magic
      | otherwise = net.magic

-- | The block at a height on a parent, given the coinbases not yet spent.
bulkBlock :: Network -> BlockHeader -> Seq TxHash -> Word32 -> Int -> Int -> Block
bulkBlock net parent coinbases time ht size =
  Block {header = mined, txs = cb : ordered}
  where
    cb = coinbase ht
    spends = case Seq.lookup 0 coinbases of
      Just c | ht > 100 -> take (max 1 (size `div` txSize)) (spender ht (OutPoint c 0))
      _ -> []
    ordered
      | net.chain == BitcoinCash = sortOn (txHashToHex . txHash) spends
      | otherwise = spends
    root = either (const (txHash cb).get) id (buildMerkleRoot (map txHash (cb : ordered)))
    mined =
      fromMaybe header (mineBlock net 0 header)
    header =
      BlockHeader
        { version = 0x20000000,
          prev = headerHash parent,
          merkle = root,
          timestamp = time,
          bits = net.genesisHeader.bits,
          nonce = 0
        }

-- | The bytes of one transaction of 'spender', near enough.
txSize :: Int
txSize = 400

-- | The coinbase of a height: the height as BIP 34 writes it, padded to
-- more than the 100 bytes that Bitcoin Cash wants of a transaction.
coinbase :: Int -> Tx
coinbase ht =
  Tx
    { version = 1,
      inputs =
        [ TxIn
            { outpoint = OutPoint z maxBound,
              script = heightPush <> B.pack [0x20] <> B.replicate 32 0xcb,
              sequence = maxBound
            }
        ],
      outputs = [TxOut 0 dropTrue],
      witness = [],
      locktime = 0
    }
  where
    z = "0000000000000000000000000000000000000000000000000000000000000000"
    heightPush
      | ht <= 16 = B.singleton (0x50 + fromIntegral ht)
      | otherwise =
          let bytes = scriptNum (fromIntegral ht)
           in B.singleton (fromIntegral (B.length bytes)) <> bytes

-- | A number as a script writes it: little-endian, with a sign bit.
scriptNum :: Word64 -> B.ByteString
scriptNum n = B.pack (padded (go n))
  where
    go 0 = []
    go k = fromIntegral (k `mod` 256) : go (k `div` 256)
    padded bs = case reverse bs of
      top : _ | top >= 0x80 -> bs <> [0]
      _ -> bs

-- | An endless chain of transactions from an output of @OP_DROP OP_TRUE@.
spender :: Int -> OutPoint -> [Tx]
spender ht op = tx : spender ht (OutPoint (txHash tx) 0)
  where
    tx =
      Tx
        { version = 2,
          inputs = [TxIn {outpoint = op, script = B.singleton 72 <> fakeSig, sequence = maxBound}],
          outputs = TxOut 0 dropTrue : [TxOut 0 (B.pack [0x6a, 20] <> tag k) | k <- [1 .. 9]],
          witness = [],
          locktime = 0
        }
    fakeSig = B.take 72 (encode (op, ht) <> B.replicate 72 0x30)
    tag :: Int -> B.ByteString
    tag k = B.take 20 (encode (fromIntegral k :: Word32) <> encode op)

-- | @OP_DROP OP_TRUE@: spent by any script that pushes one item.
dropTrue :: B.ByteString
dropTrue = B.pack [0x75, 0x51]
