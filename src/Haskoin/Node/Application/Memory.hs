-- |
-- Module      : Haskoin.Node.Application.Memory
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Stability   : experimental
-- Portability : POSIX
--
-- An t'Application' that keeps its blocks and its mempool in memory, for
-- tests and examples.
--
-- It is what the node needs to be tried as a full peer without a database
-- or a validation engine: it stores the bytes of each block it is given,
-- follows the longest chain of them, keeps the transactions it is sent, and
-- answers the node from that. It is __not a validating node__. It takes a
-- block whose parent it has and whose transactions are those of its header,
-- and any transaction at all: it checks no script, no amount and no
-- signature. A program that serves real peers gives the node an
-- application that validates.
--
-- The chain it follows is the longest by the number of blocks, and the
-- first one seen among equals. That is the chain with the most work
-- wherever the difficulty does not change, as on a regtest network.
module Haskoin.Node.Application.Memory
  ( Memory,
    newMemory,
    memoryApplication,
    memoryAddBlock,
    memoryAddTx,
    memoryHas,
    memoryTip,
    memoryHeight,
    memoryBlocks,
    memoryMempool,
    memoryTx,
  )
where

import Control.Concurrent.STM
import Data.ByteString (ByteString)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (isNothing)
import Data.Serialize (encode)
import Data.Word (Word32, Word64)
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Node.Application
import Haskoin.Node.Block (WitnessCheck (..), blockMutation, decodeBlock)
import Haskoin.Node.Compact qualified as Compact


-- | The blocks and the mempool of the application.
data Memory = Memory
  { net :: !Network,
    state :: !(TVar Store)
  }

data Store = Store
  { -- | the bytes of each block, and its height
    stored :: !(Map BlockHash (Word32, ByteString)),
    -- | the tip of the longest chain, and its height
    best :: !(BlockHash, Word32),
    -- | the mempool, by transaction id
    pool :: !(Map TxHash Tx),
    -- | the transaction ids of the mempool, by the id of the witness form
    wide :: !(Map TxHash TxHash)
  }

-- | An application that has the genesis block of a network and nothing
-- else.
newMemory :: Network -> IO Memory
newMemory net = do
  let genesis = genesisBlock net
      h = headerHash genesis.header
  state <-
    newTVarIO
      Store
        { stored = Map.singleton h (0, encode genesis),
          best = (h, 0),
          pool = Map.empty,
          wide = Map.empty
        }
  return Memory {net, state}

-- | The verdict on a block that both nodes have for it.
data Taken = New | Had | Orphan | Broken

-- | Store a block if its parent is stored and its transactions are those of
-- its header, and follow it if its chain is now the longest.
takeBlock :: Memory -> Block -> STM Taken
takeBlock m blk = do
  s <- readTVar m.state
  let h = headerHash blk.header
  case (Map.lookup h s.stored, Map.lookup blk.header.prev s.stored) of
    (Just _, _) -> return Had
    (Nothing, Nothing) -> return Orphan
    (Nothing, Just (parent, _))
      -- The witness commitment is not checked: that needs to know whether
      -- SegWit is active at the height, which is validation.
      | not (isNothing (blockMutation WitnessUnknown blk)) -> return Broken
      | otherwise -> do
          let height = parent + 1
              mined = map txHash blk.txs
              pool' = foldr Map.delete s.pool mined
          writeTVar
            m.state
            s
              { stored = Map.insert h (height, encode blk) s.stored,
                best = if height > snd s.best then (h, height) else s.best,
                pool = pool',
                wide = Map.filter (`Map.member` pool') s.wide
              }
          return New

-- | Give the application a block, as its own miner would. 'False' when it
-- did not take it: its parent is missing, or it is not a block.
memoryAddBlock :: Memory -> Block -> IO Bool
memoryAddBlock m blk =
  atomically (takeBlock m blk) >>= \case
    New -> return True
    Had -> return True
    _ -> return False

-- | Put a transaction in the mempool, as a wallet of the application would.
-- 'False' when it was there.
memoryAddTx :: Memory -> Tx -> IO Bool
memoryAddTx m tx = atomically $ do
  s <- readTVar m.state
  let h = txHash tx
  if Map.member h s.pool
    then return False
    else do
      writeTVar m.state s {pool = Map.insert h tx s.pool, wide = Map.insert (txWitnessHash tx) h s.wide}
      return True

-- | Whether the application has a block.
memoryHas :: Memory -> BlockHash -> IO Bool
memoryHas m h = Map.member h . (.stored) <$> readTVarIO m.state

-- | The tip of the application.
memoryTip :: Memory -> IO BlockHash
memoryTip m = fst . (.best) <$> readTVarIO m.state

-- | The height of the tip of the application.
memoryHeight :: Memory -> IO Word32
memoryHeight m = snd . (.best) <$> readTVarIO m.state

-- | The number of blocks that the application has, the genesis block
-- included.
memoryBlocks :: Memory -> IO Int
memoryBlocks m = Map.size . (.stored) <$> readTVarIO m.state

-- | The transaction ids of the mempool.
memoryMempool :: Memory -> IO [TxHash]
memoryMempool m = Map.keys . (.pool) <$> readTVarIO m.state

-- | A transaction of the mempool, by its id.
memoryTx :: Memory -> TxHash -> IO (Maybe Tx)
memoryTx m h = Map.lookup h . (.pool) <$> readTVarIO m.state

-- | The application, for either node. It says it serves the whole chain,
-- with witness data on a network that has it, and it does.
memoryApplication :: Memory -> ApplicationFor
memoryApplication m = ApplicationFor (const application)
  where
    application :: Application n
    application =
      Application
        { serves = if m.net.segWit then nodeNetwork + nodeWitness else nodeNetwork,
          tip = memoryTip m,
          -- A chain kept in memory is short: it is never far behind.
          initialBlockDownload = return False,
          blockStatus = \h -> do
            s <- readTVarIO m.state
            return (if Map.member h s.stored then P.HaveData else P.HeaderOnly),
          blockBytes = \h -> fmap snd . Map.lookup h . (.stored) <$> readTVarIO m.state,
          acceptBlock = \blk ->
            atomically (takeBlock m blk) >>= \case
              New -> return P.BlockAccepted
              Had -> return P.BlockDuplicate
              Orphan -> return P.BlockMissingParent
              Broken -> return (P.BlockInvalid True "bad-txnmrklroot"),
          acceptTx = \tx -> do
            new <- memoryAddTx m tx
            return (if new then P.TxAcceptedToMempool else P.TxAlreadyKnown),
          transaction = \h -> find h <$> readTVarIO m.state,
          knownTx = \h -> maybe False (const True) . find h <$> readTVarIO m.state,
          mempool = Map.elems . (.pool) <$> readTVarIO m.state,
          feeRate = \h -> fmap (const defaultRate) . find h <$> readTVarIO m.state,
          minFeeRate = return defaultRate,
          compactBlock = \h -> do
            s <- readTVarIO m.state
            return $ do
              (_, bytes) <- Map.lookup h s.stored
              blk <- decodeBlock m.net bytes
              -- the nonce only has to differ from block to block
              Just (Compact.compactBlock kind (fromIntegral blk.header.nonce) blk),
          reconstruct = \cb -> do
            s <- readTVarIO m.state
            return (Compact.rebuild kind (Map.elems s.pool) cb),
          complete = \cb sent -> do
            s <- readTVarIO m.state
            return (Compact.fill kind (Map.elems s.pool) cb sent)
        }
    kind = Compact.shortIdKind m.net
    find h s = case Map.lookup h s.pool of
      Just tx -> Just tx
      Nothing -> Map.lookup h s.wide >>= (`Map.lookup` s.pool)
    -- every transaction pays the least that the reference nodes relay
    defaultRate = 1000 :: Word64
