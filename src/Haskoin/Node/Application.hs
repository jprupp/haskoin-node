{-# LANGUAGE DataKinds #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE RankNTypes #-}

-- |
-- Module      : Haskoin.Node.Application
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- Everything that the node asks of the program that uses it, in one record
-- of functions.
--
-- A full node is two things: a peer of the network, and a store of blocks
-- and transactions that it has validated. This library is the first and
-- must not become the second: it keeps the headers, because the protocol
-- cannot be spoken without them, and nothing else. The blocks, the unspent
-- outputs and the mempool belong to the application, which may keep them in
-- any database, in any layout, or not at all.
--
-- The node still has to answer its peers as a full node does, and that needs
-- what only the application has: the bytes of a block, a transaction of the
-- mempool, whether a block that just arrived is valid. An t'Application' is
-- the whole of that need. The node calls it and never looks behind it. The
-- alternatives were rejected for these reasons: a type class would tie one
-- program to one store, where a record lets a test swap one function; and
-- events that the application answers when it likes would leave a peer
-- waiting on a queue, where a peer of the reference nodes gets its answer
-- from the thread that read its request.
--
-- The answers that carry a judgement are the verdicts of the protocol
-- machines of haskoin-core (@Haskoin.Network.Protocol.Types@), which are what
-- the reference node of each network reports of a block or a transaction,
-- and what decides whether the peer that sent it is punished. They name the
-- node in their type, so an application is written for a node: Bitcoin Core
-- on the Bitcoin networks, Bitcoin Cash Node on the Bitcoin Cash ones.
-- t'ApplicationFor' gives one for either, chosen by the network when the
-- node starts.
--
-- Every function may be called from the thread of any connection, several at
-- a time, and should answer quickly: a peer waits for it.
-- 'nullApplication' is an application that has nothing, for a program that
-- only follows the headers and fetches what it wants, as before this module
-- existed. "Haskoin.Node.Application.Memory" keeps everything in memory, for
-- tests.
module Haskoin.Node.Application
  ( Application (..),
    ApplicationFor (..),
    nullApplication,
    noApplication,
    servedServices,
  )
where

import Data.Bits ((.&.), (.|.))
import Data.ByteString (ByteString)
import Data.Word (Word64)
import Haskoin
  ( Block,
    BlockHash,
    Network (..),
    Tx,
    TxHash,
    headerHash,
    nodeNetwork,
    nodeNetworkLimited,
    nodeWitness,
  )
import Haskoin.Network.CompactBlock (CompactBlock)
import Haskoin.Network.Protocol qualified as P

-- | What the node asks of the application, for the reference node @n@.
data Application (n :: P.Node) = Application
  { -- | The service bits of what the application really serves, among
    -- 'nodeNetwork' (every block), 'nodeNetworkLimited' (the last 288
    -- blocks) and 'nodeWitness'. The node advertises these and no more
    -- ('servedServices'): a node that says it serves what it does not is
    -- found out by the first peer that asks, and wastes that peer's slot.
    serves :: !Word64,
    -- | The tip of the chain of blocks that the application has validated:
    -- a block whose header the node has. The node serves headers and blocks
    -- up to it, and tells its peers when it changes
    -- ('Haskoin.Node.nodeNewTip').
    tip :: IO BlockHash,
    -- | Whether the application is still catching up with the network
    -- (@IsInitialBlockDownload@). While it is, the node takes no
    -- transactions and announces no blocks, as the reference nodes do.
    initialBlockDownload :: IO Bool,
    -- | What the application has of a block whose header the node has: the
    -- header only, the whole block, or the knowledge that it is invalid.
    blockStatus :: BlockHash -> IO P.BlockStatus,
    -- | The bytes of a block as the peers send it, witness data included:
    -- what the application read from its block files. The node sends them
    -- as they are to a peer that asks for the block with its witness, and
    -- parses them only for a peer that asks for another form. 'Nothing'
    -- when the application does not have the block, or has pruned it.
    blockBytes :: BlockHash -> IO (Maybe ByteString),
    -- | Validate a block that a peer sent, keep it if it is good, and say
    -- which it was. The verdict decides what happens to the peer.
    acceptBlock :: Block -> IO (P.BlockVerdict n),
    -- | Validate a transaction that a peer sent, put it in the mempool if
    -- it is good, and say which it was.
    acceptTx :: Tx -> IO (P.TxVerdict n),
    -- | A transaction that a peer may ask for, by its id or by the id of
    -- its witness form: one of the mempool, or one that was announced a
    -- short time ago and has since been mined.
    transaction :: TxHash -> IO (Maybe Tx),
    -- | Whether the application already has a transaction, or refused it a
    -- short time ago: the node does not ask its peers for those.
    knownTx :: TxHash -> IO Bool,
    -- | Every transaction of the mempool, for a peer that sends @mempool@.
    mempool :: IO [Tx],
    -- | The fee rate of a transaction of the mempool, in satoshi per 1000
    -- bytes: a peer that sent a @feefilter@ is not told of the transactions
    -- below it.
    feeRate :: TxHash -> IO (Maybe Word64),
    -- | The least fee rate that the mempool takes now, in satoshi per 1000
    -- bytes, as a full mempool raises it (@CTxMemPool::GetMinFee@): 0 while
    -- the mempool has room. The node rounds it, raises it to the relay
    -- minimum of the reference node (100 for Bitcoin Core, 1000 for Bitcoin
    -- Cash Node), and sends that as its @feefilter@, as the reference nodes
    -- do. An application that gave 1000 here would have the node send 959
    -- or 1055 on Bitcoin, and 1071 one time in three on Bitcoin Cash, and
    -- miss the transactions that pay the minimum.
    minFeeRate :: IO Word64,
    -- | A block of the application as a compact block (BIP 152), with the
    -- short ids that its peers expect: those of witness ids on Bitcoin, of
    -- transaction ids on Bitcoin Cash.
    compactBlock :: BlockHash -> IO (Maybe CompactBlock),
    -- | Try to rebuild a block from a compact block and the transactions of
    -- the mempool (@PartiallyDownloadedBlock::InitData@).
    reconstruct :: CompactBlock -> IO P.CompactVerdict,
    -- | Finish rebuilding a block with the transactions that the peer sent
    -- for the missing positions (@PartiallyDownloadedBlock::FillBlock@).
    complete :: CompactBlock -> [Tx] -> IO P.CompactVerdict
  }

-- | An application for whichever reference node the network of the node
-- has. The function is given the machine of that node, and may match on it
-- to learn which it is; one that gives only the verdicts that both nodes
-- have can ignore it.
newtype ApplicationFor = ApplicationFor (forall (n :: P.Node). P.Machine n -> Application n)

-- | An application with nothing to serve and nothing to check: its chain is
-- the genesis block, its mempool is empty, it looks at no block, and it
-- says it has every transaction, so that the node asks its peers for none.
-- It says too that it has every block ('P.HaveData'), so that the machine
-- of a connection asks its peer for none by itself: a block that a peer
-- announced in a compact block was otherwise asked for again at each tick,
-- as a reference node asks for a block that it took and did not keep. A
-- block that a peer sends is therefore one that it had
-- ('P.BlockDuplicate'): one taken as new makes the machine ask the peer to
-- announce blocks as compact blocks
-- (@MaybeSetPeerAsAnnouncingHeaderAndIDs@), which this application cannot
-- use, and which the machine dropped while the genesis tip looked old.
-- It does not say it is catching up: a node that does tells its peers to
-- announce no transaction, and the program that uses this application
-- wants their announcements, to fetch what it likes. With it the node
-- follows the headers, and fetches blocks and transactions only when the
-- program asks a peer for them ('Haskoin.Node.Peer.getBlocks'), as it did
-- before it could serve.
nullApplication :: Network -> Application n
nullApplication net =
  Application
    { serves = 0,
      tip = return (headerHash net.genesisHeader),
      initialBlockDownload = return False,
      blockStatus = const (return P.HaveData),
      blockBytes = const (return Nothing),
      acceptBlock = const (return P.BlockDuplicate),
      acceptTx = const (return P.TxAlreadyKnown),
      transaction = const (return Nothing),
      knownTx = const (return True),
      mempool = return [],
      feeRate = const (return Nothing),
      minFeeRate = return 0,
      compactBlock = const (return Nothing),
      reconstruct = const (return P.CompactFailed),
      complete = \_ _ -> return P.CompactFailed
    }

-- | 'nullApplication' for either node.
noApplication :: Network -> ApplicationFor
noApplication net = ApplicationFor (const (nullApplication net))

-- | The service bits that the node advertises for an application: those the
-- application says it serves, of the ones this library can serve for it.
-- Bloom filters and compact block filters are not among them.
servedServices :: Application n -> Word64
servedServices app = app.serves .&. (nodeNetwork .|. nodeNetworkLimited .|. nodeWitness)
