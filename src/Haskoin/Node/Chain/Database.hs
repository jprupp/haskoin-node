-- |
-- Module      : Haskoin.Node.Chain.Database
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- Storage of block headers in RocksDB, for "Haskoin.Node.Chain".
--
-- Headers are stored as 'BlockNode' values in the configured column family, or
-- the default one, under keys starting with byte @0x90@. The best block is
-- stored under key @0x91@ and a data version under key @0x92@. If the data
-- version does not match, keys @0x90@ and @0x91@ are deleted when the chain
-- starts. Applications that share the database must not use these prefixes.
--
-- = Why it works this way
--
-- * __Headers are stored, not kept in memory.__ Storing them lets a restart
--   resume where it stopped instead of downloading the whole chain again.
--
-- * __Through haskoin-core's interface.__ The header functions of
--   haskoin-core, such as 'connectBlocks' and 'getAncestor', run in any monad
--   with a 'BlockHeaders' instance. 'runHeaders' runs them against the
--   database, so validation and storage are not reimplemented here. The monad
--   that carries the database is a @ReaderT@, and it stays inside this
--   module: everything else calls 'runHeaders' and works in plain 'IO'.
--
-- * __Separate from syncing.__ This module only knows how headers are laid
--   out on disk. The chain process decides what to store and when.
module Haskoin.Node.Chain.Database
  ( ChainDB (..),
    initChainDB,
    runHeaders,
    tryHeaders,
    HeadersCheck (..),
    HeadersOutcome (..),
    loadBans,
    saveBans,
    MissingBestBlock (..),
  )
where

import Control.Exception (Exception, throwIO)
import Control.Monad (guard, unless, when)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Reader (ReaderT (..))
import Control.Monad.Trans.State.Strict (StateT (..), gets, modify')
import Data.ByteString qualified as B
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (isNothing)
import Data.Serialize (Serialize (..), getWord8, putWord8)
import Data.Word (Word32, Word64)
import Database.RocksDB (ColumnFamily, DB)
import Database.RocksDB qualified as R
import Database.RocksDB.Query
  ( Key,
    KeyValue,
    insert,
    insertCF,
    insertOp,
    insertOpCF,
    retrieveCommon,
    writeBatch,
  )
import Haskoin hiding (Key)

-- | Where headers are stored: a database and an optional column family.
data ChainDB = ChainDB
  { -- | database handle
    db :: !DB,
    -- | column family, or the default one if 'Nothing'
    cf :: !(Maybe ColumnFamily)
  }

-- | Key of the data version.
-- | The store has no best header. 'initChainDB' writes one, so this means
-- that the database was not initialised, or that something else deleted
-- the key: the headers cannot be trusted, and the chain stops with this
-- exception rather than guess.
data MissingBestBlock = MissingBestBlock
  deriving stock (Eq, Show)

instance Exception MissingBestBlock

data VersionKey = VersionKey
  deriving stock (Eq, Show)

instance Serialize VersionKey where
  get = getWord8 >>= guard . (== 0x92) >> return VersionKey
  put VersionKey = putWord8 0x92

instance Key VersionKey

instance KeyValue VersionKey Word32

-- | Key of the list of banned hosts.
data BanListKey = BanListKey
  deriving stock (Eq, Show)

instance Serialize BanListKey where
  get = getWord8 >>= guard . (== 0x93) >> return BanListKey
  put BanListKey = putWord8 0x93

instance Key BanListKey

instance KeyValue BanListKey [(Either Word32 (Word32, Word32, Word32, Word32), Word64)]

-- | The banned hosts, each an IPv4 or an IPv6 address as the socket library
-- holds it, with the time in seconds when its ban ends. They are kept under
-- the key @0x93@, next to the headers: the list of bans is the one thing
-- that the reference nodes keep of their peers between runs
-- (@banlist.json@), where the hosts they only discourage are forgotten.
loadBans :: ChainDB -> IO [(Either Word32 (Word32, Word32, Word32, Word32), Word64)]
loadBans c = maybe [] id <$> retrieveCommon c.db c.cf BanListKey

-- | Replace the list of banned hosts.
saveBans :: ChainDB -> [(Either Word32 (Word32, Word32, Word32, Word32), Word64)] -> IO ()
saveBans c = insertCommon c BanListKey

-- | Key of a block header.
newtype BlockHeaderKey = BlockHeaderKey BlockHash
  deriving stock (Eq, Show)

instance Serialize BlockHeaderKey where
  get = getWord8 >>= guard . (== 0x90) >> BlockHeaderKey <$> get
  put (BlockHeaderKey bh) = putWord8 0x90 >> put bh

instance KeyValue BlockHeaderKey BlockNode

-- | Key of the best block.
data BestBlockKey = BestBlockKey
  deriving stock (Eq, Show)

instance Serialize BestBlockKey where
  get = getWord8 >>= guard . (== 0x91) >> return BestBlockKey
  put BestBlockKey = putWord8 0x91

instance KeyValue BestBlockKey BlockNode

-- | Run header functions of haskoin-core against the database.
runHeaders ::
  ChainDB -> (forall n. (BlockHeaders n) => n a) -> IO a
runHeaders c action = case action of HeadersIO r -> runReaderT r c

-- | The monad of 'runHeaders': a reader of the database over 'IO'. It is a
-- type of its own because haskoin-core 4 lifts 'BlockHeaders' through every
-- @ReaderT@, so that an instance for @ReaderT ChainDB IO@ would overlap it.
newtype HeadersIO a = HeadersIO (ReaderT ChainDB IO a)
  deriving newtype (Functor, Applicative, Monad)

-- | Read and write headers in the database.
instance BlockHeaders HeadersIO where
  addBlockHeader bn = HeadersIO . ReaderT $ \c -> insertCommon c (nodeKey bn) bn
  getBlockHeader bh =
    HeadersIO . ReaderT $ \c -> retrieveCommon c.db c.cf (BlockHeaderKey bh)
  getBestBlockHeader = HeadersIO . ReaderT $ \c ->
    (retrieveCommon c.db c.cf BestBlockKey) >>= \case
      Nothing -> throwIO MissingBestBlock
      Just b -> return b
  setBestBlockHeader bn = HeadersIO . ReaderT $ \c -> insertCommon c BestBlockKey bn
  addBlockHeaders bns =
    HeadersIO . ReaderT $ \c -> writeBatch c.db $ map (op c) bns
    where
      op c bn = case c.cf of
        Nothing -> insertOp (nodeKey bn) bn
        Just cf -> insertOpCF cf (nodeKey bn) bn

-- | Run header functions of haskoin-core against the database without
-- writing to it: what they read comes from the database, and what they
-- store is kept apart and returned, the headers in the order they were
-- added and the best block if it was set.
--
-- A connection uses it to learn what a peer's headers are worth before
-- anything is kept: the reference nodes store the headers of a peer only
-- once they know that the chain has enough work, and a function that stored
-- as it validated could not wait for that decision.
tryHeaders ::
  forall a. ChainDB -> (forall n. (BlockHeaders n) => n a) -> IO (a, [BlockNode], Maybe BlockNode)
tryHeaders c action = case (action :: Trial HeadersIO a) of
  Trial t -> case runStateT t Pending {nodes = Map.empty, added = [], newBest = Nothing} of
    HeadersIO r -> do
      (a, p) <- runReaderT r c
      return (a, reverse p.added, p.newBest)

-- | What a trial run would have stored.
data Pending = Pending
  { nodes :: !(Map BlockHash BlockNode),
    -- | the newest first
    added :: ![BlockNode],
    newBest :: !(Maybe BlockNode)
  }

-- | The monad of 'tryHeaders', over any store of headers that it reads.
newtype Trial m a = Trial (StateT Pending m a)
  deriving newtype (Functor, Applicative, Monad)

instance (BlockHeaders m) => BlockHeaders (Trial m) where
  addBlockHeader bn = Trial . modify' $ \p ->
    p {nodes = Map.insert (headerHash bn.header) bn p.nodes, added = bn : p.added}
  getBlockHeader bh = Trial $ do
    pending <- gets (Map.lookup bh . (.nodes))
    maybe (lift (getBlockHeader bh)) (return . Just) pending
  getBestBlockHeader = Trial $ gets (.newBest) >>= maybe (lift getBestBlockHeader) return
  setBestBlockHeader bn = Trial . modify' $ \p -> p {newBest = Just bn}
  addBlockHeaders = mapM_ addBlockHeader

-- | What a run of headers is worth, as the reference nodes tell the cases
-- apart, in the order they check them.
data HeadersOutcome
  = -- | they are valid and follow a header that the chain has; holds the
    -- node of the last one
    HeadersConnect !BlockNode
  | -- | the first does not follow a header that the chain has
    HeadersUnconnected
  | -- | they do not follow one another
    HeadersDisordered
  | -- | one does not meet the target that it states
    HeadersBadProofOfWork
  | -- | one has a time too far ahead of the clock, and may be valid later
    HeadersTooEarly !String
  | -- | one is invalid, for this reason
    HeadersBad !String
  deriving stock (Eq, Show)

-- | The result of 'Haskoin.Node.Chain.chainCheckHeaders': the outcome, and
-- what 'Haskoin.Node.Chain.chainCommitHeaders' would store.
data HeadersCheck = HeadersCheck
  { outcome :: !HeadersOutcome,
    -- | the nodes of the headers that are valid and new, the oldest first:
    -- those before the one that failed, when one did
    fresh :: ![BlockNode]
  }
  deriving stock (Eq, Show)

nodeKey :: BlockNode -> BlockHeaderKey
nodeKey bn = BlockHeaderKey (headerHash bn.header)

insertCommon ::
  (KeyValue k v, Serialize k, Serialize v) =>
  ChainDB ->
  k ->
  v ->
  IO ()
insertCommon c k v = case c.cf of
  Nothing -> insert c.db k v
  Just cf -> insertCF c.db cf k v

-- | Version of the data layout.
dataVersion :: Word32
dataVersion = 1

-- | Prepare the database for a network. If its data version is not the
-- current one, headers and best block are deleted first. An empty database
-- gets the genesis block of the network as its best block.
initChainDB :: Network -> ChainDB -> IO ()
initChainDB net c = do
  ver <- retrieveCommon c.db c.cf VersionKey
  unless (ver == Just dataVersion) $ purgeChainDB c
  insertCommon c VersionKey dataVersion
  best <- retrieveCommon c.db c.cf BestBlockKey
  when (isNothing (best :: Maybe BlockNode)) $ runHeaders c $ do
    addBlockHeader (genesisNode net)
    setBestBlockHeader (genesisNode net)

-- | Delete headers and best block from the column family that holds the
-- chain. Keys are deleted one at a time as the iterator walks them, so that
-- memory use does not grow with the size of the database.
purgeChainDB :: ChainDB -> IO ()
purgeChainDB c = withIter $ \it -> do
  R.iterSeek it (B.singleton 0x90)
  let go =
        R.iterKey it >>= \case
          Just k | B.take 1 k `elem` [B.singleton 0x90, B.singleton 0x91] -> do
            case c.cf of
              Nothing -> R.delete c.db k
              Just cf -> R.deleteCF c.db cf k
            R.iterNext it
            go
          _ -> return ()
  go
  where
    withIter = case c.cf of
      Nothing -> R.withIter c.db
      Just cf -> R.withIterCF c.db cf
