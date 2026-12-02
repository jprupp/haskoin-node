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
-- Headers are stored as t'BlockNode' values in the configured column family, or
-- the default one, under keys starting with byte @0x90@. The best block is
-- stored under key @0x91@ and a data version under key @0x92@. The blocks
-- that the application marked invalid are under @0x93@, and the tips of the
-- tree of headers, the headers that no stored header follows, under @0x94@.
-- If the data version does not match, the keys of all these prefixes but
-- the version are deleted when the chain starts. The list of banned hosts
-- is under @0x95@, outside that range, so that it outlives a change of
-- version. Applications that share the
-- database must not use these prefixes.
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
--   that carries the database is a function of it, and it stays inside this
--   module: everything else calls 'runHeaders' and works in plain 'IO'.
--
-- * __Separate from syncing.__ This module only knows how headers are laid
--   out on disk. The chain process decides what to store and when.
--
-- * __The tips are kept as headers are stored.__ Every write of a header
--   makes it a tip and its parent no longer one, in the same batch, so that
--   the set is right whatever wrote the header. Finding the best chain that
--   avoids a block marked invalid then needs the tips only, a handful, and
--   not a walk of every stored header (see "Haskoin.Node.Chain").
--
-- * __A mark is kept on the block marked, not on its descendants.__ A
--   header is invalid when a marked block is its ancestor or itself, as the
--   list of failed blocks of Bitcoin Cash Node (@m_failed_blocks@) says.
--   Bitcoin Core writes the flag on every descendant instead, which is a walk
--   of its whole index in memory; here it would be a walk of the database.
--   The marks are few, the walk to an ancestor is short, and a header stored
--   after the mark is covered without being written again.
--
-- = Cost of a header
--
-- 'connectBlocks' reads some fifteen nodes for each header it validates on
-- Bitcoin Cash, and some eighty-five on Bitcoin's regtest, where it walks
-- back to the last block of normal difficulty: the number does not grow
-- with the chain, but every read counts. The nodes are read with
-- @R.get@ and decoded by cereal (about 2 kB each), not through
-- @retrieveCommon@ of rocksdb-query, whose key went through a builder of
-- cereal and whose value was decoded at 6 kB; keys are written by hand and
-- values by 'encodeDirect'. The nodes a run stores are kept for the rest of
-- the run ('runHeaders'), so that the parents of the next header are not
-- read back. Together they took the cost of a header from 140 kB to 25 kB
-- on Bitcoin Cash's regtest, and from 740 kB to 170 kB on Bitcoin's (with
-- optimisation; the test "cost of a header" of the chain spec holds them).
-- The keys and values are those of the 'Serialize' instances: the store is
-- the same on disk.
module Haskoin.Node.Chain.Database
  ( ChainDB (..),
    initChainDB,
    runHeaders,
    tryHeaders,
    HeadersCheck (..),
    HeadersOutcome (..),
    loadBans,
    saveBans,
    loadBlob,
    saveBlob,
    Blob (..),
    MissingBestBlock (..),
    CorruptHeader (..),
    getMarks,
    putMark,
    deleteMark,
    getTips,
  )
where

import Control.Exception (Exception, throwIO)
import Control.Monad (guard, unless, when)
import Data.IORef (IORef, modifyIORef', newIORef, readIORef)
import Data.ByteString (ByteString)
import Data.ByteString qualified as B
import Data.ByteString.Short qualified as Short
import Data.Bytes.Serial (Serial (..))
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (isNothing)
import Data.Serialize (Serialize (..), decode, getWord8, putWord8)
import Data.Word (Word32, Word64)
import Database.RocksDB (BatchOp, ColumnFamily, DB)
import Database.RocksDB qualified as R
import Database.RocksDB.Query
  ( Key,
    KeyValue,
    insert,
    insertCF,
    matchingAsList,
    matchingAsListCF,
    remove,
    removeCF,
    retrieveCommon,
    writeBatch,
  )
import Haskoin hiding (Key)
import Haskoin.Util.Direct (encodeDirect)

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
  get = getWord8 >>= guard . (== 0x95) >> return BanListKey
  put BanListKey = putWord8 0x95

instance Key BanListKey

instance KeyValue BanListKey [(Either Word32 (Word32, Word32, Word32, Word32), Word64)]

-- | The banned hosts, each an IPv4 or an IPv6 address as the socket library
-- holds it, with the time in seconds when its ban ends. They are kept under
-- the key @0x95@, next to the headers: the list of bans is the one thing
-- that the reference nodes keep of their peers between runs
-- (@banlist.json@), where the hosts they only discourage are forgotten.
loadBans :: ChainDB -> IO [(Either Word32 (Word32, Word32, Word32, Word32), Word64)]
loadBans c = maybe [] id <$> retrieveCommon c.db c.cf BanListKey

-- | Replace the list of banned hosts.
saveBans :: ChainDB -> [(Either Word32 (Word32, Word32, Word32, Word32), Word64)] -> IO ()
saveBans c = insertCommon c BanListKey

-- | What else the node keeps next to the headers, as bytes: the address
-- manager as @peers.dat@ (key @0x96@) and the anchors as @anchors.dat@
-- (key @0x97@) of the reference nodes. Like the bans, they are outside
-- the range that a change of data version purges.
data Blob = PeersDat | AnchorsDat
  deriving stock (Eq, Show)

instance Serialize Blob where
  get =
    getWord8 >>= \case
      0x96 -> return PeersDat
      0x97 -> return AnchorsDat
      _ -> fail "not a blob key"
  put PeersDat = putWord8 0x96
  put AnchorsDat = putWord8 0x97

instance Key Blob

instance KeyValue Blob ByteString

-- | The bytes kept under a key, if any.
loadBlob :: ChainDB -> Blob -> IO (Maybe ByteString)
loadBlob c = retrieveCommon c.db c.cf

-- | Keep bytes under a key.
saveBlob :: ChainDB -> Blob -> ByteString -> IO ()
saveBlob = insertCommon

-- | Key of the best block.
data BestBlockKey = BestBlockKey
  deriving stock (Eq, Show)

instance Serialize BestBlockKey where
  get = getWord8 >>= guard . (== 0x91) >> return BestBlockKey
  put BestBlockKey = putWord8 0x91

instance KeyValue BestBlockKey BlockNode

-- | The key of the best block, as the 'Serialize' instance of t'BestBlockKey'
-- writes it.
bestKeyBytes :: ByteString
bestKeyBytes = B.singleton 0x91

-- | Key of a block marked invalid by the application, or with no hash the
-- prefix of all of them.
data MarkKey = MarkKey !BlockHash | MarkBase
  deriving stock (Eq, Show)

instance Serialize MarkKey where
  get = getWord8 >>= guard . (== 0x93) >> MarkKey <$> get
  put (MarkKey bh) = putWord8 0x93 >> put bh
  put MarkBase = putWord8 0x93

instance Key MarkKey

instance KeyValue MarkKey ()

-- | Key of a tip of the tree of headers, or with no hash the prefix of all
-- of them.
data TipKey = TipKey !BlockHash | TipBase
  deriving stock (Eq, Show)

instance Serialize TipKey where
  get = getWord8 >>= guard . (== 0x94) >> TipKey <$> get
  put (TipKey bh) = putWord8 0x94 >> put bh
  put TipBase = putWord8 0x94

instance Key TipKey

instance KeyValue TipKey ()

-- | The blocks marked invalid.
getMarks :: ChainDB -> IO [BlockHash]
getMarks c = do
  kvs <- case c.cf of
    Nothing -> matchingAsList c.db MarkBase
    Just cf -> matchingAsListCF c.db cf MarkBase
  return [h | (MarkKey h, ()) <- kvs]

-- | Mark a block invalid.
putMark :: ChainDB -> BlockHash -> IO ()
putMark c h = insertCommon c (MarkKey h) ()

-- | Take the mark off a block.
deleteMark :: ChainDB -> BlockHash -> IO ()
deleteMark c h = case c.cf of
  Nothing -> remove c.db (MarkKey h)
  Just cf -> removeCF c.db cf (MarkKey h)

-- | The tips of the tree of headers: the stored headers that no stored
-- header follows.
getTips :: ChainDB -> IO [BlockHash]
getTips c = do
  kvs <- case c.cf of
    Nothing -> matchingAsList c.db TipBase
    Just cf -> matchingAsListCF c.db cf TipBase
  return [h | (TipKey h, ()) <- kvs]

-- | The writes that store a header: the header, it as a tip, and its parent
-- no longer one. In a batch of headers that follow one another, each one
-- takes the place of the one before as a tip, and the batch is applied in
-- order. The keys and the value are written by hand ('headerKeyBytes',
-- 'nodeBytes'): see "Cost of a header" in the module header.
storeOps :: ChainDB -> BlockNode -> [BatchOp]
storeOps c bn =
  [write (headerKeyBytes h) (nodeBytes bn)]
    <> [del (tipKeyBytes bn.header.prev) | not genesis]
    <> [write (tipKeyBytes h) B.empty]
  where
    h = headerHash bn.header
    genesis = bn.height == 0
    write = maybe R.Put R.PutCF c.cf
    del = maybe R.Del R.DelCF c.cf

-- | The key of the node of a header: @0x90@ and the 32 bytes of the hash,
-- as 'Serialize' writes a t'BlockHash'.
headerKeyBytes :: BlockHash -> ByteString
headerKeyBytes bh = B.cons 0x90 (Short.fromShort bh.get.get)

-- | The key of a tip, as the 'Serialize' instance of t'TipKey' writes it:
-- @0x94@ and the 32 bytes of the hash. Its value is empty, as @()@ is.
tipKeyBytes :: BlockHash -> ByteString
tipKeyBytes bh = B.cons 0x94 (Short.fromShort bh.get.get)

-- | A node as its 'Serialize' instance writes it, in a string of its own
-- size.
nodeBytes :: BlockNode -> ByteString
nodeBytes bn = encodeDirect (serialize bn)

-- | Read a node under a key written by 'headerKeyBytes', or the best block.
readNode :: ChainDB -> ByteString -> IO (Maybe BlockNode)
readNode c k =
  maybe R.get (flip R.getCF) c.cf c.db k >>= \case
    Nothing -> return Nothing
    Just bytes -> case decode bytes of
      Left e -> throwIO (CorruptHeader e)
      Right bn -> return (Just bn)

-- | A stored node that cannot be read: the database was written by
-- something else, or damaged. The chain stops rather than guess, as it does
-- for t'MissingBestBlock'.
newtype CorruptHeader = CorruptHeader String
  deriving stock (Eq, Show)

instance Exception CorruptHeader

-- | Run header functions of haskoin-core against the database.
--
-- The nodes that the run stores are also kept in memory until it ends, and
-- read from there: 'connectBlocks' reads the ten parents of every header it
-- validates, and the parent of the header before it on a test network
-- (@lastNoMinDiff@ of haskoin-core walks back to the last block of
-- normal difficulty), and most of those were stored a moment before by the
-- same run. A node read from the database costs its decoding; one read from
-- the map costs a lookup. The map holds what one run stores, the headers of
-- one message at most, and goes with the run. A node never changes once it
-- is stored, so the map cannot disagree with the database.
runHeaders ::
  ChainDB -> (forall n. (BlockHeaders n) => n a) -> IO a
runHeaders c action = do
  stored <- newIORef Map.empty
  case action of HeadersIO r -> r Run {store = c, stored}

-- | What a run of 'runHeaders' reads and writes: the database, and the nodes
-- stored since the run began.
data Run = Run
  { store :: !ChainDB,
    stored :: !(IORef (Map BlockHash BlockNode))
  }

-- | The monad of 'runHeaders': a function of the run to 'IO', written out
-- rather than a @ReaderT@, as the package uses no monad transformer but
-- those of conduits. Its instances are the reader monad's, by hand.
newtype HeadersIO a = HeadersIO (Run -> IO a)

instance Functor HeadersIO where
  fmap f (HeadersIO r) = HeadersIO (fmap f . r)

instance Applicative HeadersIO where
  pure a = HeadersIO (\_ -> pure a)
  HeadersIO f <*> HeadersIO a = HeadersIO (\c -> f c <*> a c)

instance Monad HeadersIO where
  HeadersIO a >>= k = HeadersIO $ \c -> a c >>= \x -> case k x of HeadersIO b -> b c

-- | Read and write headers in the database.
instance BlockHeaders HeadersIO where
  addBlockHeader bn = HeadersIO $ \r -> do
    writeBatch r.store.db (storeOps r.store bn)
    remember r [bn]
  getBlockHeader bh = HeadersIO $ \r ->
    Map.lookup bh <$> readIORef r.stored >>= \case
      Just bn -> return (Just bn)
      Nothing -> readNode r.store (headerKeyBytes bh)
  getBestBlockHeader = HeadersIO $ \r ->
    readNode r.store bestKeyBytes >>= \case
      Nothing -> throwIO MissingBestBlock
      Just b -> return b
  setBestBlockHeader bn = HeadersIO $ \r ->
    maybe R.put (flip R.putCF) r.store.cf r.store.db bestKeyBytes (nodeBytes bn)
  addBlockHeaders bns = HeadersIO $ \r -> do
    writeBatch r.store.db $ concatMap (storeOps r.store) bns
    remember r bns

-- | Keep nodes just stored in the map of the run.
remember :: Run -> [BlockNode] -> IO ()
remember r bns =
  modifyIORef' r.stored $ \m -> foldl' (\acc bn -> Map.insert (headerHash bn.header) bn acc) m bns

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
  Trial t -> case t Pending {nodes = Map.empty, added = [], newBest = Nothing} of
    HeadersIO r -> do
      stored <- newIORef Map.empty
      (a, p) <- r Run {store = c, stored}
      return (a, reverse p.added, p.newBest)

-- | What a trial run would have stored.
data Pending = Pending
  { nodes :: !(Map BlockHash BlockNode),
    -- | the newest first
    added :: ![BlockNode],
    newBest :: !(Maybe BlockNode)
  }

-- | The monad of 'tryHeaders', over any store of headers that it reads: a
-- function of what is pending to a result and what is pending after, in the
-- store's monad. It is the strict state monad written out, as the package
-- uses no monad transformer but those of conduits.
newtype Trial m a = Trial (Pending -> m (a, Pending))

instance (Functor m) => Functor (Trial m) where
  fmap f (Trial t) = Trial (fmap (\(a, p) -> (f a, p)) . t)

instance (Monad m) => Applicative (Trial m) where
  pure a = Trial (\p -> return (a, p))
  Trial f <*> Trial a = Trial $ \p0 -> do
    (g, p1) <- f p0
    (x, p2) <- a p1
    return (g x, p2)

instance (Monad m) => Monad (Trial m) where
  Trial a >>= k = Trial $ \p0 -> do
    (x, p1) <- a p0
    case k x of Trial b -> b p1

-- | Change what is pending.
pendingDo :: (Monad m) => (Pending -> Pending) -> Trial m ()
pendingDo f = Trial (\p -> let p' = f p in p' `seq` return ((), p'))

-- | Read what is pending, or the store when it has nothing.
pendingOr :: (Monad m) => (Pending -> Maybe a) -> m a -> Trial m a
pendingOr f store = Trial $ \p -> case f p of
  Just a -> return (a, p)
  Nothing -> (,p) <$> store

instance (BlockHeaders m) => BlockHeaders (Trial m) where
  addBlockHeader bn = pendingDo $ \p ->
    p {nodes = Map.insert (headerHash bn.header) bn p.nodes, added = bn : p.added}
  getBlockHeader bh = pendingOr (fmap Just . Map.lookup bh . (.nodes)) (getBlockHeader bh)
  getBestBlockHeader = pendingOr (.newBest) getBestBlockHeader
  setBestBlockHeader bn = pendingDo $ \p -> p {newBest = Just bn}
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
  | -- | one was marked invalid by the application
    -- ('Haskoin.Node.Chain.chainMarkInvalid'), for this reason
    HeadersMarked !String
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

insertCommon ::
  (KeyValue k v, Serialize k, Serialize v) =>
  ChainDB ->
  k ->
  v ->
  IO ()
insertCommon c k v = case c.cf of
  Nothing -> insert c.db k v
  Just cf -> insertCF c.db cf k v

-- | Version of the data layout. Version 2 added the tips, which a store of
-- version 1 does not have: it is purged, and its headers are synced again.
dataVersion :: Word32
dataVersion = 2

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

-- | Delete headers, best block, marks and tips from the column family that
-- holds the chain. Keys are deleted one at a time as the iterator walks
-- them, so that memory use does not grow with the size of the database. The
-- version, at @0x92@ between them, is passed over.
purgeChainDB :: ChainDB -> IO ()
purgeChainDB c = withIter $ \it -> do
  R.iterSeek it (B.singleton 0x90)
  let go =
        R.iterKey it >>= \case
          Just k | B.take 1 k `elem` map B.singleton [0x90 .. 0x94] -> do
            when (B.take 1 k /= B.singleton 0x92) $ case c.cf of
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
