{-# LANGUAGE DataKinds #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE RankNTypes #-}

-- |
-- Module      : Haskoin.Node.Driver
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Stability   : experimental
-- Portability : POSIX
--
-- Runs a protocol machine of haskoin-core as this node, on one connection.
--
-- The machines of "Haskoin.Network.Protocol" translate what the reference
-- node of a network does with one peer: what it sends and when, what it
-- answers, what it punishes. "Haskoin.Node.Peer.Remote" uses one to predict
-- the node at the other end. Here the machine is this end: the driver feeds
-- it what arrives, the ticks of the clock and the news of the rest of the
-- node, and does what it says. A connection run this way sends what the
-- reference node would send, when it would, because the rules are the
-- translation of its source and not a second reading of it.
--
-- = The shape of a step
--
-- A machine is a pure function: it cannot read the database of headers or
-- call the application. It asks its questions of an environment
-- (@Env@), a record of answers given before the step. So each step has
-- three parts:
--
-- 1. __Gather.__ 'wantedFor' lists what the machine may ask about for this
--    input and the state of the connection: the blocks that the message
--    names, their ancestors, the heights after a locator, the transactions.
--    The driver reads exactly that, from the headers of the node and from
--    the application, into maps, and the environment answers from the maps. Anything else is
--    unknown to the machine, as a block that the node never heard of.
-- 2. __Step.__ The machine runs.
-- 3. __Perform.__ Its effects become bytes for the peer, reports for the
--    peer manager, and the end of the connection.
--
-- Most of what a step reads is the same from one step to the next: the best
-- header, the tip, the blocks that the state of the connection names. What
-- of it cannot change is kept for the next step of the connection, in a
-- memo that the other connections may read too (@Memo@), and so a step that
-- names no new block reads no header. The ancestors that the machines ask
-- about are kept there too: the window of the block download of a peer that
-- is ahead is read once ('gather'). A step keeps only what it read, so the
-- memo does not grow with the chain.
--
-- Listing the questions by hand was chosen over the two ways to avoid it. An
-- index of every header in memory would answer any question purely, at the
-- cost of some two hundred megabytes on a main network, in a library whose
-- application keeps an index of its own. An environment that raised an
-- exception on a miss, to be caught and filled, would be an escape from the
-- types that this package does not allow itself.
--
-- = Validation happens once, and only when the node would validate
--
-- The machine asks the environment for the verdict on a block or a
-- transaction, but the verdict of the application is an action: it stores
-- the block. The driver therefore first runs the step with two different
-- verdicts. If the results are the same, the machine never looked, as for a
-- block that arrives before the handshake, and the application is not
-- called. Otherwise it is called once, and the step is run with its answer.
-- Headers are checked without being stored
-- ('Haskoin.Node.Chain.chainCheckHeaders'), and stored when the machine went
-- on to keep them: Bitcoin Core does not keep the headers of a chain that
-- has not shown enough work.
--
-- = The low-work sync of Bitcoin Core
--
-- The machine of Bitcoin Core starts the low-work headers sync but keeps
-- none of its state, so the driver keeps it next to the machine
-- (@lowWorkStep@), with the same functions that the chain uses for the
-- peers it syncs from. A peer that connected can so give the node a chain
-- below the anti-DoS work, through the two passes, as it can to Bitcoin
-- Core.
--
-- = No more work-arounds
--
-- The machines of haskoin-core used to need corrections here (marked
-- @SHIM@): the services and the name of the node, a @getdata@ cut into
-- pieces, the headers of a message answered before they were known. They
-- take all of it from their options and their own state now.
--
-- = What the machines hand over
--
-- A machine models one peer; what spans peers it hands over (@Hand@). On
-- Bitcoin Core the transaction announcements, and the transactions and
-- @notfound@ that answer a request, go to a memory shared by the
-- connections (@Shared@): the first connection whose peer announces a
-- transaction that the application lacks asks for it, and a @notfound@
-- lets the next announcement ask another peer. The machine of Bitcoin Cash
-- Node asks by itself, as that node does. The addresses that a machine
-- chooses to relay go to the peer manager ('HeardAddresses'), which passes
-- them on to two peers.
module Haskoin.Node.Driver
  ( -- * The rest of the node
    Backend (..),
    Shared,
    newShared,

    -- * Sessions
    Session,
    Role (..),
    openSession,
    sessionNonce,
    forMachine,

    -- * Steps
    In (..),
    Notice (..),
    Step (..),
    Outgoing (..),
    Report (..),
    advance,
    closeSession,

    -- * Parts, for tests
    Wanted (..),
    wantedFor,
    Answers,
    sameAnswers,
    gather,
    gatherDirect,
    memoSize,
    unprotected,
    expired,
  )
where

import Control.Concurrent.STM
import Control.DeepSeq (rnf)
import Control.Exception (evaluate)
import Control.Monad (forM, forM_, unless, void, when)
import Data.Bits (complement, (.&.), (.|.))
import Data.ByteString (ByteString)
import Data.IORef (IORef, atomicModifyIORef', modifyIORef', newIORef, readIORef)
import Data.Int (Int64)
import Data.List (find, nub)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (catMaybes, fromMaybe, isJust, listToMaybe, mapMaybe, maybeToList)
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time.Clock.POSIX (POSIXTime)
import Data.Word (Word64)
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Network.Protocol.BitcoinCashNode.Options qualified as BO
import Haskoin.Network.Protocol.BitcoinCashNode.State qualified as BS
import Haskoin.Network.Protocol.BitcoinCore.Constants (locatorVersion)
import Haskoin.Network.Protocol.BitcoinCore.State qualified as CS
import Haskoin.Node.Application
import Haskoin.Node.Block (decodeBlock)
import Haskoin.Node.Chain.Database (HeadersCheck (..), HeadersOutcome (..))
import Haskoin.Node.Chain.HeadersSync (HeadersSyncState)
import Haskoin.Node.Chain.Receive
  ( Action (..),
    Early (..),
    Pending (..),
    Receiver (..),
    newReceiver,
    receiveEarly,
    startLowWork,
  )

-- | What a connection asks of the rest of the node: its headers, its
-- application and what is known of the other connections.
data Backend = Backend
  { net :: !Network,
    -- | the best header
    best :: IO BlockNode,
    -- | a stored header
    header :: BlockHash -> IO (Maybe BlockNode),
    -- | the ancestor of a header at a height
    ancestor :: BlockHeight -> BlockNode -> IO (Maybe BlockNode),
    -- | the locator of a header
    locator :: BlockNode -> IO [BlockHash],
    -- | 'Haskoin.Node.Chain.chainCheckHeaders'
    checkHeaders :: [BlockHeader] -> IO HeadersCheck,
    -- | 'Haskoin.Node.Chain.chainCommitHeaders'
    commitHeaders :: HeadersCheck -> IO (),
    -- | 'Haskoin.Node.Chain.chainNewHeadersSync': a low-work sync of a
    -- chain that starts after this header
    newLowWork :: BlockNode -> IO (Maybe HeadersSyncState),
    -- | the connections may be encrypted (BIP 324, "Haskoin.Node.Transport"):
    -- the machine of Bitcoin Core offers @NODE_P2P_V2@
    encrypted :: !Bool,
    -- | the application, for the node of the network
    application :: !ApplicationFor,
    -- | whether a nonce is that of a version that this node sent on a
    -- connection it opened and whose handshake is not over
    ownNonce :: Word64 -> IO Bool,
    -- | the addresses to give a peer that asks for some: the address book
    -- of the node, behind this one function
    addresses :: IO [NetworkAddressV2],
    shared :: !Shared,
    -- | the time that the steps see, which the timers of the machines run
    -- on: @getPOSIXTime@ in a node, a clock that a test moves to fire them
    clock :: IO POSIXTime
  }

-- | What the connections know of each other: for each, by its number, what
-- the others count; the transactions that one of them has asked a peer
-- for, so that the others do not ask for them again; and what they read of
-- the headers of the node, which does not change (@Memo@), by connection.
-- Whether the
-- block download runs is the sink of the peer manager
-- ('Haskoin.Node.PeerMgr.peerMgrSetBlockSink'), which a connection reads
-- before each message (see 'forMachine').
data Shared = Shared !(TVar (Map Int Summary)) !(TVar (Set TxHash)) !(IORef (Map Int Memo))

-- | What a connection tells the others.
data Summary = Summary
  { -- | the headers are being synced from the peer
    syncing :: !Bool,
    -- | the peer is one that blocks are downloaded from by preference
    preferred :: !Bool,
    -- | the blocks asked of the peer
    flying :: ![BlockHash],
    -- | the peer is protected from the eviction of slow outbound peers
    protected :: !Bool,
    -- | blocks asked of the peer whose headers were validated
    validated :: !Int
  }
  deriving stock (Eq)

-- | No connection yet.
newShared :: IO Shared
newShared = Shared <$> newTVarIO Map.empty <*> newTVarIO Set.empty <*> newIORef Map.empty

-- | For tests: the number of connections that have a memo, and the entries
-- of all their memos, of every kind (a locator counts as one).
memoSize :: Shared -> IO (Int, Int)
memoSize (Shared _ _ r) = do
  memos <- readIORef r
  let entries m =
        Map.size m.memoNodes + Map.size m.memoLocators + Map.size m.memoOnTip + Map.size m.memoAncestors
  return (Map.size memos, sum (map entries (Map.elems memos)))

-- | What a connection read of the headers of the node in its last step,
-- kept for its next step, because none of it can change: the node of a
-- stored header, the locator of a block, the ancestor of a block at a
-- height, and whether a block is on the chain that ends at a tip. Each of
-- them is a function of hashes alone. A hash names one header, whose
-- height, work and ancestors it fixes; so it fixes the locator, and a tip
-- fixes its chain. What can change is never kept: the best header and the
-- tip themselves, which are read on every step, and the status of a block
-- in the application, which is asked for on every step. A header that the
-- store lacks is not kept either, as it may come.
--
-- Without it, every step of every connection read the locators of the best
-- header and of its parent, a walk of the store each, and the place of
-- each block of the state of the connection on the chain: some four
-- hundred reads of the database for a tick, ten ticks a second for each
-- peer, on a network where nothing happens. With it, a step reads the
-- store only for what its last step did not read: a new block, or a
-- message that names one.
--
-- A step keeps exactly what it read, its working set, and drops the rest
-- ('memoised'): what a step asks is fixed by the state of its connection,
-- the tip and the best header, so the next step asks the same unless one of
-- them moved, and then only the new part is read. The memo of a connection
-- is therefore as large as what one step reads, whatever the height of the
-- chain or the time the node has run, and goes with the connection
-- ('closeSession'). A step that misses in its own memo looks in those of
-- the other connections before the store, so that a new best header is
-- read once for all of them. An earlier memo shared by all the connections
-- and cleared when full kept every block that the tip passed, up to its
-- bound: tens of megabytes, which a node running for months never gave
-- back. The nodes of the blocks after the fork of a @getheaders@, up to two
-- thousand, are not kept: they are read for that message only.
data Memo = Memo
  { -- | stored headers
    memoNodes :: !(Map BlockHash BlockNode),
    -- | locators
    memoLocators :: !(Map BlockHash [BlockHash]),
    -- | the tip of the application that 'memoOnTip' is about
    memoTip :: !BlockHash,
    -- | whether a block is on the chain of 'memoTip'
    memoOnTip :: !(Map BlockHash Bool),
    -- | the ancestor of a block at a height
    memoAncestors :: !(Map (BlockHash, BlockHeight) BlockNode)
  }

emptyMemo :: Memo
emptyMemo =
  Memo
    { memoNodes = Map.empty,
      memoLocators = Map.empty,
      memoTip = zeroHash,
      memoOnTip = Map.empty,
      memoAncestors = Map.empty
    }
  where
    zeroHash = "0000000000000000000000000000000000000000000000000000000000000000"

-- | How a step reads the headers: straight from the t'Backend', or through
-- the memo of the connections ('memoised'). The two give the same answers,
-- which "Haskoin.Node.Driver.ReadsSpec" checks across new best headers
-- and reorganisations.
data Reads = Reads
  { -- | a stored header
    node :: BlockHash -> IO (Maybe BlockNode),
    -- | whether the block is on the chain that ends at the tip, the second
    onChain :: BlockNode -> BlockNode -> IO Bool,
    -- | the locator of a block
    locatorOf :: BlockNode -> IO [BlockHash],
    -- | @ancestorsUp b lo hi@: the ancestors of the block at the heights from
    -- @lo@ to @hi@, the oldest first, with @hi@ below the height of the
    -- block: one walk of the skip pointers to @hi@, and the parents down
    -- from there
    ancestorsUp :: BlockNode -> BlockHeight -> BlockHeight -> IO [BlockNode]
  }

-- | The reads of the backend.
direct :: Backend -> Reads
direct b =
  Reads
    { node = b.header,
      onChain = \bn tipNode -> placed bn tipNode ((== Just bn) <$> b.ancestor bn.height tipNode),
      locatorOf = b.locator,
      ancestorsUp = \bn lo hi -> walkDown b b.header bn lo hi
    }

-- | The ancestors of a block from height @hi@ down to @lo@, returned oldest
-- first: the ancestor at @hi@ ('ancestor' of the backend, which follows the
-- skip pointers), then each parent read with the given function. The store
-- holds every ancestor of a header it holds ('Haskoin.Node.Chain.chainGetAncestor'
-- raises otherwise), so a missing one is a corrupt store.
walkDown :: Backend -> (BlockHash -> IO (Maybe BlockNode)) -> BlockNode -> BlockHeight -> BlockHeight -> IO [BlockNode]
walkDown b readNode bn lo hi
  | hi < lo = return []
  | hi + 1 == bn.height = go bn []
  | otherwise =
      b.ancestor hi bn >>= \case
        Nothing -> error ("walkDown: no ancestor at height " <> show hi <> " of block " <> show (headerHash bn.header))
        Just top -> go top []
  where
    keepIf x acc = if x.height <= hi then x : acc else acc
    go x acc
      | x.height <= lo = return (keepIf x acc)
      | otherwise =
          readNode x.header.prev >>= \case
            Just p -> go p (keepIf x acc)
            Nothing -> error ("walkDown: the store has no parent of block " <> show (headerHash x.header))

-- | Where a block is against a tip, by height first: only a block below the
-- tip needs the walk, given as the last argument.
placed :: BlockNode -> BlockNode -> IO Bool -> IO Bool
placed bn tipNode walk
  | bn.height > tipNode.height = return False
  | bn.height == tipNode.height = return (headerHash bn.header == headerHash tipNode.header)
  | otherwise = walk

-- | The reads of the backend for a step of a connection, through its memo
-- and those of the others, and the action that ends the step: it keeps
-- what the step read as the memo of the connection, and drops the rest.
-- The memos are read once, as the step starts.
memoised :: Backend -> Int -> IO (Reads, IO ())
memoised b key = do
  memos <- readIORef ref
  next <- newIORef emptyMemo
  let own = Map.findWithDefault emptyMemo key memos
      others = Map.elems (Map.delete key memos)
      -- in what this step read, then in the memo of this connection, and
      -- then in those of the others
      known :: (Memo -> Maybe a) -> IO (Maybe a)
      known f = do
        now <- readIORef next
        return $ case f now of
          Just x -> Just x
          Nothing -> case f own of
            Just x -> Just x
            Nothing -> listToMaybe (mapMaybe f others)
      keep f = modifyIORef' next f
      readNode h =
        known (Map.lookup h . (.memoNodes)) >>= \case
          Just bn -> return (Just bn)
          Nothing -> b.header h
      rd =
        Reads
          { node = \h ->
              readNode h >>= \case
                Nothing -> return Nothing
                Just bn -> do
                  keep $ \m -> m {memoNodes = Map.insert h bn m.memoNodes}
                  return (Just bn),
            onChain = \bn tipNode -> placed bn tipNode $ do
              let h = headerHash bn.header
                  t = headerHash tipNode.header
              r <-
                known (\m -> if m.memoTip == t then Map.lookup h m.memoOnTip else Nothing) >>= \case
                  Just r -> return r
                  Nothing -> (== Just bn) <$> b.ancestor bn.height tipNode
              keep $ \m ->
                if m.memoTip == t
                  then m {memoOnTip = Map.insert h r m.memoOnTip}
                  else m {memoTip = t, memoOnTip = Map.singleton h r}
              return r,
            locatorOf = \bn -> do
              let h = headerHash bn.header
              l <- known (Map.lookup h . (.memoLocators)) >>= maybe (b.locator bn) return
              keep $ \m -> m {memoLocators = Map.insert h l m.memoLocators}
              return l,
            ancestorsUp = \bn lo hi -> do
              let h = headerHash bn.header
              ns <-
                known (\m -> mapM (\k -> Map.lookup (h, k) m.memoAncestors) [lo .. hi])
                  >>= maybe (walkDown b readNode bn lo hi) return
              -- the ancestors are blocks that the step may look up too, such
              -- as those it asks the peer for
              keep $ \m ->
                m
                  { memoAncestors = foldl' (\acc n -> Map.insert (h, n.height) n acc) m.memoAncestors ns,
                    memoNodes = foldl' (\acc n -> Map.insert (headerHash n.header) n acc) m.memoNodes ns
                  }
              return ns
          }
      commit = do
        m <- readIORef next
        atomicModifyIORef' ref (\ms -> (Map.insert key m ms, ()))
  return (rd, commit)
  where
    ref = case b.shared of Shared _ _ r -> r

-- | Who opened a connection, as the machine of this node is told.
data Role
  = -- | the peer connected to this node
    RoleInbound
  | -- | this node chose the peer by itself, to relay everything
    RoleOutbound
  | -- | this node chose the peer by itself, to relay blocks only (Bitcoin)
    RoleBlockRelay
  | -- | this node chose the peer by itself, to test its address and leave
    RoleFeeler
  | -- | the peer is one of the configuration
    RoleManual
  deriving stock (Eq, Show)

-- | One connection of this node: the rules of the reference node of the
-- network, the application for that node, the state of the machine, and
-- the low-work headers sync that runs with the peer, if one does (see
-- @lowWorkStep@).
data Session where
  Session :: !(P.Machine n) -> !(Application n) -> !(P.Connection n) -> !(Maybe HeadersSyncState) -> Session

-- | Something for a session to take.
data In
  = -- | a message from the peer
    InMessage !Message
  | -- | bytes from the peer that are no message
    InFrame !P.FrameError
  | -- | about 100 ms have passed
    InTick
  | -- | news of the rest of the node
    InNotice !Notice

-- | News for a connection, the notifications that both nodes have.
data Notice
  = -- | the chain of the application has new blocks, the oldest first
    NewTip ![BlockHeader]
  | -- | the mempool took a transaction
    TxAccepted !Tx
  | -- | an address to relay
    RelayAddress !NetworkAddressV2
  | -- | ask the peer for this block
    RequestBlock !BlockHash
  | -- | ask the peer for this transaction
    RequestTx !TxHash
  | -- | send a ping
    PingRequested
  | -- | the peer was chosen to make room
    MakeRoom
  | -- | the operator closes the connection
    Dismiss
  deriving stock (Eq, Show)

notification :: Notice -> P.Notification n
notification = \case
  NewTip hs -> P.NewTip hs
  TxAccepted tx -> P.TxAccepted tx
  RelayAddress a -> P.RelayAddress a
  RequestBlock h -> P.RequestBlock h
  RequestTx h -> P.RequestTx h
  PingRequested -> P.PingRequested
  MakeRoom -> P.Evict
  Dismiss -> P.OperatorDisconnect

-- | Something to write to the peer.
data Outgoing
  = -- | a message
    OutMessage !Message
  | -- | a message given as its command and the bytes of its payload: a
    -- block as the application stores it
    OutPayload !MessageCommand !ByteString
  deriving stock (Eq, Show)

-- | What a step tells the peer manager.
data Report
  = -- | the connection is open; holds the nonce of the version of this node
    Opened !Word64
  | -- | the version of the peer was taken
    SawVersion !Version
  | -- | the handshake is complete
    Handshaken
  | -- | a ping was answered after this many microseconds
    Pinged !Int64
  | -- | the peer sent a block that the application took as new and good
    SentBlock
  | -- | the peer sent a transaction that the mempool took
    SentTx
  | -- | the peer sent addresses that the node takes; the flag says that
    -- they are news to pass on, and not the answer to a @getaddr@ or a long
    -- list
    HeardAddresses ![NetworkAddressV2] !Bool
  | -- | add to the ban score of the peer
    Scored !Int !P.Cite
  | -- | the address of the peer is to be discouraged
    Shunned !P.Cite
  | -- | the address of the peer is to be banned for so many seconds
    BannedFor !Int64 !P.Cite
  | -- | the node closes the connection
    Closing !P.DisconnectReason !P.Cite
  deriving stock (Eq, Show)

-- | What came of a step.
data Step = Step
  { -- | to write to the peer, in order
    out :: ![Outgoing],
    reports :: ![Report],
    -- | inputs to take before any other: the rest of a @getdata@
    more :: ![In],
    -- | the machine closed the connection
    done :: !Bool,
    -- | why the machine dropped what it was given, when it did, in the
    -- words of the source of the reference node: for the log
    notes :: ![Text]
  }

-- | Open a session. The arguments after the role: the address network of
-- the peer, whether its address is of this machine, the time in
-- microseconds and a seed for the randomness of the machine.
openSession :: Backend -> Role -> AddressNetwork -> Bool -> P.Micros -> Word64 -> Session
openSession b role addrNet local opened seed = case P.machine b.net of
  P.SomeMachine m0 ->
    let m = ours m0
        app = case b.application of ApplicationFor f -> f m
     in Session m app (seamed role (P.start m (setup m))) Nothing
  where
    setup :: P.Machine n -> P.Setup n
    setup _ =
      P.Setup
        { connectionType = case role of
            RoleInbound -> P.Inbound
            RoleOutbound -> P.OutboundFullRelay
            RoleBlockRelay -> P.BlockRelayOnly
            RoleFeeler -> P.Feeler
            RoleManual -> P.Manual,
          permissions = mempty,
          peerNetwork = addrNet,
          peerIsLocal = local,
          transport = P.TransportV1,
          openedAt = opened,
          seed = seed
        }
    -- The options of this node: its own name, the services that the
    -- application serves, and the encrypted transport when the node speaks
    -- it ("Haskoin.Node.Transport", which runs in front of the machine).
    ours :: P.Machine n -> P.Machine n
    ours m = case m of
      P.BitcoinCore o ->
        let o' = o {CS.userAgent = b.net.userAgent, CS.v2Transport = b.encrypted}
         in P.BitcoinCore o' {CS.services = Just (served m (CS.localServices o'))}
      P.BitcoinCashNode o ->
        P.BitcoinCashNode
          o
            { BO.userAgent = Just b.net.userAgent,
              BO.services = Just (served m (BO.localServices o mempty))
            }
    -- The services of the node are those that the application serves; the
    -- bits that are not about serving blocks, such as that of Bitcoin
    -- Cash, stay as the node of the machine sets them.
    served :: P.Machine n -> Word64 -> Word64
    served m w = case b.application of
      ApplicationFor f -> (w .&. complement serving) .|. servedServices (f m)
    serving = nodeNetwork .|. nodeNetworkLimited .|. nodeWitness .|. nodeBloom .|. nodeCompactFilters

-- | SEAM: on a connection that this node opened, the headers are synced by
-- "Haskoin.Node.Chain", by the rules of the reference node
-- ("Haskoin.Node.Chain.Receive", with the low-work sync of Bitcoin Core),
-- one peer at a time, and it is told of every @headers@ and block @inv@
-- ('forMachine'). The machine is therefore started as if its own sync with
-- the peer had begun, so that it asks for no headers, and with the peer
-- protected from the eviction of outbound peers whose chain falls behind,
-- which it could not judge without the headers.
seamed :: Role -> P.Connection n -> P.Connection n
seamed RoleInbound c = c
seamed _ c = case c of
  P.CoreConnection o s ->
    let b = s.blocks
     in P.CoreConnection o s {CS.blocks = b {CS.syncStarted = True, CS.chainSync = b.chainSync {CS.protect = True}}}
  P.BchnConnection o s ->
    let b = s.blocks
     in P.BchnConnection o s {BS.blocks = b {BS.syncStarted = True, BS.chainSync = b.chainSync {BS.protect = True}}}

-- | For tests: the session with its peer no longer protected from the
-- chain-sync check of outbound peers (@ConsiderEviction@), which @seamed@
-- turns off on every connection that this node opens, so that the check and
-- the @getheaders@ it sends can be driven through 'advance'.
unprotected :: Session -> Session
unprotected (Session m app c lw) = Session m app c' lw
  where
    c' = case c of
      P.CoreConnection o s ->
        let b = s.blocks
         in P.CoreConnection o s {CS.blocks = b {CS.chainSync = b.chainSync {CS.protect = False}}}
      P.BchnConnection o s ->
        let b = s.blocks
         in P.BchnConnection o s {BS.blocks = b {BS.chainSync = b.chainSync {BS.protect = False}}}

-- | For tests: the session with the chain-sync timeout that runs, if one
-- does, past, as twenty minutes later; the next step fires it.
expired :: Session -> Session
expired (Session m app c lw) = Session m app c' lw
  where
    c' = case c of
      P.CoreConnection o s ->
        let b = s.blocks
            cs = b.chainSync
         in P.CoreConnection o s {CS.blocks = b {CS.chainSync = if cs.timeout > 0 then cs {CS.timeout = 1} else cs}}
      P.BchnConnection o s ->
        let b = s.blocks
            cs = b.chainSync
         in P.BchnConnection
              o
              s {BS.blocks = b {BS.chainSync = if cs.syncTimeout > 0 then cs {BS.syncTimeout = 1} else cs}}

-- | SEAM: what the machine of a connection is given of a message. On a
-- connection that this node opened, @headers@ and the blocks of an @inv@
-- are for the header sync of "Haskoin.Node.Chain" alone (see @seamed@);
-- and while the block download runs (the flag), so are the blocks, compact
-- blocks, their transactions and the blocks of a @notfound@: the scheduler
-- of "Haskoin.Node.Download" asked for them, and hands them to the
-- application itself, in bulk without validation. Everything else, and
-- everything on a connection that a peer opened, is for the machine.
forMachine :: Role -> Bool -> Message -> Maybe Message
forMachine RoleInbound _ m = Just m
forMachine _ fetching m = case m of
  -- more than a message may hold: the machine punishes it as its node does
  MHeaders (Headers hs) | length hs > maxHeaders -> Just m
  MHeaders _ -> Nothing
  MInv (Inv ivs) -> case filter (not . isBlockInv . (.invType)) ivs of
    [] -> Nothing
    rest -> Just (MInv (Inv rest))
  MBlock _ | fetching -> Nothing
  MCompactBlock _ | fetching -> Nothing
  MBlockTxn _ | fetching -> Nothing
  MNotFound (NotFound ivs) | fetching -> case filter (not . isBlockInv . (.invType)) ivs of
    [] -> Nothing
    rest -> Just (MNotFound (NotFound rest))
  _ -> Just m

-- | The nonce of the version that the session sends.
sessionNonce :: Session -> Word64
sessionNonce (Session _ _ c _) = case c of
  P.CoreConnection _ s -> s.localNonce
  P.BchnConnection _ s -> s.localNonce

-- | What the driver reads of the state of a machine.
data View = View
  { versionSeen :: !Bool,
    connected :: !Bool,
    closing :: !Bool,
    lastPing :: !(Maybe P.Micros),
    pingNonce :: !Word64,
    summary :: !Summary,
    -- | block hashes that the state holds, which a step may look up
    stateBlocks :: ![BlockHash],
    -- | blocks of the state whose locators the machine may ask for, besides
    -- those of the best header and the tip
    stateLocators :: ![BlockHash],
    -- | the best block of the peer, the last block announced by it that the
    -- node did not know, and the best header sent to it
    stateTops :: ![BlockHash],
    -- | the last block in common with the peer
    stateCommon :: !(Maybe BlockHash),
    -- | the peer serves the last blocks only, and the block download skips
    -- the older ones (Bitcoin Core)
    limitedPeer :: !Bool,
    -- | blocks waiting to be announced, which may go as compact blocks
    stateAnnounced :: ![BlockHash],
    -- | transactions waiting to be announced
    stateTxs :: ![TxHash],
    -- | the peer asked for the mempool
    wantsMempool :: !Bool,
    -- | this node asked the peer for addresses and has no answer yet
    awaitsAddresses :: !Bool,
    -- | what the peer asked for and the machine has not served yet: it
    -- serves one block of a @getdata@ for each pass of the loop of its
    -- node, at the next tick or before the next message
    queued :: ![InvVector]
  }

view :: P.Connection n -> View
view = \case
  P.CoreConnection _ s ->
    let b = s.blocks
     in View
          { versionSeen = isJust s.peerVersion,
            connected = s.successfullyConnected,
            closing = s.disconnected,
            lastPing = s.lastPingTime,
            pingNonce = s.pingNonceSent,
            summary =
              Summary
                { syncing = b.syncStarted,
                  preferred = b.preferredDownload,
                  flying = map (.block) b.inFlight,
                  protected = b.chainSync.protect,
                  validated = length b.inFlight
                },
            stateBlocks =
              catMaybes
                [ b.bestKnownBlock,
                  b.lastUnknownBlock,
                  b.lastCommonBlock,
                  b.bestHeaderSent,
                  b.lowWorkSync,
                  b.chainSync.workHeader,
                  b.continuationBlock
                ]
                <> map (.block) b.inFlight
                <> b.forHeadersRelay
                <> b.forInvRelay,
            -- the chain sync of an outbound peer asks from the parent of
            -- its header, and the low-work sync from where it started
            stateLocators = catMaybes [b.chainSync.workHeader, b.lowWorkSync],
            stateTops = catMaybes [b.bestKnownBlock, b.lastUnknownBlock, b.bestHeaderSent],
            stateCommon = b.lastCommonBlock,
            limitedPeer = s.theirServices .&. nodeNetwork == 0 && s.theirServices .&. nodeNetworkLimited /= 0,
            stateAnnounced = b.forHeadersRelay,
            stateTxs = maybe [] (.toSend) s.txRelay,
            wantsMempool = maybe False (.sendMempool) s.txRelay,
            awaitsAddresses = s.getAddrSent,
            queued = s.getDataRequests
          }
  P.BchnConnection _ s ->
    let b = s.blocks
     in View
          { versionSeen = s.peerVersion /= 0,
            connected = s.connected,
            closing = s.closing,
            lastPing = s.pingTime,
            pingNonce = s.pingNonceSent,
            summary =
              Summary
                { syncing = b.syncStarted,
                  preferred = s.preferredDownload,
                  flying = map (.inFlightHash) b.inFlight,
                  protected = b.chainSync.protect,
                  validated = length (filter (.validatedHeaders) b.inFlight)
                },
            -- The best block of the peer and the last block in common are
            -- kept as they were when the machine last saw them, where
            -- upstream points at the index of the block, whose status
            -- changes: they are looked up again on every step, or a block
            -- that the application took since is asked for at each tick.
            stateBlocks =
              catMaybes
                [ b.lastUnknown,
                  b.hashContinue,
                  (.hash) <$> b.bestKnown,
                  (.hash) <$> b.lastCommon,
                  (.hash) <$> b.bestHeaderSent
                ]
                <> map (.inFlightHash) b.inFlight
                <> b.toAnnounce
                <> b.blockInvs
                <> b.toRequest,
            -- the chain sync of an outbound peer asks from the parent of
            -- its header
            stateLocators = maybe [] (\w -> [w.hash]) b.chainSync.workHeader,
            stateTops = catMaybes [(.hash) <$> b.bestKnown, b.lastUnknown, (.hash) <$> b.bestHeaderSent],
            stateCommon = (.hash) <$> b.lastCommon,
            limitedPeer = False,
            stateAnnounced = b.toAnnounce,
            stateTxs = s.relay.txsToSend,
            wantsMempool = s.relay.sendMempool,
            awaitsAddresses = s.getAddrSent,
            queued = s.getDataQueue
          }

-- | The compact block that waits for the transactions of a @blocktxn@.
partialOf :: P.Connection n -> BlockHash -> Maybe CompactBlock
partialOf c h = case c of
  P.CoreConnection _ s -> find ((== h) . (.block)) s.blocks.inFlight >>= (.partial)
  P.BchnConnection _ s -> find ((== h) . (.inFlightHash)) s.blocks.inFlight >>= (.partial)

-- | What a step may ask the environment about.
data Wanted = Wanted
  { -- | blocks to look up
    lookups :: ![BlockHash],
    -- | a locator, and how many heights of the chain of the application
    -- after its fork to look up
    after :: !(Maybe ([BlockHash], Int)),
    -- | blocks whose locator, and that of their parent, may be asked for
    locators :: ![BlockHash],
    -- | the machine asks for locators (@locatorFrom@ of its environment): those of
    -- 'locators', of the best header, of the tip and of their parents are
    -- gathered; otherwise none is, and 'locators' are only looked up. Both
    -- machines ask: neither builds a locator from the blocks of the
    -- environment, which holds only those that the step looked up.
    locating :: !Bool,
    -- | the parent of the first header of a full @headers@ message, and the
    -- height of its last header: after such a message the machine sends a
    -- @getheaders@ from the last header, which the store has not yet, and
    -- builds its locator from the headers of the message and the entries
    -- at or below the parent (@locatorBelow@ of the environment)
    below :: !(Maybe (BlockHash, Int)),
    -- | the parent of the first header of a @headers@ or @cmpctblock@
    -- message and the hashes of its headers, the oldest first: the machine
    -- adds them to its index for the step, and may take the last for the
    -- best block of the peer, compare it with the tip and fetch the blocks
    -- below it (see 'gather')
    fresh :: !(Maybe (BlockHash, [BlockHash])),
    -- | blocks that may be or become the best block of the peer, or the best
    -- header sent to it, against which the machine asks whether the peer
    -- has a block (@PeerHasHeader@), and from which it downloads
    tops :: ![BlockHash],
    -- | the last block in common with the peer that the machine keeps
    common :: !(Maybe BlockHash),
    -- | blocks queued for announcement, whose place under the 'tops' the
    -- machine asks, and that of their parents
    announced :: ![BlockHash],
    -- | the blocks asked of the peer by this connection
    flyingHere :: ![BlockHash],
    -- | the peer serves the last blocks only (Bitcoin Core)
    limited :: !Bool,
    -- | the machine is that of Bitcoin Cash Node, whose block download
    -- starts from another block than that of Bitcoin Core
    cashNode :: !Bool,
    -- | blocks whose data may be sent
    bodies :: ![BlockHash],
    -- | blocks that may be sent as compact blocks
    compacts :: ![BlockHash],
    -- | transactions that may be sent, or that the peer announced
    txids :: ![TxHash],
    -- | the whole mempool
    pool :: !Bool
  }
  deriving stock (Eq, Show)

nothingWanted :: Wanted
nothingWanted =
  Wanted
    { lookups = [],
      after = Nothing,
      locators = [],
      locating = False,
      below = Nothing,
      fresh = Nothing,
      tops = [],
      common = Nothing,
      announced = [],
      flyingHere = [],
      limited = False,
      cashNode = False,
      bodies = [],
      compacts = [],
      txids = [],
      pool = False
    }

-- | The most entries of an @inv@ or a @getdata@ (@MAX_INV_SZ@).
maxInv :: Int
maxInv = fromIntegral maxInvSize

-- | The most headers of a @headers@ (@MAX_HEADERS_RESULTS@), and the most
-- blocks that a @getblocks@ is answered with.
maxHeaders, maxBlocksInv :: Int
maxHeaders = 2000
maxBlocksInv = 500

isBlockInv :: InvType -> Bool
isBlockInv = (`elem` [InvBlock, InvWitnessBlock, InvMerkleBlock, InvCompactBlock, InvWitnessMerkleBlock])

isTxInv :: InvType -> Bool
isTxInv = (`elem` [InvTx, InvWTx, InvWitnessTx])

-- | What the machine may ask about when it takes an input. The blocks and
-- transactions that the state of the connection names are wanted on every
-- step, and added by 'advance'.
wantedFor :: In -> Wanted
wantedFor = \case
  InMessage m -> case m of
    MGetHeaders gh -> nothingWanted {lookups = gh.stop : gh.locator, after = Just (gh.locator, maxHeaders)}
    MGetBlocks gb -> nothingWanted {lookups = gb.stop : gb.locator, after = Just (gb.locator, maxBlocksInv)}
    MGetData (GetData ivs)
      | length ivs > maxInv -> nothingWanted
      | otherwise ->
          let bs = [BlockHash iv.invHash | iv <- ivs, isBlockInv iv.invType]
           in nothingWanted
                { lookups = bs,
                  bodies = bs,
                  compacts = [BlockHash iv.invHash | iv <- ivs, iv.invType == InvCompactBlock],
                  txids = [TxHash iv.invHash | iv <- ivs, isTxInv iv.invType]
                }
    MInv (Inv ivs)
      | length ivs > maxInv -> nothingWanted
      | otherwise ->
          let bs = [BlockHash iv.invHash | iv <- ivs, isBlockInv iv.invType]
           in nothingWanted
                { lookups = bs,
                  tops = bs,
                  txids = [TxHash iv.invHash | iv <- ivs, isTxInv iv.invType]
                }
    MHeaders (Headers hs)
      | length hs > maxHeaders -> nothingWanted
      | otherwise ->
          let headers = map fst hs
              prevs = map (.prev) (take 1 headers)
              -- a full message is followed by a getheaders from its last
              -- header, whose locator the machine builds when the header is
              -- new, and asks for when it is not
              lastOne = map headerHash (drop (length headers - 1) headers)
           in nothingWanted
                { lookups = prevs <> map headerHash headers,
                  locators = prevs <> lastOne,
                  below = if length headers == maxHeaders then (,length headers) <$> listToMaybe prevs else Nothing,
                  fresh = (,map headerHash headers) <$> listToMaybe prevs,
                  tops = lastOne
                }
    -- The block of a @block@ message is not a best block of the peer: the
    -- machines, as their nodes, do not count it as one (no
    -- @UpdateBlockAvailability@), and so the block download does not
    -- start from it.
    MBlock b ->
      nothingWanted
        { lookups = [headerHash b.header, b.header.prev],
          announced = [headerHash b.header]
        }
    MCompactBlock cb ->
      nothingWanted
        { lookups = [headerHash cb.header, cb.header.prev],
          locators = [cb.header.prev],
          fresh = Just (cb.header.prev, [headerHash cb.header]),
          tops = [headerHash cb.header],
          announced = [headerHash cb.header]
        }
    MGetBlockTxn r -> nothingWanted {lookups = [r.hash], bodies = [r.hash]}
    MBlockTxn bt -> nothingWanted {lookups = [bt.hash]}
    MTx tx -> nothingWanted {txids = txHash tx : txWitnessHash tx : map (.outpoint.hash) tx.inputs}
    MMempool -> nothingWanted {pool = True}
    _ -> nothingWanted
  InFrame _ -> nothingWanted
  InTick -> nothingWanted
  InNotice n -> case n of
    NewTip hs ->
      nothingWanted
        { lookups = map headerHash hs,
          compacts = map headerHash (drop (length hs - 1) hs),
          announced = map headerHash hs
        }
    RequestBlock h -> nothingWanted {lookups = [h]}
    _ -> nothingWanted

-- | The answers of one step: what was read for it.
data Answers = Answers
  { now :: !P.Micros,
    tipInfo :: !P.BlockInfo,
    bestInfo :: !P.BlockInfo,
    ibd :: !Bool,
    known :: !(Map BlockHash (BlockNode, P.BlockInfo)),
    active :: !(Map BlockHeight P.BlockInfo),
    located :: !(Map BlockHash [BlockHash]),
    -- | the entries of a locator at or below a block, by the block and the
    -- height of the locator ('below' of t'Wanted')
    locatedBelow :: !(Map (BlockHash, BlockHeight) [BlockHash]),
    -- | the ancestor of a block at a height (@ancestorOf@ of the environment)
    ancestors :: !(Map (BlockHash, BlockHeight) P.BlockInfo),
    blockBodies :: !(Map BlockHash ByteString),
    compactBlocks :: !(Map BlockHash CompactBlock),
    transactions :: !(Map TxHash Tx),
    seenTxs :: !(Map TxHash Bool),
    rates :: !(Map TxHash Word64),
    wholePool :: ![Tx],
    minFee :: !Word64,
    others :: ![Summary]
  }
  deriving stock (Eq)

-- | Whether two gathers read the same, whenever they were run.
sameAnswers :: Answers -> Answers -> Bool
sameAnswers a b = a {now = 0} == b {now = 0}

-- | Read what a step wants, through the memo of the connections (see
-- @Memo@). While the tip and the best header stay, a step whose input
-- names no new block reads no header: a tick, a ping, a transaction.
--
-- The environment that the machine gets is pure, so what it may ask is
-- read before the step, from the state of the connection and the input,
-- as the machine itself will look:
--
-- * the blocks of its state, of the input and of the queues, the tip and
--   the best header (@lookupBlock@, @headerOf@);
-- * the locators of the tip, the best header, the blocks of a @headers@
--   message, the header of the chain-sync check and the start of a
--   low-work sync, each with its parent (@locatorFrom@), and those below
--   the parent of a full @headers@ message (@locatorBelow@);
-- * the heights after the fork of the locator of a @getheaders@ or
--   @getblocks@ (@blockAtHeight@);
-- * every ancestor that a machine asks about (@ancestorOf@): those of the
--   blocks of its state, of the queues and of the input, for the
--   announcements, the block download, the direct fetch and the fork of a
--   locator, at the heights that the code of the machines reaches, which
--   @ancestorsFor@ follows step by step. The questions of a machine are
--   about blocks it holds or is given, and the answers depend on hashes
--   alone, so a walk of the same code in IO over the same state reads
--   them all; a step that asks one more raises, loudly, instead of
--   taking a wrong answer. The ancestors are kept in the memo by block
--   and height, as one never changes: the window of a peer that is ahead
--   is read once, some 34 reads of the store, and later steps only ask
--   the application the status of its blocks.
gather :: Backend -> Application n -> Int -> Wanted -> IO Answers
gather b app key w = do
  (rd, commit) <- memoised b key
  a <- gatherWith rd b app key w
  commit
  return a

-- | 'gather' with every header read from the backend, as it was before the
-- memo: what the memo must agree with.
gatherDirect :: Backend -> Application n -> Int -> Wanted -> IO Answers
gatherDirect b = gatherWith (direct b) b

gatherWith :: Reads -> Backend -> Application n -> Int -> Wanted -> IO Answers
gatherWith rd b app key w = do
  t <- b.clock
  -- the best header and the tip are read on every step, from memory
  -- ('Haskoin.Node.Chain.chainGetBest' and the application)
  bestNode <- b.best
  tipHash <- app.tip
  -- A tip of the application that the chain lacks is taken as the genesis
  -- block, as 'Haskoin.Node.Chain.chainActiveTip' is before it is told:
  -- the node then serves no block of its own, the cautious answer. The
  -- application validates only blocks of the chain, so this happens only
  -- when the headers were deleted under it, and the downloader says so.
  tipNode <- fromMaybe (genesisNode b.net) <$> rd.node tipHash
  ibd <- app.initialBlockDownload
  let -- the status is asked for on every step: it changes as the
      -- application takes blocks
      info bn = do
        let h = headerHash bn.header
        status <- app.blockStatus h
        inChain <- rd.onChain bn tipNode
        return (toInfo bn status inChain)
  named <- catMaybes <$> mapM rd.node (nub (w.lookups <> w.locators <> w.tops <> w.announced <> maybeToList w.common))
  tipInfo <- info tipNode
  bestInfo <- if bestNode == tipNode then return tipInfo else info bestNode
  let ends = Map.fromList [(i.hash, (bn, i)) | (bn, i) <- [(tipNode, tipInfo), (bestNode, bestInfo)]]
      rest = Map.fromList [(headerHash n.header, n) | n <- named]
  infos <- forM (Map.elems (Map.difference rest ends)) $ \bn -> (bn,) <$> info bn
  let known0 = Map.union ends (Map.fromList [(i.hash, (bn, i)) | (bn, i) <- infos])
  -- The heights after the fork of a locator, on the chain of the
  -- application: its blocks, which it has. Read from the backend and not
  -- kept: up to two thousand of them, for a getheaders only.
  ranged <- case w.after of
    Nothing -> return []
    Just (loc, n) -> do
      -- no block of the locator on the chain: the fork is the genesis
      -- block, as @FindForkInGlobalIndex@ returns @m_chain.Genesis()@
      let fork = maybe 0 (.height) (find (.inActiveChain) (mapMaybe (fmap snd . (`Map.lookup` known0)) loc))
          top = min tipNode.height (fork + fromIntegral n)
          -- the blocks below the tip are in the store, with their parents
          -- ('Haskoin.Node.Chain.chainGetAncestor' raises otherwise)
          back bn acc
            | bn.height <= fork = return acc
            | otherwise =
                b.header bn.header.prev >>= \case
                  Nothing -> error ("gather: the store has no parent of block " <> show (headerHash bn.header))
                  Just p -> back p (bn : acc)
      if top <= fork
        then return []
        else
          b.ancestor top tipNode >>= \case
            Just a -> back a []
            -- top is at most the height of the tip
            Nothing -> error ("gather: no ancestor at height " <> show top <> " under the tip")
  let rangeInfos = [(bn, toInfo bn P.HaveData True) | bn <- ranged]
      known = Map.union known0 (Map.fromList [(i.hash, (bn, i)) | (bn, i) <- rangeInfos])
      active = Map.fromList [(i.height, i) | (_, i) <- Map.elems known, i.inActiveChain]
  others <- case b.shared of
    Shared v _ _ -> Map.elems . Map.delete key <$> readTVarIO v
  ancestors <- ancestorsFor rd tipNode known ranged others info w
  located <-
    if w.locating
      then locatorsOf (bestNode : tipNode : [bn | h <- nub w.locators, Just (bn, _) <- [Map.lookup h known]])
      else return Map.empty
  -- the ancestors of the parent at the heights of the locator of the last
  -- header that are not above the parent: a walk for each, on a full
  -- message only
  locatedBelow <- case w.below of
    Just (h, n) | w.locating, Just (parent, _) <- Map.lookup h known -> do
      let top = parent.height + fromIntegral n
      entries <- forM (filter (<= parent.height) (P.locatorHeights top)) $ \ht ->
        b.ancestor ht parent >>= \case
          Just a -> return (headerHash a.header)
          -- the height is at most that of the parent
          Nothing -> error ("gather: no ancestor at height " <> show ht <> " of block " <> show h)
      return (Map.singleton (h, top) entries)
    _ -> return Map.empty
  bodies <- fetch app.blockBytes (nub w.bodies)
  compacts <- fetch app.compactBlock (nub w.compacts)
  let wantedTxs = nub w.txids
  transactions <- fetch app.transaction wantedTxs
  seen <- forM wantedTxs $ \h -> (h,) <$> app.knownTx h
  wholePool <- if w.pool then app.mempool else return []
  -- The machines ask for the fee rate of a transaction by its id, also of
  -- one that they named by the id of its witness form.
  rates <- fetch app.feeRate (nub (wantedTxs <> map txHash (Map.elems transactions <> wholePool)))
  minFee <- app.minFeeRate
  return
    Answers
      { now = floor (t * 1000000),
        tipInfo,
        bestInfo,
        ibd,
        known,
        active,
        located,
        locatedBelow,
        ancestors,
        blockBodies = bodies,
        compactBlocks = compacts,
        transactions,
        seenTxs = Map.fromList seen,
        rates,
        wholePool,
        minFee,
        others
      }
  where
    fetch :: (Ord k) => (k -> IO (Maybe v)) -> [k] -> IO (Map k v)
    fetch f ks = Map.fromList . catMaybes <$> mapM (\k -> fmap (k,) <$> f k) ks
    -- The locator of a block, and that of its parent, which is where a
    -- node starts when it asks for the headers after its best one.
    -- The genesis block has no parent, and no locator of one.
    locatorsOf nodes = fmap (Map.fromList . concat) . forM (nub nodes) $ \bn -> do
      own <- rd.locatorOf bn
      up <-
        if bn.height == 0
          then return []
          else
            rd.node bn.header.prev >>= \case
              Just parent -> rd.locatorOf parent
              Nothing -> error ("gather: the store has no parent of block " <> show (headerHash bn.header))
      return [(headerHash bn.header, own), (bn.header.prev, up)]

-- | A block whose ancestors the machine may ask about: one of the store,
-- or the last header of a message, which the machine adds to its index for
-- the step, given by the parent of its first header, its height and the
-- hashes of the headers by height.
data Top
  = Stored !BlockNode
  | Fresh !BlockNode !BlockHeight !(Map BlockHeight BlockHash)

-- | The height of the block itself.
topHeight :: Top -> BlockHeight
topHeight = \case
  Stored s -> s.height
  Fresh _ h _ -> h

-- | The most blocks in flight from a peer (@MAX_BLOCKS_IN_TRANSIT_PER_PEER@
-- of both nodes), the window of the block download after the last block in
-- common (@BLOCK_DOWNLOAD_WINDOW@), and the depth below the best block of
-- a peer that serves the last blocks only, under which it is not asked
-- (@NODE_NETWORK_LIMITED_MIN_BLOCKS@ less two, Bitcoin Core).
maxInFlight, downloadWindow, limitedDepth :: BlockHeight
maxInFlight = 16
downloadWindow = 1024
limitedDepth = 286

-- | Every ancestor that the machines can ask about in a step
-- (@ancestorOf@ of the environment), by the block and the height. The
-- machines ask about blocks of their state, of the queues and of the
-- input, for these reasons, in the order of the code below:
--
-- * @PeerHasHeader@: whether a block queued for announcement, or the block
--   of a @block@ or @cmpctblock@ message (@NewPoWValidBlock@), or the
--   parent of either, is under the best block of the peer or the best
--   header sent to it; and the parent of each queued block.
-- * The block download (@FindNextBlocksToDownload@), from each block that
--   may be the best of the peer after the step and has the work of the tip
--   at least: the fork with the tip, found by bisection
--   (@LastCommonAncestor@), from the tip, from its ancestor at the height
--   of the block (Bitcoin Cash Node) and from the last block in common
--   kept, which is checked to be an ancestor (Bitcoin Core); then the
--   blocks above each fork, oldest first, as far as the walk of the machine
--   can go: past every block that the node has, that is on the active
--   chain or in flight from any peer, or too deep for a peer that serves
--   the last blocks only, and up to 16 others, a block marked invalid, or
--   the end of the window of 1024. The walk is read in slices of 32
--   heights, each one walk of the skip pointers and its parents.
-- * The direct fetch after new headers: the parents from that of the first
--   header down to the active chain, or past 16 blocks to fetch.
-- * @FindForkInGlobalIndex@ of Bitcoin Cash Node: whether the tip is under
--   a block of the locator of a @getheaders@ or @getblocks@ above it.
--
-- Where the machine stops sooner (fewer than 16 free slots, a peer without
-- witness data, no direct fetch at all), this reads further: what it reads
-- is a superset of what the machine asks. The bisection is that of
-- 'P.lastCommonAncestor', so it asks the same heights. The hashes are kept
-- in the memo of the connections, and only the status of each block is
-- asked for on every step. A height that the machine asks and this does
-- not read is an error of the environment, loud, never a walk that ends
-- early.
ancestorsFor ::
  Reads ->
  BlockNode ->
  Map BlockHash (BlockNode, P.BlockInfo) ->
  [BlockNode] ->
  [Summary] ->
  (BlockNode -> IO P.BlockInfo) ->
  Wanted ->
  IO (Map (BlockHash, BlockHeight) P.BlockInfo)
ancestorsFor rd tipNode known ranged others info w = do
  asked <- newIORef (Map.empty :: Map (BlockHash, BlockHeight) BlockNode)
  statuses <- newIORef (Map.empty :: Map BlockHash P.BlockInfo)
  let nodeOf h = fst <$> Map.lookup h known
      -- the information on a block, read once in the step
      infoOf bn = case Map.lookup (headerHash bn.header) known of
        Just (_, i) -> return i
        Nothing ->
          Map.lookup (headerHash bn.header) <$> readIORef statuses >>= \case
            Just i -> return i
            Nothing -> do
              i <- info bn
              modifyIORef' statuses (Map.insert i.hash i)
              return i
      -- the ancestors of a stored block at the heights from lo to hi, below
      -- its own
      upFrom bn lo hi = do
        ns <- rd.ancestorsUp bn lo hi
        modifyIORef' asked $ \m -> foldl' (\acc n -> Map.insert (headerHash bn.header, n.height) n acc) m ns
        return ns
      ancTop :: Top -> BlockHeight -> IO BlockHash
      ancTop top n = case top of
        Stored s
          | n >= s.height -> return (headerHash s.header)
          | otherwise -> map (headerHash . (.header)) <$> upFrom s n n >>= \case
              [a] -> return a
              _ -> error "ancestorsFor: one ancestor asked of the store, and not one given"
        Fresh p _ byHeight
          | n <= p.height -> ancTop (Stored p) n
          | otherwise -> case Map.lookup n byHeight of
              Just a -> return a
              Nothing -> error ("ancestorsFor: the headers of the message have no height " <> show n)
      -- the work of the ancestor of a block at a height, when it is stored
      workAt :: Top -> BlockHeight -> IO (Maybe Integer)
      workAt top n = case top of
        Stored s
          | n >= s.height -> return (Just s.work)
          | otherwise -> fmap (.work) . listToMaybe <$> upFrom s n n
        Fresh p _ _
          | n <= p.height -> workAt (Stored p) n
          | otherwise -> return Nothing
      -- the height of the last block in common, by the bisection of
      -- 'P.lastCommonAncestor', which asks the same heights
      forkOf a c = do
        let top = min (topHeight a) (topHeight c)
            same n = (==) <$> ancTop a n <*> ancTop c n
            go lo hi
              | hi - lo <= 1 = return lo
              | otherwise = do
                  let mid = lo + (hi - lo) `div` 2
                  s <- same mid
                  if s then go mid hi else go lo mid
        s <- same top
        if s then return top else go 0 top
      requested = Set.fromList (w.flyingHere <> concatMap (.flying) others)
      -- the blocks above a fork that the walk of the block download can
      -- read, oldest first
      window top fork = do
        let windowEnd = fork + downloadWindow
            maxHeight = min (topHeight top) (windowEnd + 1)
        case top of
          Fresh p _ _ ->
            when (fork + 1 < p.height) $
              void (upFrom p (fork + 1) (min (p.height - 1) maxHeight))
          Stored s -> walkFrom s windowEnd (min (s.height - 1) maxHeight) (fork + 1) 0
      walkFrom s windowEnd hi lo counted
        | lo > hi || counted >= maxInFlight = return ()
        | otherwise = do
            ns <- upFrom s lo (min hi (lo + 31))
            let step [] c = return (Just c)
                step (x : more) c = do
                  i <- infoOf x
                  if
                    | i.status == P.Invalid -> return Nothing
                    | i.status == P.HaveData || i.inActiveChain -> step more c
                    | Set.member i.hash requested -> step more c
                    | x.height > windowEnd -> return Nothing
                    | w.limited && s.height - x.height >= limitedDepth -> step more c
                    | c + 1 >= maxInFlight -> return Nothing
                    | otherwise -> step more (c + 1)
            step ns counted >>= \case
              Just c -> walkFrom s windowEnd hi (min hi (lo + 31) + 1) c
              Nothing -> return ()
      freshTop = case w.fresh of
        Just (p, hs@(_ : _)) | Just pn <- nodeOf p ->
          Just (Fresh pn (pn.height + fromIntegral (length hs)) (Map.fromList (zip [pn.height + 1 ..] hs)))
        _ -> Nothing
      candidates = [c | h <- nub w.announced, Just c <- [nodeOf h]]
      servedLast = [headerHash bn.header | bn <- take 1 (reverse ranged)]
      storedTops = [Stored n | h <- nub (w.tops <> servedLast <> w.announced), Just n <- [nodeOf h]]
      tops = storedTops <> maybeToList freshTop
      -- the blocks that may be the best block of the peer, which the block
      -- download starts from: not the blocks queued for announcement, nor
      -- that of a @block@ message, which the machines do not count as
      -- blocks of the peer (no @UpdateBlockAvailability@)
      bestTops = [Stored n | h <- nub (w.tops <> servedLast), Just n <- [nodeOf h]] <> maybeToList freshTop
      tipTop = Stored tipNode
  -- PeerHasHeader, of the blocks queued for announcement and their parents,
  -- and of the block of a @block@ or @cmpctblock@ message and its parent
  let around n = n : [n - 1 | n > 0]
      heights = nub (concatMap (around . (.height)) candidates <> maybe [] (around . topHeight) freshTop)
  forM_ candidates $ \c -> when (c.height > 0) (void (upFrom c (c.height - 1) (c.height - 1)))
  forM_ tops $ \top -> forM_ heights $ \n -> when (n < topHeight top) (void (ancTop top n))
  -- the block download, from each block that may be the best of the peer
  forM_ bestTops $ \top -> do
    let ahead = case top of
          Stored s -> s.work >= tipNode.work
          Fresh {} -> True
    when ahead $
      if w.cashNode
        then do
          -- from the last block in common kept, or else from the ancestor
          -- of the tip at the height of the block
          start <- case w.common >>= nodeOf of
            Just lc -> return (Stored lc)
            Nothing
              | topHeight top >= tipNode.height -> return tipTop
              | otherwise ->
                  upFrom tipNode (topHeight top) (topHeight top) >>= \case
                    [a] -> return (Stored a)
                    _ -> error "ancestorsFor: one ancestor of the tip asked, and not one given"
          forkOf start top >>= window top
        else do
          -- from the fork with the tip, unless the last block in common
          -- kept has as much work and is still under the block
          fork <- forkOf top tipTop
          forkWork <- workAt top fork
          kept <- case w.common >>= nodeOf of
            Just lc | lc.height <= topHeight top -> do
              under <- (== headerHash lc.header) <$> ancTop top lc.height
              return [lc.height | under, maybe True (<= lc.work) forkWork]
            _ -> return []
          -- a fork among the headers of the message, whose work is not
          -- known here: both
          case (kept, forkWork) of
            (k : _, Just _) -> window top k
            _ -> forM_ (nub (fork : kept)) (window top)
  -- the direct fetch: the parents of the first header down to the active
  -- chain, or until more than 16 blocks to fetch were passed, as the walk
  -- of the machine stops; counted here from the first header's parent, so
  -- that this reads as far as the machine can ask, or further
  let descend x passed = do
        i <- infoOf x
        let wanted = i.status /= P.HaveData && not (Set.member i.hash requested)
            passed' = if wanted then passed + 1 else passed
        unless (i.inActiveChain || x.height == 0 || passed > maxInFlight) $
          upFrom x (x.height - 1) (x.height - 1) >>= \case
            [y] -> descend y passed'
            _ -> error "ancestorsFor: one parent asked, and not one given"
  forM_ freshTop $ \case
    Fresh p _ _ -> descend p (0 :: BlockHeight)
    Stored _ -> return ()
  -- FindForkInGlobalIndex of Bitcoin Cash Node: the blocks of the locator of
  -- a getheaders or getblocks
  forM_ [bn | h <- maybe [] fst w.after, Just (bn, i) <- [Map.lookup h known], not i.inActiveChain] $ \bn ->
    when (bn.height > tipNode.height) (void (ancTop (Stored bn) tipNode.height))
  found <- readIORef asked
  traverse infoOf found

toInfo :: BlockNode -> P.BlockStatus -> Bool -> P.BlockInfo
toInfo bn status inChain =
  P.BlockInfo
    { hash = headerHash bn.header,
      height = bn.height,
      status = status,
      inActiveChain = inChain,
      work = bn.work,
      time = bn.header.timestamp
    }

-- | The environment of a step, from its answers. The verdicts are those of
-- a node that validates nothing; 'advance' puts the real ones in.
environment :: Backend -> Answers -> P.Env n
environment b a =
  (P.defaultEnv a.tipInfo (genesisBlock b.net) a.now)
    { P.initialBlockDownload = a.ibd,
      P.lookupBlock = \h -> snd <$> Map.lookup h a.known,
      P.blockAtHeight = (`Map.lookup` a.active),
      P.headerOf = \h -> (.header) . fst <$> Map.lookup h a.known,
      P.blockData = \h -> Map.lookup h a.blockBodies >>= decodeBlock b.net,
      P.mempoolTx = (`Map.lookup` a.transactions),
      P.mempoolTxs = a.wholePool,
      P.mempoolMinFee = a.minFee,
      P.bestHeader = a.bestInfo,
      -- 'gather' reads every locator that the machines ask for (see
      -- 'Wanted'): a locator missing here is a block that a new version of a
      -- machine asks about, and a locator of the block alone would be a
      -- wrong answer given silently
      P.locatorFrom = \h -> case Map.lookup h a.located of
        Just l -> l
        Nothing -> error ("environment: no locator was gathered for block " <> T.unpack (blockHashToHex h)),
      -- 'gather' reads every ancestor that the machines ask about (see
      -- @ancestorsFor@); a block at its own height is itself
      P.ancestorOf = \h n -> case Map.lookup (h, n) a.ancestors of
        Just i -> i
        Nothing -> case Map.lookup h a.known of
          Just (bn, i) | bn.height == n -> i
          _ ->
            error $
              "environment: no ancestor was gathered at height "
                <> show n
                <> " of block "
                <> T.unpack (blockHashToHex h),
      -- asked for only after a full headers message that connects ('below'
      -- of t'Wanted')
      P.locatorBelow = \h n -> case Map.lookup (h, n) a.locatedBelow of
        Just l -> l
        Nothing ->
          error $
            "environment: no locator entries were gathered below block "
              <> T.unpack (blockHashToHex h)
              <> " at height "
              <> show n,
      P.inFlightElsewhere = \h -> length (filter (elem h . (.flying)) a.others),
      P.otherBlocksInFlight = sum (map (length . (.flying)) a.others),
      P.otherPeersDownloading = length (filter (not . null . (.flying)) a.others),
      P.otherSyncStarted = length (filter (.syncing) a.others),
      P.otherPreferredDownload = length (filter (.preferred) a.others),
      P.otherProtectedOutbound = length (filter (.protected) a.others),
      P.otherValidatedDownloads = length (filter ((> 0) . (.validated)) a.others),
      P.compactBlockOf = (`Map.lookup` a.compactBlocks),
      P.txFeeRate = (`Map.lookup` a.rates),
      P.knownTx = \h -> fromMaybe False (Map.lookup h a.seenTxs),
      P.relayedTx = (`Map.lookup` a.transactions)
    }

-- | The verdict of a machine on headers, from the check of the chain.
headersVerdict :: P.Machine n -> HeadersCheck -> P.HeadersVerdict n
headersVerdict m chk = case chk.outcome of
  HeadersConnect lst -> P.HeadersAccepted lst.height
  HeadersUnconnected -> P.HeadersUnconnected
  HeadersDisordered -> P.HeadersNonContinuous
  HeadersBadProofOfWork -> case m of
    P.BitcoinCore _ -> P.HeadersBadPoW
    P.BitcoinCashNode _ -> P.HeadersInvalid "high-hash"
  HeadersTooEarly e -> case m of
    P.BitcoinCore _ -> P.HeadersTimeFuture
    P.BitcoinCashNode _ -> P.HeadersRejected 0 (T.pack e)
  HeadersBad e -> P.HeadersInvalid (T.pack e)
  HeadersMarked e -> case m of
    P.BitcoinCore _ -> P.HeadersCachedInvalid
    P.BitcoinCashNode _ -> P.HeadersRejected 0 (T.pack e)

-- | Whether the effects of a step say that the machine kept the headers it
-- was given. Bitcoin Core says so; Bitcoin Cash Node keeps every valid
-- header that it looks at.
keptHeaders :: P.Machine n -> [P.Effect n] -> Bool
keptHeaders m effects = case m of
  P.BitcoinCashNode _ -> True
  P.BitcoinCore _ -> any kept effects
  where
    kept e = case e.action of
      P.Process "headers" -> True
      _ -> False

-- | Take one input: gather, step, and say what to do. The number is that of
-- the connection among those that share the backend.
advance :: Backend -> Int -> Session -> In -> IO (Session, Step)
advance b key (Session m app c lw) input = case (c, input) of
  (P.CoreConnection _ _, InMessage (MHeaders (Headers hs)))
    | not (null hs),
      length hs <= maxHeaders ->
        lowWorkStep b key m app c lw input (map fst hs)
  _ -> do
    (c', st) <- stepOn b key m app c input
    return (Session m app c' lw, st)

-- | The low-work headers sync of Bitcoin Core (@HeadersSyncState@) on a
-- connection that the machine runs. The machine of haskoin-core starts the
-- sync, but keeps no commitments: it would treat the headers of the second
-- pass as low-work again, and asks for the wrong headers when the first
-- pass ends. So the driver keeps the state of "Haskoin.Node.Chain.HeadersSync"
-- next to the machine, as the chain does for the peers that it syncs from
-- ("Haskoin.Node.Chain.Receive"):
--
-- * When a step of the machine starts its sync (its @lowWorkSync@ is set by
--   a full message), the driver starts its own from the same header, feeds
--   it the message, and sends the @getheaders@ that it asks for in place of
--   that of the machine.
-- * While a sync runs, a message of headers goes to it and not to the
--   machine, unless it is one that the machine punishes before it looks at a
--   sync (a broken sequence, a bad proof of work) or one that ends the
--   sync. The headers that the second pass releases are given to the
--   machine as a message of their own, with the work taken as validated
--   (@already_validated_work@): for that step only the peer holds
--   'P.PermNoBan', which is how the machine is told.
lowWorkStep ::
  forall n.
  Backend ->
  Int ->
  P.Machine n ->
  Application n ->
  P.Connection n ->
  Maybe HeadersSyncState ->
  In ->
  [BlockHeader] ->
  IO (Session, Step)
lowWorkStep b key m app c lw input hs = case lw of
  Just st
    | all (isValidPOW b.net) hs && continuous ->
        case receiveEarly b.net hs newReceiver {lowWork = Just st} of
          EarlyDone r acts -> return (Session m app c r.lowWork, quiet acts)
          EarlyGo r acts pend
            | pend.validated -> do
                (c', step) <- release c (chunks pend.headers)
                return (Session m app c' r.lowWork, ours acts step)
            | otherwise -> fresh
  _ -> fresh
  where
    continuous = and (zipWith (\x y -> y.prev == headerHash x) hs (drop 1 hs))
    full = length hs == maxHeaders
    fresh = do
      (c', step) <- stepOn b key m app c input
      case (lowWorkOf c, lowWorkOf c') of
        (Nothing, Just start) | full ->
          b.header start >>= \case
            Nothing -> return (Session m app c' Nothing, step)
            Just par ->
              b.newLowWork par >>= \case
                Nothing -> return (Session m app c' Nothing, step)
                Just st -> do
                  let (r, acts) = startLowWork b.net st hs newReceiver
                  return (Session m app c' r.lowWork, ours acts step)
        _ -> return (Session m app c' Nothing, step)
    lowWorkOf :: P.Connection n -> Maybe BlockHash
    lowWorkOf = \case
      P.CoreConnection _ s -> s.blocks.lowWorkSync
      P.BchnConnection _ _ -> Nothing
    -- The released headers, in messages of at most 2000, as the machine
    -- takes them: the second pass may give back more at once.
    chunks xs = case splitAt maxHeaders xs of
      ([], _) -> []
      (piece, rest) -> piece : chunks rest
    release :: P.Connection n -> [[BlockHeader]] -> IO (P.Connection n, Step)
    release c0 = \case
      [] -> return (c0, quiet [])
      piece : rest -> do
        let released = InMessage (MHeaders (Headers [(h, VarInt 0) | h <- piece]))
        (c1, step) <- stepOn b key m app (granted c0) released
        let c2 = restored c1
        if step.done
          then return (c2, step)
          else do
            (c3, step') <- release c2 rest
            return
              ( c3,
                Step
                  { out = step.out <> step'.out,
                    reports = step.reports <> step'.reports,
                    more = step.more <> step'.more,
                    done = step'.done,
                    notes = step.notes <> step'.notes
                  }
              )
    granted :: P.Connection n -> P.Connection n
    granted = \case
      P.CoreConnection o s -> P.CoreConnection o s {CS.permissions = Set.insert P.PermNoBan s.permissions}
      other -> other
    -- the permissions of the peer as they were before that step
    restored :: P.Connection n -> P.Connection n
    restored = \case
      P.CoreConnection o s | P.CoreConnection _ s0 <- c -> P.CoreConnection o s {CS.permissions = s0.permissions}
      other -> other
    asks acts = [OutMessage (MGetHeaders (GetHeaders locatorVersion loc noStop)) | Ask loc <- acts]
    noStop = "0000000000000000000000000000000000000000000000000000000000000000"
    notesOf acts = [why | Note why <- acts]
    quiet acts =
      Step {out = asks acts, reports = [], more = [], done = False, notes = notesOf acts}
    -- the step of the machine, with the getheaders of the sync in place of
    -- its own
    ours acts step =
      step
        { out = filter (not . isGetHeaders) step.out <> asks acts,
          notes = step.notes <> notesOf acts
        }
    isGetHeaders = \case
      OutMessage (MGetHeaders _) -> True
      _ -> False

-- | One step of the machine on its connection, with the node of the
-- session named.
stepOn ::
  forall n. Backend -> Int -> P.Machine n -> Application n -> P.Connection n -> In -> IO (P.Connection n, Step)
stepOn b key m app c input = do
  let v0 = view c
      asked = wantedFor input
      queuedBlocks = [BlockHash iv.invHash | iv <- v0.queued, isBlockInv iv.invType]
      w =
        asked
          { lookups = asked.lookups <> v0.stateBlocks <> queuedBlocks,
            locators = asked.locators <> v0.stateLocators,
            tops = asked.tops <> v0.stateTops,
            common = v0.stateCommon,
            announced = asked.announced <> v0.stateAnnounced,
            flyingHere = v0.summary.flying,
            limited = v0.limitedPeer,
            cashNode = case c of
              P.BchnConnection {} -> True
              P.CoreConnection {} -> False,
            locating = True,
            bodies = asked.bodies <> queuedBlocks,
            compacts =
              asked.compacts
                <> v0.stateAnnounced
                <> [BlockHash iv.invHash | iv <- v0.queued, iv.invType == InvCompactBlock],
            txids = asked.txids <> v0.stateTxs <> [TxHash iv.invHash | iv <- v0.queued, isTxInv iv.invType],
            pool = asked.pool || v0.wantsMempool
          }
  a <- gather b app key w
  let env0 = environment b a
      run env i = P.step env c i
  (c', effects, extra) <- case input of
    InTick -> plain (run env0 P.Tick)
    InNotice n -> plain (run env0 (P.Notify (notification n)))
    InFrame e -> plain (run env0 (P.BadFrame e))
    InMessage received -> case received of
      MVersion ver -> do
        own <- b.ownNonce ver.nonce
        plain (run env0 {P.ownNonce = const own} (P.Receive received))
      MGetAddr -> do
        as <- b.addresses
        plain (run env0 {P.addressesForPeer = const as} (P.Receive received))
      MHeaders (Headers hs)
        | not (null hs) -> do
            (env1, keep) <- withHeaders env0 (map fst hs) (P.Receive received)
            let r = run env1 (P.Receive received)
            keep r
            plain r
      MBlock blk -> validated env0 (Just blk) (P.Receive received)
      MTx tx -> do
        let with v = run env0 {P.checkTx = const v} (P.Receive received)
            good = with P.TxAcceptedToMempool
        if good == with (P.TxConsensusInvalid "probe")
          then plain good
          else do
            verdict <- app.acceptTx tx
            let r = if verdict == P.TxAcceptedToMempool then good else with verdict
            return (fst r, snd r, [SentTx | verdict == P.TxAcceptedToMempool])
      MCompactBlock cb -> do
        rebuilt <- app.reconstruct cb
        -- The machine of Bitcoin Cash Node finishes a block that was rebuilt
        -- whole as one that lacked nothing: it asks for it to be filled.
        filled <- case rebuilt of
          P.CompactComplete _ -> return (Just rebuilt)
          P.CompactMissing [] -> Just <$> app.complete cb []
          _ -> return Nothing
        (env1, keep) <- withHeaders env0 [cb.header] (P.Receive received)
        let env2 = env1 {P.initCompact = const rebuilt, P.fillCompact = \_ _ -> fromMaybe unfilled filled}
            -- the machine fills a compact block of this message only when
            -- it was rebuilt with nothing missing, which 'filled' holds
            unfilled = error "stepOn: fillCompact of a compact block that lacks transactions"
            whole = case (rebuilt, filled) of
              (P.CompactComplete blk, _) -> Just blk
              (_, Just (P.CompactComplete blk)) -> Just blk
              _ -> Nothing
        r@(c1, e1, _) <- validated env2 whole (P.Receive received)
        keep (c1, e1)
        return r
      MBlockTxn bt -> case partialOf c bt.hash of
        Nothing -> plain (run env0 (P.Receive received))
        Just cb -> do
          filled <- app.complete cb bt.transactions
          let whole = case filled of
                P.CompactComplete blk -> Just blk
                _ -> Nothing
          validated env0 {P.fillCompact = \_ _ -> filled} whole (P.Receive received)
      _ -> plain (run env0 (P.Receive received))
  -- The machine is pure, and its answers lazy: a question that the
  -- environment cannot answer raises when its answer is first used. The
  -- state and every output of the step are evaluated here, so that it
  -- raises in this step, in the thread of this connection, and ends this
  -- connection only; not in the next step, nor in another connection that
  -- reads the summary of this one, nor in the peer manager that reads a
  -- report.
  evaluate (rnf c')
  let v1 = view c'
      outgoing = concatMap (perform b a (askedFor input <> v0.queued)) effects
      reports =
        [SawVersion ver | InMessage (MVersion ver) <- [input], not v0.versionSeen, v1.versionSeen]
          <> [Handshaken | not v0.connected, v1.connected]
          <> [Pinged rtt | v0.pingNonce /= 0, v1.pingNonce == 0, Just rtt <- [v1.lastPing], v1.lastPing /= v0.lastPing]
          <> extra
          <> heard effects
          <> mapMaybe reported effects
  evaluate (rnf [x | OutMessage x <- outgoing] `seq` length (show (outgoing, reports, v1.summary.flying)) `seq` ())
  case b.shared of
    Shared v _ _ -> atomically (modifyTVar' v (Map.insert key v1.summary))
  wantedNow <- requests a effects
  let notes = [e.because.reason | e <- effects, P.Ignore <- [e.action]]
  evaluate (rnf notes `seq` foldr seq () wantedNow `seq` v1.closing `seq` ())
  return (c', Step {out = outgoing, reports, more = wantedNow, done = v1.closing, notes})
  where
    plain (c', effects) = return (c', effects, [])
    -- The transactions to ask the peer for (see "What the machines hand
    -- over" in the module header). The machine of Bitcoin Core hands every
    -- announcement over: the first peer to announce a transaction that the
    -- application lacks is asked at once, and no other; a transaction or a
    -- notfound that answers frees its hash, for the next announcement to
    -- ask another peer. The machine of Bitcoin Cash Node asks by itself.
    requests :: Answers -> [P.Effect n] -> IO [In]
    requests a effects = case (m, b.shared) of
      (P.BitcoinCore _, Shared _ asked _) -> do
        let unseen h = Map.lookup h a.seenTxs == Just False
            new = nub [h | P.Hand (P.AnnouncedTx _ h) <- map (.action) effects, unseen h]
            done =
              concat
                [ hs
                | e <- effects,
                  hs <- case e.action of
                    P.Hand (P.ReceivedTx h w) -> [[h, w]]
                    P.Hand (P.TxsNotFound hs) -> [hs]
                    _ -> []
                ]
        fresh <- atomically $ do
          seen <- readTVar asked
          let unasked = filter (`Set.notMember` seen) new
              -- the set is only a recent memory: start again when full
              kept = if Set.size seen > 50000 then Set.empty else foldr Set.delete seen done
          -- written evaluated, and only when it changes: every step of every
          -- connection to Bitcoin Core comes here, and an unevaluated set
          -- held the one before it, some 20 bytes a step for as long as the
          -- node ran
          unless (null unasked && null done) $
            writeTVar asked $! foldr Set.insert kept unasked
          return unasked
        return (map (InNotice . RequestTx) fresh)
      _ -> return []
    -- The addresses of an addr or addrv2 that the machine took, and those
    -- that it chose to relay (@RelayAddress@ of both nodes), which the peer
    -- manager passes on to two peers.
    heard :: [P.Effect n] -> [Report]
    heard effects =
      [HeardAddresses as False | any taken effects, as <- received, not (null as)]
        <> [HeardAddresses as True | P.Hand (P.RelayAddresses as) <- map (.action) effects, not (null as)]
      where
        received = case input of
          InMessage (MAddr (Addr as)) -> [map toNetworkAddressV2 as]
          InMessage (MAddrV2 (AddrV2 as)) -> [as]
          _ -> []
    taken e = case e.action of
      P.Process "addresses to the address manager" -> True
      P.Process "add the addresses to addrman" -> True
      _ -> False
    -- The environment with the verdict on headers, and what stores them if
    -- the step shows that the machine kept them.
    withHeaders :: P.Env n -> [BlockHeader] -> P.Input n -> IO (P.Env n, (P.Connection n, [P.Effect n]) -> IO ())
    withHeaders env hs i = do
      chk <- b.checkHeaders hs
      let env1 = env {P.checkHeaders = const (headersVerdict m chk)}
          keep r = case chk.outcome of
            HeadersConnect _ -> do
              let unseen = P.step env {P.checkHeaders = const P.HeadersUnconnected} c i == r
              when (not unseen && keptHeaders m (snd r)) $ b.commitHeaders chk
            _ -> return ()
      return (env1, keep)
    -- A step that may ask for the verdict on this block: the application
    -- gives it, if the machine looks.
    validated :: P.Env n -> Maybe Block -> P.Input n -> IO (P.Connection n, [P.Effect n], [Report])
    validated env whole i = do
      let with v = P.step env {P.checkBlock = const v} c i
          good = with P.BlockAccepted
      case whole of
        Just blk | good /= with P.BlockMissingParent -> do
          verdict <- app.acceptBlock blk
          let r = if verdict == P.BlockAccepted then good else with verdict
          return (fst r, snd r, [SentBlock | verdict == P.BlockAccepted])
        _ -> return (fst good, snd good, [])
    reported :: P.Effect n -> Maybe Report
    reported e = case e.action of
      P.Misbehave n -> Just (Scored n e.because)
      P.Discourage -> Just (Shunned e.because)
      P.Ban s -> Just (BannedFor s e.because)
      P.Disconnect r -> Just (Closing r e.because)
      _ -> Nothing

-- | What an effect writes to the peer.
perform :: Backend -> Answers -> [InvVector] -> P.Effect n -> [Outgoing]
perform b a ivs e = case e.action of
  P.Send (MBlock blk)
    | Just bytes <- stored blk -> [OutPayload MCBlock bytes]
  P.Send m -> [OutMessage m]
  _ -> []
  where
    -- The bytes of the block as the application has them, when they are
    -- what the peer asked for: the block with its witness data, or any
    -- block on a network that has none.
    stored blk =
      let h = headerHash blk.header
       in if any (\iv -> iv.invHash == h.get && form iv.invType == AsStored) ivs
            then Map.lookup h a.blockBodies
            else Nothing
    form t
      | t == InvBlock && b.net.segWit = Stripped
      | isBlockInv t = AsStored
      | otherwise = Stripped

-- | The entries of a @getdata@ that an input brings.
askedFor :: In -> [InvVector]
askedFor = \case
  InMessage (MGetData (GetData ivs)) -> ivs
  _ -> []

-- | How a block is asked for: as it is stored, or without its witness data.
data Form = AsStored | Stripped
  deriving stock (Eq)

-- | Forget a connection that ended.
closeSession :: Backend -> Int -> IO ()
closeSession b key = case b.shared of
  Shared v _ r -> do
    atomically (modifyTVar' v (Map.delete key))
    atomicModifyIORef' r (\ms -> (Map.delete key ms, ()))
