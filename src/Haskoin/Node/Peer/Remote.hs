-- |
-- Module      : Haskoin.Node.Peer.Remote
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Stability   : experimental
-- Portability : POSIX
--
-- What the node at the other end of a connection will do with a message,
-- before it is sent.
--
-- The peer-to-peer protocol is what Bitcoin Core and Bitcoin Cash Node do,
-- not what a specification says, and they punish a peer for things that no
-- BIP mentions. A @mempool@ message, for example, closes the connection
-- unless the node offers Bloom filters or whitelisted the peer. haskoin-core
-- translates both nodes into pure state machines ("Haskoin.Network.Protocol"),
-- each modelling how its node treats one peer. A t'Remote' runs that machine
-- for one connection, with this node as the peer, and gives a t'Judgement' of
-- each message this node is about to send.
--
-- "Haskoin.Node.Peer" judges every message on its way out. One that the node
-- would punish this node for is not sent ('Refused'), and a request that the
-- node would drop without an answer fails at once ('Unanswered'), rather than
-- wait for a timeout.
--
-- = What the model knows, and what it guesses
--
-- A machine reads the state of the node from an
-- t'Haskoin.Network.Protocol.Env': its chain, its
-- mempool, its other peers. This node knows none of it for certain. It knows
-- its own chain of headers, which follows the node's, and the version message
-- of the node. So a t'Remote' is exact about the rules of the protocol, and
-- generous about the chain:
--
-- * The options of the node come from its version message ('learnVersion'):
--   whether it offers Bloom filters, whether it is pruned, whether it relays
--   transactions. Until that message arrives, the machine has the defaults
--   of the node. When it arrives, the machine starts again with the options
--   it gives, and the messages sent so far.
-- * The permissions of this node, which the operator of the other node grants
--   with @-whitelist@ or @-whitebind@, are configured: nothing in the protocol
--   tells a peer about them.
-- * The node is taken to have every block that this node asks for, at the
--   height of this node's header of it when there is one. A judgement never
--   says that a request goes unanswered because the node lacks a block. This
--   node's chain is a lower bound of the node's, not a copy of it, and a
--   guess that the node lacks a block would fail requests that it serves.
-- * Every block is taken to be on one chain, that of this node's best
--   header. The machine asks the ancestors of blocks when it downloads
--   blocks from this node (@ancestorOf@), after a @getdata@ of this node: of
--   a block at a height below its own, the answer is this node's header at
--   that height when the facts hold it, and else the best header standing
--   in at that height, as a block that this node does not know stands at
--   the height of the best header. The blocks have their data, so the
--   download asks nothing, which no judgement depends on.
-- * A disconnection that depends on what is guessed, such as the node
--   running out of upload bandwidth or having pruned a block, is left to
--   happen. A message is refused only for what the rules decide whatever the
--   chain holds.
--
-- = Time only goes forward
--
-- The machine has timers, and it reads the time of each message from its
-- t'Facts'. Two threads that send to one peer at once read the clock first,
-- and commit their judgements one after the other in a transaction, in an
-- order that need not be the order of their clocks. The machine would then
-- see time go backwards. So a t'Remote' keeps the latest time it has seen
-- ('remoteClock'), and 'judge' and 'predict' use the later of that and the
-- time of the facts: the clamp is part of the transition, and so of the one
-- transaction that judges and commits a message.
--
-- = One code base for both nodes
--
-- The machines of haskoin-core name their node in their types: a
-- @'Haskoin.Network.Protocol.Machine' n@ steps a
-- @'Haskoin.Network.Protocol.Connection' n@ with an
-- @'Haskoin.Network.Protocol.Env' n@, and gives
-- @'Haskoin.Network.Protocol.Effect' n@, where @n@ is the node, @Core@ or
-- @Bchn@ of t'Haskoin.Network.Protocol.Node'. A constructor
-- that only one node has, such as the ban score of Bitcoin Cash Node, exists
-- only at its type. haskoin-node learns its network when it runs, from its
-- configuration, so it cannot fix @n@ in its own types.
--
-- The node is hidden at the edge. A t'Model' is typed for its node, and
-- every step of the machine happens inside it, where the types keep the
-- rules, the state and the environment of one node together. A t'Remote'
-- holds a model of either node, and is what the rest of haskoin-node keeps
-- for a peer: 'newRemote' picks the node from the network, and 'judge'
-- gives a t'Judgement', which names no node. Nothing outside this module
-- needs to know which node it talks to.
--
-- The alternative was to carry the node as a type parameter through
-- t'Haskoin.Node.Peer.Peer', the peer manager and the node, so that a
-- program would pick it once, at the top. That would put a parameter on
-- every public type of the package for the sake of one module, and a
-- program that reads its network from the command line would still need
-- the existential, only further up. A cast between the two nodes was never
-- an option: the types exist to make it impossible.
--
-- = Why not a list of rules here
--
-- haskoin-node used to know such rules one at a time, written where they were
-- needed, and learned most of them when a node disconnected it. The machines
-- of haskoin-core cite the upstream line behind each decision, and follow the
-- releases of both nodes. A rule they learn reaches this node with the next
-- version of haskoin-core.
module Haskoin.Node.Peer.Remote
  ( -- * The model of a connection
    Remote (..),
    Model,
    newRemote,
    newRemoteOf,
    modelSetup,
    modelConnection,
    learnVersion,
    learnedVersion,
    remoteClock,
    settledRemote,

    -- * Judging messages
    Facts (..),
    genesisFacts,
    Judgement (..),
    Punishment (..),
    judge,
    predict,
    judgementText,

    -- * What the node grants
    Grants (..),
    grants,
    grantsFor,

    -- * What the node answers
    expectsReject,
  )
where

import Control.DeepSeq (rnf)
import Data.Bits ((.&.))
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (mapMaybe)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Int (Int64)
import Data.Word (Word64)
import Haskoin
import Haskoin.Network.Protocol qualified as P
import Haskoin.Network.Protocol.BitcoinCashNode qualified as BCHN
import Haskoin.Network.Protocol.BitcoinCore qualified as Core

-- | The model of the node at the other end of one connection, of either
-- node: what haskoin-node keeps for a peer. Match on it to reach the
-- t'Model', whose type names the node.
data Remote where
  Remote :: !(Model n) -> Remote

-- | The model of one connection to the node @n@, @Core@ or @Bchn@ of
-- t'Haskoin.Network.Protocol.Node': the machine of the node, and the
-- connection as it sees it.
data Model (n :: P.Node) = Model
  { -- | the rules of the node, with its options
    machine :: !(P.Machine n),
    -- | the connection as the node sees it
    setup :: !(P.Setup n),
    -- | the version of the node, once it arrived
    version :: !(Maybe Version),
    -- | the messages sent before the version of the node arrived, newest
    -- first, with the facts they were judged with, to run again with the
    -- options that the version gives
    replay :: ![(P.Env n, Message)],
    -- | the state of the machine
    connection :: !(P.Connection n),
    -- | the latest time that the machine has seen, which no later judgement
    -- goes below
    clock :: !P.Micros
  }

-- | The permissions that the node at the other end grants this node with
-- @-whitelist@ or @-whitebind@, as the operator configures them, for each
-- kind of node.
--
-- haskoin-core types a permission for its node: @PermDownload@ exists only
-- for Bitcoin Core. The configuration of haskoin-node is written before the
-- network is known to the types, so it holds a set for each node, and the
-- model of a connection takes the one of its node ('grantsFor'). 'grants'
-- writes the common case, permissions that both nodes have, once; 'mempty'
-- grants nothing.
data Grants = Grants
  { -- | what a Bitcoin Core node grants
    core :: !(P.Permissions 'P.Core),
    -- | what a Bitcoin Cash Node grants
    bchn :: !(P.Permissions 'P.Bchn)
  }
  deriving (Eq, Show)

instance Semigroup Grants where
  a <> b = Grants {core = a.core <> b.core, bchn = a.bchn <> b.bchn}

instance Monoid Grants where
  mempty = Grants {core = mempty, bchn = mempty}

-- | The same permissions from either node, such as
-- @grants ('Data.Set.fromList' ['Haskoin.Network.Protocol.PermMempool',
-- 'Haskoin.Network.Protocol.PermNoBan'])@. Only a
-- permission that both nodes have can be written here.
grants :: (forall n. P.Permissions n) -> Grants
grants ps = Grants {core = ps, bchn = ps}

-- | The permissions that the node of a machine grants.
grantsFor :: P.Machine n -> Grants -> P.Permissions n
grantsFor m g = case m of
  P.BitcoinCore _ -> g.core
  P.BitcoinCashNode _ -> g.bchn

-- | A model for a connection to a node of this network: Bitcoin Cash Node
-- on a Bitcoin Cash network, Bitcoin Core otherwise. This node opened the
-- connection, so it is an inbound peer of the node.
newRemote ::
  Network ->
  Grants ->
  AddressNetwork ->
  Bool ->
  P.Micros ->
  Word64 ->
  Remote
newRemote = newRemoteOf True

-- | 'newRemote' for either side of a connection: the flag is whether this
-- node opened it. The remote node sees a connection that this node opened
-- as an inbound one, and one that it opened itself as one of its outbound
-- connections, which it started by sending its version. Which kind of
-- outbound connection it is, only the remote node knows: the model takes it
-- for a manual one (@-addnode@), the kind that asks nothing of the services
-- of this node. A node that chose this one by itself, and wants services
-- that this node does not offer, closes the connection on its own.
newRemoteOf ::
  Bool ->
  Network ->
  Grants ->
  AddressNetwork ->
  Bool ->
  P.Micros ->
  Word64 ->
  Remote
newRemoteOf weOpened net perms addrNet local opened seed =
  case P.machine net of
    P.SomeMachine m -> Remote (newModel m)
  where
    newModel :: P.Machine n -> Model n
    newModel m =
      let s = setupFor m (grantsFor m perms)
       in Model
            { machine = m,
              setup = s,
              version = Nothing,
              replay = [],
              connection = P.start m s,
              clock = opened
            }
    setupFor :: P.Machine n -> P.Permissions n -> P.Setup n
    setupFor _ ps =
      P.Setup
        { -- Never an outbound type: both machines check the chain of an
          -- outbound peer (@ConsiderEviction@) from the parent of a header
          -- that they keep, which the environment of the model (factsEnv)
          -- does not hold once the best header has moved. Inbound and
          -- manual connections are exempt ("Haskoin.Node.Peer.RemoteChainSyncSpec").
          connectionType = if weOpened then P.Inbound else P.Manual,
          permissions = ps,
          peerNetwork = addrNet,
          peerIsLocal = local,
          transport = P.TransportV1,
          openedAt = opened,
          seed = seed
        }

-- | The setup of the connection that the model runs.
modelSetup :: Model n -> P.Setup n
modelSetup r = r.setup

-- | The state of the machine, to inspect with the functions of
-- "Haskoin.Network.Protocol.BitcoinCore" and
-- "Haskoin.Network.Protocol.BitcoinCashNode".
modelConnection :: Model n -> P.Connection n
modelConnection r = r.connection

-- | The latest time that the machine has seen, in microseconds: the time
-- the connection opened, or the latest time of the facts of a message judged
-- since. Every judgement takes the later of this and the time of its facts.
remoteClock :: Remote -> P.Micros
remoteClock (Remote r) = r.clock

-- | The model evaluated whole, but for the messages it keeps to replay: a
-- question that its environment cannot answer raises here, in the thread
-- that judged the message, and not later in whichever thread reads the
-- model next.
settledRemote :: Remote -> ()
settledRemote (Remote r) = rnf r.connection `seq` r.clock `seq` ()

-- | The version message of the node, once 'learnVersion' has seen it.
learnedVersion :: Remote -> Maybe Version
learnedVersion (Remote r) = r.version

-- | Take the options of the node from its version message, and run the
-- messages sent so far again with them. Only the first version counts: a
-- second one is a fault of the node, which "Haskoin.Node.PeerMgr" handles.
--
-- A version message tells the services of the node, which say whether it
-- offers Bloom filters (@NODE_BLOOM@) and whether it is pruned
-- (@NODE_NETWORK_LIMITED@ without @NODE_NETWORK@), and its relay flag, which
-- a node in blocks-only mode clears.
learnVersion :: Version -> Remote -> Remote
learnVersion v (Remote r0) = Remote (learn r0)
  where
    learn :: Model n -> Model n
    learn r
      | Just _ <- r.version = r
      | otherwise =
          let m = adjust r.machine
              again c (e, out) = fst (P.step e c (P.Receive out))
              c' = foldl again (P.start m r.setup) (reverse r.replay)
           in r {machine = m, version = Just v, replay = [], connection = c'}
    bloom = v.services .&. nodeBloom /= 0
    pruned = v.services .&. nodeNetwork == 0 && v.services .&. nodeNetworkLimited /= 0
    blocksOnly = not v.relay
    adjust :: P.Machine n -> P.Machine n
    adjust = \case
      P.BitcoinCore o ->
        P.BitcoinCore
          o {Core.peerBloomFilters = bloom, Core.prune = pruned, Core.blocksOnly = blocksOnly}
      P.BitcoinCashNode o ->
        P.BitcoinCashNode
          o {BCHN.peerBloomFilters = bloom, BCHN.prune = pruned, BCHN.blocksOnly = blocksOnly}

-- | What this node knows of the chain when it judges a message: the time,
-- its best header, its headers of the blocks that the message names, and
-- the locators of its best header and of the parent of that header. A
-- time earlier than the 'remoteClock' of the model counts as that clock.
--
-- The model takes the tip of the node at the other end to be this node's
-- best header, and the machine of that node sends a @getheaders@ with the
-- locator of its tip or of its parent (as for headers that do not connect,
-- which every @headers@ from this node is to the model). The locator never
-- leaves the model, but a message holds it whole, so the model must have
-- it: the machines no longer build one from the few blocks that they know.
data Facts = Facts
  { now :: !P.Micros,
    best :: !BlockNode,
    known :: !(Map BlockHash BlockNode),
    locators :: !(Map BlockHash BlockLocator)
  }

-- | The facts of a node that has only the genesis block, at a time.
genesisFacts :: Network -> P.Micros -> Facts
genesisFacts net t =
  Facts
    { now = t,
      best = genesisNode net,
      known = Map.empty,
      locators = Map.singleton (headerHash net.genesisHeader) [headerHash net.genesisHeader]
    }

-- | What the node will do with a message.
data Judgement
  = -- | the node acts on it, and answers it if it is a request
    Allowed
  | -- | the node drops it without an answer, for this reason
    Unanswered !P.Cite
  | -- | the node would punish this node for it, or close the connection:
    -- what it would do, and why
    Refused !Punishment !P.Cite
  deriving (Eq, Show)

-- | What the node would do to this node for a message: the actions of
-- t'Haskoin.Network.Protocol.Action' that a judgement refuses for, of either
-- node. A judgement names
-- no node, so that the rest of haskoin-node, and its events, need not know
-- which node a peer runs.
data Punishment
  = -- | add this much to the ban score of this node (Bitcoin Cash Node
    -- only)
    BanScore !Int
  | -- | discourage this node, and close the connection
    Discouraged
  | -- | ban the address of this node for so many seconds
    Banned !Int64
  | -- | close the connection, for this reason
    Disconnects !P.DisconnectReason
  deriving (Eq, Show)

-- | Judge a message before it is sent, and give the model as it is after the
-- node got it. Keep the new model only if the message is sent.
--
-- A message is 'Refused' when the node would add to this node's ban score,
-- discourage it, ban it, or close the connection for breaking a rule of the
-- protocol, for misbehaviour, or because this node lacks what the connection
-- needs. It is not refused for a disconnection that depends on the guessed
-- state of the node, such as its upload limit.
--
-- A message is 'Unanswered' when the node only drops it: no message goes
-- back, and nothing else happens.
judge :: Facts -> Message -> Remote -> (Judgement, Remote)
judge facts out (Remote r) = let (effects, r') = predict facts out r in (classify effects, Remote r')

-- | What the node would do with a message, effect by effect, and the model
-- as it is after the node got it: what 'judge' decides from. The tests use
-- it to compare the model with a running node. It takes the t'Model' inside
-- a t'Remote', since the effects name the node.
--
-- The machine sees the later of the time of the facts and 'remoteClock', and
-- the model keeps it as its clock, so that the time the machine sees never
-- goes back, whatever order the threads that read the clock commit in.
predict :: Facts -> Message -> Model n -> ([P.Effect n], Model n)
predict facts out r =
  (effects, r {connection = c, replay = replay', clock = t})
  where
    t = max r.clock facts.now
    env = factsEnv (P.networkOf r.machine) facts {now = t}
    (c, effects) = P.step env r.connection (P.Receive out)
    replay' = case r.version of
      Nothing -> (env, out) : r.replay
      Just _ -> []

classify :: [P.Effect n] -> Judgement
classify effects =
  case mapMaybe punished effects of
    (p, e) : _ -> Refused p e.because
    []
      | any (sends . (.action)) effects -> Allowed
      | e : _ <- filter ((== P.Ignore) . (.action)) effects,
        all ((== P.Ignore) . (.action)) effects ->
          Unanswered e.because
      | otherwise -> Allowed
  where
    punished e = (,e) <$> punishment e.action
    punishment :: P.Action n -> Maybe Punishment
    punishment = \case
      P.Misbehave n | n > 0 -> Just (BanScore n)
      P.Discourage -> Just Discouraged
      P.Ban s -> Just (Banned s)
      P.Disconnect why
        | why `elem` [P.ProtocolViolation, P.Misbehaviour, P.Unsuitable] ->
            Just (Disconnects why)
      _ -> Nothing
    sends = \case
      P.Send _ -> True
      _ -> False

-- | A judgement in words, for the log, with the upstream line behind it.
judgementText :: Judgement -> Text
judgementText = \case
  Allowed -> "the node takes it"
  Unanswered c -> "the node drops it without an answer: " <> citeText c
  Refused a c -> "the node would " <> actionText a <> ": " <> citeText c
  where
    citeText c = c.reason <> " (" <> T.pack c.file <> ":" <> T.pack (show c.line) <> ")"
    actionText = \case
      BanScore n -> "add " <> T.pack (show n) <> " to the ban score of this node"
      Discouraged -> "discourage this node"
      Banned s -> "ban this node for " <> T.pack (show s) <> " seconds"
      Disconnects why -> "disconnect (" <> T.pack (show why) <> ")"

-- | The environment of the machine, from what this node knows. The node is
-- out of initial block download, its tip is this node's best header, and it
-- has the data of every block that it is asked for. A block that this node
-- knows has its height and time; another one is taken to be at the tip. A
-- request for a block is judged by its kind, not by the content of the
-- block, but for one thing: the positions of a @getblocktxn@ must be inside
-- the block (@SendBlockTransactions@). So every block is taken to be the
-- genesis block with its coinbase repeated, more times than a position of
-- a compact block can say, built lazily as far as the judgement looks.
factsEnv :: Network -> Facts -> P.Env n
factsEnv net facts =
  (P.defaultEnv tip (genesisBlock net) facts.now)
    { P.initialBlockDownload = False,
      P.lookupBlock = Just . lookupInfo,
      -- the best header too: the machine asks for the parent of its best
      -- header, which this node's best header stands for
      P.headerOf = \h ->
        if h == tip.hash
          then Just facts.best.header
          else (.header) <$> Map.lookup h facts.known,
      P.locatorFrom = \h -> case Map.lookup h facts.locators of
        Just l -> l
        Nothing -> error ("factsEnv: no locator of block " <> T.unpack (blockHashToHex h) <> " in the facts"),
      P.blockData = const (Just standIn),
      P.blockAtHeight = \n ->
        if n == facts.best.height
          then Just tip
          else info <$> atHeight n,
      P.bestHeader = tip,
      P.ancestorOf = \h n ->
        let b = lookupInfo h
         in if
              | n == b.height -> b
              | n > b.height ->
                  error ("factsEnv: ancestorOf: height " <> show n <> " above block " <> T.unpack (blockHashToHex h))
              | n == 0 -> info (genesisNode net)
              | otherwise -> maybe (tip {P.height = n} :: P.BlockInfo) info (atHeight n)
    }
  where
    info n =
      P.BlockInfo
        { hash = headerHash n.header,
          height = n.height,
          status = P.HaveData,
          inActiveChain = True,
          work = n.work,
          time = n.header.timestamp
        }
    tip = info facts.best
    genesis = genesisBlock net
    standIn = genesis {txs = concat (replicate 65536 genesis.txs)}
    lookupInfo h = maybe (tip {P.hash = h} :: P.BlockInfo) info (Map.lookup h facts.known)
    atHeight n = case filter ((== n) . (.height)) (Map.elems facts.known) of
      x : _ -> Just x
      [] -> Nothing

-- | Whether the node answers a transaction that its mempool refuses with a
-- @reject@ message (BIP 61): Bitcoin Cash Node does by default, and Bitcoin
-- Core never does. The machine of the network is asked, not a table: a
-- connection is opened with this version message, its handshake completed,
-- and a transaction that the mempool refuses by policy is sent.
expectsReject :: Network -> Version -> Bool
expectsReject net ours = case newRemote net mempty AddrIPv4 False 1 0 of
  Remote r -> rejects r
  where
    rejects :: Model n -> Bool
    rejects r =
      let refusing = env {P.checkTx = const (P.TxPolicyReject "policy")}
          handshaken =
            foldl
              (\c out -> fst (P.step env c (P.Receive out)))
              (modelConnection r)
              [MVersion ours, MVerAck]
       in any isReject (snd (P.step refusing handshaken (P.Receive (MTx net.genesisTx))))
    facts = genesisFacts net 1
    env :: P.Env n
    env = factsEnv net facts
    isReject :: P.Effect n -> Bool
    isReject e = case e.action of
      P.Send (MReject _) -> True
      _ -> False
