# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](http://semver.org/spec/v2.0.0.html).

## [2.8.0] - 2026-12-07

The node starts to act as a full peer of the network: it accepts connections
and serves the peers that connect, as the reference node of the network
would. `NodeConfig` has four more fields (`listen`, `maxInbound`,
`v2Transport` and `application`) and `PeerMgrConfig` six, so a program that
builds either has to set them; `listen = []`, `maxInbound = 0`,
`v2Transport = False` and `application = noApplication net` give the node
of 2.7.0.
[docs/full-peer.md](docs/full-peer.md) says what the node does on the
network and what it does not.

Needs haskoin-core 4, and GHC 9.10 or later with it. The protocol machines
of haskoin-core 4 name their node in their types, and its header functions
give an error value where they stopped the program. This breaks code that
sets `permissions`, matches the action of a `Refused` judgement, calls
`chainGetSplitBlock`, or uses the models of `Haskoin.Node.Peer.Remote`
directly.

### Added
- **Encrypted transport (BIP 324)** on Bitcoin, with `v2Transport` of
  `NodeConfig`: `Haskoin.Node.Transport.v2Connection` puts the transport of
  haskoin-core in front of a connection, as initiator (tried first, with a
  fall back to the first transport for an address that hangs up on the key)
  and as responder (a peer of the first transport is detected); the node
  then offers `NODE_P2P_V2`. Bitcoin Core says `v2` for both directions.
- **Invariants by type and property** ([docs/invariants.md](docs/invariants.md)):
  the peer evicted is an `Evictable` (`toEvictable`, `selectCandidate`),
  `ConnectionLimits` can only come from `connectionLimits`, a short id is a
  `ShortId` of six bytes (`shortId` returns one; `toShortId`, `shortIdWord`),
  and properties state every invariant of eviction, compact blocks, the header
  store and the timers of a connection. Fixed: a store without a best header
  throws `MissingBestBlock` instead of calling `error`; the last time a peer
  was heard no longer moves back when inputs are stamped out of order, and a
  negative round trip is not recorded; `takeAddress` has no partial index.
- **Block download** (`Haskoin.Node.Download`, `Haskoin.Node.Download.Machine`).
  The blocks of the best header chain are fetched from every peer that the
  node connected to, by a pure state machine. Tip mode ports the block
  download of Bitcoin Core 32.1 and Bitcoin Cash Node 29.2.0: the window of
  1024 blocks, 16 in flight per peer, the stalling and download timeouts,
  the choice of peers, direct fetch and compact blocks from three
  high-bandwidth peers, in-order hand-over to `acceptBlock`. Bulk mode hands
  every block over as it arrives, with its height, to a `store` function,
  in any order; it widens the window, sizes each peer's requests by its
  throughput and latency (16 at first, 2 to 128), keeps what is promised
  under a memory budget, sheds a peer that goes quiet within seconds, and
  takes a block off a peer that says `notfound`. Blocks that the
  application has are never asked for, so a restart resumes. Blocks go from the
  peers to `store` through pools of threads, not through one thread, and
  `invalidate` forgets the requests for a block marked invalid and for its
  descendants.
  [docs/block-download.md](docs/block-download.md) has the details.
- **Inbound connections.** `listen` of `NodeConfig` holds a `Listener` for
  each place where the node accepts connections, and `listenOn` makes one
  from a TCP address or the path of a Unix socket. A listener is a function
  that hands over byte streams, so a transport that wraps a socket is one
  too. A peer that connects is sent nothing before its version; then the
  version of the node and its verack, as the reference nodes do. It is asked
  for no service, its `OnlinePeer` has `inbound` set, it is not rotated after
  `maxPeerLife`, its address does not enter the address book, and the header
  sync uses it only if its version says it serves the chain.
- **The protocol machine of the reference node runs every connection**
  (`Haskoin.Node.Driver`). The machines of haskoin-core, which until now
  only predicted the node at the other end, are run as this node on every
  connection, those it opens and those it accepts: the handshake, the pings, the
  answers to `getheaders`, `getblocks`, `getdata`, `getblocktxn`, `mempool`
  and `feefilter`, the announcements of blocks (headers, compact blocks or
  inventory, by what the peer asked for) and of transactions, and the
  misbehaviour rules are those of Bitcoin Core 32.1 or Bitcoin Cash Node
  29.2.0. The driver reads what a step may ask about, runs the machine, and
  does what it says; a block or a transaction is given to the application
  once, and only when the reference node would validate it.
- **`Application`** (`Haskoin.Node.Application`): one record of functions
  for everything the node asks of the program that uses it. `application`
  of `NodeConfig` holds it; `noApplication` serves nothing. The node
  advertises the service bits that the application serves and no more.
  `Haskoin.Node.Application.Memory` is an application in memory, for tests.
- **Addresses.** A `getaddr` of a peer that connected is answered from the
  address book, with at most 1000 addresses and 23 percent of those known,
  as the reference nodes limit it; `addr` and `addrv2` are taken at the rate
  that the machine allows; and an address that is news is passed on to two
  other peers. The book is used through `AddressManager` (`learn`, `give`),
  the two calls that a port of the address manager of the reference nodes
  answers with its `add` and its `getAddr`.
- **Bans that outlive the node.** `peerMgrBan` bans a host for a time, as
  `setban` does; the list is kept in the database of the headers, under the
  key `0x93` (`BanStore`, `loadBans`, `saveBans`), and read when the node
  starts. Discouraged hosts are kept in memory only, as in the reference
  nodes.
- The driver logs, at the debug level, why the machine dropped a message, in
  the words of the source of the reference node.
- `decodeBlock` (`Haskoin.Node.Block`): the bytes of a block that an
  application stores, read as the reference node of the network reads them.
  On Bitcoin Cash a transaction has the old format only: bytes that are a
  transaction with a witness on Bitcoin are one with no inputs there, with
  another id. Everything that a peer sends was already read that way, by
  `getMessage`; the node now reads the stored bytes the same way.
- `nodeAddHeaders`, `nodeNewTip`, `nodeTxAccepted`: what the program tells
  the node of its own blocks, its tip and its mempool.
- **Compact blocks** (`Haskoin.Node.Compact`): SipHash-2-4, short ids,
  `compactBlock`, `rebuild` and `fill`, for an application to answer
  `compactBlock`, `reconstruct` and `complete` with.
- `chainCheckHeaders`, `chainCommitHeaders`, `chainLocator`: headers are
  checked without being stored, and stored when the machine keeps them.
- `lastBlock` and `lastTx` of `OnlinePeer`; `ByNode`, a `DisconnectReason`;
  `Tell`, a `PeerMessage`; `drive` of `PeerConfig` and `driven` of `Peer`;
  `peerMgrNotify`.
- **Inbound slots and eviction** (`Haskoin.Node.Eviction`). `maxInbound` is
  the number of inbound peers; the `maxPeers` that the node connects to are
  counted apart. `connectionLimits` ports the split of `-maxconnections` of
  the reference nodes. When the slots are full, `admitInbound` decides as
  `CConnman::CreateNodeFromAcceptedSocket` does, and `selectNodeToEvict`
  picks the peer that makes room: a port of `SelectNodeToEvict` and
  `ProtectEvictionCandidatesByRatio` of Bitcoin Core 32.1
  (`src/node/eviction.cpp`) on the Bitcoin networks, and of the selection of
  `CConnman::AttemptToEvictConnection` of Bitcoin Cash Node 29.2.0 on the
  Bitcoin Cash networks. The tests of Bitcoin Core
  (`net_peer_eviction_tests.cpp`) run against it, all of them.
- `Evicted`, a `DisconnectReason`; `Evict`, a `PeerInput`;
  `checkInboundVersion`; `newRemoteOf`, the model of a node for either side
  of a connection.
- The regtest tests have Bitcoin Core and Bitcoin Cash Node connect to the
  node under test, through a relay in their pod.
- **Header sync by the rules of the reference nodes**, on the connections
  that the node opens. On Bitcoin, the two-phase headers sync of Bitcoin Core
  32.1 (`Haskoin.Node.Chain.HeadersSync`, a pure port of `headerssync.cpp`
  with its unit tests): no header of a chain is stored before the chain
  shows the anti-DoS work (the minimum chain work of the network, or the
  tip of the application less 144 blocks), so a peer cannot fill the disk
  or the memory with cheap headers. On Bitcoin Cash, the rules of Bitcoin
  Cash Node 29.2.0: its scores for each fault, its count of unconnected
  announcements, and its automatic finalization, below which no fork is
  taken (`Haskoin.Node.Chain.Finalization`). What the node does with a
  `headers` message is `Haskoin.Node.Chain.Receive`.
- **Invalid blocks.** `chainMarkInvalid` marks a block that the application
  found invalid: it and its descendants are never followed again, the best
  header moves to the best chain without it, `ChainInvalidated` is
  published, and a peer that sends a header on it is judged as the
  reference node judges it. `chainReconsider` takes marks off,
  `chainIsInvalid` asks, `chainTips` lists the tips of the tree of headers
  with the valid part of each branch. The marks are kept in the database.
- `chainNewTip`, `chainActiveTip`: the chain knows the tip of the
  application, which `nodeNewTip` and `withNode` tell it; `chainFinalized`.
- Every peer is asked for headers at once when the best header is less than
  a day old, as both reference nodes do; the first request starts from the
  parent of the best header.
- `Punishment`, `Grants`, `grants` and `grantsFor`, re-exported from
  `Haskoin.Node`, and `Model`, `modelSetup` and `modelConnection` in
  `Haskoin.Node.Peer.Remote`.
- Tests: the model takes the permissions of the node of its network, and a
  refusal names the disconnection of Bitcoin Core and the ban score of
  Bitcoin Cash Node.
- New names in the modules of 2.7.0: `ApplicationFor`, the application
  for whichever reference node the network has, and `servedServices`, the
  service bits advertised for it; `ChainTip`, a tip that `chainTips` lists,
  and `HeadersCheck`, what `chainCheckHeaders` gives; `shortIdOf`;
  `getMarks`, `putMark`, `deleteMark` and `getTips` (the marks and tips of
  the header database), and `Blob`, `loadBlob` and `saveBlob` (`peers.dat`
  under `0x96` and `anchors.dat` under `0x97`) in
  `Haskoin.Node.Chain.Database`; `AddrStore`, `noAddrStore`, `noBanStore`,
  `HostKey` and `peerMgrEvents` of the peer manager; `Drive`,
  `forDownload` and `chained` of `Peer`; `Closed` and `Measured`, two
  `PeerInput`s; `TransportFailure`; `labelled` of `Haskoin.Node.Loop`,
  which names a thread for the eventlog; `peerConnectedIdle` of
  `Haskoin.Node.Chain.Sync`.

### Changed
- **Needs haskoin-core 4.0** (`>= 4.0 && < 4.1`), and so GHC 9.10 or later.
  haskoin-core 4 exports a type `Chain` from `Haskoin`, the family of a
  network, which clashes with the `Chain` of `Haskoin.Node` in a module that
  imports both whole: write `import Haskoin hiding (Chain)`.
- **The models of peers name their node inside, and nothing else does.** A
  `Remote` holds a `Model n` of Bitcoin Core or of Bitcoin Cash Node, chosen
  from the network by `newRemote`, and every step of the machine happens on
  the model, where the types keep the rules, the state and the environment of
  one node together. The rest of the package, and its events, see only the
  `Remote` and the `Judgement`. Carrying the node as a type parameter
  through `Peer`, the peer manager and the node was rejected: it would put a
  parameter on every public type for one module, and a program that reads
  its network when it runs would still need the existential. No cast is
  made anywhere.
- `Refused` names a `Punishment` (`BanScore`, `Discouraged`, `Banned`,
  `Disconnects`) where it named a protocol `Action`, whose type now takes
  the node. A judgement still says what the node would do, and still reads
  the same in the log.
- `permissions` of `NodeConfig` and `PeerMgrConfig` is a `Grants`: a set of
  permissions for Bitcoin Core (`core`) and one for Bitcoin Cash Node
  (`bchn`), since haskoin-core types a permission for its node
  (`PermDownload` is Bitcoin Core's only). `grants` gives the same set to
  both: write `grants (Set.fromList [PermMempool])` where you wrote
  `Set.fromList [PermMempool]`. `mempty` grants nothing, as before.
  `grantsFor` gives the set of the node of a machine. `newRemote` takes a
  `Grants`.
- `predict`, `remoteSetup` and `remoteConnection` work on the `Model` inside
  a `Remote`, whose effects, setup and state name the node: match
  `Remote m` and write `predict facts msg m`, `modelSetup m` and
  `modelConnection m`. `remoteSetup` and `remoteConnection` are renamed so.
- `chainGetSplitBlock` gives `IO (Maybe BlockNode)`: `Nothing` when the
  two nodes share no block, which two nodes of one database never do. When
  the database lacks an ancestor of one of them it raises the error of
  `getAncestor`, as haskoin-core 3 did, and so does `chainGetAncestor`.
- `chainGetAncestorEither`, for a node that the database may not hold the
  ancestors of: `Left`, naming the missing block, where `chainGetAncestor`
  raises.
- `chainLocator` and `chainGetParents` raise the same error, naming the
  missing block, when the database lacks an ancestor. `chainLocator` gave
  an empty locator, which a peer answers with the headers from the genesis
  block, and `chainGetParents` a list cut short at the gap. The new
  `chainHeadersStart` is where a first request for headers starts: the
  parent of the best header, or the genesis block itself.
- When the database lacks an ancestor of the block that a request for
  headers starts from, the block locator cannot be built: the error is
  logged, and the peer is let go as one that sent bad headers, where the
  chain process used to stop with the node.
- `peerHostAddress` gives the zero address for any address that is not IPv4
  or IPv6, now that haskoin-core's `sockToHostAddress` gives a `Maybe`.
- Headers sync against the anchor of validation of the network as well as
  its checkpoints: haskoin-core 4's `connectBlocks` pins it as a checkpoint.
  A header at its height must have its hash, and once the best header is
  past it no header at or below it is taken. On regtest it is the genesis
  block, so the tests are unchanged by it.
- **Dependencies:** secp256k1-haskell 3.1.1, which needs libsecp256k1
  0.4.0 or later with its `ellswift` module; `bytes` and `entropy`. Messages
  are framed with `encodeMessage` of haskoin-core.
- **Header sync allocates a fifth of what it did** (`Haskoin.Node.Chain.Database`):
  nodes are read with `R.get` and cereal's decoder rather than through
  `retrieveCommon`, keys are written by hand, and the nodes that a run of
  `runHeaders` stores are read back from memory. Validating and storing a
  header allocated 740 kB on Bitcoin's regtest and 140 kB on Bitcoin Cash's;
  it allocates 170 kB and 25 kB, the same at 10,000 and at 100,000 headers
  (the spec "cost of a header"). The cost never grew with the chain: it grew
  within a retarget period on regtest, the walk of haskoin-core back to the
  last block of normal difficulty, which is what looked linear. A stored
  node that cannot be decoded throws `CorruptHeader`.
- **Less allocation for each block received** (bulk download, Bitcoin Core
  regtest, blocks of 200 kB, default RTS, before and after, blocks a second
  with 1/3/6 peers):
  - the Merkle root of `blockMutation` is a port of `ComputeMerkleRoot`
    (`computeMerkleRoot`, exported), not `buildMerkleRoot` of haskoin-core,
    whose pairing of hashes allocated 15 kB a pair: 43 to 19 bytes
    allocated for each byte of block, 231/405/472 to 322/715/900. It pairs
    with `doubleSHA256Pair` now; it stays in the node because
    `buildMerkleRoot` refuses a mutated tree without its root, which
    `blockMutation` compares first, as `CheckBlock` does;
  - a socket is read into a buffer of 64 kB, each read given on as a slice
    of it (`socketConduits`), where `recv` took 32 kB and a copy for every
    read; the framing copies a payload of one small piece out of the
    buffer: 19 to 15 bytes a byte, 322/715/900 to 326/766/1028.
- **The download machine no longer walks every block in flight for each
  block.** Bulk mode keeps the lowest height above the prefix that is
  neither had nor in flight (`freeHeight`; `untakenBelowFree` for tests),
  and the choice of blocks starts there: 24/43/66/149 µs of the machine a
  block with 1/2/3/6 peers that answer at once, now 7 to 8 whatever the
  peers.
- **Blocks of the download bypass the router.** While `Haskoin.Node.Download`
  runs, each connection that the node opened hands its blocks, compact
  blocks and `blocktxn` to the sink of the downloader (`BlockSink`,
  `peerMgrSetBlockSink`) in the transaction
  that counts its allowance; they are not published. The reader parses the
  block once, from a payload whose checksum it checks once (it was checked
  twice and copied), and `store` of `DownloadConfig` takes the bytes as the
  peer sent them: `BlockHeight -> Block -> ByteString -> IO ()`. The pool of
  receivers, which encoded every block again to size it, is gone. A block
  sent twice is parked once with a count of its copies. Measured in
  [docs/block-download.md](docs/block-download.md#measured).
- **The address manager of the reference nodes.** The addresses the node
  finds are kept by `Haskoin.Network.AddrMan` of haskoin-core (one manager of
  the family of the network, its generators and secret key from the entropy
  of the system, kept in the database as `peers.dat` and `anchors.dat`), and
  each outbound connection is chosen by `nextConnection`: full relay,
  block-relay-only on Bitcoin, feelers, anchors (`Haskoin.Node.PeerMgr.AddrMan`).
  The book of the node keeps only the configured peers. `OnlinePeer` has
  `chosen` and `announcedServices`, `PeerMgrConfig` an `addrStore`, `Role`
  `RoleBlockRelay` and `RoleFeeler`.
- **The fixed protocol machines of haskoin-core.** The node takes the
  services and the name it gives from the options of the machines, which
  serve a `getdata` one block a pass themselves and learn the headers they
  accept: the four work-arounds of the driver are gone. What a machine hands
  over (`Hand`) is routed: transaction announcements, answers and `notfound`
  to the memory of requests that the connections share, addresses to relay
  to the peer manager. A payload that does not parse is dropped and the
  connection stays, as both nodes do; a list over its limit is given to the
  machine, which punishes it as its node does. `Haskoin.Node.Compact` keeps
  only `ShortId`: SipHash and the making and rebuilding of compact blocks
  are the library's.
- **No monad transformers but those of conduits.** The monads of the header
  store (`HeadersIO`, and the trial run of `tryHeaders`) are newtypes over
  plain functions with their instances written out; the package no longer
  depends on `transformers`.
- **The block download takes the blocks of the connections the node
  opened.** While it runs (`peerMgrSetBlockSink`), their blocks, compact
  blocks, `blocktxn` and the blocks of a `notfound` go to it and not to the
  protocol machine (`forMachine` takes a flag); it stores the header of a
  compact block before the block, and forgets the requests of a block marked
  invalid on `ChainInvalidated`.
- **The low-work headers sync on connections that peers open.** The driver
  keeps the state of the two passes of Bitcoin Core next to the machine,
  which keeps none, so a peer that connected can give the node a chain below
  the anti-DoS work (`chainNewHeadersSync`, a new field `newLowWork` of
  `Backend`).
- The regtest job of CI runs on Ubuntu 26.04, whose libsecp256k1 has the
  ElligatorSwift module that encrypted transport (BIP 324) needs; 24.04 ships
  0.2.0 without it.
- **What the node sends is what the reference node sends.** Its version is
  that of the reference node (70016 on Bitcoin), with the service bits of
  the application; it negotiates `wtxidrelay`, `sendaddrv2` and `sendcmpct`,
  so Bitcoin Core announces transactions to it by the id of their witness
  form (`InvWTx`); it sends `getaddr` and `feefilter`. The pings are those
  of the machine; `timeout` still drops a peer that the node connected to
  and that is silent or late with a pong.
- A second `version` or `verack` is dropped, not punished, as the reference
  nodes do. `DuplicateVersion` and `DuplicateVerAck` no longer happen.
- `wtxidrelay` and `sendaddrv2` are published as `PeerMessage` events during
  the handshake, with `version` and `verack`.
- On the connections that the node opens, `headers` and the blocks of an
  `inv` still go to `Haskoin.Node.Chain`, which syncs from one peer at a
  time, and not to the machine (`forMachine` and `seamed` of the driver):
  the seam where the header sync of the reference nodes will come in.
- `maxPeers`, the network groups in use and the slots kept for configured
  peers count only the connections that the node opened.
- The header database is read through a monad of its own, not a `ReaderT`:
  haskoin-core 4 lifts `BlockHeaders` through every `ReaderT`.
- The header database is at version 2: it keeps the tips of the tree of
  headers and the marks of invalid blocks. A database of version 1 is purged
  when the chain starts, and its headers are synced again.
- `sendheaders` is sent when the reference node sends it: on Bitcoin once the
  peer showed a chain above the minimum work, on Bitcoin Cash right after the
  handshake. It was sent at the end of each turn.
- On Bitcoin the proof of work of every header of a message is checked
  before any is stored, and a message that fails keeps none of them.
- `HeadersOutcome` has `HeadersMarked`, and `ChainEvent` has
  `ChainInvalidated` and `ChainReconsidered`.
- `PeerMgr` has new fields for the address manager, the bans, the
  eviction and the block download (`book`, `groupKey`, `counter`,
  `discouraged`, `banned`, `v1Only`, `blockSink`); `PeerMgrConfig` has
  `listen`, `maxInbound`, `backend`, `v2Transport`, `bans` and `addrStore`.

- **A quiet network costs no reads of the headers.** Every step of every
  connection, ten ticks a second for each peer, read the locators of the
  best header and of its parent and the place of each block of the
  connection on the chain: about 80 reads of the database for a tick on a
  chain of 100 headers, some 400 on a public test network, where a store on
  testnet4 with 8 peers spent half a core on them. Each connection now keeps
  what its last step read of what cannot change (the node of a stored
  header, the locator of a block, the ancestor of a block at a height,
  whether a block is on the chain of a tip), and looks in the memos of the
  others before the store; the memo of a connection is the working set of
  one step, some 20 kB on an idle connection and some 550 kB with the
  window of the block download of a peer that is ahead, and goes when the
  connection closes. `chainGetBest` reads the best header from the memory
  of the chain process. A tick, a
  ping, an `inv` or a `tx` reads no header while the tip and the best header
  stay, also from a peer that announced the tip; a new best header is read
  once for all the connections. Locators
  are gathered for every block that a machine may ask about; a locator that
  it lacks is an error, and no longer the hash of the block alone. Fixed
  with haskoin-core 9d607aad: a connection to a peer that connected sent the
  best header alone as the locator of its getheaders on Bitcoin Cash, where
  it meant the whole locator of the parent, because the machine built it
  from the few blocks that the step had looked up; and the locator after a
  full `headers` message stopped where those blocks did, on both networks.
  The driver now gives the entries of that locator below the message
  (`locatorBelow`). `Facts` of `Haskoin.Node.Peer.Remote` has `locators`,
  those of the best header and of its parent, which the model of the peer
  puts in its own `getheaders` (`genesisFacts` for a node with the genesis
  block alone); a peer reads them again only when the best header changes.
  `Backend` of `Haskoin.Node.Driver` has a `clock`, the time that the steps
  see (`getPOSIXTime` in the node), so that a test can move it past the
  timers of the machines.
  `unprotected` and `expired` of `Haskoin.Node.Driver`, for tests, drive
  the chain-sync check of an outbound peer, which the node turns off, to
  show that the driver gives it the old tip, its parent and its locator.

### Removed
- `directory` and `process` from the dependencies of the tests, which used
  neither since the regtest tests moved to podman-test, and which
  `-Wunused-packages` warned of.

### Fixed
- **A connection kept some of every message and every tick, for as long as
  it was open.** Its loop ran itself again and then returned, which kept a
  frame for each step (some 72 bytes), and each step of a connection to
  Bitcoin Core wrote the set of the transactions asked of the peers
  unevaluated, each holding the one before (some 144 bytes): with ten ticks
  a second a connection, an idle store grew by tens of megabytes an hour.
  The loop now runs itself last, and the set is written evaluated, and only
  when it changes. A spec bounds the live heap of a connection over 40,000
  pings.
- **The chain kept some of every header that it took, for as long as it
  ran.** Three records of the chain were written unevaluated, each holding
  the one before: the arrivals of the finalization of Bitcoin Cash Node
  (each entry held the whole message of headers that it came from, some 330
  bytes a header), the list of what it knows of each peer and the best
  header of each (written at every message of headers, each holding the one
  before, some 450 bytes an announced block, on both chains),
  and the state of the headers sync. They are now kept evaluated, and the
  chain writes its state with `modifyTVar'`. The arrivals also join a batch
  that continues the last within a second of it, at the later time: a store
  that hears of blocks one at a time kept an entry of a few hundred bytes
  for each for two hours, and a header is now final up to a second later at
  most. Specs bound the live heap of the chain over 20,000 headers, 2000 a
  message, and over 5000 announced one at a time, and of eight connections
  over 100,000 idle steps; the test suite runs with `+RTS -T` to read it.
- **The block download of a connection that a peer opened fetched nothing
  on Bitcoin, and one block on Bitcoin Cash.** The protocol machine of such
  a connection takes the blocks of its peer, and walked the ancestors of
  the best block of the peer through the blocks that the step had looked
  up, the twenty before the parent of a `headers` message at most: the walk
  stopped where they did. With haskoin-core 2da7e4e8 the machines ask the
  ancestor of a block at any height (`ancestorOf`), and the driver gathers
  every one that a step can ask, from the state of the connection, as the
  machines do: for the announcements, the bisection that finds the fork with
  the tip, the window of the download, the direct fetch after new headers
  and the fork of a locator. The ancestors are kept in the memo of the
  connection by block and height: the window of a peer that is ahead costs
  some 34 reads of the store once, and a tick, a ping, an `inv` or a `tx`
  still read none. The window is read from the best blocks of the peer
  only, and not from the block of a `block` message or a block queued for
  announcement, which the machines do not take for a block of the peer:
  each `block` message of a store that synced read the 1024 blocks after
  its tip and their status, and 6000 regtest blocks took 50 s instead of 5.
  An ancestor that a machine asks and the driver did not
  gather is an error. The model of the peer (`Haskoin.Node.Peer.Remote`)
  answers the ancestors that the block download of the node at the other
  end asks after a `getdata` of several blocks, which raised an error on
  Bitcoin Cash always and on Bitcoin when the block last announced was not
  the best header: it takes every block to be on the chain of the best
  header of this node.
- **An error of this node in a connection ends that connection only, and is
  logged as an error.** A step of a protocol machine that raised, such as
  one whose environment lacked what it asked, could leave the error in the
  state or the summary of its connection, for the next step or another
  connection to meet, and the model of the peer could leave one for the
  next thread that sent to that peer, the chain or the peer manager among
  them. A step is now evaluated whole in the thread of its connection
  (`advance`), and a judgement of the model in the transaction that makes
  it; an error of the model tells the process of the peer to end
  (`Faulted` of `PeerMessage`). The peer manager logged the end of such a
  connection at the debug level and counted it as a failed connection,
  which delays the next try of the address: it now logs it at the error
  level with its message, and counts it as a normal disconnection
  (`internalFault` of `Haskoin.Node.Peer` says which exceptions are errors
  of this node). `Haskoin.Node.Driver.UnforeseenSpec` runs random inputs
  on both networks and both directions through the driver, and asserts that
  no step raises.
- Haddock: no ambiguous name, no link to a name or page that does not
  exist, and the example of the module header of `Haskoin.Node` sets every
  field of `NodeConfig`. The README example of inbound slots imports
  `connectionLimits`.
- A new tip of the application on Bitcoin Cash walked down to the genesis
  block when no header was two hours old, with lookups in the header store,
  and did so in the first two hours too, where `FindBlockToFinalize` returns
  at once. A store that synced 2,500 blocks after it started sent a tip for
  each; the chain took minutes over them, and the block announcements of its
  peers waited behind them, so the store missed new blocks. The walk now
  stops where Bitcoin Cash Node's does, and is not made in the first two
  hours. It is `walkToFinalize` of `Haskoin.Node.Chain.Finalization`, with
  the lookups passed in, and its tests count them and compare it with the
  C++ rule; a test of `ChainSpec` bounds the time of 50 tips over 3,000 new
  headers.
- The test "never asks a peer for headers after it disconnects" failed on
  Bitcoin Cash: it counted the `getheaders` that the chain sends, as Bitcoin
  Cash Node does, in answer to an announcement made before the disconnection.
- The block download found while measuring it: it took a peer's headers
  before the chain had stored them, so that with a chain of more than 2000
  headers it never learned where the peer's chain ended (headers and
  inventory now come from the node's events, after the chain); and a block
  that came twice could be stored never, the second copy deleting the first
  while it waited for a worker. A property of `DownloadSpec` checks
  that every block is handed over once from peers that send blocks twice and
  unasked.
- On Bitcoin Cash, a peer that announces an unknown block with an inventory
  message is asked for headers every time, as Bitcoin Cash Node asks
  (`askAnnouncer` of `Haskoin.Node.Chain`). The limit of one request in
  flight per peer, which is Bitcoin Core's, kept the node from asking a peer
  whose first request it had ignored in its initial block download, for two
  minutes.
- `minFeeRate` of `nullApplication` and of the application in memory is 0,
  the minimum of a mempool that has room (`GetMinFee`): the node raises it
  to the relay minimum of the reference node for its `feefilter`, as the
  reference nodes do. At 1000 it was rounded to 959 or 1055 on Bitcoin, and
  up to 1071 one time in three on Bitcoin Cash, and the peers kept the
  transactions that pay the minimum from the node.
- The downloader missed a block at the tip when it read the peer's headers
  before the header chain had stored them: the peer was never known to have
  the block, and nobody was asked for it. The last unknown block that each
  peer announced is now looked for again when the best header changes
  (`hashLastUnknownBlock` of Bitcoin Core), and at each tick, for a header
  that the chain stores without making it the best.
- The router of `Haskoin.Node` began holding a peer's messages for the
  announcement of the peer at its `version` when the peer manager had
  announced it already, which a connection run by a protocol machine can
  do ahead of the router: headers that the peer sent before its `verack`
  then reached the chain. Only the `verack` starts the holding now.
- A downloader started after its peers had connected never asked them for
  a block: it learned of peers only from announcements made after it
  started. It now takes the peers online when it starts from the peer
  manager (`getPeers`).
- On Bitcoin Cash, the machine of a connection kept the best block of its
  peer and the last block in common as it had first seen them, where
  Bitcoin Cash Node points at the index of the block, whose status changes:
  a block that a peer announced in a compact block while the application's
  tip was old, and that the application took since, was asked for again at
  each tick (100 ms). The driver now looks both up on every step
  (`Haskoin.Node.Driver`; `lastCommonBlock` of Bitcoin Core too). New
  `DriverSpec`.
- `nullApplication` says it has every block (`blockStatus` is `HaveData`),
  as it takes every block: with the genesis block for its tip and nothing
  stored, the machine of a connection to Bitcoin Cash Node asked at each
  tick for the block that the peer last announced in a compact block, for
  as long as the connection lasted (haskoin-store's end-to-end test, whose
  stores run without an application). The program fetches the blocks it
  wants, as before the node could serve. New regtest tests: an application
  without blocks asks for none, and one that fetches its own takes the
  payments of its peer after each block.
- `nullApplication` takes a block that a peer sends as one that it had
  (`BlockDuplicate`). As new, it made the machine of the connection ask the
  peer for high-bandwidth compact blocks, which the application cannot use
  and which the machine then dropped "while the tip is old" (its tip is the
  genesis block). The regtest test checks that Bitcoin Cash Node sends the
  node no compact block.
- No silent default where a failure belongs. A database of headers that
  lacks a header it must have (a marked block, a tip, the parent of a
  stored header) stops the chain process with an error naming the block,
  where it gave the genesis block, a shorter list or height 0. A message
  that the encrypted transport cannot carry closes the connection with
  `TransportFailure`; it was dropped without a word. The tip of an
  application whose header the chain lacks is taken as the genesis block
  by the block download, with a warning. A compact block filled by a
  `blocktxn` keeps the height it had when it came, where a reorganisation
  in between made it height 0.
- An inbound peer whose version has not come counts as relaying no
  transactions for the eviction, as `m_relays_txs` and `fRelayTxes` start
  false in both reference nodes; it was protected as a relaying peer.
- The addresses of a peer that disconnected before they were read are
  dropped, as the nodes read an `addr` only from a connected peer. They
  were added with the loopback address for their source.
- The low-work headers sync keeps its last header in every phase, as
  Bitcoin Core's `HeadersSyncState` does, null once it is over, so that the
  bits and time it reads have no default.

## [2.7.0] - 2026-11-25

Peers on Unix sockets, a model of the node at the other end of each
connection, and haskoin-core 3.0, for haskoin-store 2.0.0.

Configured peers are kept. This breaks code that builds an `OnlinePeer`
or a `Limits` by hand: `OnlinePeer` has a new field, and `maxLife` of
`Limits` is a `Maybe`.

### Added
- **A model of each peer's node.** Every connection runs the state machine
  of haskoin-core's `Haskoin.Network.Protocol` for its network: Bitcoin
  Core 32.1 or Bitcoin Cash Node 29.2.0, translated from their source, with
  this node as the peer (`Haskoin.Node.Peer.Remote`). `sendMessage`
  judges every message as it queues it, so that the model sees the messages
  in the order in which they go out. One that the node would punish
  (ban score, discouragement, a ban, or a disconnection for a rule of the
  protocol) is not sent, and the log says why, with the upstream line. A
  request in `getData`, `getBlocks` or `getTxs` that the node would drop
  without an answer gives `Nothing` at once rather than wait for the
  timeout. `judgeMessage` asks without sending. The model takes the options
  of the node from its version message (Bloom filters, pruning, blocks-only)
  and plays the messages sent before it again with them. It takes the node
  to have every block it is asked for, and leaves to happen what depends on
  the guessed state of the node, such as its upload limit.
- `permissions` in `NodeConfig` and `PeerMgrConfig`: the permissions that
  the nodes of `peers` grant this node with `-whitelist` or `-whitebind`,
  such as `PermMempool`. Nothing in the protocol tells a peer, so the
  operator says it. Discovered peers grant none. `Permission` and
  `Permissions` are re-exported from `Haskoin.Node`.
- `expectsReject`: whether the node of a network answers a transaction that
  it refuses with a `reject` message (BIP 61), as Bitcoin Cash Node does and
  Bitcoin Core never does, asked of the model.
- `newPeer` builds a `Peer` handle with a free lock, no pending messages and
  the model of its configuration.
- `seenAs` in `Haskoin.Node.Address`: the address network of a peer and
  whether the node sees this node at a local address, for its model.
- Tests: the model's rules for the mempool request, the handshake order,
  filtered blocks and the replay after the version. In regtest, against
  both nodes: the messages that the node sends up to its verack are the
  ones that the model predicts, a mempool request goes only where the node
  takes it, and a node that whitelists the store with `mempool` answers it.
- **Peers on Unix sockets.** A configured peer can be a Unix socket, written
  `unix:PATH` as Bitcoin Core writes the socket of a proxy, and
  `withConnection` opens it. Neither Bitcoin Core nor Bitcoin Cash Node
  listens on one, so something joins the socket to a node, such as socat or
  the bridge of a test in a container: tests that run at once then reach
  their nodes without taking a port of the machine. Such a peer is in the
  local network group, and the version message gives it the zero address,
  with the new `peerHostAddress`: haskoin-core's `sockToHostAddress` stops
  the program on an address that is not IPv4 or IPv6. A peer or a DNS seed
  can never give a Unix address.
- `chainHasHeaders`: whether a peer is connected and headers are awaited
  from none. Unlike `chainIsSynced` it does not ask that the best block be
  recent, and it is not kept once true: it tells a node that is still
  taking headers from one that has them, on a network where no block was
  found for hours too.
- `configured` in `OnlinePeer`: whether the peer is one of the
  configuration.

### Fixed
- **A peer is announced before its messages.** A peer's messages come from
  its reader and its announcement from the peer manager, through one queue
  with no order between them. Messages sent right behind the handshake could
  reach the chain and the application before `PeerConnected`, and the chain
  dropped the headers of a peer it did not know yet. The router now runs a
  pure machine (`Haskoin.Node.Router`) that holds such messages until the
  announcement comes through the queue: for each peer, `PeerConnected` comes
  before any message past the handshake, and `PeerDisconnected` after all
  of them.
- **A disconnection always ends.** `killPeer` queued `KillPeer` behind the
  messages to send, and a writer blocked on a peer that stopped reading
  never took it: the connection kept its slot and network group forever,
  and `PeerDisconnected` never came. The process now races its connection
  against a `closing` flag that `killPeer` sets, and the peer manager
  cancels the thread of a process that is still there a timeout after it
  was told to disconnect (the new `Abort` action of
  `Haskoin.Node.PeerMgr.Lifecycle`). `killPeer` no longer sends the
  messages queued before it.
- **Requests end when their peer goes.** `getData`, `getBlocks`, `getTxs`
  and `pingPeer` give `Nothing` or `False` at once when `PeerDisconnected`
  comes for their peer, or when the peer is closing as they start, rather
  than wait for the timeout.
- **Requests on one peer no longer disturb each other.** Two at once took
  each other's blocks and failed as out of order, and so did a request after
  one that timed out, from its late answers. Requests now run one at a time
  per peer, the timeout counting the wait, and a request first ignores what
  the peer sends until the pong of the request before it, if that is still
  owed.
- **The model of a peer never sees time go back.** Two threads sending at
  once read the clock before their transactions and could commit in the
  other order. The model keeps the latest time it has seen, and judges with
  the later of that and the time of the facts (`remoteClock`).

### Changed
- **fast-logger 3.3 is accepted** (`>= 3.2 && < 3.4`, where it was
  `< 3.3`), which Stackage asked for
  ([stackage#8183](https://github.com/commercialhaskell/stackage/issues/8183)).
  No code changes. Tested: the whole suite passes with fast-logger 3.3.0,
  against both nodes too. `stack.yaml` still builds with 3.2.9, the
  version of its snapshot.
- **Every concurrent protocol is a pure machine.** The new
  [docs/concurrency.md](docs/concurrency.md) says, for every thread, what it
  owns, the machine that decides what it does, and why no two threads can
  race. The README links it.
- `Stage`: `Disconnecting` holds when the disconnection began, as
  `Disconnecting reason time`. `PeerInput`: `GotHandshake` and `Refused`
  take the time first. `PeerAction` has `Abort`.
- `Haskoin.Node.Peer.Request`: `stepRequest` takes a `RequestInput`
  (`Received` a message, or `Disconnected`), and `newRequest` takes first
  the nonce of the ping that the request before it is still owed, if any.
  A notfound or block for an item not asked for is ignored, as before; the
  rule is now written down.
- `Peer` has three new fields, `closing`, `requestLock` and `owed`.
  `wrapPeer` is gone: `newPeer` is the one way to build a `Peer`.
- `peerMessageDone` documents its invariant: once for each message, by one
  consumer. The router disposes of every message exactly once.
- Tests: QuickCheck properties of the router over arbitrary interleavings of
  three peers, of the abort of a disconnection, of requests after an owed
  pong and of the model's clock; a peer process that stops while its writer
  is blocked; requests that end when their peer goes; overlapping requests
  and the late answers of a request that timed out; and a node that
  publishes a peer before the burst it sends right behind its handshake.
- `PeerConfig` has two new fields, `bestBlock` and `remote` (the model when
  the connection opens). `Peer` has two, `remote` and `facts`. Build a
  `Peer` with `newPeer`.
  `PeerMessage` has a new constructor, `NotSent`, for a message that the
  model refused, which the peer process logs.
- **Tests of an honest peer run against real nodes.** What the mock peers
  of the unit tests did as an honest node would, the regtest tests now
  check against Bitcoin Core and Bitcoin Cash Node in Podman: a block as the
  node keeps it, with its witness; a block of more than 2 MiB on Bitcoin
  Cash; a peer that hangs (a node stopped with `SIGSTOP`), whose blocks and
  pings give nothing and which is dropped; a peer kept past its longest
  life; the pings of the node; a pruned node, refused; the wait before
  trying a failed peer again; the minimum chain work; the parents of a
  block; and no more requests for headers once the node has them all. The
  mock versions are gone. Peers that break the rules stay scripted in
  memory, since no real node does, and every peer of a test is named by a
  Unix socket, not by an address and a port. Each node has two groups of
  regtest tests, its chain and its one peer, which run at the same time.
- Needs haskoin-core 3.0, for its protocol machines. 3.0 also reads the
  token prefix of Bitcoin Cash outputs (CashTokens) and adds a field to
  `Network`, which change nothing here: haskoin-node passes outputs on as
  they are, and builds no `Network` of its own.
- CI runs through the workflow that the Haskell packages of jprupp share in
  [jprupp/tools](https://github.com/jprupp/tools), with the check of
  `stack.yaml` for local paths (`check-stack-paths`) and the cache of the
  Nix build kept per release of nixpkgs.
- `scripts/check-local-deps.sh` is gone: `check-stack-paths`, from
  jprupp/tools, replaces it.
- `haskell-dev`, from jprupp/tools, is the fast loop of work on the code:
  `build`, `test` and `docs`, without optimisation and with the unit tests
  in several processes. What it needs to know about this package, the slow
  spec modules, is in the new `haskell-dev.toml`.
- `.gitignore` ignores `TAGS` and `dist-newstyle/` again, which ran
  together on one line, and the documentation's work folder.
- The regtest tests run their containers through
  [podman-test](https://github.com/jprupp/podman-test), in place of the code
  of their own in `Regtest.Podman`: each container is in a pod with no
  network, the peer-to-peer port of each of its nodes is bridged to a Unix
  socket, and the node under test reaches the nodes as the peers
  `unix:PATH`. Inside the container the ports are fixed, where they were
  random. `PODMAN_TEST_SKIP` skips the tests, as `HASKOIN_NODE_SKIP_REGTEST`
  still does, and the Containerfile makes its script executable as it
  copies it, since podman-test writes the files of the context without
  their modes.
- The regtest tests are in the `spec` suite (`Haskoin.Node.RegtestSpec`),
  so that `stack test` and `haskell-dev test` run every test; the `regtest`
  suite is gone. They are still skipped without Podman or with
  `HASKOIN_NODE_SKIP_REGTEST` set, and CI still runs them in a job of their
  own. The container of the nodes may use 2 GiB of memory.
- **The peers of the configuration are sticky.** They are the peers that
  the operator trusts, and the only reason for one to have no connection
  is now that it takes none.
  - **Never rotated.** `maxPeerLife` no longer applies to a configured
    peer. Rotation defends against peers that nobody chose. `maxLife` of
    `Limits` is `Nothing` for such a connection.
  - **Tried again within ten seconds, for ever.** A configured address
    that failed waited twice as long each time, up to ten minutes, and
    ten minutes after its peer broke the protocol. It now waits ten
    seconds at most, whatever ended the last connection
    (`configuredBackoff`). A node of the operator that restarts is a peer
    again within seconds.
  - **Its slot is kept.** While a configured peer had no connection, seed
    and gossiped addresses filled every slot, and the peer found none
    when it came back, until one of them left. A slot is now kept for
    each configured peer that has no connection, and no other address
    takes it (`roomForOthers`). One name is one peer, whatever it
    resolves to.
  - Tested: the two rules of the address book, as examples and with a
    property; that a connection without a longest life is not dropped
    for its age; and, against Bitcoin Core and Bitcoin Cash Node, that a
    configured peer stays past `maxPeerLife`, where the same test said
    before that it was dropped. Not tested end to end: a store with
    discovery whose configured peer is away, which needs a network of
    strangers.

## [2.6.1] - 2026-11-18

### Fixed
- **Headers no longer hold up the messages of other peers.** The loop that
  routes peer messages waited for the chain to import each `headers` message.
  On Bitcoin Cash that took 20 seconds per message, and in that time no
  message of any peer reached the application: blocks and pongs piled up, and
  Haskoin Store took peers that were delivering for stalled ones. The loop now
  hands headers and inventory to the chain and goes on. The rest of the
  handling of that message, publishing it to the application and counting it
  as handled for the peer's back-pressure, runs when the chain is done with
  it. Ping, pong and address messages go to the peer manager the same way.
  The application now gets a peer's header message after the chain has its
  headers, and other messages of the same peer may reach it before.
- Requires haskoin-core 2.0.1, which connects Bitcoin Cash headers about 60
  times as fast.

### Added
- `chainThen` and `peerMgrThen` run an action once the chain or the peer
  manager has handled every message sent to it before, without waiting.
- `peerMessageDoneSTM`: `peerMessageDone` in `STM`.


## [2.6.0] - 2026-11-15

### Changed
- **Builds against haskoin-core 2.0.0**, which keeps the context of
  libsecp256k1 to itself: nothing takes a `Ctx` any more. This package
  never took one, and its own API is the same. A program that uses both
  packages must move to haskoin-core 2.0.0 with it.
- **Builds against nqe 0.7.0**, which runs in plain `IO` and no longer uses
  unliftio. This package already ran in `IO`, and its own API is the same. A
  program that uses both packages must move to nqe 0.7.0 with it, and has to
  lift the calls to NQE that it makes from another monad, as in
  `liftIO (receive events)`.
- **Peers can be stopped wherever they are.** A supervisor of nqe before
  0.7.0 started its children with asynchronous exceptions masked, so a peer
  could be cancelled, or timed out, only where it blocked. With nqe 0.7.0
  each peer is an ordinary thread.
- **Builds against rocksdb-haskell-jprupp 2.8** as well as 2.6 and 2.7, and
  against rocksdb-query 0.7 as well as 0.6. With 0.7 a list read from the
  database takes one foreign call for a few hundred entries where it took
  one for each, and a stack that does not grow with the list.
- The tests no longer use unliftio. They take threads, STM, exceptions and
  timeouts from base, async and stm, and temporary directories from
  temporary. With that the unliftio package is gone from everything this
  package builds with. Only unliftio-core remains, which conduit needs.

## [2.5.1] - 2026-11-11

### Changed

- Log levels say who has the problem. An error is now something wrong with
  this node, and nothing a peer does is one:
  - a peer that closes its connection is logged for debugging, and one
    that sends something invalid as a warning; both were errors;
  - headers that do not connect are logged once, as the warning that
    disconnects the peer, and no longer as an error before it;
  - connecting to a peer, its connection and its end are logged for
    debugging, where they were information;
  - the number of connected peers is logged for debugging at every change,
    as a warning when the node loses its last peer, and as information
    when it has peers again.

## [2.5.0] - 2026-11-10

This release fixes the findings of a security review. Several fixes change
the API; each is marked "Breaking" below.

### Added

- `Haskoin.Node.Block`, re-exported by `Haskoin.Node`: `blockMutation` tells
  whether the transactions of a block are the ones its header commits to, as
  `IsBlockMutated` in Bitcoin Core 32.1 does. `witnessCheck` and
  `segWitHeight` choose the witness rule for a block from the height of its
  parent.
- `Haskoin.Node.Address.netGroup` and `NetGroup`: the network group of an
  address, as Bitcoin Core forms it, and `connectTimeout`.
- `Haskoin.Node.Chain.Sync`: `syncDeadline`, `syncTimedOut`, `askHeaders`,
  `gotHeaders`, `mayAsk`, `headersResponseTime`, `headersSyncTimeoutBase` and
  `headersSyncTimeoutPerHeader`, for the deadline of a turn and the requests
  for headers in flight.
- `Haskoin.Node.PeerMgr.Addresses`: the `Seeded` source and `addressSource`.

### Security

- Blocks are checked against their headers. A peer could answer a request for
  a block with the real header, and its proof of work, together with
  transactions of its choice, and `getBlocks`, `getData` and the `MBlock`
  events passed them on. Applications such as Haskoin Store would then record
  payments that never happened. Every block a peer sends now has to pass
  `blockMutation`: the transaction ids hash to the Merkle root, the tree does
  not repeat transactions (CVE-2012-2459), a block without a coinbase holds no
  64-byte transaction, and, once SegWit is active at the block's height, the
  witness data matches the commitment in the coinbase. A peer that sends a
  block that fails is disconnected with `MutatedBlock`. The header is not
  marked invalid. When the node does not know the parent of a block, the
  witness data is not checked, as in Bitcoin Core.
- One peer could hold the header sync forever. It kept its turn as long as it
  sent full batches, even of headers the node already had, and no other peer
  was asked. Now a full batch that brings no new header ends the turn, a turn
  that runs past the deadline Bitcoin Core gives its initial headers sync (15
  minutes plus 1 millisecond per block expected since the best header) ends
  with the peer dropped when another peer can take over, and a peer that
  announces an unknown block is asked for headers at once, with at most one
  request in flight per peer, as in Bitcoin Core.
- Reading a message took time that grew with the square of its size when it
  arrived in small pieces. A peer could keep a core busy for seconds with one
  4 MB message, and for about a minute with a 64 MB Bitcoin Cash block
  message. Reading is now linear.
- One IP address could take every outbound slot. Addresses were tried in the
  order of their port, any number of connections could go to one network, and
  a book full of gossip learned no new seed address. Learned addresses are now
  picked at random, at most one connection goes to each network group (a /16
  of IPv4, a /32 of IPv6) unless the address is configured, seed addresses
  have their own room, and a new address can replace one that failed.
- Messages from a peer that had not completed the handshake were published to
  the application, outside back-pressure. They are now dropped, except the
  `version` and `verack` messages, as Bitcoin Core does.
- Addresses returned by DNS seeds must be routable, like relayed addresses,
  and the ORCHID ranges `2001:10::/28` and `2001:20::/28` are no longer
  routable, as in Bitcoin Core.
- On networks with SegWit, a peer must offer `NODE_WITNESS`, as Bitcoin Core
  requires of its outbound peers. The node asks for blocks and transactions
  with their witness, which such a peer cannot serve.
- `withConnection` gives up on a connection that does not open within five
  seconds. A relayed address that dropped connection requests held a slot for
  about two minutes.

### Changed

- Allow `rocksdb-haskell-jprupp` 2.7, which adds iterators that stop at a
  bound. Nothing in this package changes with it: version 2.7 is a new
  major version only because the `DB` record gained a field, and this
  package gets its `DB` from `withDBCF`. It is built and tested with 2.7.1,
  and versions from 2.6.1 on are still allowed.
- Breaking: `PeerConfig` and `PeerMgrConfig` have a `lookupBlock` field, the
  function that finds a stored header. A peer uses it to tell whether SegWit
  applies to a block it receives. `withNode` fills it in; code that builds
  these records itself must add it. A function that always gives `Nothing`
  keeps the Merkle root check but skips the witness check.
- Breaking: `PeerException` has a `MutatedBlock` constructor, and
  `HandshakeError` a `NotWitnessNode` one.
- Breaking: `checkVersion` takes the network.
- Breaking: `takeAddress` takes a random number and a predicate that says
  which seed and gossiped addresses may be taken. Configured addresses come
  first. `Source` has a `Seeded` constructor, and the peer manager adds seed
  addresses with it.
- Breaking: `startSync` takes the deadline of the turn.
- On regtest, the DNS seed of haskoin-core is `localhost`, which is not
  routable, so discovery no longer finds a local node. Configure local peers
  in `peers`.
- When a batch of headers fails after some valid headers, the node keeps the
  valid ones, as before, and now publishes the `ChainBestBlock` event for the
  best block they set.
- Counting the gossiped addresses in the book no longer scans it for every
  new address.
- The library depends on streaming-commons directly, for the TCP connection
  that `withConnection` opens. It was already a dependency of conduit-extra.
- The documentation says that a subscriber that falls behind holds memory,
  that witness data from `getTxs` and `MTx` events is not authenticated, and
  that headers below the minimum chain work are stored during the initial
  sync.
- The README quick start compiles again: it needed `DisambiguateRecordFields`
  and the fields of `BlockNode`. The tutorial names the imports it adds.
- Tests: the Bitcoin Core blocks used as fixtures, the limits of inventory,
  locator and user agent sizes, back-pressure, the edges of the tip age and of
  the maximum life, reserved address ranges, and ties between forks of equal
  work are tested. Mock peers send their test messages once they are online,
  which ends a race that made some tests time out or hang.
- The CI workflow's shell steps moved into `scripts/check-local-deps.sh` and
  `scripts/install-system-libraries.sh`, and the regtest Containerfile's
  install step into `test/regtest/install-nodes.sh`, so each can be read and
  run on its own. The package description in `package.yaml` keeps its line
  breaks, so the generated cabal file has shorter lines.
- The instructions for contributors and for Claude ask for lines of code
  shorter than 120 columns and for scripts in their own files.
- The README shows a badge with the status of CI on `master`.

## [2.4.0] - 2026-11-09

### Added

- `chainBlocksAnnounced`: the node passes blocks announced in inventory
  messages to the chain, which asks the peer for headers if it does not know
  them.
- Pure state machines, each with property tests: the life of a connection
  (`Haskoin.Node.PeerMgr.Lifecycle`) and its version handshake
  (`Haskoin.Node.PeerMgr.Handshake`), the address book
  (`Haskoin.Node.PeerMgr.Addresses`), reserving a peer
  (`Haskoin.Node.Peer.Lock`), choosing which peer to ask for headers
  (`Haskoin.Node.Chain.Sync`), and receiving requested blocks and transactions
  (`Haskoin.Node.Peer.Request`).
- `isSynced` says whether the header chain counts as synced, as a pure
  function.
- `newOwner`, `reservePeer`, `releasePeer` and `peerHolder` reserve a peer for
  an owner, so that only that owner can release it.
- `PeerException` says why a peer connection ended, instead of an `error`
  message.
- `Haskoin.Node.Address` and `Haskoin.Node.Chain.Database` hold code split
  out of the peer manager, the node and the chain, which still re-export it.
  Every module is exposed, and `PeerMessage` is exported.
- Unit tests of the chain, peer and peer manager processes against in-memory
  mock peers.
- A regtest suite that runs the node against Bitcoin Core 32.1 and Bitcoin Cash
  Node 29.2.0 in Podman, from official binaries with checked hashes, and a CI
  job that runs it.
- `cabal.project`, so the package builds with Cabal too.
- `chainRunHeaders` runs header functions of haskoin-core, such as
  `getAncestor` or `blockLocator`, against the headers of a chain, and
  `runHeaders` does the same for a `ChainDB`.

### Changed

- If no headers are requested or received for `timeout` seconds, every
  connected peer is asked for headers again. This bounds how long any stall of
  the header chain can last.
- The chain checks for timeouts at intervals of at most a quarter of
  `timeout`, between 0.1 and 20 seconds, instead of every 2 to 20 seconds.
- Breaking: `OnlinePeer` holds the state of the connection in a `state` field
  instead of the `verack`, `online`, `version`, `ping`, `pings`, `connected`
  and `tickled` fields. These are still available as computed fields, so
  `o.version` and `o.online` keep working, but code that builds or pattern
  matches `OnlinePeer` records must change.
- Breaking: the busy flag of a `Peer` is a lock held by an owner, so `wrapPeer`
  takes a `TVar (Lock Owner)`. `setBusy` and `setFree` are deprecated: they act
  for a single owner shared by all their callers, and `setFree` no longer
  releases a peer that another owner reserved. The chain reserves peers as its
  own owner.
- A peer told to disconnect is no longer returned by `getPeers`, and its
  messages are no longer routed, even before its connection closes.
- A peer that does not complete the handshake within `timeout` seconds is
  disconnected, even if it keeps sending other messages.
- An address whose connection fails waits before it is tried again, twice as
  long after each failure up to ten minutes, and a relayed address whose peer
  broke the protocol waits a day. Before, failing addresses were retried
  within seconds forever. The configured peers and seeds are resolved again at
  most every five minutes.
- Breaking: `ChainT` and `runChainT` are removed, along with the
  `BlockHeaders` instances for `ReaderT Chain m` and `ReaderT ChainConfig m`.
  Use `chainRunHeaders` instead. The package no longer uses monad
  transformers outside `Haskoin.Node.Chain.Database`, where a `ReaderT` carries
  the database for haskoin-core's header functions; `withNode` nests its
  resources directly instead of through `ContT`.
- Breaking: every function runs in `IO`. The `MonadIO` and `MonadUnliftIO`
  constraints are gone, so code in another monad must call the node with
  `liftIO`. The library depends on async and stm instead of unliftio.
- The package uses the GHC2024 language edition, strict warnings and upper
  bounds on its dependencies. `Setup.hs`, `hie.yaml` and `.hindent.yaml` were
  removed.
- `stack.yaml` builds against secp256k1-haskell 2.0.1. The README's Stack
  example names the same version.

### Fixed

- Peers were ranked by the newest ping and the ten fastest ever measured,
  instead of the last eleven: slow recent pings were dropped. A peer that
  became slow kept ranking as fast.
- The header chain stopped following the network when a peer announced new
  blocks with an inventory message instead of headers, which peers do when
  many blocks are found at once. The chain stayed at the old height until the
  peer reconnected.
- A peer that announced headers that did not connect to the chain was
  disconnected. It is now asked for headers.
- A syncing peer that timed out kept the chain waiting until its disconnection
  arrived. The chain now moves on at once.
- A full batch of headers from a peer that was not being synced against was
  not followed up.
- `getData`, `getBlocks` and `getTxs` failed when the peer sent an unrelated
  message, or a notfound message for items that were not requested, before all
  the requested items arrived.

## [2.3.1] - 2026-11-07

### Changed

- Documentation: the README explains the purpose and design of the node, with
  installation steps, configuration, security notes and a tutorial, and the
  Haddock of every module and function says why it works the way it does.
- Build against nqe 0.6.9, rocksdb-haskell-jprupp 2.6.1, rocksdb-query 0.6.1
  and Stackage nightly-2026-11-07.

## [2.3.0] - 2026-11-06

### Changed

- This package requires haskoin-core 1.6.0, the release with the fixes of
  the November 2026 security review.
- Breaking: the `version`, `timestamp` and `startHeight` fields of the
  `Version` of an `OnlinePeer` are signed numbers, as haskoin-core 1.6.0
  reads them. `buildVersion` takes the same arguments as before.
- The headers are not reported as synced before the best header has the
  `minimumChainWork` of the network. This holds for the `ChainSynced` event
  and for `chainIsSynced`. A recent header on a chain with less work used to
  be enough.
- Once the best header has the `minimumChainWork` of the network, a peer
  whose headers fork from far below the tip, on a chain with less work, is
  disconnected. haskoin-core 1.6.0 refuses such headers.
- A peer that sends a header the node already has at or below a checkpoint
  is no longer disconnected. haskoin-core 1.6.0 returns the stored header.
- Transactions from Bitcoin Cash peers are read in the format without
  witness only, as haskoin-core 1.6.0 reads them on a network without SegWit.
- The log line for an invalid payload gives the reason the parser refused it.
- The payload size limit is the `maxPayloadSize` of the command on the
  network instead of the network's `maxMessageSize`. On Bitcoin Cash that is
  2 MiB for every message but `block`, `cmpctblock` and `blocktxn`, which may
  be twice the block size.

### Fixed

- Peers that send more than 50000 entries in an `inv` or `getdata` message,
  or a block locator of more than 101 hashes, are disconnected. haskoin-core
  1.6.0 refuses such a message as soon as it reads the count.

## [2.2.0] - 2026-11-04

### Changed

- Breaking: `Peer` has a `pending` field, `wrapPeer` takes its `TVar Int`,
  and `peer` takes the `Peer` that `wrapPeer` built instead of the busy
  `TVar`.
- Messages from a peer apply backpressure. A peer may have at most
  `maxPendingMessages` messages waiting for the node; after that the node
  stops reading its socket until it catches up. Address, header, version,
  verack, ping and pong messages are handled to completion before the next
  one is taken. A fast peer could fill the node's unbounded queues before.
- Outgoing messages are logged by command at debug level, not in full.

### Fixed

- Bitcoin Cash headers sync again. This package now requires haskoin-core
  1.5.1, which evaluates the ASERT difficulty rule at the parent block. With
  haskoin-core 1.5.0 the node stopped at mainnet block 975899 with
  `Incorrect difficulty bits`, because that release checked the bits of each
  header with a formula that used the header's own timestamp.
- Network magic and payload size are checked right after the message header,
  before the payload is read. The size limit is the network's
  `maxMessageSize` instead of a fixed 32 MiB. An oversized message used to be
  logged and its payload then parsed as the next header.
- Peers that send more than 2000 headers or more than 1000 addresses in one
  message are disconnected before the message is decoded.
- Address and header messages from a peer are ignored until it completes the
  handshake.
- A second version or verack from a peer disconnects it. Each one used to
  announce the peer as connected again.
- Relayed addresses that are not public unicast addresses (loopback,
  private, link-local, multicast, documentation and similar ranges, or port
  0) are not added to the address pool. `isRoutable` is exported.
- A peer that does not answer a ping within the timeout is disconnected, even
  if it keeps sending other messages.
- Only headers from the syncing peer reset its sync timeout. Another peer's
  headers could keep a silent syncing peer from ever timing out.
- The peer manager rechecks `maxPeers` when it handles a queued connection,
  so the connect loop can no longer go over the limit while the manager is
  busy.
- Purging an old chain database with a column family deleted the same keys
  from the default column family too. The purge now deletes keys as it walks
  them instead of building a list of all of them in memory.

## [2.1.2] - 2026-11-04

### Fixed

- An empty headers message from the syncing peer ends the header sync. The
  node used to take it as a reason to ask the same peer again, and kept
  sending getheaders in a tight loop, thousands per second, whenever its
  best header was the peer's tip after a full batch of 2000.

## [2.1.1] - 2026-11-04

### Changed

- The loop that parses messages from a peer uses `loopForever` too, like
  every other long-running loop.
- Tests use IPv4 only: the mock peer is at `127.0.0.1` instead of `[::1]`,
  and the address property test generates IPv4 addresses. On a host
  without IPv6 the mock peer could not be resolved and the peer and chain
  tests hung.

## [2.1.0] - 2026-11-03

- Update to haskoin-core-1.5.0.

## [2.0.0] - 2026-10-31

### Changed

- Replace monad-logger with fast-logger. Configuration records take a `Logger`,
  and functions need only `MonadIO` or `MonadUnliftIO`.
- Require haskoin-core 1.5.0, whose `buildMerkleRoot` returns
  `Either String MerkleRoot`.

## [1.4.4] - 2026-08-31

### Added

- Log `connectBlocks` error message.

### Changed

- Peer connection logged incorrectly as warn is now logged as info.

### Fixed

- Correct documentation for `importHeaders` function.

## [1.4.3] - 2026-08-13

### Fixed

- Fix regression with peer disconnection.

## [1.4.2] - 2026-08-13

### Fixed

- Fix regression with peer selection.

## [1.4.1] - 2026-08-13

### Removed

- Remove PeerException type which is no longer used.

## [1.4.0] - 2026-08-13

### Changed

- Add monad transformers and monad-logger again because logging is too slow.

## [1.3.1] - 2026-08-12

### Added

- Add monad transformers to support haskoin-store.

## [1.3.0] - 2026-08-12

### Changed

- Simplify modules to make compatible with upstream changes.

## [1.2.0] - 2026-08-12

### Changed

- Upstream changes on multiple libraries.

## [1.1.4] - 2025-05-08

### Changed

- Move to personal repository.

## [1.1.3] - 2024-05-23

### Fixed

- Tickle a peer whenever a message is received.

## [1.1.2] - 2024-05-23

### Fixed

- Correct log messages from peer manager.

## [1.1.1] - 2024-05-23

### Fixed

- Peers timeout more aggressively.

## [1.1.0] - 2024-03-14

### Changed

- Update LTS Haskell & upstream dependencies.

## [1.0.1] - 2023-08-03

### Changed

- Add compatibility with latest LTS Haskell.

## [1.0.0] - 2023-07-28

### Changed

- Make compatible with latest haskoin-core.
- Use DuplicateRecordFields and OverloadedRecordDot.
- Simplify pub/sub queues.
- Multiple refactoring passes.

## [0.18.1] - 2022-07-27

### Fixed

- Set default port for peers where it is unset.

## [0.18.0] - 2022-07-27

### Added

- Support setting up and connecting to IPv6 peers.

## [0.17.14] - 2021-08-14

### Fixed

- Reduce verbosity on incoming header decode test.
- Show appropriate error message upon receiving empty headers.

## [0.17.13] - 2021-08-14

### Added

- Display more details about invalid incoming headers.

## [0.17.12] - 2021-05-17

### Fixed

- Do not connect to more than the maximum number of peers.

## [0.17.11] - 2021-05-17

### Added

- Display message command that disconnects a peer.

## [0.17.10] - 2021-05-17

### Fixed

- Correct disconnect timeout algorithm bug.

## [0.17.9] - 2021-05-17

### Fixed

- Add randomised timeouts to avoid disconnecting all peers.

## [0.17.2] - 2021-03-09

### Fixed

- Do not start chain actor until database initialized.

## [0.17.1] - 2021-01-08

### Changed

- Depend on haskoin-core-0.17.3.

## [0.17.0] - 2020-10-21

### Added

- Support for Bitcoin Cash November 2020 hard fork.
- BlockHeaders instance for ReaderT Chain.

## [0.16.0] - 2020-07-23

### Changed

- Add support for column families.

## [0.15.0] - 2020-07-20

### Changed

- Use new Haskell bindings for RocksDB.

## [0.14.1] - 2020-06-19

### Fixed

- Correct flawed peer locking logic in Chain actor.

## [0.14.0] - 2020-06-18

### Changed

- Massively refactor everything in a non-backwards-compatible way.
- Use MIT license.
- Bump haskoin-core.
- Bump secp256k1-haskell.

### Fixed

- Fix getting stuck on a single peer.

## [0.13.0] - 2020-05-08

### Changed

- Depend on Haskoin Store 0.13.3.
- Better code organisation.

## [0.12.0] - 2020-05-06

### Changed

- Add a test suite that simulates network instead of connecting to real one.

## [0.11.3] - 2020-05-03

### Changed

- Revert including multiline decoding error text in logs.

## [0.11.2] - 2020-05-03

### Changed

- Include header decoding error text in logs.

## [0.11.1] - 2020-05-03

### Changed

- Improve logging.

## [0.11.0] - 2020-05-03

### Changed

- Set peer too old time

## [0.10.1] - 2020-05-03

### Changed

- Disconnect old peers after 48 hours instead of 30 minutes.

## [0.10.0] - 2020-05-03

### Changed

- Move modules out of Network.Haskoin namespace.
- Add better and more logging.
- Change Manager module name and related values to PeerManager.

## [0.9.21] - 2020-04-07

### Removed

- Remove unnecessary logging.

## [0.9.20] - 2020-04-07

### Changed

- Better log messages.
- Less verbose debug logging.

## [0.9.19] - 2020-04-07

### Changed
- Better log messages.

## [0.9.18] - 2020-04-07

### Added

- More aggressive peer discovery.

## [0.9.17] - 2020-04-07

### Added

- Peers are disconnected automatically after awhile.

## [0.9.16] - 2020-02-08

### Added

- Lower bound versions for some dependencies.

## [0.9.15] - 2020-01-15

### Changed

- Update to support new `NetworkAddress` data structure from `haskoin-core`.

## [0.9.14] - 2019-12-10

### Removed

- No longer support storing peers in db as performance tradeoff doesn't justify it.

## [0.9.13] - 2019-10-08

### Changed

- Really store peers in db.

## [0.9.12] - 2019-10-08

### Changed

- Demote some logging to debug level.

## [0.9.11] - 2019-10-02

### Added

- Add `-O2` optimisations to GHC.

## [0.9.10] - 2019-04-19

### Added

- Increase debugging information where application freezes.

## [0.9.9] - 2019-04-12

### Added

- Increase debugging information.

## [0.9.8] - 2019-04-12

### Changed

- Increase version of haskoin-core to 0.9.0.
- Fix some tests.

## [0.9.7] - 2019-04-12

### Added

- More debugging.

### Changed

- Be defensive against duplicate peers.
- Increase interval between housekeeping pings.
- Replace peers in database atomically.

## [0.9.6] - 2019-04-01

### Changed

- Randomize known peers instead of keeping scores.
- Simplify peer management code to avoid freezes.
- Merge logic for chain and manager.

## [0.9.5] - 2018-11-14

### Changed

- Do not record new peers in database when peer discovery is disabled.

## [0.9.4] - 2018-11-01

### Changed

- Don't spam best block events.

## [0.9.3] - 2018-10-22

### Changed

- Correct display of milliseconds in log.
- Correct bug when receiving headers from unknown peer.
- Simplify chain syncing code.

## [0.9.2] - 2018-10-18

### Changed

- Peer dies immediately when receiving a bad message.

## [0.9.1] - 2018-10-18

### Changed

- Keep track of last synced header from a peer to avoid endless loops on large reorgs.

## [0.9.0] - 2018-10-17

### Changed

- Use an STM listener instead of a publisher for the node API.

## [0.8.2] - 2018-10-17

### Added

- Expose `ChainMessage` and `ManagerMessage` types from `Haskoin.Node` module.

## [0.8.1] - 2018-10-11

### Changed

- Corrected documentation for `killPeer` function.
- Leave time out of logic code.

## [0.8.0] - 2018-10-09

### Changed

- Peers are now killed directly instead of through peer manager.

### Removed

- Chain no longer needs peer manager.

## [0.7.2] - 2018-10-09

### Added

- Compatibility with base 4.12.

### Changed

- Update base to 4.9.

## [0.7.1] - 2018-10-09

### Added

- Allow to easily obtain a peer's publisher.

## [0.7.0] - 2018-10-09

### Added

- Versioning for chain and peer database.
- Automatic purging of chain and peer database when version changes.
- Add extra timers.
- Add publishers to every peer.

### Changed

- Full reimplementation of node API.
- Simplify peer selection and management.
- Merge manager and peer events.
- Rename configuration variables for node.
- Separate logic from actors for peer manager and chain.

### Removed

- Remove irrelevant fields from peer information.
- Remove unreliable peer block head tracking.
- Remove dependency on deprecated binary conduits.
- Remove Bloom filter support from manager.
- Remove unreliable peer request tracking code.
- Remove separate manager events.

## [0.6.1] - 2018-09-14

### Changed

- Fix bug where peer height did not update in certain cases.

## [0.6.0] - 2018-09-14

### Added

- Documentation everywhere.

### Changed

- Make compatible with NQE 0.5.
- Use supervisor only in peer manager.
- API quality of life changes.
- Exposed module is now only `Haskoin.Node`.

### Removed

- No more direct access to internals.

## [0.5.2] - 2018-09-10

### Changed

- Improve dependency definitions.

## [0.5.1] - 2018-09-10

### Changed

- Dependency `sec256k1` changes to `secp256k1-haskell`.

## [0.5.0] - 2018-09-09

### Added

- New `CHANGELOG.md` file.
- Use `nqe` for concurrency.
- Peer discovery.
- RocksDB peer and block header storage.
- Support for Merkle blocks.

### Changed

- Split out of former `haskoin` repository.
- Use hpack and `package.yaml`.
- Old `haskoin-node` package now renamed to `old-haskoin-node` and deprecated.

### Removed

- Removed Old Haskoin Node package completely.
- Removed Stylish Haskell configuration file.
- Remvoed `haskoin-core` and `haskoin-wallet` packages from this repository.
