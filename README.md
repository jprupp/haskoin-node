# Haskoin Node

[![CI](https://github.com/jprupp/haskoin-node/actions/workflows/ci.yml/badge.svg)](https://github.com/jprupp/haskoin-node/actions/workflows/ci.yml)
[![Hackage](https://img.shields.io/hackage/v/haskoin-node.svg)](https://hackage.haskell.org/package/haskoin-node)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/jprupp/haskoin-node/blob/master/LICENSE)

Haskoin Node is a peer-to-peer networking library for Bitcoin (BTC) and Bitcoin
Cash (BCH), written in Haskell. It connects to the network, keeps a pool of
healthy peers, and syncs block headers into a [RocksDB](https://rocksdb.org)
database.

It does not download or validate blocks and transactions by itself. It
publishes everything that happens as events, and gives you the peers to ask for
the data you need. It is the networking layer of
[Haskoin Store](https://github.com/jprupp/haskoin-store).

- [API documentation](https://hackage.haskell.org/package/haskoin-node)
- [Changelog](https://github.com/jprupp/haskoin-node/blob/master/CHANGELOG.md)
- [Report a bug](https://github.com/jprupp/haskoin-node/issues)

## Contents

- [Why Haskoin Node](#why-haskoin-node)
- [Design principles](#design-principles)
- [Features](#features)
- [Installation](#installation)
- [Quick start](#quick-start)
- [Tutorial: a block watcher](#tutorial-a-block-watcher)
- [Concepts](#concepts)
- [Usage guide](#usage-guide)
- [Configuration](#configuration)
- [Module overview](#module-overview)
- [Security notes](#security-notes)
- [Development](#development)
- [Related projects](#related-projects)
- [License](#license)

## Why Haskoin Node

A program that wants Bitcoin data has two usual options. It can run a full node
such as Bitcoin Core next to it and talk to its RPC interface, which means
operating a second large piece of software. Or it can speak the peer-to-peer
protocol itself, which means solving the same problems every node solves:
finding peers, keeping good ones, dropping bad ones, parsing untrusted
messages safely, and following the header chain through reorganisations.

Haskoin Node solves those problems once, as a library. It gives a Haskell
program a direct, well-behaved presence on the network, and stops there: what
to download, what to validate and what to store is up to the program. It is
the networking layer of [Haskoin Store](https://github.com/jprupp/haskoin-store),
which indexes the whole Bitcoin and Bitcoin Cash block chains this way without
a full node.

## Design principles

- **Do one job.** Keep connected and keep the header chain current. Blocks,
  transactions, validation and storage of anything but headers belong to the
  application, because every application wants something different.
- **Headers are the source of truth.** Headers are small (80 bytes) and carry
  the proof of work. With them, the node knows which chain is real without
  downloading blocks, and can tell the application which blocks to fetch.
- **Tell, don't ask.** Everything the node learns becomes an event on a
  publisher. The application subscribes and reacts; the node never needs to know
  who is listening.
- **Peers are strangers.** Message sizes are checked before payloads are read,
  a payload costs time linear in its size however it is split, anything
  invalid ends the connection, a block must hold the transactions its header
  commits to, relayed addresses are filtered and spread over network groups,
  and the node reads a peer only as fast as it handles its messages. Your
  subscribers are not throttled: one that falls behind holds memory.
- **Prefer good peers, but keep moving.** Peers are ranked by measured latency
  so the fastest are used first, and every connection is eventually replaced so
  the node never depends on the same few peers forever.
- **Small, isolated components.** The peer manager, the header chain and each
  connection are separate [NQE](https://github.com/jprupp/nqe) processes with
  their own state. One misbehaving peer dies alone.
- **Explicit protocol states.** What the node expects from each peer, during the
  handshake, while syncing headers and while receiving requested data, is
  written down as a pure state machine. A message that does not fit the current
  state is refused instead of handled by accident, and every rule is tested
  without a network.
- **Races ruled out by construction.** Every concurrent protocol, from the
  threads of one connection to the routing of events, is a pure state
  machine; the threads only carry out what it decides. Each piece of state has
  one owner, or changes in one STM transaction per decision, or keeps its
  order through a single queue. [docs/concurrency.md](docs/concurrency.md)
  says which, protocol by protocol.
- **The rules of the other node, not guesses.** Bitcoin Core and Bitcoin
  Cash Node decide what a peer may send, and much of it is in no BIP. Every
  message to a peer is first judged by a model of the node at the other end,
  the state machines that haskoin-core translates from the source of both
  nodes. A message that the node would punish is not sent, and the log cites
  the upstream line of the rule. See [What a peer allows](#what-a-peer-allows).
- **Plain `IO`.** Every function runs in `IO`, with no monad transformers and
  no `MonadIO` or `MonadUnliftIO` constraints. Types say exactly what runs, GHC
  has nothing to specialise, and long-running loops cannot leak through an
  unspecialised dictionary. From your own monad, call the node with `liftIO`.
- **Keep moving.** Every hint that a peer has blocks the node lacks makes it
  ask that peer for headers, at once even while another peer syncs, and a
  quiet period makes it ask every peer, so a missed announcement cannot leave
  the chain behind. A syncing peer loses its turn when it sends nothing new,
  and when it runs past the deadline that Bitcoin Core gives its initial
  headers sync.

## Features

| Area            | What you get                                                                                   |
| --------------- | ---------------------------------------------------------------------------------------------- |
| Networks        | Every network of haskoin-core: Bitcoin and Bitcoin Cash mainnet, testnets and regtest           |
| Peer discovery  | DNS seeds and addresses relayed by peers, or a static list of peers                             |
| Peer management | Version handshake, ping-based latency, peers sorted by median ping, rotation after a maximum age, retry backoff and bans for bad addresses, random choice among learned addresses with one connection per network group; configured peers kept: never rotated, tried again within ten seconds for ever, with a slot kept for each while it is away |
| Header sync     | By the rules of the reference node: one peer at a time while the best header is more than a day old, every peer after that; on Bitcoin the two-phase low-work sync of Bitcoin Core, so that no chain below the anti-DoS work is stored; on Bitcoin Cash the scores and the finalization of Bitcoin Cash Node; connected to the chain with the most work, stored in RocksDB; blocks marked invalid by the application never followed again; new blocks followed whether peers announce them with headers or inventory, announcing peers asked at once, and peers polled after a quiet period |
| Events          | Best header changes, sync completion, peer connections and every message received              |
| Data requests   | Fetch blocks and transactions from a peer, with a timeout; every block checked against its header's Merkle root and witness commitment |
| Block download  | The blocks of the best header chain from every peer at once (`Haskoin.Node.Download`): in tip mode as the reference node does, in order, with compact blocks; in bulk mode handed over as they arrive, in any order, with as many requests per peer as its throughput justifies under a memory budget, quiet peers shed in seconds, and nothing asked again that the application has |
| Inbound peers   | Listeners on TCP addresses or Unix sockets, a number of inbound slots, and when they are full the eviction of Bitcoin Core 32.1 or Bitcoin Cash Node 29.2.0 to make room |
| Serving         | A peer that connects is served as the reference node of the network serves it, by that node's rules run as this node (`Haskoin.Node.Driver`): headers, blocks as the application stores them or without witness data, compact blocks (BIP 152), transactions, the mempool, announcements of new blocks and transactions, pings, fee filters; misbehaviour scored as that node scores it |
| Application     | One record of functions (`Application`) for everything the node asks of the program that uses it: block bytes, transactions, the tip, validation verdicts; an implementation in memory for tests |
| Protocol model  | Every outgoing message judged by a model of the node at the other end (Bitcoin Core 32.1 or Bitcoin Cash Node 29.2.0, from haskoin-core): what the node would punish is not sent, and a request it would drop fails at once |
| Protection      | Strict parsing, per-command size limits, linear-time reads, back-pressure, bounded address pool, explicit handshake states, connect timeout |

### What is not included

- No block or transaction validation, and no mempool. Haskoin Store does this
  on top of the events.
- The node validates nothing itself: an `Application` does, and the one that
  comes with the package keeps blocks in memory and checks no script.
- The block download (`Haskoin.Node.Download`) is started by the program,
  next to the node, and fetches only from the connections that the node
  opened.
  [docs/full-peer.md](docs/full-peer.md) has the whole list.
- No Bloom filters (BIP-37) or compact block filters (BIP-157).

## Installation

### System libraries

Haskoin Node needs [RocksDB](https://rocksdb.org) and
[libsecp256k1](https://github.com/bitcoin-core/secp256k1) 0.4.0 or later, with
its `ellswift` module (for BIP 324), and `pkg-config` to find them.

```sh
# Debian and Ubuntu
sudo apt-get install librocksdb-dev libsecp256k1-dev pkg-config

# Fedora
sudo dnf install rocksdb-devel libsecp256k1-devel pkgconf

# macOS with Homebrew
brew install rocksdb secp256k1 pkg-config

# Nix
nix-shell -p rocksdb secp256k1 pkg-config
```

Some distributions ship a libsecp256k1 below 0.4.0, such as Ubuntu 24.04
with 0.2.0. See the
[haskoin-core installation notes](https://github.com/jprupp/haskoin-core#system-library)
for how to build it.

### Check the libraries are found

```sh
pkg-config --modversion libsecp256k1   # 0.4.0 or later
ls /usr/include/rocksdb/c.h            # or $(brew --prefix)/include/rocksdb/c.h
```

### Compiler

It needs GHC 9.10 or later, as haskoin-core 4 does. It is built and tested
with the GHC of the Stackage nightly in `stack.yaml`.

### With Cabal

```cabal
build-depends:
    base
  , data-default
  , haskoin-core
  , haskoin-node
  , nqe
  , rocksdb-haskell-jprupp
```

You open the database with `rocksdb-haskell-jprupp` and create the event
publisher with `nqe`.

### With Stack

Recent Stackage nightly snapshots include Haskoin Node. With an older resolver,
add it and its dependencies to `stack.yaml`:

```yaml
extra-deps:
  - haskoin-node-2.8.0
  - haskoin-core-4.0.0
  - secp256k1-haskell-3.1.1
  - base16-2.0
  - rocksdb-haskell-jprupp-2.8.0
  - rocksdb-query-0.7.0
  - nqe-0.7.0
```

### Step by step with Stack

1. Install [Stack](https://docs.haskellstack.org/) and the libraries above.
2. Create a project:

   ```sh
   stack new node-demo simple
   cd node-demo
   ```

3. Add the packages listed under [With Cabal](#with-cabal) to `build-depends`
   in `node-demo.cabal`, plus `network`.
4. If your resolver is older than the packages, add the `extra-deps` shown
   under [With Stack](#with-stack) to `stack.yaml`.
5. Put the [quick start](#quick-start) program in `src/Main.hs` and run it:

   ```sh
   stack run
   ```

   Within a few seconds it has peers and starts printing header
   heights. A full header sync of Bitcoin usually takes minutes and on the
   order of a hundred megabytes of disk; it resumes where it stopped if you
   interrupt it.

## Quick start

This program connects to Bitcoin, syncs headers, and prints what happens:

```haskell
{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedRecordDot #-}

import Control.Monad (forever)
import Data.Default (def)
import Database.RocksDB (Config (..), withDB)
import Haskoin (BlockNode (..), NetworkAddress (..), btc, inetHostAddress)
import Haskoin.Node
import NQE (receive, withPublisher, withSubscription)

main :: IO ()
main =
  withLogger LevelInfo $ \logger ->
    withDB "/tmp/haskoin-node" def {createIfMissing = True} $ \db ->
      withPublisher $ \pub ->
        withSubscription pub $ \events -> do
          let cfg =
                NodeConfig
                  { maxPeers = 8,
                    db = db,
                    cf = Nothing,
                    peers = [],
                    discover = True,
                    address = NetworkAddress 0 (inetHostAddress 0 0),
                    net = btc,
                    pub = pub,
                    timeout = 120,
                    maxPeerLife = 48 * 3600,
                    connect = withConnection,
                    logger = logger,
                    permissions = mempty,
                    listen = [],
                    maxInbound = 0,
                    v2Transport = True,
                    application = noApplication btc
                  }
          withNode cfg $ \_node -> forever $
            receive events >>= \case
              ChainEvent (ChainBestBlock bn) ->
                putStrLn ("Best header: " <> show bn.height)
              ChainEvent (ChainSynced _) ->
                putStrLn "Headers in sync"
              PeerEvent (PeerConnected p) ->
                putStrLn ("Connected: " <> show p)
              _ -> return ()
```

Subscribe to the publisher before calling `withNode`, as here, or you may miss
the first events.

Import from `Haskoin` by name, as here, or hide its `Chain`: haskoin-core 4
exports a type `Chain`, the family of a network (Bitcoin or Bitcoin Cash),
which clashes with the `Chain` process of `Haskoin.Node` when both modules
are imported whole. `import Haskoin hiding (Chain)` keeps the rest.

## Tutorial: a block watcher

This builds a program that prints every new Bitcoin block with its number of
transactions. It shows the intended division of labour: the node follows
headers and tells you about them, and you fetch what you need.

### 1. Wait until the headers are synced

At start-up the node downloads hundreds of thousands of headers, each one a
`ChainBestBlock` event. Reacting to each of those would mean fetching every
historical block. Wait for `ChainSynced` first:

```haskell
waitSynced :: Inbox NodeEvent -> IO ()
waitSynced events =
  receive events >>= \case
    ChainEvent (ChainSynced _) -> return ()
    _ -> waitSynced events
```

### 2. React to new best headers

After that, each `ChainBestBlock` is a new block at the tip, or the new tip
after a reorganisation:

```haskell
watch :: Network -> Node -> Inbox NodeEvent -> IO ()
watch net node events = forever $
  receive events >>= \case
    ChainEvent (ChainBestBlock bn) -> fetch net node bn
    _ -> return ()
```

### 3. Fetch the block from the fastest peer

`getPeers` lists online peers, fastest first. Ask one, and try the next if it
fails or times out:

```haskell
fetch :: Network -> Node -> BlockNode -> IO ()
fetch net node bn = getPeers node.peerMgr >>= go
  where
    hash = headerHash bn.header
    go [] = putStrLn ("No peer could send block " <> show bn.height)
    go (op : ops) =
      getBlocks net 30 op.mailbox [hash] >>= \case
        Just [b] ->
          putStrLn (show bn.height <> ": " <> show (length b.txs) <> " transactions")
        _ -> go ops
```

### 4. Put it together

Use the configuration from the [quick start](#quick-start), and run the watcher
inside `withNode`. Besides the imports of the quick start, the watcher needs
`Block (..)`, `Network` and `headerHash` from `Haskoin`, and `Inbox` from `NQE`:

```haskell
withNode cfg $ \node -> do
  waitSynced events
  watch btc node events
```

### What the node did for you

While this runs, the node keeps eight connections, measures and ranks them,
drops silent or misbehaving peers and finds replacements, stores headers so a
restart is quick, and switches to a heavier chain if one appears. The watcher is
only twenty lines because none of that is its concern.

## Concepts

### Components

`withNode` starts two processes, built with [NQE](https://github.com/jprupp/nqe):

- The **peer manager** (`Haskoin.Node.PeerMgr`) finds peer addresses, connects
  to them, does the version handshake, pings them, and drops those that are slow,
  silent, misbehaving or too old. Configured peers are tried first; learned
  addresses are picked at random, at most one per network group. An address
  whose connection failed is tried again later each time, and one whose peer
  misbehaved waits a day.
- The **chain** (`Haskoin.Node.Chain`) asks one peer at a time for headers
  while its best header is more than a day old, and every peer after that,
  takes them as the reference node of the network does (on Bitcoin, nothing
  of a chain below the anti-DoS work is stored), follows the chain with the
  most work that the application has not marked invalid, and stores the
  headers in RocksDB. It asks a peer for headers whenever the peer
  announces blocks it does not know, with headers or with inventory, at once if
  another peer holds the turn, and asks every peer when it has heard nothing
  for `timeout` seconds. A turn ends when the peer has nothing more, sends a
  full batch with nothing new, or runs past its deadline.

The rules for talking to peers are pure state machines, each in its own module:

| Module                           | Rules                                                          |
| -------------------------------- | -------------------------------------------------------------- |
| `Haskoin.Node.PeerMgr.Lifecycle` | Life of a connection: handshake, pings, timers, disconnection  |
| `Haskoin.Node.PeerMgr.Handshake` | The version handshake, the first stage of a connection         |
| `Haskoin.Node.PeerMgr.Addresses` | Which address to try next, and when to retry one               |
| `Haskoin.Node.Chain.Sync`        | Which peer to ask for headers, and when headers count as synced |
| `Haskoin.Node.Chain.Receive`     | What to do with a `headers` message, by the rules of the reference node |
| `Haskoin.Node.Chain.HeadersSync` | The two passes over a chain below the anti-DoS work (Bitcoin Core) |
| `Haskoin.Node.Peer.Request`      | Receiving requested blocks and transactions                    |
| `Haskoin.Node.Peer.Lock`         | Who may hold a peer for a long conversation                    |
| `Haskoin.Node.Router`            | The order of each peer's events: announced before its messages |

The processes store the state and carry out what a transition says. Time is an
input to the transitions, so every timing rule is tested without waiting.
[docs/concurrency.md](docs/concurrency.md) has, for every thread, what it owns
and why no two threads get in each other's way.

`Haskoin.Node.Block` is a pure check of another kind: whether the
transactions of a block are the ones its header commits to. Every block a peer
sends passes through it.

Each peer connection is its own process (`Haskoin.Node.Peer`), run by a
supervisor inside the peer manager.

### Events

Everything is published to the `Publisher NodeEvent` in the configuration:

| Event                                   | When                                                    |
| --------------------------------------- | ------------------------------------------------------- |
| `ChainEvent (ChainBestBlock node)`      | The best header changed, including on start             |
| `ChainEvent (ChainSynced node)`         | Headers caught up with the network (once)               |
| `ChainEvent (ChainInvalidated node)`    | The application marked a block invalid: it and its descendants are out |
| `ChainEvent (ChainReconsidered node)`   | Marks were taken off a block, its ancestors and descendants |
| `PeerEvent (PeerConnected peer)`        | A peer finished the handshake                           |
| `PeerEvent (PeerDisconnected peer)`     | An online peer went away                                |
| `PeerEvent (PeerMessage peer msg)`      | An online peer sent a message: `MInv`, `MBlock`, `MTx` and so on |

Messages are published only from peers that are online, except `version` and
`verack`, which are the handshake itself. For each peer, `PeerConnected` comes
before any other message of the peer, and `PeerDisconnected` after all of
them, even when the peer sends right behind its handshake: the node holds such
messages until the announcement has gone out (`Haskoin.Node.Router`). A block in an `MBlock` message has
passed `blockMutation`: its transactions hash to the Merkle root of its header,
and its witness data matches its coinbase when the node knows its parent.
Nothing else about it is checked, and a transaction in an `MTx` message is not
checked at all.
While `Haskoin.Node.Download` runs, the blocks, compact blocks and `blocktxn`
of the connections that the node opened go to it and are not published; see
[Downloading the chain](#downloading-the-chain).

"In sync" means the best header is less than two hours old, has at least the
minimum chain work of the network, and no peer is left to sync from.

### Back-pressure

A peer may have at most 16 messages published and not yet handled by the node.
Past that, the node stops reading its socket, so a fast peer fills its own TCP
window instead of the node's memory. A header or inventory message counts as
handled once the chain has dealt with it, and reaches your subscriber then. The
node hands it to the chain and goes on with the messages of the other peers, so
a peer that is still delivering blocks is never held up by the headers that
another peer sent. The node does not wait for your
subscriber, though: a subscription is an unbounded queue, and one that falls
behind holds every event it has not read. Keep reading events, and hand slow
work to another thread.

### Database layout

Headers are stored in the column family you configure, or the default one:

| Key prefix | Value                         |
| ---------- | ----------------------------- |
| `0x90`     | header (`BlockNode`) by hash  |
| `0x91`     | best header                   |
| `0x92`     | data version                  |
| `0x93`     | block marked invalid, by hash |
| `0x94`     | tip of the tree of headers    |

You can keep your own data in the same database, as Haskoin Store does, as long
as your keys do not start with these bytes. `Haskoin.Node.Chain.Database` has
the code.

## Usage guide

### Picking a peer and requesting data

```haskell
ps <- getPeers node.peerMgr -- online peers, fastest first
case ps of
  op : _ -> do
    let p = op.mailbox
    mblocks <- getBlocks btc 30 p [blockHash] -- Maybe [Block]
    mtxs <- getTxs btc 30 p [txHash] -- Maybe [Tx]
    sendMessage MMempool p
  [] -> return ()
```

`getBlocks`, `getTxs` and `getData` return `Nothing` if the peer does not send
everything, in order, before the timeout in seconds. Unrelated messages that the
peer sends in between are ignored. If the peer disconnects, they return
`Nothing` at once. Requests on one peer run one after the other, and the
timeout counts the wait: two at once would take each other's blocks for their
own. The late answers of a request that timed out do not disturb the next one.
`pingPeer` measures a round trip, and gives `False` at once if the peer
disconnects.

A block that `getBlocks` returns holds the transactions its header commits to.
A peer that sends another block under the requested header is disconnected,
and the request gives `Nothing`. The transactions are not
validated otherwise. A transaction from `getTxs` is matched by its id, which
does not cover its witness, so treat its witness data as unauthenticated until
you find the transaction in a block.

`getPeers` leaves out peers that are being disconnected, even before their
connection closes. `killPeer` closes a connection at once, without sending the
messages still queued for it, even when the peer has stopped reading.

For a conversation that spans many messages, such as downloading a long run of
blocks, reserve the peer first so that no other task uses it at the same time.
The header chain does the same while it syncs. Only the owner that reserved a
peer can release it:

```haskell
owner <- newOwner "downloader"
reserved <- reservePeer owner p
when reserved $ do
  -- ... long conversation with p ...
  void (releasePeer owner p)
```

`setBusy` and `setFree` still work, but are deprecated: they act for a single
owner shared by all their callers.

### Querying headers

```haskell
best <- chainGetBest node.chain
mnode <- chainGetBlock node.chain someHash
isMain <- chainBlockMain node.chain someHash
mfork <- chainGetSplitBlock node.chain nodeA nodeB
parents <- chainGetParents node.chain height top
synced <- chainIsSynced node.chain
```

`chainGetSplitBlock` gives `Nothing` only when the two nodes share no
block, which two nodes of one database never do. It and `chainGetAncestor`
raise an error when the database lacks an ancestor of a node: the node
writes a header only with its parent and deletes none while it runs, so for
a node of its own database this means the database is corrupt. A program
that holds a node from elsewhere, which the database may not have, calls
`chainGetAncestorEither`, which answers `Left` instead. `chainRunHeaders`
runs the header functions of haskoin-core, such as `getAncestor`, against
the database of the chain.

`chainGetBest` reads memory, not the database: every step of every
connection asks for it. The chain process keeps the best header there as it
stores it. A run of `chainRunHeaders` may write a best header, as
`connectBlocks` does, and so reads it again from the database when it ends.

### Invalid blocks and the tips of the chain

The node checks headers, not blocks. When the application finds a block
invalid, it tells the chain, which never follows that block or anything built
on it again, and moves its best header to the best chain without it:

```haskell
marked <- chainMarkInvalid node.chain badHash   -- False for genesis or an unknown block
bad <- chainIsInvalid node.chain someHash       -- marked, or built on a marked block
tips <- chainTips node.chain                    -- every branch, with its valid part
_ <- chainReconsider node.chain badHash         -- take the marks off again
nodeNewTip node newHeaders                      -- the application's tip moved
```

The mark is kept in the database. The chain publishes `ChainBestBlock` first
if the best header moved, then `ChainInvalidated`, so that a downloader can
drop its requests for the blocks of the marked branch. A peer that later
sends a header on the marked block is judged as the reference node judges it:
Bitcoin Core disconnects it; Bitcoin Cash Node charges 100 for a new header on
it (`bad-prevblk`) and disconnects an outbound peer that sends the marked
header itself. `chainTips` gives each tip of the tree of headers with the best
header of its branch that no mark covers, so that after a mark the next best
branch is known without waiting for a peer. A block that a peer sends with
transactions that are not those of its header is not marked: it proves
nothing about the block of that header (see [Security notes](#security-notes)).

The tip of the application matters to the chain: the work that Bitcoin Core
asks of a new chain counts from it, and Bitcoin Cash Node finalizes blocks
ten below it. `withNode` reads `tip` of the application when it starts, and
`nodeNewTip` tells the chain when it moves. An application that validates
blocks takes the header chain as the chain to validate: to check scripts only
near the tip, it compares the height of a block with that of the best header
(`ChainBestBlock`), which never includes a marked block.

### Static peers

```haskell
cfg {peers = ["node1.example.com", "10.0.0.5:8333", "[2001:db8::1]:8333"], discover = False}
```

A peer without a port uses the default port of the network.

Addresses from DNS seeds must be public, like relayed addresses. On regtest the
seed of haskoin-core is `localhost`, which is not, so list local peers in
`peers` instead of relying on discovery.

### Custom connections

`connect` decides how to open a connection. `withConnection` opens a plain TCP
socket, or a Unix socket for a peer written `unix:PATH`, and gives up if it
does not open within five seconds (`connectTimeout`, as in Bitcoin Core).
Replace it to go through a proxy, or to plug in scripted peers in tests, as the
test suite does.

### Peers on Unix sockets

A peer in `peers` can be a Unix socket, written `unix:PATH`, as Bitcoin Core
writes the socket of a proxy. Neither Bitcoin Core nor Bitcoin Cash Node
listens on a Unix socket, so something joins the socket to a node: socat, or
the bridge of a test that runs its node in a container, such as
[podman-test](https://github.com/jprupp/podman-test). Tests that run at once
then reach their nodes through sockets of their own, with no port of the
machine taken. The version message gives such a peer the zero address, as
Bitcoin Core does when it does not know one. A peer or a DNS seed can never
give the node a Unix address: relayed addresses are IPv4 or IPv6.

### What a peer allows

Bitcoin Core and Bitcoin Cash Node punish a peer for things that no BIP
mentions. Ask either for its mempool without being whitelisted, and unless
it offers Bloom filters it closes the connection. haskoin-core translates
both nodes into pure state machines (`Haskoin.Network.Protocol`), and every
peer runs one, as a model of the node at the other end
(`Haskoin.Node.Peer.Remote`). Each message is judged on its way out:

- `Allowed`: the node takes it, and answers it if it is a request.
- `Unanswered`: the node drops it without a word. `getData`, `getBlocks` and
  `getTxs` give `Nothing` at once rather than wait for their timeout.
- `Refused`: the node would add to this node's ban score (`BanScore`, on
  Bitcoin Cash Node only), discourage it (`Discouraged`), ban it (`Banned`),
  or close the connection (`Disconnects`). The peer process does not send it, and
  logs a warning with the reason and the upstream line, such as
  `not sending cmd "mempool": the node would disconnect (ProtocolViolation):
  mempool request with bloom filters disabled (src/net_processing.cpp:5195)`.

To ask before sending, use `judgeMessage`:

```haskell
judgeMessage peer MMempool >>= \case
  Allowed -> MMempool `sendMessage` peer
  verdict -> putStrLn ("Not asking: " <> T.unpack (judgementText verdict))
```

The model learns the options of the node from its version message: whether
it offers Bloom filters, whether it is pruned, whether it relays
transactions. What the node does not say is which permissions it gave this
node with `-whitelist` or `-whitebind`. If you run the nodes of `peers`, say
it in `permissions`:

```haskell
cfg {peers = ["127.0.0.1:8335"], permissions = grants (Set.fromList [PermMempool, PermNoBan])}
```

The permissions apply to the configured peers only, since a peer found
through discovery has granted none.

`permissions` is a `Grants`: a set of permissions for Bitcoin Core (`core`)
and one for Bitcoin Cash Node (`bchn`), and the model of a peer takes the one
of the node of the network. haskoin-core types a permission for its node, so
that `PermDownload`, which only Bitcoin Core has, cannot be granted by Bitcoin
Cash Node. `grants` gives the same set to both, for the permissions that both
nodes have; write the record to grant one that only one node has, as in
`mempty {core = Set.singleton PermDownload}`.

The model knows the protocol exactly and the chain of the node only as well
as this node does. It takes the node to have every block it is asked for, so
it never fails a request on a guess that the node lacks a block. It also
does not refuse a message over a disconnection that depends on the state of
the node, such as an upload limit it reached. The haskoin-core report
[`doc/protocol`](https://github.com/jprupp/haskoin-core/tree/master/doc/protocol)
describes the rules of both nodes in prose.

### Logging

`withLogger level` logs to standard error, one line per message, such as
`[Info#Chain] Best block header at height 870000`. Build a `Logger` with your
own `push` function to log elsewhere.

| Level | What it is for |
| --- | --- |
| Debug | Everything: each peer that connects or leaves, each message |
| Info | Milestones: the best block, headers in sync, peers again after none |
| Warn | Something unusual that the node dealt with: a misbehaving peer, no peers left |
| Error | Something wrong with this node. Nothing that a peer does is an error |

An alert on errors is then an alert about the node, not about the network.

### Accepting connections

```haskell
import Haskoin.Node.Eviction (connectionLimits)
import Network.Socket (SockAddr (..), tupleToHostAddress)

cfg
  { listen = [listenOn (SockAddrInet 8333 (tupleToHostAddress (0, 0, 0, 0)))],
    maxInbound = (connectionLimits 125).inboundSlots
  }
```

Each `Listener` of `listen` hands the node the connections it accepts.
`listenOn` makes one from a TCP address or from the path of a Unix socket; a
listener is only a function, so a transport that wraps a socket, or a queue of
scripted connections in a test, is one too. With no listener the node accepts
nothing, as before.

A peer that connects is not sent anything before its version arrives; then it
gets the version of the node and its verack. It is not asked for any service,
and its `OnlinePeer` has `inbound` set. Such a peer may be a wallet that
serves nothing: its version says what it offers, and the header sync only
uses it if it says it serves the chain.

`maxInbound` is the number of inbound slots, next to the `maxPeers` that the
node connects to. `connectionLimits` (`Haskoin.Node.Eviction`) gives the
number that the reference nodes have for a `-maxconnections`: 114 of the
default 125. When the slots are full, a new peer takes the place of the one
that `selectNodeToEvict` picks, which is the selection of the reference node
of the network, ported with its tests: peers are protected for their network
group, their ping time, their uptime and the network they come through, and
the peer to go is the youngest of the network group with the most peers. When
every peer is protected the newcomer is turned away.

### Serving peers

A peer that connects to the node is run by the protocol machine of the
reference node of the network, from haskoin-core, as this node: what the
node sends it, and when, is what Bitcoin Core or Bitcoin Cash Node would
send. The machine needs answers that only the program has, and takes them
from the `application` of the configuration, a record of functions:

```haskell
import Haskoin.Node.Application.Memory

main = do
  mem <- newMemory btcRegTest
  let cfg' = cfg {listen = [listenOn addr], maxInbound = 114, application = memoryApplication mem}
  withNode cfg' $ \node -> do
    -- a block of the program's own: its header, then the block, then the news
    _ <- nodeAddHeaders node [block.header]
    _ <- memoryAddBlock mem block
    nodeNewTip node [block.header]
```

| Field of `Application` | The node asks                                              |
| ---------------------- | ---------------------------------------------------------- |
| `serves`               | which service bits are honestly served; it advertises no more |
| `tip`, `initialBlockDownload` | the tip of the validated chain, and whether it is catching up |
| `blockStatus`, `blockBytes` | what the application has of a block, and its bytes as stored |
| `acceptBlock`, `acceptTx` | to validate and keep what a peer sent, with the verdict of the reference node |
| `transaction`, `knownTx`, `mempool`, `feeRate`, `minFeeRate` | the mempool |
| `compactBlock`, `reconstruct`, `complete` | compact blocks; `Haskoin.Node.Compact` has the functions |

`noApplication` serves nothing, and is the node of earlier releases. It
says it has every block, so that the machine of a connection fetches none by
itself and asks no peer for compact blocks: the program asks a peer for the
blocks it wants (`getBlocks`).
`memoryApplication` keeps blocks and transactions in memory and validates
nothing: it is for tests. The program tells the node what changed with
`nodeAddHeaders`, `nodeNewTip` and `nodeTxAccepted`. A block is sent to a peer
that asks for it with its witness data as the bytes that `blockBytes` gave,
without being parsed.

### Downloading the chain

`Haskoin.Node.Download` fetches the blocks of the best header chain from
every peer that the node connected to, and hands them to the program. It
has two modes, and the program switches between them:

- **Bulk**, to catch up: each block goes to the `store` function the
  moment it arrives, with its height and the bytes the peer sent, in any
  order. The program writes those bytes to its own files as they are, and
  indexes the block later.
- **Tip**, once the program is close to the best header: blocks go to the
  `acceptBlock` of the application in the order of the chain, as the
  reference node connects them, and new blocks come as compact blocks.

```haskell
import Haskoin.Node.Download

download ::
  NodeConfig ->
  Node ->
  ApplicationFor ->
  (BlockHeight -> Block -> ByteString -> IO ()) ->
  IO ()
download cfg node app keep =
  withDownloader dcfg $ \dl -> do
    -- ... wait until the program is within a few blocks of the best header
    setMode dl Tip
    forever (threadDelay 1000000)
  where
    dcfg =
      DownloadConfig
        { node = node,
          events = cfg.pub,
          net = cfg.net,
          application = app,
          store = keep,
          workers = 0,
          downloadParams = params cfg.net,
          startMode = Bulk,
          logger = cfg.logger
        }
```

When it starts, it asks the application which blocks it already has
(`blockStatus`), and asks the peers only for the others, so a restart picks
up where the last run stopped. [docs/block-download.md](docs/block-download.md)
says what the reference nodes do, what bulk mode does differently, why that
is safe and polite, and the limits of each mode.

A program that downloads should be built with `-threaded`; the default
settings of the runtime are fine for it. The section "Measured" of that
document gives the blocks a second from one to six peers, and the option
that gives back most of the CPU time of the collector (`+RTS -A16m -qn4`,
an allocation area of 16 MB for each capability).

## Configuration

| Field         | Meaning                                                                   |
| ------------- | ------------------------------------------------------------------------- |
| `maxPeers`    | Maximum number of peers to connect to                                     |
| `db`          | RocksDB handle for the headers                                            |
| `cf`          | Column family for the headers, or `Nothing` for the default one           |
| `peers`       | Static peers, as `host`, `host:port`, `[ipv6]:port` or `unix:PATH`        |
| `discover`    | Use DNS seeds and addresses relayed by peers                              |
| `address`     | This node's address, sent in version messages                             |
| `net`         | Network constants from haskoin-core (`btc`, `bch`, `btcTest`, ...)        |
| `pub`         | Publisher that receives every `NodeEvent`                                 |
| `timeout`     | Seconds of silence, without a pong, or without completing the handshake, before a peer is dropped; also how long the syncing peer may take to send headers, and the quiet period after which every peer is asked for headers |
| `maxPeerLife` | Seconds after which a peer is dropped, so that connections rotate. Not the peers of `peers`: a configured peer is kept |
| `connect`     | How to open a connection; usually `withConnection`                        |
| `logger`      | Where to log; see `withLogger`                                            |
| `listen`      | Where to accept connections from other nodes: a `Listener` for each address, as `listenOn` makes; none, and the node accepts no connection |
| `maxInbound`  | Inbound slots, next to `maxPeers`; when they are full a new peer evicts one or is turned away; see [Accepting connections](#accepting-connections) |
| `v2Transport` | On Bitcoin, the encrypted transport of BIP 324 both ways, tried first on the connections the node opens, with `NODE_P2P_V2` in its services; ignored on Bitcoin Cash |
| `application` | What the node asks of the program to serve its peers; `noApplication net` to serve nothing; see [Serving peers](#serving-peers) |
| `permissions` | Permissions that the nodes of `peers` grant this node with `-whitelist` or `-whitebind`, for each node, such as `grants (Set.singleton PermMempool)`; see [What a peer allows](#what-a-peer-allows) |

## Module overview

`Haskoin.Node` re-exports everything a program needs:

| Part           | Contents                                                                    |
| -------------- | --------------------------------------------------------------------------- |
| Node           | `NodeConfig`, `NodeEvent`, `Node`, `withNode`, `withConnection`, `Listener`, `listenOn`, `nodeAddHeaders`, `nodeNewTip`, `nodeTxAccepted` |
| Application    | `Application`, `ApplicationFor`, `noApplication`, `nullApplication`, `servedServices` |
| Peers          | `Peer`, `PeerEvent`, `PeerException`, `sendMessage`, `judgeMessage`, `getBlocks`, `getTxs`, `getData`, `pingPeer`, `killPeer`, `newOwner`, `reservePeer`, `releasePeer`, `newPeer` |
| Models of peers | `Judgement`, `Punishment`, `judgementText`, `expectsReject`, `Grants`, `grants`, `grantsFor`, `Permission`, `Permissions` |
| Blocks         | `blockMutation`, `BlockMutation`, `witnessCheck`, `WitnessCheck`, `segWitHeight` |
| Peer manager   | `PeerMgr`, `OnlinePeer`, `PeerState`, `Stage`, `DisconnectReason`, `getPeers`, `getOnlinePeer`, `peerMgrBan`, `toSockAddr`, `isRoutable` |
| Chain          | `Chain`, `ChainEvent`, `chainGetBest`, `chainGetBlock`, `chainGetAncestor`, `chainGetAncestorEither`, `chainGetParents`, `chainGetSplitBlock`, `chainBlockMain`, `chainIsSynced`, `chainHasHeaders`, `chainRunHeaders`, `chainMarkInvalid`, `chainReconsider`, `chainIsInvalid`, `chainTips`, `ChainTip`, `chainNewTip`, `chainActiveTip`, `chainFinalized` |
| Logging        | `Logger`, `LogLevel`, `withLogger`, `withSource`, `logDebug` ... `logError`  |

The lower-level functions that feed messages to the peer manager and the chain
are exported too, for programs that wire the components themselves.

Every module is exposed and can be imported on its own:

| Module                           | Purpose                                                     |
| -------------------------------- | ----------------------------------------------------------- |
| `Haskoin.Node.Peer`              | The process that talks to one peer, and data requests       |
| `Haskoin.Node.Peer.Request`      | State machine for receiving requested blocks and transactions |
| `Haskoin.Node.Peer.Remote`       | The model of the node at the other end, which judges each message sent to it |
| `Haskoin.Node.Peer.Lock`         | State machine for reserving a peer                          |
| `Haskoin.Node.Router`            | State machine for the order of each peer's events           |
| `Haskoin.Node.Block`             | Whether a block holds the transactions its header commits to |
| `Haskoin.Node.PeerMgr`           | Finds, connects, ranks and drops peers                      |
| `Haskoin.Node.PeerMgr.Lifecycle` | State machine for the life of a connection                  |
| `Haskoin.Node.PeerMgr.Handshake` | State machine for the version handshake                     |
| `Haskoin.Node.PeerMgr.Addresses` | State machine for the book of the configured peers          |
| `Haskoin.Node.PeerMgr.AddrMan`   | The address manager of the reference nodes in the peer manager, and its outbound choices |
| `Haskoin.Node.Chain`             | Keeps the header chain in sync                              |
| `Haskoin.Node.Chain.Sync`        | State machine that decides which peer to ask for headers, and when the chain is synced |
| `Haskoin.Node.Chain.Database`    | Storage of headers in RocksDB, with the marks and the tips  |
| `Haskoin.Node.Chain.HeadersSync` | The two-phase headers sync of Bitcoin Core, as a pure machine |
| `Haskoin.Node.Chain.Receive`     | What the node does with a `headers` message, by the rules of the reference node |
| `Haskoin.Node.Chain.Finalization` | The automatic finalization of Bitcoin Cash Node           |
| `Haskoin.Node.Address`           | Parsing peer addresses, network groups, opening and accepting connections |
| `Haskoin.Node.Transport`         | The encrypted transport of BIP 324 in front of a connection  |
| `Haskoin.Node.Application`       | Everything the node asks of the program that uses it, in one record |
| `Haskoin.Node.Application.Memory` | An application in memory, for tests                        |
| `Haskoin.Node.Driver`            | Runs the protocol machine of the reference node as this node, on one connection |
| `Haskoin.Node.Compact`           | SipHash, short ids, making and rebuilding compact blocks    |
| `Haskoin.Node.Download`          | Downloads the blocks of the best chain from every peer, in bulk or at the tip |
| `Haskoin.Node.Download.Machine`  | State machine that decides which block to ask of which peer, and when to drop a peer |
| `Haskoin.Node.Eviction`          | The inbound slots of a node, and which inbound peer makes room when they are full |
| `Haskoin.Node.Logger`            | Logging                                                     |

## Security notes

- Every message header is checked before its payload is read. The payload limit
  is the `maxPayloadSize` of the command on the network: 4,000,000 bytes on
  Bitcoin, and on Bitcoin Cash 2 MiB for everything but block messages.
- Reading a payload costs time and memory linear in its size, however small
  the pieces it arrives in.
- List messages are refused as soon as their count is over the limit, such as
  2000 headers, 1000 addresses, 50000 inventory entries or 101 locator hashes.
- A peer that sends anything invalid is disconnected, with a `PeerException`
  saying why.
- A peer that sends a block whose transactions are not the ones its header
  commits to is disconnected (`MutatedBlock`). The check is Bitcoin Core's
  `IsBlockMutated`: the Merkle root, a tree that repeats transactions
  (CVE-2012-2459), and, once SegWit is active at the block's height, the
  witness commitment. The header itself is not marked invalid. When the node
  does not know the parent of a block, its witness data is not checked.
- Messages from a peer that has not completed the handshake are not acted on
  or published, except the handshake messages.
- On Bitcoin, a peer that the node connects to must offer witness data
  (`NODE_WITNESS`) as well as the full chain, as Bitcoin Core requires of its
  outbound peers. A peer that connects to the node is asked for no service.
- Inbound peers are bounded by `maxInbound`. When the slots are full, the peer
  that makes room is chosen as the reference node of the network chooses it
  (`Haskoin.Node.Eviction`), so that an attacker who fills the slots cannot
  push out the peers that are hard to imitate.
- Every peer is judged by the rules of the reference node, run as this
  node: Bitcoin Core discourages and drops a peer at its first offence,
  Bitcoin Cash Node keeps a score and does so at 100. A discouraged host is
  turned away while it would take the last inbound slot, and is the first to
  be evicted; a banned one is turned away. The reference nodes ban only on
  the word of their operator, and so does this one (`peerMgrBan`); the bans
  are kept in the database and outlive the node, the discouraged hosts are
  forgotten when it stops.
- A payload with a wrong checksum does not end the connection by itself: the
  machine decides, as the reference node does. A payload that does not
  parse, a wrong magic or an oversized payload still does.
- A `getdata` is answered one block at a time, so a peer cannot make the node
  hold more than one block for it in memory.
- A connection of the node to its own listener is closed on both ends: the
  version that arrives carries a nonce of the node.
- A second version or verack is dropped, as the reference nodes drop it. A
  peer that does not complete the handshake within `timeout` seconds, even
  while sending other messages, is disconnected.
- A peer that sends invalid headers, or does not answer a request for headers in
  time, is never asked for headers again before it disconnects.
- A syncing peer whose full batch of headers brings nothing new loses its
  turn. One that is still syncing after 15 minutes plus 1 millisecond for each
  block expected since the best header is disconnected when another peer can
  take over, as Bitcoin Core does.
- Addresses relayed by peers and returned by DNS seeds are only used if they
  are public unicast addresses, so a peer or a resolver cannot make the node
  connect to services on its own host or network. Static peers are not checked.
- Learned addresses are picked at random, and at most one connection is open to
  each network group (a /16 of IPv4, a /32 of IPv6), so one operator cannot take
  every slot. Static peers are exempt.
- At most 4096 relayed addresses and 4096 seed addresses are kept, apart, so
  gossip cannot crowd out the seeds. When the room for one is full, a new
  address replaces one that has failed to connect.
- A connection that does not open within five seconds is given up.
- A peer that stops reading cannot keep its slot: a connection told to close
  closes at once, even with a write blocked, and the peer manager cancels the
  process of one still there `timeout` seconds later.
- An address whose connection fails waits twice as long after each failure
  before it is tried again, up to ten minutes. A relayed address whose peer
  broke the protocol is not tried again for a day. Static peers are never
  banned, and wait at most ten minutes.
- A header at the height of a checkpoint of the network must have its hash,
  and so must one at the height of its anchor of validation (`anchor` of the
  network in haskoin-core 4), which is pinned as a checkpoint. Once the best
  header is past one of them, no header at or below it is taken, so a reorg
  below it is refused. On regtest the anchor is the genesis block.
- Headers are not reported as synced until they have the minimum chain work of
  the network. Above that work, forks from far below the tip on a chain with
  less work are refused.
- On Bitcoin, no header of a chain is stored before the chain shows the
  anti-DoS work: the minimum chain work of the network, or the work of the
  tip of the application less 144 blocks, whichever is more. A full message
  of headers below it starts the two-phase sync of Bitcoin Core; see
  [The low-work headers attack](#the-low-work-headers-attack). On Bitcoin
  Cash, as in Bitcoin Cash Node, every valid header is stored: the
  checkpoints and the finalization of blocks ten below the tip of the
  application (after two hours) are the defence there.
- Each fault of a header is judged as the reference node judges it: Bitcoin
  Core disconnects; Bitcoin Cash Node charges its own score (50 for a proof
  of work that fails, 100 for wrong difficulty bits, 20 for headers that do
  not follow one another and for each tenth unconnected announcement in a
  row, 10 for an unconnected message too long to be an announcement) and
  disconnects at 100. The connections that the node opens are charged by
  the chain alone.

### The low-work headers attack

A header proves work, but on a chain of low difficulty that proof costs
almost nothing: the first blocks of Bitcoin were mined on ordinary computers.
An attacker can make millions of such headers, forking from the genesis
block, and feed them to a new node. If the node stored every valid header
it was given, it would fill its memory and its disk with a chain that is
worth nothing, and it cannot know that before it has seen the chain: the work
of a chain is the sum of the work of its headers.

Bitcoin Core solves this by looking at a chain twice, and the node does the
same (`Haskoin.Node.Chain.HeadersSync`). The first time, it keeps nothing but
the sum of the work and one secret bit for every few hundred headers. If the
peer stops before the sum is enough, or cheats on the rules of difficulty, the
sync ends and nothing was kept. If the sum reaches the work that the node
asks of any new chain, the node asks for the same headers again. This time
each header at a height that got a bit must give the same bit, which a peer
that does not know the secret cannot arrange for a different chain, and the
headers are stored only once thousands more have passed that check on top of
them. A peer that showed a real chain the first time cannot slip in a cheap
one the second. The memory that a sync costs is bounded whatever the peer
does: a bit per few hundred headers, at most as many as a chain could have
at the fastest pace the rules allow, and a buffer of some 15,000 headers.
- The node trusts the chain with the most work. It checks that a block holds
  the transactions its header commits to, but does not validate the block:
  check the transactions you get from peers before relying on them.

## Development

```sh
git clone https://github.com/jprupp/haskoin-node.git
cd haskoin-node

stack build                        # build the library
stack test                         # run the tests
stack haddock --no-haddock-deps    # build the API documentation
```

On NixOS, or with `stack --nix`, the `nix` section of `stack.yaml` provides
RocksDB and libsecp256k1.

These commands build the library as it is released, with optimisation. For
the time between two commits there is a faster loop: `haskell-dev`, from
[jprupp/tools](https://github.com/jprupp/tools), on your `PATH`.

```sh
haskell-dev build          # build without optimisation
haskell-dev test PeerMgr   # run the tests in several processes at once
haskell-dev docs           # build the documentation and check its comments
```

`haskell-dev test` runs every test, those against real nodes too, in about
50 seconds. `haskell-dev.toml` tells it which spec modules are slow, so that it shares them between the
test processes. Do not mix the two kinds of build in one folder: the flags
differ, so each switch compiles everything again. Never time code with
`haskell-dev`.

`package.yaml` is the source of the package description. Change it rather than
`haskoin-node.cabal`, which [hpack](https://github.com/sol/hpack) generates.

The package also builds with [Cabal](https://www.haskell.org/cabal)
(`cabal build`, `cabal test`).

The tests are one suite, `spec`, using [hspec](https://hspec.github.io/) and
[QuickCheck](https://hackage.haskell.org/package/QuickCheck), and
`stack test` runs all of them:

- The unit tests (`test/unit`) test the state machines with properties, and
  run the peer, peer manager, chain and node against peers scripted in
  memory, which break the rules as no real node does: wrong magic,
  oversized messages, forged blocks, a second `verack`. They need no
  Internet access, and name their peers by Unix sockets, never by a port.
  What an honest node does, the regtest tests show with real ones.
- The regtest tests (`Haskoin.Node.RegtestSpec`) run the node against
  [Bitcoin Core](https://bitcoincore.org) and
  [Bitcoin Cash Node](https://bitcoincashnode.org) in regression test mode. The
  nodes run in a [Podman](https://podman.io) container built from
  `test/regtest/Containerfile`, whose script `test/regtest/install-nodes.sh`
  installs the official release binaries on Ubuntu after checking their SHA-256
  hashes. The image is built the first time the tests run, which needs
  Internet access. The containers run through
  [podman-test](https://github.com/jprupp/podman-test), each in a pod with no
  network: the peer-to-peer port of each node is bridged to a Unix socket of
  the pod, and the node under test connects to it as the peer `unix:PATH`.
  So runs never collide, and no port of the machine is taken. A peer that
  hangs is a node stopped with `SIGSTOP`. A container may use 2 GiB of
  memory. The tests are skipped if Podman is missing, or if
  `HASKOIN_NODE_SKIP_REGTEST` or `PODMAN_TEST_SKIP` is set.

  ```sh
  stack test --ta '--match /Haskoin.Node.Regtest/'   # only these
  HASKOIN_NODE_SKIP_REGTEST=1 stack test               # all but these
  ```

Set `HASKOIN_TEST_LOG` to see the node's logs while tests run.

[docs/invariants.md](docs/invariants.md) lists what the node must never do,
module by module, and what enforces each rule: a type that cannot hold a bad
value, a property of the tests, or both.

CI builds and tests every change with the OS libraries and with
`stack --nix`, through the workflow that the packages of this family share in
[jprupp/tools](https://github.com/jprupp/tools), without the regtest tests,
and runs those in a job of its own. You can run its checks locally: `check-stack-paths`, from
jprupp/tools, fails if `stack.yaml` points at a package outside the
repository, which CI cannot build, and `scripts/install-system-libraries.sh`
installs the C libraries on Ubuntu.

### Contributing

Pull requests are welcome.

- Format the code with [Ormolu](https://github.com/tweag/ormolu):
  `haskell-format`, from [jprupp/tools](https://github.com/jprupp/tools).
- Add tests for the behaviour you change.
- Keep lines of code, including scripts, workflows and the examples in the
  documentation, shorter than 120 columns.
- Put multi-line scripts in their own files rather than embedding them in a
  workflow or a Containerfile.
- Describe the change under a new version in `CHANGELOG.md`. The file follows
  [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and versions follow
  [Semantic Versioning](https://semver.org/).

## Related projects

- [haskoin-core](https://github.com/jprupp/haskoin-core) has the Bitcoin data
  types and protocol that this library speaks.
- [haskoin-store](https://github.com/jprupp/haskoin-store) indexes blocks and
  transactions on top of this node and serves them over a REST API.
- [nqe](https://github.com/jprupp/nqe) provides the processes, supervisors and
  publishers.
- [rocksdb-query](https://github.com/jprupp/rocksdb-query) stores the headers.

## License

Haskoin Node is released under the
[MIT License](https://github.com/jprupp/haskoin-node/blob/master/LICENSE).
