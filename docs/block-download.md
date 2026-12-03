# Block download

A node that has the headers of the best chain knows which blocks exist. It
still has to fetch them: hundreds of thousands of them the first time, then
one every ten minutes. This document says, in plain language, how the
reference nodes do it, how Haskoin Node does it, where it does something
different and why that is safe, and what limits it keeps.

The code is in two modules. `Haskoin.Node.Download.Machine` decides: which
block to ask of which peer, when a peer is too slow, when a block is handed
over. It is a pure state machine, tested against a simulated network.
`Haskoin.Node.Download` is the thread that runs it: it tells the machine what
the node sees, and does what the machine says.

## What the reference nodes do

Bitcoin Core 32.1 and Bitcoin Cash Node 29.2.0 share the same design
(`net_processing.cpp`), with small differences listed at the end.

- **Headers first.** A block is asked for only once its header is known
  and is on a chain with enough work.
- **A window.** The node asks for blocks at most 1024 heights ahead of the
  last block that it has with all its ancestors
  (`BLOCK_DOWNLOAD_WINDOW`). Blocks arrive out of order, but the node can
  only validate them in order, so it keeps them in a band it can soon use.
- **Sixteen per peer.** At most 16 blocks are in flight from one peer
  (`MAX_BLOCKS_IN_TRANSIT_PER_PEER`), and no block is asked of two peers.
- **Lowest first.** Each peer is given the lowest blocks of the window that
  it has and that nobody has been asked for (`FindNextBlocksToDownload`).
- **Stalling.** When a peer has nothing to do because every block of the
  window is in flight, and the first of them is held by one peer, that peer
  holds everyone up. If it still has not delivered two seconds later, it is
  disconnected. Bitcoin Core then doubles the two seconds, up to 64, for the
  next one, in case its own link is the slow one, and brings the time back
  down by 15% for each block it connects.
- **A slow first block.** A peer whose oldest request has waited a block
  interval, plus half an interval for each other peer downloading, is
  disconnected (ten minutes with one peer).
- **Who is asked.** Peers that serve blocks (`NODE_NETWORK`, or
  `NODE_NETWORK_LIMITED` for the last 288 blocks), with witness data on
  Bitcoin after SegWit, are asked; peers that the node connected to come
  first, and those that connected to it are asked only when there is no
  other. During the first download a pruned ("limited") peer is not asked at
  all; later, only for its last 286 blocks.
- **At the tip.** When a peer announces a new block, it is asked for it at
  once, as a compact block (BIP 152) if it is the one block in flight. Up to
  three peers chosen for being the first to deliver new blocks
  ("high-bandwidth") send compact blocks without being asked; a compact
  block may be fetched from three peers at once
  (`MAX_CMPCTBLOCKS_INFLIGHT_PER_BLOCK`). A compact block is rebuilt from
  the mempool, the missing transactions are asked for (`getblocktxn`), and
  if that fails, the whole block.
- **Blocks nobody asked for** are kept only if they extend the best chain,
  have the minimum work, and are no more than 288 blocks above the tip
  (`AcceptBlock`).
- **`notfound`** for a block is ignored: the request stays in flight until
  the peer stalls or times out.

## What Haskoin Node does

The machine has two modes, and the application chooses
(`Haskoin.Node.Download.setMode`).

### Tip mode: as the reference node

Tip mode is the list above, ported function by function, with the
constants of the node of the network. Blocks are handed to the
application's `acceptBlock` in the order of the chain, and its verdict comes
back to the machine. It is what the application uses once it is close to
the best header.

### Bulk mode: catching up in parallel

The window of the reference nodes exists because they validate in order:
a block 2000 heights ahead is of no use to them until everything before it
is in. An application that stores blocks in its own files in any order and
builds its indexes afterwards, in any order, does not have that constraint.
So in bulk mode:

- **Every block is handed over the moment it arrives**, with its height, to
  the `store` of the configuration. The node keeps no queue of blocks
  waiting for their parents.
- **The window follows the lowest block nobody has delivered yet**, not the
  application's tip, and is 16384 blocks wide. A peer can always be given
  work while any block of the chain is missing.
- **Each peer gets as many requests as it can serve.** It starts at the
  node's 16. After each block, the machine measures the peer: bytes per
  second, and its shortest time from request to block. It then keeps about
  one second of that peer's throughput queued at it, plus twice its latency,
  between 2 and 128 blocks. A fast peer on a long link gets more; a slow
  one gets fewer.
- **A memory budget.** Blocks handed over and not yet stored by the
  application, plus the expected size of every block in flight (the larger
  of the average and the largest of late), never pass the budget (256 MiB by
  default). When the application falls behind, the node asks for less. A
  block larger than expected can take what waits past the budget by its
  excess, and one block is always allowed when nothing is promised, so that
  a budget smaller than a block still makes progress.
- **Slow and stalling peers are shed quickly.** Peers send blocks in the
  order they were asked for, so the first block in a peer's queue is the
  next to come. If it does not come within four of that peer's own delivery
  intervals (at least 5 seconds, at most 60; 15 before the first block), the
  peer is dropped and its blocks go to others. This catches a peer that
  stops answering, one that withholds a block, and one that is much slower
  than it claimed. The stalling rule and the ten-minute timeout of the
  reference nodes still apply on top.
- **`notfound`** takes the block off the peer at once, and that peer is not
  asked again for blocks at or above it. A peer that says it has a chain it
  does not have costs one round trip, not a timeout.
- **No block is asked twice** unless its request ended: the peer was
  dropped, disconnected or said `notfound`.
- **Resuming.** When the downloader starts, it asks the application which
  blocks of the best chain it has (`blockStatus`). Those are never asked
  for. A restart after a crash fetches only what was not stored.

### The switch

Bulk mode until the application says it is within some blocks of the best
header, then tip mode. Blocks stored in bulk mode count as had in tip mode:
tip mode hands a block over once every block below it is either validated,
stored, or handed over.

## Why bulk mode is safe

Bulk mode changes when blocks are fetched and handed over, not what is
accepted. Every block still passes the check of its transactions against its
header (`Haskoin.Node.Block`) in the peer process before the machine sees
it, and is of the best header chain, whose proof of work the node checked.
The application validates later, as it would have; a block that turns out
invalid is reported (`Invalid`), and the chain from it is no longer fetched.
The memory a peer can make the node use is bounded by the budget, whatever
the peers do.

## Why bulk mode is polite

A node that downloads must not look like an attacker, or the nodes it uses
will throttle or drop it. What a serving node of the reference
implementations limits, and how bulk mode stays within it:

- **The size of a request.** A `getdata` of more than 50000 entries is
  misbehaviour (`MAX_INV_SZ`). Bulk mode never has more than 128 blocks in
  flight from a peer, and sends them in requests of at most that many.
- **The pace of answers.** A serving node answers one block per pass of its
  message loop, and stops reading a peer's messages while it has unanswered
  requests or a full send buffer. A long queue therefore costs it nothing
  more than a short one: it serves at its own speed. The 128 cap keeps what a
  peer is asked for to a couple of seconds of its throughput.
- **The upload target.** An operator can cap what a node uploads in a day
  (`-maxuploadtarget`). Once the cap is reached the node disconnects any
  peer that asks for a block older than a week. Bulk mode treats that like
  any other dropped peer: its blocks go to the others, and the peer manager
  finds another peer.
- **Pruned nodes.** A node that keeps only its last 288 blocks disconnects
  a peer that asks for an older one. Bulk mode asks such a peer only for its
  last 286 blocks, as Bitcoin Core does.
- **Connections.** Bulk mode opens no connection of its own: it uses the
  peers that the peer manager connected to, at most `maxPeers` (8 by
  default, as Bitcoin Core's full-relay connections), each to a different
  host. It prefers those peers to the ones that connected to the node, as the
  reference nodes do, so that it does not load home users who connected to
  it.
- **No duplicate requests.** A block is asked of one peer at a time, so the
  network serves each block once.

## The limits

| What | Tip mode (reference) | Bulk mode (default) |
| --- | --- | --- |
| Window | 1024 blocks from the last block had with its ancestors | 16384 blocks from the lowest missing block |
| In flight per peer | 16 | 16 at first, then 2 to 128 by throughput |
| Memory | no budget | 256 MiB: not stored + expected in flight |
| A peer that holds up the window | dropped after 2 s (Core: doubling to 64 s, then decaying) | the same |
| A peer that goes quiet | dropped after the download timeout (10 min with one peer) | dropped after 4 of its delivery intervals, 5 to 60 s (15 s before its first block) |
| `notfound` | ignored | the block is taken off the peer |
| Compact blocks | from up to 3 high-bandwidth peers, 3 at once per block | not used |
| Hand-over | in order, to `acceptBlock` | at once, with the height, to `store` |

## Bitcoin Core and Bitcoin Cash Node

Tip mode follows the node of the network. Where Bitcoin Cash Node 29.2.0
differs from Bitcoin Core 32.1:

- The stalling timeout does not adapt: it stays at 2 seconds.
- During the first download, any peer that serves blocks may be used when
  there are no preferred peers (Core also uses them when nothing is in
  flight).
- After the first download, a pruned peer may be asked for any block; Core
  asks it only for its last 286.
- There is no witness data, so no peer is refused for lacking it.
- When it knows nothing of a peer's chain yet, it guesses the fork point at
  the same height of its own chain, where Core computes it; both are
  corrected as the peer's chain becomes known.

The constants are the same in both: 1024, 16, 2 s, a block interval plus
half an interval per other peer, 288, and 3 compact blocks per block.

## What it does not do

- **Only the connections that the node opened are used.** While the
  downloader runs, their blocks go to its sink and not to their protocol
  machines (`peerMgrSetBlockSink`). A connection that a peer opened is run whole by
  the protocol machine of the reference node, which takes the blocks of
  that peer itself, and asks for them as that node does: sixteen at most,
  the lowest after the last block both have.
- **The best header chain is held in memory** from the lowest block the
  application lacks: up to the whole chain, some hundred bytes a block, for
  the first download of a main network.
- **A fork whose work lies between that of the application's tip and that
  of the best header** is not fetched until it is the best chain; the
  reference nodes may fetch it from a peer that is on it.
- **The header of a compact block is stored without a verdict on the
  peer.** The downloader stores it through the chain's check before it takes
  the block; a header that the check refuses is dropped with its block, and
  the peer is not punished for it here.
- **Direct fetch at the tip** asks for the blocks of a new announcement
  when they are at most 17 above the application's tip, where Bitcoin Core
  walks back from the announced block until it meets its active chain.

## Threads

A block goes from the peer to the application without passing through one
thread. The reader of each connection frames the message, checks its
checksum once and parses the block from the payload, sharing its memory.
The thread of the connection hands the block, with those bytes, to the sink
of the downloader (`BlockSink`) in the transaction that counts it against
the peer's allowance; the sink parks it. A pool of workers stores it, and
`store` gets the bytes as the peer sent them, so a program that writes
blocks to files does not encode them again. The thread of the machine sees
only hashes and sizes, and decides. Blocks are not published to the node's
events while the downloader runs, so the router of the node, one thread for
every peer, carries only control traffic: headers, inventory, `notfound`,
pings. Concurrency and the allowance are described in
[concurrency.md](concurrency.md#block-download).

## Measured

The test "Bulk download measured" of `Haskoin.Node.Download.RegtestSpec`
times a bulk download of a generated chain from one to several nodes in
local containers (`HASKOIN_NODE_MEASURE=BLOCKS:KB:PEERS`, three nodes to a
container). Run it on the release build: `haskell-dev` builds without
optimisation. It measures the machinery, not a network: the nodes answer
at once from their files and share the CPU with the program.

With `+RTS -T` it also prints the bytes that the program allocated for each
byte of block downloaded, and the share of its CPU time that the collector
took.

Bitcoin Core, 1,800 blocks of about 200 kB (373 MB), a machine of 24 cores
lightly loaded, default RTS, blocks a second and MB a second:

| Peers | Before | Now |
| --- | --- | --- |
| 1 | 231 (45.3) | 326 (64.0) |
| 2 | 334 (65.5) | 542 (106.4) |
| 3 | 405 (79.6) | 766 (150.4) |
| 4 | 436 (85.7) | 830 (163.0) |
| 5 | 446 (87.5) | 922 (181.1) |
| 6 | 472 (92.5) | 1028 (201.8) |

"Before" is the downloader whose blocks bypass the router (the
sink of each connection), before the work on allocation. It allocated 43
bytes for each byte of block, and the collector of GHC, which stops every
thread, took half of the CPU time. Two causes made most of it:

- **The Merkle root.** `buildMerkleRoot` of haskoin-core pairs two hashes
  by serializing each through a builder of cereal: 15 kB a pair, 25 bytes
  for each byte of a block of transactions of 400 bytes. The check of the
  block ("Haskoin.Node.Block") now ports `ComputeMerkleRoot` of Bitcoin
  Core, which costs a pair its 64 bytes and the hash: 43 to 19 bytes a
  byte.
- **The socket.** `recv` of the network package takes a buffer of the size
  asked (32 kB) for each read and copies what came into one of the right
  size, and a reader that keeps up with its peer reads a few kB at a time.
  The reader now reads into the free end of a buffer of 64 kB and gives
  slices of it (`socketConduits`): 19 to 15 bytes a byte.

What is left is mostly in haskoin-core: reading the block into its types
(7.4 bytes a byte, measured apart), encoding each transaction again for
its id (2.6), and the rest of the Merkle tree and the framing (about 3).
The collector now takes 6 to 13% of the CPU time with the default
settings. A larger allocation area takes it down to 1 to 3%
(`+RTS -A16m -qn4`, or `-A64m -qn2`), but on this machine that did not
change the blocks a second beyond the noise of the other work on it (up to
10% either way). The default RTS is the advice: a program that wants the
CPU time of the collector back can give `-A16m -qn4`, at the cost of an
allocation area of 16 MB for each capability.

**Small blocks.** 10,000 blocks of 5 kB (51 MB), blocks a second with 1, 3
and 6 peers: 9,248, 6,002 and 4,530 before, 9,982, 19,085 and 15,837 now.
The thread of the machine was the limit: for each request it walked the
window from the last block in common, over every block in flight of every
peer, and its cost for a block grew with the peers (24, 66 and 149 µs a
block with one, three and six peers that answer at once). Bulk mode now
keeps the lowest height above the prefix that is neither had nor in flight
(`freeHeight`), and the walk starts there: 7 to 8 µs a block whatever the
peers. With small blocks the program allocates 30 bytes for each byte, most
of it the same work of haskoin-core for each transaction and each block,
which a small block does not spread over as many bytes.
