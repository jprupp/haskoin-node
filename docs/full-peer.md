# Haskoin Node as a full peer

A full node of Bitcoin or Bitcoin Cash does two things on the network. It
takes: headers, blocks and transactions from the peers it connects to. And it
gives: it lets other nodes connect to it, and serves them the same data.
Haskoin Node took only. This document follows the work of making it give as
well, so that a program built on it, such as Haskoin Store, can be a peer like
Bitcoin Core or Bitcoin Cash Node. It says, in plain language, what the node
does on the network today, what it does not do yet, and how an application
plugs in.

The rule throughout is that the node behaves as the reference node of its
network does: Bitcoin Core 32.1 on the Bitcoin networks, Bitcoin Cash Node
29.2.0 on the Bitcoin Cash networks. Where their source decides something,
that part is ported function by function and tested with their own tests.

## What the node does on the network

### It connects to peers

As before: it finds peers from the DNS seeds, from the addresses that peers
relay and from the configuration, connects to up to `maxPeers` of them,
syncs the headers from them, and fetches blocks and transactions from them
when the application asks.

### It accepts connections

With a `Listener` in `listen`, other nodes can connect to the node.

- **The handshake.** The side that listens speaks second. The node sends
  nothing until the version of the peer arrives, then its own version and its
  verack. It asks the peer for no service: a wallet that serves nothing may
  connect.
- **Slots.** `maxInbound` peers may be connected to the node at a time, next
  to the `maxPeers` it connects to. The reference nodes split one number,
  `-maxconnections`, between the two; `connectionLimits` gives their split.
- **Eviction.** When the slots are full and another peer connects, one of the
  peers makes room, chosen as the reference node chooses it. The choice has
  to resist an attacker who opens many connections, so it first sets aside
  the peers with properties that are costly to imitate: four of distinct
  network groups, the eight with the shortest ping, four that last sent a
  transaction, up to eight block-relay peers and four more that last sent a
  block, and half of the rest, taken from the peers of hard-to-reach networks
  and from those connected longest. Of what is left, the youngest peer of the
  network group with the most peers goes. If nobody is left, the newcomer is
  turned away. `Haskoin.Node.Eviction` is this choice as a pure function.

### It serves the peers that connect

A peer that connects is not handled by code written for this package. It is
handled by the protocol machine of haskoin-core for the reference node of the
network: a translation of that node's source into a pure function, which
says, for each message, tick of the clock and piece of news, what the node
sends and what it does to the peer. haskoin-node used these machines only to
guess what the node at the other end would do. Now it runs one as itself, on
every connection that a peer opens (`Haskoin.Node.Driver`). So the node
sends what Bitcoin Core or Bitcoin Cash Node would send, when it would:

- **The handshake**: `version`, then on Bitcoin `wtxidrelay` and
  `sendaddrv2`, `verack`, `sendcmpct`, the first `ping`, `feefilter`,
  `sendheaders` once the peer has shown a chain with enough work.
- **Headers**: `getheaders` and `getblocks` are answered from the chain of
  the application, up to its tip.
- **Blocks**: `getdata` is answered with the bytes of the block as the
  application stores them, untouched, when the peer asks for the block with
  its witness data; parsed and stripped when it asks for the old form; as a
  compact block when it asks for one near the tip. `getblocktxn` is answered
  from the block.
- **New blocks**: when the application says its tip moved (`nodeNewTip`),
  each peer is told as it asked to be: with a compact block (BIP 152,
  high-bandwidth mode), with headers, or with an inventory.
- **Transactions**: those of the mempool are served by id or witness id;
  those that the mempool took (`nodeTxAccepted`) are announced in batches on
  the timer of the reference node, above the fee filter of the peer; a
  `mempool` request is answered where the node allows it.
- **What a peer sends**: its headers are checked and kept when the reference
  node would keep them; its blocks and transactions go to the application,
  whose verdict decides whether the peer is punished.
- **Misbehaviour**: Bitcoin Core discourages and drops a peer at its first
  offence; Bitcoin Cash Node adds to a score and drops at 100. A host that
  was discouraged is turned away while it would take the last slot, and
  evicted first.

The node says only what is true of itself: the service bits of its version
are those that the application says it serves.

### What the real nodes did

The test suite runs Bitcoin Core 32.1 and Bitcoin Cash Node 29.2.0 in a
container and has each of them connect to the node, with the application in
memory behind it:

- each completed the handshake and kept the connection;
- each, started with an empty chain and no other peer, downloaded a chain of
  130 blocks from the node, headers first, then every block;
- each followed the blocks found afterwards, one and then three at once;
  Bitcoin Core took the single block as a compact block;
- each took a transaction that the node announced into its mempool;
- neither banned the node, and neither wrote in its log that the node
  misbehaved.

## What the node does not do yet

- **The connections it opens are not run by the machine.** Only the
  connections that peers open are. On the others the node does as before:
  its own handshake and pings, headers from one peer at a time, and blocks
  when the application asks. It announces nothing to the peers it connected
  to, and does not serve them.
- **The low-work sync runs only on the connections the node opens.** The
  chain syncs headers from them by the rules of the reference node, with the
  two passes of Bitcoin Core (`Haskoin.Node.Chain.HeadersSync`) on Bitcoin.
  On a connection that a peer opened, the machine of haskoin-core decides,
  and it keeps no commitments: it stores no header of a chain below the
  anti-DoS work, so the peer cannot fill the disk, but neither can it sync a
  long chain from that peer through two passes.
- **No block download of its own.** The node fetches a block when the
  application asks a peer for it, or when a peer that connected announces
  one at the tip. There is no scheduler that downloads the chain from many
  peers.
- **No addresses are given.** A `getaddr` gets an empty answer: the address
  book does not say yet which addresses are fit to pass on. The place where
  it will is one function (`addresses` of the `Backend`).
- **Bans are kept in memory**, and forgotten when the node stops.
- **No encrypted transport (BIP 324).** The node knows a connection as two
  streams of bytes; a transport is something that turns one such pair into
  another, in front of a `Listener` or of `connect`.
- **No Bloom filters and no compact block filters**: the node does not offer
  them.
- **No refinement types yet.** Nothing of the node is checked by Liquid
  Haskell.

## How an application plugs in

The node asks, the application answers. Everything it asks is in one record,
`Application` (`Haskoin.Node.Application`):

| The node asks | Field |
| --- | --- |
| Which services do you really serve? | `serves` |
| What is your tip? Are you still catching up? | `tip`, `initialBlockDownload` |
| Do you have this block? Give me its bytes. | `blockStatus`, `blockBytes` |
| A peer sent this block, or this transaction: is it good? Keep it. | `acceptBlock`, `acceptTx` |
| Give me this transaction. What is in the mempool, and at what fee? | `transaction`, `knownTx`, `mempool`, `feeRate`, `minFeeRate` |
| Give me this block as a compact block. Rebuild this one. | `compactBlock`, `reconstruct`, `complete` |

The answers about blocks and transactions that a peer sent are the verdicts
of the protocol machines: what the reference node says of a block (accepted,
duplicate, invalid and whose fault, parent missing) and of a transaction.
The machine turns the verdict into what happens to the peer.

And the application tells the node three things, by calling it:

- `nodeAddHeaders`: here are headers that did not come from a peer;
- `nodeNewTip`: my chain has these new blocks;
- `nodeTxAccepted`: my mempool took this transaction.

The node keeps the headers and nothing else. It never looks behind the
record: the application may keep its blocks in files, a database or memory.
`Haskoin.Node.Application.Memory` keeps them in memory and validates
nothing; it is what the tests use, and a model for a real one.
