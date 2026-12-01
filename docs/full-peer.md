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

It finds peers from the DNS seeds, from the addresses that peers relay and
from the configuration. The addresses it finds are kept by the address
manager of the reference node, which also chooses each connection that the
node opens by itself (`Haskoin.Node.PeerMgr.AddrMan`); the configured peers
are kept apart and always tried first. It syncs the headers from its peers
by the rules of the reference node (`Haskoin.Node.Chain.Receive`), with the
two passes of Bitcoin Core against a chain of too little work, and, when
the program runs the block download (`Haskoin.Node.Download`), fetches the
blocks from all of them at once. On Bitcoin it speaks the encrypted
transport of BIP 324 with the peers that do (`v2Transport`).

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

A peer is not handled by code written for this package. It is
handled by the protocol machine of haskoin-core for the reference node of the
network: a translation of that node's source into a pure function, which
says, for each message, tick of the clock and piece of news, what the node
sends and what it does to the peer. haskoin-node used these machines only to
guess what the node at the other end would do. Now it runs one as itself, on
every connection (`Haskoin.Node.Driver`). So the node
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
- a block found by the node that connected was fetched by this node as a
  compact block and passed on to the node that this node connected to;
- Bitcoin Core, given a compact block with a transaction it lacked, asked
  this node for it (`getblocktxn`) and got it;
- neither banned the node, and neither wrote in its log that the node
  misbehaved.

And the whole node, against each of them (`Haskoin.Node.Download.RegtestSpec`,
"Interop with"): it synced a chain of 120 blocks from node 0 through the
header sync and the block download at the tip, served it to node 1, which
knew only this node, and passed on three blocks found after, each with a
transaction. On Bitcoin both connections were encrypted (`getpeerinfo` says
`v2`), and the three blocks came as compact blocks on the connection that
the node opened and were rebuilt from its mempool, asking for what it
lacked; on Bitcoin Cash too. Neither real node banned it or logged that it
misbehaved, and the node logged no misbehaviour of theirs.

## What the node does not do yet

- **The headers of the connections it opens are synced apart.** The chain
  syncs them, one peer at a time, by the rules of the reference node, with
  the two passes of Bitcoin Core (`Haskoin.Node.Chain.HeadersSync`) on
  Bitcoin; the machine of such a connection is told nothing of them
  (`forMachine`), so it cannot evict an outbound peer whose chain falls
  behind. On a connection that a peer opened the machine syncs headers,
  and the driver keeps the state of the low-work sync for it.
- **Block download from the connections the node opened.** While
  `Haskoin.Node.Download` runs, it fetches the chain from every peer that
  the node connected to, in bulk or at the tip
  ([block-download.md](block-download.md)): the blocks, compact blocks and
  `notfound` of those connections go to it and not to their machines, as
  their headers go to the chain. The blocks of a peer that connected are
  taken by the protocol machine of its connection. The downloader is
  started by the program (`withDownloader`), not by `withNode`; without it
  the machines take the blocks as before.
- **The address manager has only IPv4 and IPv6.** The addresses that the
  node finds are kept by the address manager of the reference node
  (`Haskoin.Network.AddrMan`, kept as `peers.dat` in the database), which
  chooses each outbound connection as that node does: full relay,
  block-relay-only on Bitcoin, feelers, anchors. The node reaches no Tor,
  I2P or CJDNS peer, resolves the DNS seeds itself on each reload, and has
  no fixed seeds. The two peers that an address is passed on to are drawn
  at random, where the nodes choose them by a hash that changes daily.
- **The encrypted transport (BIP 324) is not authenticated by anything
  more than the reference node does.** With `v2Transport` on Bitcoin the
  node runs the transport of haskoin-core in front of each connection
  (`Haskoin.Node.Transport`); an address that hangs up on its key is
  connected to with the first transport afterwards, on the next attempt
  rather than at once as Bitcoin Core does.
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
