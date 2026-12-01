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

Real nodes do connect: the test suite has Bitcoin Core and Bitcoin Cash Node,
in a container, open a connection to the node and complete the handshake.

## What the node does not do yet

- **It serves nothing.** A peer that connects gets the handshake and answers
  to its pings. Its requests for headers, blocks, transactions and addresses
  are not answered, and nothing is announced to it. The service bits of the
  version are those of the configuration (`address`), and should say that the
  node serves nothing until it does.
- **It does not run the rules of the reference node on its own side.** The
  handshake, the pings and the header sync of the node are its own. The
  protocol machines of haskoin-core, which translate what the reference nodes
  send and when, are used only to predict what the peer will do with a
  message.
- **No ban list for inbound peers.** An address that misbehaved is not
  remembered when it connects again, and the eviction has no discouraged
  peers to prefer.
- **The eviction does not know who relayed what.** The times of the last
  block and transaction of each peer are not kept, so those protections treat
  all peers alike.
- **No encrypted transport (BIP 324).** The node knows a connection as two
  streams of bytes; a transport is something that turns one such pair into
  another, in front of a `Listener` or of `connect`.

## How an application plugs in

Today an application sets `listen` and `maxInbound` in its `NodeConfig`, and
sees inbound peers as it sees the others: a `PeerConnected` event, and an
`OnlinePeer` with `inbound` set. There is nothing for it to serve yet.
