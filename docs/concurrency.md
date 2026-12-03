# Concurrency in haskoin-node

haskoin-node is a handful of threads that share a little state. This document
says, for each of them, what it owns, what decides what it does, and why no
two threads can get in each other's way. It is for anyone who changes the
code: read the part about a protocol before you change it.

## The rule

Every concurrent protocol is a pure state machine. Its transitions are a
function in a module of its own, tested with QuickCheck through arbitrary
sequences of events. The threads only store the state and carry out the
actions that a transition gives back. Races are ruled out by construction, in
one of three ways:

- **A single owner.** One thread changes the state; others at most read it.
- **One transaction per decision.** The state is read, the transition run and
  the new state written in one STM transaction, so two threads cannot both
  act on the same old state.
- **The order of a single queue.** Events that must keep an order go
  through one queue that one thread reads.

Time and randomness are inputs of the transitions, never read inside them.

## The threads

| Thread | Runs | Owns |
| --- | --- | --- |
| Peer writer | `Haskoin.Node.Peer.peer`, one per connection | the socket's write side |
| Peer reader | the same, in a linked thread | the socket's read side |
| Housekeeping | `withHousekeeping`, one per connection | nothing: sends `CheckPeer` ticks |
| Peer manager | `Haskoin.Node.PeerMgr.peerManager` | the list of connections and their `PeerState`, the book of the configured peers |
| Connect loop | `withConnectLoop` | the state of the loop of outbound connections of the address manager: sends `Connect`, keeps `peers.dat` every 15 minutes |
| Listeners | `withListeners`, one per `Listener` of the configuration | the listening socket: sends `Accepted` |
| Driven peer | `Haskoin.Node.Peer.drivenSession`, in place of the peer writer on a connection that a machine runs | the socket's write side and the state of the protocol machine of the connection |
| Chain | `Haskoin.Node.Chain` | the header database, `ChainState` |
| Router | `Haskoin.Node.peerEvents` | its `Router`: the order of each peer's events (no block of the downloader) |
| Chain events | `Haskoin.Node.chainEvents` | nothing: forwards |
| Publishers | NQE, one for peer events, one for chain events, the application's | their subscriber lists |
| Callers | the application: `getData`, `pingPeer`, `sendMessage` | their own request |
| Downloader | `Haskoin.Node.Download.withDownloader` | the state of the block download machine |
| Store workers, validator | the same: up to four store workers, one validator | nothing: parked blocks from queues |
| Download events | the same, a linked thread | nothing: forwards control messages as commands |

## Peer process

Two threads per connection, and a `Peer` handle that other threads use.

- **Writer.** Takes `SendMessage`, `NotSent` and `KillPeer` from the mailbox,
  in order, and writes. It owns the write side. A `Faulted` ends the
  process with the error that the model of the peer raised in the thread
  that judged a message: an error of this node, which the peer manager
  logs as one, ends that connection and no other thread.
- **Reader.** Reads and checks messages, waits for room in the allowance,
  and publishes each message. It owns the read side.
- **Closing.** The connection runs in a race against the `closing` flag of
  the handle. `killPeer` sets it, together with queuing `KillPeer`, in one
  transaction, and the process sets it as it ends, however it ends.

The state in the handle:

| State | Changed by | How |
| --- | --- | --- |
| `remote` (the model) | `sendMessage`; the reader on `version` | one transaction per message: judge, force, commit |
| `pending` (allowance) | up: the reader; down: the router, or the downloader (blocks) | see Allowance |
| `busy` (reservation) | `reservePeer`, `releasePeer` | one transaction each, rules in `Haskoin.Node.Peer.Lock` |
| `closing` | `killPeer`; the process as it ends | a flag that only goes from `False` to `True` |
| `requestLock` | `getData` | held for the whole request |
| `owed` | set by `getData` as it queues its ping; cleared by the reader | see Requests |

**Audit: a kill could be lost.** `killPeer` only queued `KillPeer`. A peer
that stopped reading left the writer blocked in a write, `KillPeer` was never
taken, and the process never ended. **Now** the process races its
connection against `closing`, so it stops at once, and the peer manager
cancels the thread if it is still there after a timeout (see Peer manager).
`killPeer` no longer waits for messages queued before it.

## Driven connections

Every connection is run by the protocol machine of the reference node
(`Haskoin.Node.Driver`), when the peer manager has a backend for it, as it
has under `withNode`. The state of the machine belongs to
one thread, the driven peer, which is the only one to step it and the only
one to write to the socket. It waits on three things in one transaction: the
mailbox of the peer process, a queue of four frames that the reader fills,
and a timer of 100 ms. Whatever comes first is given to the machine, so the
machine sees the messages of the peer, the news of the node and the ticks in
one order, and there is nothing to race.

A step reads the headers and calls the application before it runs the
machine, and writes afterwards. What it read may be old by the time the
machine has answered: a block can become the tip in between. The answer is
then the one that the node would have given a moment earlier, which is an
answer that the reference node could give too; no state of the node depends
on it.

Three things are shared between driven connections:

- **The headers.** A check (`chainCheckHeaders`) only reads. Storing
  (`chainCommitHeaders`) is a message to the chain process, the only writer
  of the database, and the caller waits for it. Two connections that check
  the same headers at once both store them; the second write stores what is
  there, and the best block is chosen again from what the database holds
  when each is stored.
- **The summaries** (`Shared`): what each connection counts for the others,
  in one `TVar` that each writes after its own step. A step reads the
  summaries of the others as they were when it began.
- **The memo of the headers** (`Memo`, in `Shared`): what the last step of
  each connection read of the headers that cannot change, in one `IORef`
  that maps a connection to its memo: the node of a stored header, the
  locator of a block, the ancestor of a block at a height, and whether a
  block is on the chain of a given tip. A step reads the memos as it starts,
  looks in its own and then in those of the others before the store, and
  as it ends replaces its own with what it read, with `atomicModifyIORef'`;
  `closeSession` removes it. Each entry is a function of hashes alone, so
  what one connection finds in the memo of another is right. The memo of a
  connection is as large as the working set of one of its steps, whatever
  the height of the chain or how long the node runs. The best header, the
  tip and the status of blocks, which change, are not in it: a step reads
  the best header from the memory of the chain process (`chainGetBest`),
  and the other two from the application.
- **The application.** Its functions are called from the thread of each
  connection, several at a time: it has to be safe for that.

The peer manager hears of a driven connection through `PeerReport` messages
in its mailbox: the version, the end of the handshake, a ping measured, a
punishment, the end of the connection. It keeps its own state of the
connection from them. On a connection that a peer opened, its clock only
makes sure that a connection that was told to close does. On one that the
node opened, the clock still enforces `timeout`: it asks the machine for a
ping (`Tell PingRequested`) and takes the machine's report of the pong as
the answer.

## Remote model

`Haskoin.Node.Peer.Remote` runs haskoin-core's protocol machine of the node
at the other end. `sendMessage` judges a message and commits the new model
in one transaction, so the model sees messages in the order they are queued.
The variable of a peer holds a `Remote`, which hides the node of its `Model`
(Bitcoin Core or Bitcoin Cash Node); a judgement replaces it whole, with a
model of the same node, so no thread can see a state of one node stepped by
the rules of the other.

**Audit: time could go backwards.** The time in the facts of a message is
read before the transaction. Two threads sending at once could commit in the
other order than they read the clock. **Now** the model keeps the latest time
it has seen (`remoteClock`), and every judgement uses the later of that and
the time of its facts. The clamp is part of the transition, so of the one
transaction. A QuickCheck property feeds times in any order and checks that
the clock never goes down.

## Allowance of pending messages

The reader stops when a peer has `maxPendingMessages` (16) messages
published and not handled. It counts a message up in the transaction that
waits for room; the router counts it down once it is handled
(`peerMessageDone`).

**Invariant.** Each `PeerMessage` is given back exactly once, by its one
consumer. The router's machine disposes of every message exactly once, by
`Early`, `Deliver` or `Discard`, and a property checks it over arbitrary
interleavings. The count never goes below zero (`max 0`), so a stray extra
call cannot give a peer more than its allowance, but the invariant is what
keeps the count right; the clamp is a guard, not a rule to rely on.

**Audit.** The `max 0` hid the question of a double decrement. **Now** the
invariant is documented on `peerMessageDone` and checked on the router. A
token in each message, to make a second call impossible, was left out: it
would change `PeerEvent` for every consumer, for a rule that one place keeps.

A block that the sink of the downloader takes (see Block download) is not
published, so the router never sees it: its one consumer is the thread of
the downloader, which gives it back in the transaction that takes its
command from the queue (`handBack`), or, for the commands left when the
downloader stops, as it removes its sink. A property of `DownloadSpec`
checks that no block is handed over twice or lost when peers send blocks
twice and unasked.

## Peer manager

`Haskoin.Node.PeerMgr` is a single thread. It is the only writer of the list
of connections, and changes the state of a connection with
`Haskoin.Node.PeerMgr.Lifecycle.stepPeer` in one transaction (`peerInput`),
then carries out the actions: reply with `verack`, announce, ping,
disconnect, abort. Other threads read the list (`getPeers`,
`getOnlinePeer`).

A connection is `Handshaking`, `Online` or `Disconnecting`. Ticks come from
the housekeeping thread of each connection, every quarter to half of the
timeout.

A listener decides nothing. It sends each connection it accepts to the peer
manager as `Accepted`, with the action that runs the connection and closes
it. The peer manager counts the inbound peers and picks the peer to evict
(`Haskoin.Node.Eviction.admitInbound`, a pure function of the list it owns)
in its own thread, so two connections accepted at once cannot both take the
last slot, and the peer chosen for eviction is marked `Disconnecting` before
the next one is looked at. A connection that is turned away is run with an
action that does nothing, in a thread of its own, which closes it: every
accepted connection is run exactly once.

**Audit: a disconnection could last forever.** `Disconnecting` ignored every
input, the clock too. If the process never stopped, the slot, the network
group and the `PeerDisconnected` were lost. **Now** `Disconnecting` records
when it began, and a tick more than the timeout later gives `Abort`: the
peer manager cancels the thread of the process (in a thread of its own,
since `cancel` waits), which then dies, and `PeerDied` follows as for any
end. `Abort` comes again after each further timeout. Properties check that
an abort always follows a disconnection that has not ended a timeout later,
and that `Abort` only comes after `Disconnect`, for the same reason.

## Router

`Haskoin.Node.peerEvents` reads the one queue of peer events and passes them
to the peer manager, the chain and the application. Its machine is
`Haskoin.Node.Router`.

**Audit: messages before the announcement.** A peer's messages come from its
reader, and `PeerConnected` from the peer manager, which publishes it after
handling the message that completes the handshake. By then the reader may
have queued more messages, ahead of the announcement. The router asked
whether the peer was online, which it was, and passed them on first: the
chain dropped the headers of a peer it did not know yet. A test reproduced it
on every run.

**Now** the router keeps a route for each peer:

- No route: the handshake is not complete. `version` and `verack` go to the
  peer manager, which the router waits for; pings are answered; the rest is
  dropped.
- `Awaiting`: right after the message that completes the handshake, the
  router asks the peer manager whether it announced the peer. If it did,
  messages are held, in order, until `PeerConnected` comes through the queue.
  That message is the `verack`, never the `version`: the machine of a
  connection answers ahead of the router, so the peer may be announced
  already when its `version` comes through, and holding from there passed
  on to the chain the headers that a peer sent before its `verack` (seen
  under load, as 15 headers kept from such a peer).
- `Announced`: the held messages, then every new one, are handled as from an
  online peer.
- `PeerDisconnected` ends the route.

The order is that of the single queue and the single thread that reads it.
Held messages count against the allowance, so at most 16 are held for a
peer. Properties over arbitrary interleavings of three peers check that
`PeerConnected` comes before any message past the handshake and
`PeerDisconnected` after all of them, that messages keep their order, and
that none past the handshake is dropped. `version` and `verack` are still
published before `PeerConnected`: they are the handshake itself.

While the downloader runs, the blocks of the connections that the node
opened do not come this way but through its sink (see Block download): the
router carries their control traffic only, and a megabyte block no longer
waits behind the messages of other peers in its one queue.

## Chain

`Haskoin.Node.Chain` is a single thread, the only writer of `ChainState` and
of the database. Which peer syncs is `Haskoin.Node.Chain.Sync`, a pure
machine. Headers and inventory come from the router, in the order the peer
sent them; the router's handling of the next message of the same peer waits
in the chain's mailbox (`chainThen`), so the chain sees a peer's headers in
order. The chain reserves the peer it syncs from (`reservePeer`) and drops
peers with `killPeer`.

What the chain keeps for each peer while it takes its headers (the low-work
sync of Bitcoin Core, the scores of Bitcoin Cash Node) is in `ChainState`,
and decided by `Haskoin.Node.Chain.Receive`, a pure function of a message
and of what the chain read of the store; only the chain thread runs it.
Marking a block invalid, taking marks off and the tip of the application
are messages to the chain thread too (`chainMarkInvalid`, `chainReconsider`,
`chainNewTip`), so they are ordered with the headers. The marks are read by
`chainCheckHeaders` from any connection thread, from the one `TVar` of the
chain: a check that runs while a block is being marked sees the marks of
before or of after, and the commit that follows it runs in the chain thread
after the mark. Such a header is stored, but `commitHeaders` reads the
marks again and does not make it the best: its branch stays marked through
its ancestor.
## Block download

`Haskoin.Node.Download` is one thread, the only one to step the machine of
`Haskoin.Node.Download.Machine`, which is pure. It waits, in one
transaction, on its own queue of commands, its subscription to the events
of the node, and a timer of 100 ms; whichever comes first is one input of
the machine. It reads the headers and the application before a step (where
a block is on the best chain, how far a peer's chain goes) and sends to the
peers after it.

A message of headers or inventory of a peer reaches this thread from the
events of the node, which the router forwards only after the chain has
handled it (`chainThen`): a block that a peer shows is then one that the
chain has stored, if it stores it. It may store it later, as when the
headers did not connect and the chain asks for the ones between. So the
last block that a peer announced and the chain did not have yet is kept
for that peer, as Bitcoin Core keeps `hashLastUnknownBlock`, and looked for
again each time the best header changes, which the chain says only after
it stored the header. Without either, a thread that looked first never
learned that the peer had the new block, and never asked for it.

Blocks do not pass through the router, nor through one thread. While the
downloader runs, its sink is installed in the peer manager
(`peerMgrSetBlockSink`, a `BlockSink`). The thread of each connection that
the node opened (the driven peer) hands every `block`, `cmpctblock` and
`blocktxn` to the sink, with the payload as it came, in the transaction
that counts it against the allowance, instead of publishing it, and keeps
it from its machine (`forMachine`). The reader of the connection has
already parsed the block, from the bytes it framed and checked once. The
sink parks the block with its bytes (`park`) and queues its hash and size
for the downloader, in that one transaction. The downloader answers with
which parked block a worker stores or validates, or lets go of. Store
workers call the application several at a time, with the bytes, which are
not encoded again; one worker validates, in order. A parked block is taken
by exactly one worker: the take is one transaction. A block that comes
twice, from one peer or two, is parked once with a count of its copies; the
downloader lets go of each copy it does not take, and the block stays until
the one it takes is handed over. Each worker takes one block at a time
from a queue that the thread fills, and puts its answer (`Stored`,
`Validated`) on the queue of commands. The queues of the workers are
unbounded, but what is in them is counted by the machine against its
memory budget, and the machine asks for no block that would pass it.

The sink is read once per message by the thread of the connection. The
downloader installs it once it has subscribed to the node's events (what
the sink queues waits for its thread), and removes it as it stops, flushing its queue of commands
and giving back the allowance of what was left there. The machine of a
connection that a peer opened never consults the sink.

What the machine needs besides blocks (a peer came or went, its headers,
inventory, `notfound`, `sendcmpct`) comes from the events of the node, after
the router and the chain, through a thread of the downloader that only
forwards them as commands. Its subscription is unbounded like every NQE
subscription; the downloader does no IO but sends and reads of headers per
event, so it keeps up. It does not count down the allowance of those
messages: the router does. It takes the peers that were online before it
subscribed from the peer manager (`getPeers`) as it starts, and each once.

Properties of the machine over a simulated network of peers that stall,
leave, withhold blocks and lie about their chains check that every block is
handed over exactly once, that no peer passes its limit, that no block is
asked of two peers, that the bytes waiting for the application stay within
the budget, and that a stalled peer is dropped within its timeout.

## The address manager

The address manager of haskoin-core is a pure value; `Haskoin.Node.PeerMgr.AddrMan`
holds it in a `TVar`, with the state of the loop of outbound connections
and the cache of `getaddr` answers. Every operation reads and writes them
in one transaction, so the peer manager (attempts, handshakes, ends,
addresses learned and given) and the connect loop (the next connection,
the seeds) never see half of an operation. The connect loop alone makes
decisions; the peer manager only reports.

## Reservations

`Haskoin.Node.Peer.Lock` decides who holds a peer for a long conversation.
Each reservation or release is one transaction. Only the holder can
release.

## Requests

`getData`, `getBlocks` and `getTxs` feed what the peer sends to
`Haskoin.Node.Peer.Request`. After the request, the node sends a ping;
peers answer in order, so every item comes before the pong.

**Audit.**

- A request ignored the disconnection of its peer and waited for its
  timeout. So did `pingPeer`.
- Two requests at once on one peer saw each other's blocks and failed with
  "out of order". The late answers of a request that had timed out did the
  same to the next one.

**Now:**

- `Disconnected` is an input of the machine: a request ends at once when
  `PeerDisconnected` comes for its peer, and at once if the peer is closing
  when it starts. `pingPeer` does the same.
- Requests run one at a time per peer, under `requestLock`. The timeout
  counts from the call, the wait for the lock included.
- The nonce of the ping of the last request (`owed`) is set in the
  transaction that queues that ping, and cleared by the reader in the
  transaction that counts its pong, before the pong is published. A new
  request subscribes, then reads `owed`: if it is set, the pong is still to
  be published, and the request ignores everything until it comes, since all
  that comes before it answers the earlier request.
- A block, transaction or notfound for an item that the request did not ask
  for is ignored. One that it asked for, out of order, still fails it.

## Known limits

- **The application's subscription is unbounded.** NQE publishers do not
  wait for their subscribers, and a subscription is an unbounded queue. A
  subscriber that falls behind holds every event it has not read. The
  allowance bounds what each peer can make the node buffer inside, not what
  the application leaves unread. This is by design, and documented in the
  README.
- `getData`'s own subscription to the peer events is unbounded too, for the
  length of a request.
- A peer outside a peer manager, as in the tests of `Haskoin.Node.Peer`,
  publishes no `PeerDisconnected`, so a request on it ends at its timeout if
  the peer dies during the request.
