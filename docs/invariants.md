# The invariants of Haskoin Node

A node on the network must never do certain things, whatever its peers
send: evict a peer it should protect, open more connections than it may,
read a message longer than the limit, ask a peer for a transaction outside
a block. This page lists those invariants, module by module, and says what
enforces each one:

- **type**: a type that cannot hold a bad value. The wrong program does not
  compile, or the one place that can make the value checks it. This is the
  strongest guarantee, and it costs nothing at run time beyond that check.
- **property**: a QuickCheck property of the test suite that states the
  invariant in a sentence and checks it on random inputs, every time the
  tests run.
- **test**: an ordinary test of a case, where a property cannot be written
  (a socket, a thread).

The specs named are in `test/unit/Haskoin/Node/`.

## Enforced

| Invariant | How | Where |
| --- | --- | --- |
| The peer chosen to make room has opened its connection and has no `noban` | type and property | `Evictable` in `Haskoin.Node.Eviction`, made only by `toEvictable`; `selectCandidate` returns one. `EvictionSpec`: "makes an Evictable of exactly the candidates that evictable allows", "chooses one of the candidates given, inbound and without noban" |
| The peer chosen is one of the candidates given | type and property | every step of the selection after `toEvictable` is polymorphic in what it keeps, so it can only return what it was given; same property |
| A protected peer is never chosen: the four of the highest network groups, the eight with the lowest ping, the four that last sent a transaction (and the block peers, tested by the cases of Bitcoin Core) | property | `EvictionSpec`: "never chooses one of the four evictable peers of the highest network groups", "... eight ... lowest ping", "... four ... last sent a transaction"; `peer_eviction_test` of Bitcoin Core |
| A peer is always chosen once 29 are evictable on Bitcoin, 21 on Bitcoin Cash: an attacker cannot make every connection look protected | property | `EvictionSpec`: "chooses a peer whenever 29 are evictable, on Bitcoin Core", "... 21 ..., on Bitcoin Cash Node" |
| The protection by ratio leaves the candidates minus half of them rounded down, all among those given | property | `EvictionSpec`: "protects half of the candidates by ratio, rounded down, and keeps only candidates given" |
| No slot count is negative; at most 8 full-relay and 2 block-relay outbound slots; inbound and outbound slots (but the feeler) never more than `-maxconnections`; inbound slots only once the outbound ones are complete | type and property | `ConnectionLimits` has a hidden constructor: only `connectionLimits` makes one, and no code can change one. `EvictionSpec`: "splits the connections within their limits, the outbound slots first" |
| A connection is kept without an eviction only while a slot is free, with one only when none is, and never from a banned address without `noban` | property | `EvictionSpec`: "admits beyond the slots only by evicting a candidate, and never a banned address" |
| A short id has six bytes | type and property | `ShortId` in `Haskoin.Node.Compact`, made only by `shortId` and `toShortId`, both below 2^48. `CompactSpec`: "makes a short id of exactly the numbers that fit in six bytes", "carries the coinbase and a short id of six bytes for each other transaction" |
| The transactions a compact block carries are at strictly increasing positions inside the block, and short ids and transactions add up to the block | property | `CompactSpec`: "places the transactions it carries in strictly increasing positions inside the block" |
| The positions asked for in a `getblocktxn` are strictly increasing, inside the block, and exactly those missing; a rebuilt block has the announced number of transactions | property | `CompactSpec`: "asks for the missing positions in strictly increasing order, each inside the block" |
| A `blocktxn` is accepted only with exactly as many transactions as there are gaps | property | `CompactSpec`: "fills the gaps only with exactly as many transactions as there are gaps" |
| A payload longer than the limit of its command is refused from its header, before it is read | test | `PeerSpec` "disconnects on oversized message" (connections the node opens), `FramingSpec` (connections it accepts) |
| A header is stored with the height of its parent plus one and more work than its parent; the best header has the most work; a locator starts at the best header, ends at genesis, and its heights strictly decrease | property | `InvariantSpec`: "stores each header one above its parent, with more work, and the best with the most", "builds locators whose heights strictly decrease to genesis" |
| The last time a peer was heard never moves backwards, whatever order the inputs come in; no negative round trip is recorded | property | `InvariantSpec`: "never moves the times of a connection backwards, whatever order its inputs come in", "records no negative round trip" |
| The store never fails with an error call when its best header is missing | test | `getBestBlockHeader` throws `MissingBestBlock`, an exception the program can catch (`Haskoin.Node.Chain.Database`); `InvariantSpec`: "throws MissingBestBlock, and no error call, when it has no best header" |
| The address book hands out only addresses that can be tried, one whenever one can be, and never keeps more than 4096 gossiped or 4096 seed addresses | property | `PeerMgr/AddressesSpec`; `InvariantSpec`: "hands out an address whenever one can be tried, whatever the random number" |
| Only the holder of a peer can release it | property | `Peer/LockSpec`: "only the last owner to reserve can release" |
| A request completes only with the items asked for, in order | property | `Peer/RequestSpec`: "completes only with the items asked for, in order" |
| A peer is announced before its messages past the handshake, and retired after them | property | `RouterSpec` |
| The handshake fails exactly when a message is repeated, and announces once | property | `PeerMgr/HandshakeSpec` |
| At most one peer syncs headers at a time; a dropped peer is never queued | property | `Chain/SyncSpec` |

## Not enforced, and why

- **The connection counts of the peer manager** (`maxPeers`, `maxInbound`)
  live in `TVar`s that several threads change. They are checked inside STM
  transactions (`PeerMgr`), and `docs/concurrency.md` says why no two threads
  race; `PeerMgrSpec` and `ListenSpec` test the slots. A property of a pure
  function cannot say anything about interleavings.
- **In-flight counters and ban scores** are kept by the protocol machines of
  haskoin-core, not by the node: their invariants are tested there.
- **The clock.** The driver and the peer manager read the wall clock, which
  can step back. Both reference nodes do the same for these timers (Bitcoin
  Core's `NodeClock` and `GetTime`, Bitcoin Cash Node's `GetTimeMicros`, all
  the system clock), and so does this node, on purpose: a clock of another
  kind would time peers differently from the node that it ports. What the
  node keeps is guarded instead: the last time a peer was heard never moves
  back, and a round trip below zero is not recorded, as Bitcoin Core does.
- **Wrap-around of fixed-width numbers** is not checked by any type: the
  counts are lengths of lists and slot numbers, far from the bounds of `Int`.

## Types recommended for later

These would turn properties into types, but change modules that other work
is changing now:

- `Haskoin.Node.Peer`: a `PayloadLength` made only by
  `checkLength :: Network -> MessageCommand -> Word32 -> Either PeerException PayloadLength`,
  and `takePieces :: PayloadLength -> ConduitT ByteString o IO [ByteString]`,
  so that no code can read a length that was not checked against the limit.
- `Haskoin.Node.PeerMgr.Addresses`: the counts by source as a type bounded by
  `maxDiscovered`.
