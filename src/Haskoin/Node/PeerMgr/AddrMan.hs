-- |
-- Module      : Haskoin.Node.PeerMgr.AddrMan
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- The address manager of the reference nodes in the peer manager: the
-- addresses the node hears of, those it gives to a peer that asks, and the
-- choice of each outbound connection that it opens by itself.
--
-- haskoin-core has the address manager ("Haskoin.Network.AddrMan", a port of
-- @addrman.cpp@ of Bitcoin Core 32.1 and of Bitcoin Cash Node 29.2.0, chosen
-- by the family of the network) and the decisions of the loop that opens
-- connections ("Haskoin.Network.AddrMan.Outbound", @ThreadOpenConnections@):
-- full-relay peers, block-relay-only peers on Bitcoin, feelers, anchors, one
-- peer of each group. Both are pure values. This module holds them for the
-- peer manager, in transactional variables, and gives them what the nodes
-- give theirs: the time, real entropy for their generators and the secret
-- key of the buckets ('newAddrBook', from the operating system), the
-- addresses of the peers as the socket library has them, and the bytes of
-- @peers.dat@ and @anchors.dat@ to keep between runs.
--
-- = Why not the book of the node
--
-- The node used to keep a book of its own: the addresses it was told of,
-- picked at random in groups it was not connected to. An attacker who sends
-- many addresses filled it, which is what the buckets of the address
-- manager, keyed by a secret and by the group of the source, are designed
-- to stop. The book stays for the peers of the configuration, which the
-- reference nodes keep apart too (@-addnode@, @-connect@), and for Unix
-- sockets, which no address manager holds.
module Haskoin.Node.PeerMgr.AddrMan
  ( AddrBook,
    newAddrBook,
    bookFamily,
    toService,
    fromService,
    learnAddresses,
    addSeeds,
    giveAddresses,
    nextOutbound,
    attempted,
    succeeded,
    finished,
    servicesOf,
    peersDat,
    anchorsDat,
    bookSize,
  )
where

import Control.Concurrent.STM
import Data.Bits (shiftL, shiftR, (.&.))
import Data.ByteString (ByteString)
import Data.ByteString qualified as B
import Data.Int (Int64)
import Data.Maybe (mapMaybe)
import Data.Word (Word16, Word64)
import Haskoin (ChainFamily (..), Network (..), NetworkAddressV2)
import Haskoin.Network.AddrMan qualified as AM
import Haskoin.Network.AddrMan.Address qualified as AA
import Haskoin.Network.AddrMan.Outbound qualified as AO
import Haskoin.Network.AddrMan.PeersDat qualified as AP
import Haskoin.Network.AddrMan.Random qualified as AR
import Network.Socket
  ( SockAddr (..),
    hostAddress6ToTuple,
    hostAddressToTuple,
    tupleToHostAddress,
    tupleToHostAddress6,
  )
import System.Entropy (getEntropy)

-- | The address manager of a node, with the state of its loop of outbound
-- connections and the cache of its answers to @getaddr@.
data AddrBook = AddrBook
  { net :: !Network,
    man :: !(TVar AM.AddrMan),
    out :: !(TVar AO.OutboundState),
    cache :: !(TVar AO.AddrResponseCache)
  }

-- | The family of the network of the book.
bookFamily :: AddrBook -> ChainFamily
bookFamily b = b.net.chain

-- | A book for a network, from the bytes of @peers.dat@ and of
-- @anchors.dat@ kept from the last run, if any. Bytes that do not decode,
-- or are of another network, are dropped, as the nodes start with an empty
-- manager then. The generators and the key of a new manager come from 32
-- bytes of the entropy of the operating system each.
newAddrBook :: Network -> Int64 -> Maybe ByteString -> Maybe ByteString -> IO AddrBook
newAddrBook net nowMicros saved anchors = do
  g1 <- gen
  g2 <- gen
  let fam = net.chain
      params = AM.defaultParams fam
      magic = AP.peersDatMagic net
      fresh = AM.newAddrMan params g1
      m = case saved of
        Just bs | Right m' <- AP.decodePeersDat magic params g1 bs -> m'
        _ -> fresh
      as = case anchors of
        Just bs | Right xs <- AP.decodeAnchors magic bs -> xs
        _ -> []
  AddrBook net
    <$> newTVarIO m
    <*> newTVarIO (AO.newOutboundState nowMicros as g2)
    <*> newTVarIO AO.emptyAddrResponseCache
  where
    gen = do
      seed <- getEntropy 32
      case AR.genFromSeed net.chain seed of
        Just g -> return g
        -- 32 bytes are always taken
        Nothing -> ioError (userError "the generator of the address manager needs 32 bytes")

-- | The address of a socket as the address manager has it. 'Nothing' for a
-- Unix socket. An IPv6 address that maps IPv4 is IPv4.
toService :: SockAddr -> Maybe AA.Service
toService = \case
  SockAddrInet port h ->
    let (a, b, c, d) = hostAddressToTuple h
     in Just (AA.Service (AA.NetAddr AA.NetIPv4 (B.pack [a, b, c, d])) (fromIntegral port))
  SockAddrInet6 port _ h _ -> case hostAddress6ToTuple h of
    (0, 0, 0, 0, 0, 0xffff, hi, lo) ->
      Just (AA.Service (AA.NetAddr AA.NetIPv4 (B.pack (bytes16 [hi, lo]))) (fromIntegral port))
    (w0, w1, w2, w3, w4, w5, w6, w7) ->
      Just (AA.Service (AA.NetAddr AA.NetIPv6 (B.pack (bytes16 [w0, w1, w2, w3, w4, w5, w6, w7]))) (fromIntegral port))
  SockAddrUnix _ -> Nothing
  where
    bytes16 = concatMap (\w -> [fromIntegral (w `shiftR` 8), fromIntegral (w .&. 0xff)])

-- | The socket address of an address of the manager, for IPv4 and IPv6;
-- 'Nothing' for the networks that the node cannot reach (Tor, I2P, CJDNS).
fromService :: AA.Service -> Maybe SockAddr
fromService s = case (s.addr.net, B.unpack s.addr.bytes) of
  (AA.NetIPv4, [a, b, c, d]) -> Just (SockAddrInet port (tupleToHostAddress (a, b, c, d)))
  (AA.NetIPv6, bs) | length bs == 16 -> case words16 bs of
    [w0, w1, w2, w3, w4, w5, w6, w7] ->
      Just (SockAddrInet6 port 0 (tupleToHostAddress6 (w0, w1, w2, w3, w4, w5, w6, w7)) 0)
    _ -> Nothing
  _ -> Nothing
  where
    port = fromIntegral s.port
    words16 (x : y : rest) = (fromIntegral x `shiftL` 8 + fromIntegral y :: Word16) : words16 rest
    words16 _ = []

-- | Addresses that a peer sent (@AddrMan::Add@ with the address of the peer
-- as the source, and the two hours of penalty of both nodes). The time is
-- in seconds.
--
-- A peer on a Unix socket is on this machine: its addresses have the
-- loopback address for their source, as those of a peer on @127.0.0.1@.
learnAddresses :: AddrBook -> Int64 -> SockAddr -> [NetworkAddressV2] -> IO ()
learnAddresses b now from as = do
  let fam = bookFamily b
      addrs = mapMaybe (AA.fromNetworkAddressV2' fam) as
      src = maybe loopback (.addr) (toService from)
  atomically . modifyTVar' b.man $ snd . AM.add now addrs src (2 * 60 * 60)
  where
    loopback = AA.NetAddr AA.NetIPv4 (B.pack [127, 0, 0, 1])

-- | The addresses that a DNS seed resolved to, as the nodes add them: on
-- the port of the network, seen some days ago, with the seed as their
-- source (@dnsSeedAddresses@, @dnsSeedSource@).
addSeeds :: AddrBook -> Int64 -> String -> [SockAddr] -> IO ()
addSeeds b now seed sas = do
  let fam = bookFamily b
      ips = [s.addr | Just s <- map toService sas]
  case AO.dnsSeedSource fam seed of
    Nothing -> return ()
    Just src -> atomically $ do
      st <- readTVar b.out
      let (addrs, g') = AO.dnsSeedAddresses fam now (fromIntegral b.net.defaultPort) ips st.gen
      writeTVar b.out st {AO.gen = g'}
      modifyTVar' b.man $ snd . AM.add now addrs src 0

-- | The answer to a @getaddr@: at most 1000 addresses, at most 23 percent
-- of those known, the same answer for about a day ('Haskoin.Network.AddrMan.Outbound.getAddresses'). The
-- time is in microseconds.
giveAddresses :: AddrBook -> Int64 -> IO [NetworkAddressV2]
giveAddresses b now = atomically $ do
  m <- readTVar b.man
  c <- readTVar b.cache
  st <- readTVar b.out
  let (as, c', g', m') = AO.getAddresses now 0 AO.maxAddrToSend AO.maxPctAddrToSend (const False) c st.gen m
  writeTVar b.man m'
  writeTVar b.cache c'
  writeTVar b.out st {AO.gen = g'}
  return (map AA.toNetworkAddressV2' as)

-- | One turn of the loop that opens connections ('Haskoin.Network.AddrMan.Outbound.nextConnection'),
-- with the outbound connections there are. The time is in microseconds.
nextOutbound :: AddrBook -> AO.OutboundConfig -> Int64 -> [AO.Peer] -> IO AO.Decision
nextOutbound b cfg now peers = atomically $ do
  m <- readTVar b.man
  st <- readTVar b.out
  let (d, st', m') = AO.nextConnection cfg now peers st m
  writeTVar b.man m'
  writeTVar b.out st'
  return d

-- | A connection to the address is being tried (@AddrMan::Attempt@).
attempted :: AddrBook -> Int64 -> AA.Service -> Bool -> IO ()
attempted b now s countFailure = atomically . modifyTVar' b.man $ AM.attempt now s countFailure

-- | The handshake with the address is complete (@AddrMan::Good@).
succeeded :: AddrBook -> Int64 -> AA.Service -> IO ()
succeeded b now s = atomically . modifyTVar' b.man $ snd . AM.good now s

-- | The connection to the address ended (@AddrMan::Connected@).
finished :: AddrBook -> Int64 -> AA.Service -> IO ()
finished b now s = atomically . modifyTVar' b.man $ AM.connected now s

-- | The services that the peer at the address announced
-- (@AddrMan::SetServices@).
servicesOf :: AddrBook -> AA.Service -> Word64 -> IO ()
servicesOf b s w = atomically . modifyTVar' b.man $ AM.setServices s w

-- | The bytes of @peers.dat@, to keep for the next run.
peersDat :: AddrBook -> IO ByteString
peersDat b = AP.encodePeersDat (AP.peersDatMagic b.net) <$> readTVarIO b.man

-- | The bytes of @anchors.dat@ for these addresses of block-relay-only
-- peers, with the services each announced: at most two, as the nodes keep.
anchorsDat :: AddrBook -> Int64 -> [(AA.Service, Word64)] -> ByteString
anchorsDat b now ss =
  AP.encodeAnchors
    (AP.peersDatMagic b.net)
    [AA.Address {service = s, time = now, services = w} | (s, w) <- take AP.maxBlockRelayOnlyAnchors ss]

-- | How many addresses the manager holds.
bookSize :: AddrBook -> IO Int
bookSize b = atomically $ do
  m <- readTVar b.man
  let (n, m') = AM.size Nothing Nothing m
  writeTVar b.man m'
  return n
