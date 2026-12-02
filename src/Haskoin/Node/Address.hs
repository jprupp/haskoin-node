-- |
-- Module      : Haskoin.Node.Address
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- Peer addresses: parsing them, deciding which relayed addresses are worth
-- connecting to, and opening connections, over TCP or a Unix socket.
--
-- A configured peer may be a Unix socket, written @unix:PATH@ as Bitcoin
-- Core writes the socket of a proxy. Neither Bitcoin Core nor Bitcoin Cash
-- Node listens on one, so the socket is something that joins it to a node,
-- such as socat, or the bridge of a test in a container: tests that run at
-- once then reach their nodes without taking a port of the machine. A peer
-- or a DNS seed can never give a Unix address, since relayed addresses are
-- IPv4 or IPv6 and 'isRoutable' refuses everything else.
--
-- "Haskoin.Node.PeerMgr" re-exports 'toHostService', 'toSockAddr' and
-- 'isRoutable', and "Haskoin.Node" re-exports 'withConnection', where they
-- used to be defined. They live here because none of them depends on the
-- peer manager or the node: they are about addresses and sockets only.
module Haskoin.Node.Address
  ( toHostService,
    toSockAddr,
    isRoutable,
    NetGroup (..),
    netGroup,
    withConnection,
    Listener,
    listenOn,
    connectTimeout,
    peerHostAddress,
    seenAs,
    socketConduits,
  )
where

import Conduit (liftIO, yield)
import Control.Applicative ((<|>))
import Control.Arrow (second)
import Control.Exception (IOException, bracket, bracketOnError, catch, finally, mask_)
import Control.Monad (forever, when)
import Data.Bits (complement, shiftR, (.&.), (.|.))
import Data.ByteString (ByteString)
import Data.Conduit.Network (sinkSocket)
import Data.List (elemIndex)
import Data.Maybe (fromMaybe)
import Data.ByteString.Internal (ByteString (BS), mallocByteString)
import Data.Streaming.Network (getSocketFamilyTCP)
import Data.String.Conversions (cs)
import Data.Time.Clock (NominalDiffTime)
import Data.Word (Word16, Word8)
import Foreign.ForeignPtr (plusForeignPtr, withForeignPtr)
import Haskoin (AddressNetwork (..), HostAddress, Network (..), inetHostAddress, sockToHostAddress)
import Haskoin.Node.Peer (Conduits (..), WithConnection)
import Network.Socket
  ( AddrInfo (..),
    Family (AF_INET, AF_INET6, AF_UNIX, AF_UNSPEC),
    NameInfoFlag (..),
    SockAddr (..),
    Socket,
    SocketOption (ReuseAddr),
    SocketType (Stream),
    accept,
    bind,
    close,
    connect,
    defaultProtocol,
    getAddrInfo,
    getNameInfo,
    hostAddress6ToTuple,
    hostAddressToTuple,
    listen,
    recvBuf,
    setSocketOption,
    socket,
    tupleToHostAddress6,
  )
import System.Timeout (timeout)
import Text.Read (readMaybe)

-- | Split a peer address into host and port. Accepts @host@, @host:port@,
-- @[ipv6]@ and @[ipv6]:port@. Either part is 'Nothing' if missing.
toHostService :: String -> (Maybe String, Maybe String)
toHostService str =
  let host = case m6 of
        Just (x, _) -> Just x
        Nothing -> case takeWhile (/= ':') str of
          [] -> Nothing
          xs -> Just xs
      srv = case m6 of
        Just (_, y) -> s y
        Nothing -> s str
      s xs =
        case dropWhile (/= ':') xs of
          [] -> Nothing
          _ : ys -> Just ys
      m6 = case str of
        (x : xs)
          | x == '[' -> do
              i <- elemIndex ']' xs
              return $ second (drop 1) $ splitAt i xs
          | x == ':' -> do
              return (str, "")
        _ -> Nothing
   in (host, srv)

-- | Resolve a peer address given as in 'toHostService' into socket addresses,
-- using the default port of the network if none is given, or give the Unix
-- socket of an address written @unix:PATH@. Returns an empty list if it
-- cannot be resolved.
--
-- Only resolver failures, which are 'IOException's, are caught. Catching
-- every exception would also swallow the asynchronous exception that cancels
-- the thread doing the lookup, and the node could then never shut down.
toSockAddr :: Network -> String -> IO [SockAddr]
toSockAddr _ ('u' : 'n' : 'i' : 'x' : ':' : path)
  | null path = return []
  | otherwise = return [SockAddrUnix path]
toSockAddr net str =
  resolve `catch` \(_ :: IOException) -> return []
  where
    resolve = map (.addrAddress) <$> getAddrInfo Nothing host srv
    (host, srv) =
      second (<|> Just (show net.defaultPort)) (toHostService str)

-- | Whether an address that a peer relayed, or that a DNS seed returned, is
-- worth connecting to: a public unicast address with a port. Loopback,
-- private, link-local, shared, documentation, multicast and reserved ranges
-- are refused, so that a peer or a resolver cannot make the node connect to
-- services on its own host or network. So are the ORCHID ranges
-- @2001:10::\/28@ and @2001:20::\/28@, which Bitcoin Core 32.1 refuses too
-- (@IsRFC4843@ and @IsRFC7343@). Static peers in the configuration are not
-- checked.
isRoutable :: SockAddr -> Bool
isRoutable (SockAddrInet port h) =
  port /= 0 && routable4 (hostAddressToTuple h)
isRoutable (SockAddrInet6 port _ h _) =
  port /= 0 && case hostAddress6ToTuple h of
    (0, 0, 0, 0, 0, 0xffff, hi, lo) ->
      routable4
        ( fromIntegral (hi `div` 256),
          fromIntegral (hi `mod` 256),
          fromIntegral (lo `div` 256),
          fromIntegral (lo `mod` 256)
        )
    (a, b, _, _, _, _, _, _)
      | a == 0 -> False -- unspecified, loopback, IPv4-compatible
      | a .&. 0xfe00 == 0xfc00 -> False -- unique local
      | a .&. 0xffc0 == 0xfe80 -> False -- link-local
      | a .&. 0xffc0 == 0xfec0 -> False -- site-local
      | a .&. 0xff00 == 0xff00 -> False -- multicast
      | a == 0x2001 && b == 0x0db8 -> False -- documentation
      | a == 0x2001 && b .&. 0xfff0 == 0x0010 -> False -- ORCHID
      | a == 0x2001 && b .&. 0xfff0 == 0x0020 -> False -- ORCHIDv2
      | otherwise -> True
isRoutable _ = False

-- | A group of addresses that one operator can easily hold many of, from the
-- same block of a network. The node opens at most one connection to each
-- group from the addresses it learned, so that one operator cannot take every
-- slot by gossiping many addresses of its own.
data NetGroup
  = -- | loopback addresses
    LocalGroup
  | -- | other addresses that are not routable
    UnroutableGroup
  | -- | an IPv4 address, or an IPv6 address that carries one, by its first
    -- two bytes (a \/16)
    IPv4Group !Word8 !Word8
  | -- | another IPv6 address, by its first four bytes (a \/32), or its first
    -- four and a half for Hurricane Electric (a \/36)
    IPv6Group ![Word8]
  deriving stock (Eq, Ord, Show)

-- | The network group of an address, as @NetGroupManager::GetGroup@ in
-- Bitcoin Core 32.1 forms it without an AS map. The port does not count.
--
-- IPv4 addresses are grouped by \/16. So are IPv6 addresses that carry an
-- IPv4 address, by that address: IPv4-mapped (@::ffff:0:0\/96@), NAT64
-- (@64:ff9b::\/96@), SIIT (@::ffff:0:0:0\/96@), 6to4 (@2002::\/16@) and
-- Teredo (@2001::\/32@, with the bits of the address inverted). Hurricane
-- Electric (@2001:470::\/32@) is grouped by \/36, and the rest of IPv6 by
-- \/32.
netGroup :: SockAddr -> NetGroup
netGroup = \case
  SockAddrInet _ h -> v4 (hostAddressToTuple h)
  SockAddrInet6 _ _ h _ -> v6 (hostAddress6ToTuple h)
  -- a socket of this machine
  SockAddrUnix _ -> LocalGroup
  where
    v4 t@(a, b, _, _)
      | a == 127 || a == 0 = LocalGroup
      | not (routable4 t) = UnroutableGroup
      | otherwise = IPv4Group a b
    v6 t@(a, b, c, d, e, f, g, h)
      | t == (0, 0, 0, 0, 0, 0, 0, 1) = LocalGroup
      | (a, b, c, d, e, f) == (0, 0, 0, 0, 0, 0xffff) = v4 (word32 g h)
      | not (isRoutable (SockAddrInet6 1 0 (tupleToHostAddress6 t) 0)) = UnroutableGroup
      | (a, b, c, d, e, f) == (0x64, 0xff9b, 0, 0, 0, 0) = linked g h
      | (a, b, c, d, e, f) == (0, 0, 0, 0, 0xffff, 0) = linked g h
      | a == 0x2002 = linked b c
      | (a, b) == (0x2001, 0) = linked (complement g) (complement h)
      | (a, b) == (0x2001, 0x0470) = IPv6Group (bytes [a, b] <> [hi c .|. 0x0f])
      | otherwise = IPv6Group (bytes [a, b])
    linked g h = let (w, x, _, _) = word32 g h in IPv4Group w x
    word32 :: Word16 -> Word16 -> (Word8, Word8, Word8, Word8)
    word32 g h = (hi g, lo g, hi h, lo h)
    bytes = concatMap (\w -> [hi w, lo w])
    hi, lo :: Word16 -> Word8
    hi w = fromIntegral (w `shiftR` 8)
    lo w = fromIntegral (w .&. 0xff)

-- | Whether an IPv4 address is public unicast.
routable4 :: (Word8, Word8, Word8, Word8) -> Bool
routable4 (a, b, c, _)
  | a == 0 = False -- this network
  | a == 10 = False -- private
  | a == 100 && b .&. 0xc0 == 64 = False -- shared address space
  | a == 127 = False -- loopback
  | a == 169 && b == 254 = False -- link-local
  | a == 172 && b .&. 0xf0 == 16 = False -- private
  | a == 192 && b == 0 && c == 0 = False -- protocol assignments
  | a == 192 && b == 0 && c == 2 = False -- documentation
  | a == 192 && b == 168 = False -- private
  | a == 198 && b .&. 0xfe == 18 = False -- benchmarking
  | a == 198 && b == 51 && c == 100 = False -- documentation
  | a == 203 && b == 0 && c == 113 = False -- documentation
  | a >= 224 = False -- multicast and reserved
  | otherwise = True

-- | Longest wait for a connection to open: @DEFAULT_CONNECT_TIMEOUT@ in
-- Bitcoin Core 32.1, 5 seconds.
connectTimeout :: NominalDiffTime
connectTimeout = 5

-- | Open a connection to a peer address, over TCP or to a Unix socket, and
-- pass its conduits to a function. The connection is closed when the
-- function returns. Calls 'error' if a TCP address cannot be converted into
-- a host and port.
--
-- Opening the connection fails with an 'IOException' after 'connectTimeout'.
-- Without the limit, an address that drops connection requests held a slot
-- of the peer manager until the operating system gave up, about two minutes
-- on Linux. The peer manager cannot stop a connection that is still opening,
-- because the peer process reads its mailbox only once the connection is
-- open.
withConnection :: SockAddr -> WithConnection
withConnection sa f = case sa of
  SockAddrUnix _ -> opened (bracketOnError (socket AF_UNIX Stream defaultProtocol) close (\s -> s <$ connect s sa))
  _ ->
    fromSockAddr sa >>= \case
      Nothing -> error $ "Invalid address " <> show sa
      Just (host, port) -> opened (fst <$> getSocketFamilyTCP host port AF_UNSPEC)
  where
    opened open =
      timeout micros open >>= \case
        Nothing -> ioError (userError ("Connection to " <> show sa <> " timed out"))
        Just s ->
          f (socketConduits s) `finally` close s
    micros = floor (connectTimeout * 1000000)

-- | A place where connections from other nodes arrive. It runs until it is
-- cancelled, and gives its argument each connection, with the address it
-- comes from. The connection is not read before the 'WithConnection' is run,
-- and it closes when that run ends: whoever takes a connection must run it,
-- with an action that does nothing if the connection is not wanted.
--
-- The node knows connections only as a pair of byte streams
-- ('Haskoin.Node.Peer.Conduits'), so a listener can be anything that yields
-- them: a socket ('listenOn'), a transport that wraps one, or a queue in a
-- test.
type Listener = (SockAddr -> WithConnection -> IO ()) -> IO ()

-- | Accept connections on an address: a TCP address, or the path of a Unix
-- socket, which must not exist yet. The socket is closed when the listener
-- is cancelled; the file of a Unix socket stays, for its owner to remove.
--
-- A connection through a Unix socket has no address of its own, and is given
-- the address of the listener.
listenOn :: SockAddr -> Listener
listenOn sa handler =
  bracket open close $ \l -> forever $ do
    -- No exception may come between the accept and the hand-over, or the
    -- socket would never be closed.
    mask_ $ do
      (s, from) <- accept l
      handler (named from) (\f -> f (socketConduits s) `finally` close s)
  where
    family = case sa of
      SockAddrInet {} -> AF_INET
      SockAddrInet6 {} -> AF_INET6
      SockAddrUnix {} -> AF_UNIX
    open = bracketOnError (socket family Stream defaultProtocol) close $ \l -> do
      when (family /= AF_UNIX) $ setSocketOption l ReuseAddr 1
      bind l sa
      listen l 128
      return l
    named from = case from of
      SockAddrUnix _ -> sa
      _ -> from

-- | The byte streams of a connected socket.
--
-- The bytes are read into a buffer of 64 kB, each read into the space that
-- the reads before it left, and each piece is given on as a slice of the
-- buffer, which is never written again where a piece was given. A new
-- buffer is taken when less than 4 kB are left. A read so costs its bytes
-- and nothing more.
--
-- @recv@ of the network package, which this replaces, takes a buffer of
-- the size asked for each read and copies what came into one of the right
-- size: 32 kB and a copy for every read. A reader that keeps up with its
-- peer reads a few kB at a time, so that was five bytes allocated for each
-- byte received, a quarter of what the node allocated for a block. The
-- cost of the slices is that a piece keeps its whole buffer alive: the
-- framing of the messages ("Haskoin.Node.Peer") copies the payload of a
-- message out of its pieces, so that what the node keeps, such as a block
-- parked for the download, holds no buffer.
socketConduits :: Socket -> Conduits
socketConduits s = Conduits {inboundConduit = fresh, outboundConduit = sinkSocket s}
  where
    size = 65536
    least = 4096
    fresh = liftIO (mallocByteString size) >>= \fp -> source fp 0
    source fp used
      | size - used < least = fresh
      | otherwise = do
          let at = fp `plusForeignPtr` used
          n <- liftIO (withForeignPtr at (\p -> recvBuf s p (size - used)))
          when (n > 0) $ do
            yield (BS at n)
            source fp (used + n)

-- | The address of a peer as the version message carries it: the zero
-- address for a Unix socket, which has none, as Bitcoin Core sends when it
-- does not know the address. haskoin-core's 'sockToHostAddress' takes only
-- IPv4 and IPv6 addresses, and gives 'Nothing' for any other.
peerHostAddress :: SockAddr -> HostAddress
peerHostAddress sa = fromMaybe (inetHostAddress 0 0) (sockToHostAddress sa)

-- | How the node at a socket address sees this node, for its model
-- ("Haskoin.Node.Peer.Remote"): the network of the address, and whether it is
-- a local one. Over the loopback interface or a Unix socket it is local,
-- which some rules of the nodes treat apart. A Unix socket has no address
-- network; it is given as IPv4, which the rules treat as they treat any other
-- local address.
seenAs :: SockAddr -> (AddressNetwork, Bool)
seenAs = \case
  SockAddrInet _ h -> (AddrIPv4, fst4 (hostAddressToTuple h) == 127)
  SockAddrInet6 _ _ h _ -> case hostAddress6ToTuple h of
    (0, 0, 0, 0, 0, 0, 0, 1) -> (AddrIPv6, True)
    (0, 0, 0, 0, 0, 0xffff, hi, _) -> (AddrIPv6, hi `shiftR` 8 == 127)
    _ -> (AddrIPv6, False)
  SockAddrUnix _ -> (AddrIPv4, True)
  where
    fst4 (a, _, _, _) = a

-- | Turn a socket address into a numeric host and a port, or 'Nothing' if it
-- cannot be converted.
fromSockAddr :: SockAddr -> IO (Maybe (ByteString, Int))
fromSockAddr sa =
  resolve `catch` \(_ :: IOException) -> return Nothing
  where
    flags = [NI_NUMERICHOST, NI_NUMERICSERV]
    resolve = do
      (host, port) <- getNameInfo flags True True sa
      return $ (,) <$> (cs <$> host) <*> (readMaybe =<< port)
