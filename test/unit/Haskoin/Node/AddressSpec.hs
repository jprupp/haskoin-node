module Haskoin.Node.AddressSpec (spec) where

import Conduit (await, runConduit, sinkList, yield, (.|))
import Control.Concurrent.Async (withAsync)
import Control.Exception (IOException, bracket, try)
import Control.Monad (forM_)
import Data.ByteString.Char8 qualified as C
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.Time.Clock (diffUTCTime, getCurrentTime)
import Data.Word (Word16, Word8)
import Haskoin (Network (..), btcRegTest, inetHostAddress, sockToHostAddress)
import Haskoin.Node (Conduits (..), toHostService, toSockAddr)
import Data.ByteString qualified as B
import Haskoin.Node.Address
  ( NetGroup (..),
    isRoutable,
    netGroup,
    peerHostAddress,
    socketConduits,
    withConnection,
  )
import Network.Socket
  ( Family (AF_INET, AF_UNIX),
    ShutdownCmd (ShutdownSend),
    SockAddr (..),
    SocketType (Stream),
    accept,
    bind,
    close,
    connect,
    defaultProtocol,
    listen,
    shutdown,
    socket,
    socketPair,
    socketPort,
    tupleToHostAddress,
    tupleToHostAddress6,
  )
import Network.Socket.ByteString (recv, sendAll)
import System.IO.Temp (withSystemTempDirectory)
import Test.Hspec
import Test.Hspec.QuickCheck (prop)

v4 :: (Word8, Word8, Word8, Word8) -> SockAddr
v4 = SockAddrInet 8333 . tupleToHostAddress

v6 :: (Word16, Word16, Word16, Word16, Word16, Word16, Word16, Word16) -> SockAddr
v6 t = SockAddrInet6 8333 0 (tupleToHostAddress6 t) 0

spec :: Spec
spec = do
  describe "socketConduits" $
    it "keeps every piece it gave as it was while it reads on into its buffers" $ do
      -- 3 MB in writes of 1 to 9000 bytes: many reads to a buffer of
      -- 64 kB, and some 50 buffers; every piece is held to the end, and
      -- a piece written over by a later read would change their sum
      let sizes = take 700 (cycle [1, 4000, 9000, 17, 6500, 2048, 8191])
          chunk k n = B.replicate n (fromIntegral (k * 7 + 3))
          chunks = zipWith chunk [0 :: Int ..] sizes
      bracket (socketPair AF_UNIX Stream defaultProtocol) (\(a, b) -> close a >> close b) $ \(a, b) ->
        withAsync (mapM_ (sendAll a) chunks >> shutdown a ShutdownSend) $ \_ -> do
          pieces <- runConduit ((socketConduits b).inboundConduit .| sinkList)
          length pieces `shouldSatisfy` (> 50)
          B.concat pieces == B.concat chunks `shouldBe` True

  describe "routable addresses" $ do
    it "refuses the reserved IPv4 ranges"
      $ forM_
        [ (198, 18, 0, 1), -- benchmarking, 198.18.0.0/15
          (198, 19, 255, 1),
          (192, 0, 2, 1), -- documentation
          (198, 51, 100, 1),
          (203, 0, 113, 1),
          (0, 1, 2, 3), -- this network
          (192, 0, 0, 1) -- protocol assignments
        ]
      $ \a -> isRoutable (v4 a) `shouldBe` False

    it "accepts the addresses just outside the benchmarking range" $ do
      isRoutable (v4 (198, 17, 255, 1)) `shouldBe` True
      isRoutable (v4 (198, 20, 0, 1)) `shouldBe` True

    it "refuses the reserved IPv6 ranges"
      $ forM_
        [ (0xff02, 0, 0, 0, 0, 0, 0, 1), -- multicast
          (0xfec0, 0, 0, 0, 0, 0, 0, 1), -- site-local
          (0x2001, 0x0db8, 0, 0, 0, 0, 0, 1) -- documentation
        ]
      $ \a -> isRoutable (v6 a) `shouldBe` False

    it "refuses the ORCHID ranges, as Bitcoin Core does" $
      -- RFC 4843: 2001:10::/28; RFC 7343: 2001:20::/28
      forM_ [0x0010, 0x001f, 0x0020, 0x002f] $ \b ->
        isRoutable (v6 (0x2001, b, 0, 0, 0, 0, 0, 1)) `shouldBe` False

    it "accepts the addresses just outside the ORCHID ranges" $
      forM_ [0x000f, 0x0030] $ \b ->
        isRoutable (v6 (0x2001, b, 0, 0, 0, 0, 0, 1)) `shouldBe` True

  describe "connections" $ do
    it "gives up opening a connection that gets no answer after five seconds" $ do
      -- Bitcoin Core: DEFAULT_CONNECT_TIMEOUT = 5000 ms. A listening socket
      -- whose queue of one connection is full drops new requests on Linux,
      -- so opening a connection to it hangs.
      let loopback = tupleToHostAddress (127, 0, 0, 1)
          listener = do
            s <- socket AF_INET Stream defaultProtocol
            bind s (SockAddrInet 0 loopback)
            listen s 0
            return s
      bracket listener close $ \srv -> do
        port <- socketPort srv
        let sa = SockAddrInet port loopback
        bracket (socket AF_INET Stream defaultProtocol) close $ \filler -> do
          connect filler sa
          start <- getCurrentTime
          r <- try (withConnection sa (\_ -> return ()))
          end <- getCurrentTime
          either (\(_ :: IOException) -> True) (const False) r `shouldBe` True
          end `diffUTCTime` start `shouldSatisfy` (\d -> d >= 4.5 && d < 8)

  describe "Unix sockets" $ do
    it "reads unix:PATH as a Unix socket, and an empty path as nothing" $ do
      toSockAddr btcRegTest "unix:/run/node/p2p.sock" `shouldReturn` [SockAddrUnix "/run/node/p2p.sock"]
      toSockAddr btcRegTest "unix:" `shouldReturn` []

    it "never takes a Unix socket for an address worth relaying, and groups it as local" $ do
      isRoutable (SockAddrUnix "/run/node/p2p.sock") `shouldBe` False
      netGroup (SockAddrUnix "/run/node/p2p.sock") `shouldBe` LocalGroup

    it "gives the zero address of a Unix socket for the version message" $ do
      peerHostAddress (SockAddrUnix "/run/node/p2p.sock") `shouldBe` inetHostAddress 0 0
      Just (peerHostAddress (v4 (45, 1, 2, 3))) `shouldBe` sockToHostAddress (v4 (45, 1, 2, 3))

    it "opens a connection to a Unix socket, which carries bytes both ways" $
      withSystemTempDirectory "haskoin-node-unix" $ \dir -> do
        let path = dir <> "/peer.sock"
            listener = do
              s <- socket AF_UNIX Stream defaultProtocol
              bind s (SockAddrUnix path)
              listen s 1
              return s
            -- answer what the node sends with the same bytes
            echo srv = bracket (fst <$> accept srv) close $ \c -> recv c 64 >>= sendAll c
        bracket listener close $ \srv ->
          withAsync (echo srv) $ \_ -> do
            got <- newIORef Nothing
            withConnection (SockAddrUnix path) $ \conduits -> do
              runConduit (yield (C.pack "version") .| conduits.outboundConduit)
              runConduit (conduits.inboundConduit .| await) >>= writeIORef got
            readIORef got `shouldReturn` Just (C.pack "version")

    it "fails to open a connection to a Unix socket that is not there" $
      withSystemTempDirectory "haskoin-node-unix" $ \dir -> do
        r <- try (withConnection (SockAddrUnix (dir <> "/nobody.sock")) (\_ -> return ()))
        either (\(_ :: IOException) -> True) (const False) r `shouldBe` True

  describe "network groups" $ do
    -- 45.1.2.3 is 0x2d010203.
    it "groups IPv4 addresses by their first two bytes, whatever the port" $ do
      netGroup (SockAddrInet 1000 (tupleToHostAddress (45, 1, 2, 3))) `shouldBe` IPv4Group 45 1
      netGroup (v4 (45, 1, 200, 9)) `shouldBe` IPv4Group 45 1
      netGroup (v4 (45, 2, 0, 1)) `shouldBe` IPv4Group 45 2

    it "groups IPv6 addresses that carry an IPv4 address by that address" $ do
      netGroup (v6 (0, 0, 0, 0, 0, 0xffff, 0x2d01, 0x0203)) `shouldBe` IPv4Group 45 1
      netGroup (v6 (0x0064, 0xff9b, 0, 0, 0, 0, 0x2d01, 0x0203)) `shouldBe` IPv4Group 45 1
      netGroup (v6 (0x2002, 0x2d01, 0x0203, 0, 0, 0, 0, 1)) `shouldBe` IPv4Group 45 1
      -- Teredo inverts the bits: 0xffffffff - 0x2d010203 = 0xd2fefdfc
      netGroup (v6 (0x2001, 0, 0, 0, 0, 0, 0xd2fe, 0xfdfc)) `shouldBe` IPv4Group 45 1

    it "groups other IPv6 addresses by their first four bytes" $ do
      netGroup (v6 (0x2a01, 0x04f8, 0x0001, 0, 0, 0, 0, 1))
        `shouldBe` IPv6Group [0x2a, 0x01, 0x04, 0xf8]
      netGroup (v6 (0x2a01, 0x04f8, 0xffff, 0, 0, 0, 0, 1))
        `shouldBe` IPv6Group [0x2a, 0x01, 0x04, 0xf8]

    it "groups Hurricane Electric addresses by 36 bits" $
      -- the fifth byte 0x12 with its low four bits set: 0x1f
      netGroup (v6 (0x2001, 0x0470, 0x1234, 0, 0, 0, 0, 1))
        `shouldBe` IPv6Group [0x20, 0x01, 0x04, 0x70, 0x1f]

    it "puts loopback and unroutable addresses in groups of their own" $ do
      netGroup (v4 (127, 0, 0, 1)) `shouldBe` LocalGroup
      netGroup (v6 (0, 0, 0, 0, 0, 0, 0, 1)) `shouldBe` LocalGroup
      netGroup (v4 (10, 0, 0, 1)) `shouldBe` UnroutableGroup

  let net = btcRegTest
  describe "addresses" $ do
    it "parses host and service"
      $ forM_
        [ ("localhost", (Just "localhost", Nothing)),
          ("::1", (Just "::1", Nothing)),
          ("localhost:8080", (Just "localhost", Just "8080")),
          ("example.com", (Just "example.com", Nothing)),
          ("api.example.com:443", (Just "api.example.com", Just "443")),
          ("api.example.com:http", (Just "api.example.com", Just "http")),
          ("[::1]", (Just "::1", Nothing)),
          ("[::1]:8080", (Just "::1", Just "8080")),
          ("[2002::dead:beef]:ssh", (Just "2002::dead:beef", Just "ssh"))
        ]
      $ \(s, r) -> toHostService s `shouldBe` r

    it "resolves numeric addresses with the default port" $ do
      as <- toSockAddr net "127.0.0.1"
      map show as `shouldContain` ["127.0.0.1:" <> show net.defaultPort]

    it "returns no addresses for unresolvable hosts" $
      toSockAddr net "host.invalid" `shouldReturn` []

    it "keeps an explicit port" $ do
      as <- toSockAddr net "127.0.0.1:1234"
      map show as `shouldContain` ["127.0.0.1:1234"]

    -- IPv4 only: resolving an IPv6 address needs IPv6 on the host, which
    -- containers and CI runners often lack. The IPv6 forms are still parsed
    -- by the toHostService tests above, which need no resolver.
    prop "resolves any numeric IPv4 address to itself" $ \(e, w) -> do
      let a = SockAddrInet (toEnum (e `mod` 65536)) w
      s <- toSockAddr net (show a)
      s `shouldStartWith` [a]
