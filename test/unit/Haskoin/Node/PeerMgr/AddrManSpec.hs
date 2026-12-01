module Haskoin.Node.PeerMgr.AddrManSpec (spec) where

import Data.Maybe (isJust)
import Data.Word (Word16, Word32)
import Haskoin
import Haskoin.Node.PeerMgr.AddrMan
import Network.Socket (SockAddr (..), tupleToHostAddress, tupleToHostAddress6)
import Test.Hspec
import Test.Hspec.QuickCheck (prop)
import Test.QuickCheck

-- | A routable IPv4 address of the test, in 8.x.y.z.
ipv4 :: Word32 -> SockAddr
ipv4 n =
  SockAddrInet 8333 (tupleToHostAddress (8, fromIntegral (n `div` 65536), fromIntegral (n `div` 256), fromIntegral n))

-- | An addrv2 entry for a socket address, seen now.
entryOf :: Word32 -> SockAddr -> NetworkAddressV2
entryOf now sa = case sockToHostAddress sa of
  Just h -> toNetworkAddressV2 (now, NetworkAddress (nodeNetwork + nodeWitness) h)
  Nothing -> error "no host address"

spec :: Spec
spec = describe "the address manager of the peer manager" $ do
  describe "addresses of sockets" $ do
    prop "an IPv4 address goes there and back" $ \(a, b, c, d, port) ->
      let sa = SockAddrInet (fromIntegral (port :: Word16)) (tupleToHostAddress (a, b, c, d))
       in (fromService =<< toService sa) === Just sa
    prop "an IPv6 address that maps no IPv4 goes there and back" $ \(w0, w7, port) ->
      w0 /= 0 ==>
        let host = tupleToHostAddress6 (w0, 1, 2, 3, 4, 5, 6, w7)
            sa = SockAddrInet6 (fromIntegral (port :: Word16)) 0 host 0
         in (fromService =<< toService sa) === Just sa
    it "takes an IPv6 address that maps IPv4 as IPv4" $ do
      let mapped = SockAddrInet6 8333 0 (tupleToHostAddress6 (0, 0, 0, 0, 0, 0xffff, 0x0808, 0x0404)) 0
      (fromService =<< toService mapped) `shouldBe` Just (SockAddrInet 8333 (tupleToHostAddress (8, 8, 4, 4)))
    it "has no address for a Unix socket" $
      isJust (toService (SockAddrUnix "/tmp/x")) `shouldBe` False
  describe "a book" $ do
    it "learns the addresses of a peer and gives at most 23 percent of them" $ do
      let net = btc
          now = 1764547200
      b <- newAddrBook net (fromIntegral now * 1000000) Nothing Nothing
      learnAddresses b (fromIntegral now) (ipv4 1) [entryOf now (ipv4 n) | n <- [1000 .. 1199]]
      n <- bookSize b
      -- one source group reaches 64 buckets of the new table, and the
      -- addresses of one group share their places: not all are kept
      n `shouldSatisfy` (> 20)
      given <- giveAddresses b (fromIntegral now * 1000000)
      length given `shouldSatisfy` (<= n * 23 `div` 100)
      length given `shouldSatisfy` (> 0)
    it "is kept as peers.dat and read back on another start" $ do
      let net = bch
          now = 1764547200
      b <- newAddrBook net (fromIntegral now * 1000000) Nothing Nothing
      learnAddresses b (fromIntegral now) (ipv4 2) [entryOf now (ipv4 n) | n <- [5000 .. 5099]]
      n <- bookSize b
      bytes <- peersDat b
      b' <- newAddrBook net (fromIntegral now * 1000000) (Just bytes) Nothing
      bookSize b' `shouldReturn` n
    it "starts empty from the peers.dat of another network" $ do
      let now = 1764547200
      b <- newAddrBook btc (fromIntegral now * 1000000) Nothing Nothing
      learnAddresses b (fromIntegral now) (ipv4 3) [entryOf now (ipv4 n) | n <- [7000 .. 7049]]
      bytes <- peersDat b
      b' <- newAddrBook bch (fromIntegral now * 1000000) (Just bytes) Nothing
      bookSize b' `shouldReturn` 0
