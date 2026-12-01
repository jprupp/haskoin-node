-- | The tests of Bitcoin Core for its eviction of inbound peers
-- (@src\/test\/net_peer_eviction_tests.cpp@ of release 32.1), and tests of
-- the parts they leave out.
--
-- The cases of @peer_protection_test@ below were translated from the C++ by
-- a script, one record for each call of @IsProtected@, with the comment that
-- precedes it. Upstream runs each case once, on candidates drawn from a
-- fixed seed and shuffled; here each case is a property over the candidates
-- and their order.
module Haskoin.Node.EvictionSpec (spec) where

import Data.List (isSubsequenceOf, sort, sortOn, zip4)
import Data.Maybe (isJust, isNothing)
import Data.Ord (Down (..))
import Haskoin (AddressNetwork (..))
import Haskoin.Node.Eviction
import Test.Hspec
import Test.Hspec.QuickCheck (prop)
import Test.QuickCheck

-- | Candidates as @GetRandomNodeEvictionCandidates@ of
-- @src\/test\/util\/net.cpp@ draws them: inbound, without @noban@, and
-- named by their position.
candidates :: Int -> Gen [Candidate Int]
candidates n = mapM one [0 .. n - 1]
  where
    one i = do
      connected <- choose (0, 99)
      minPing <- choose (0, 99)
      lastBlockTime <- choose (0, 99)
      lastTxTime <- choose (0, 99)
      relevantServices <- arbitrary
      relayTxs <- arbitrary
      bloomFilter <- arbitrary
      keyedNetGroup <- choose (0, 99)
      preferEvict <- arbitrary
      isLocal <- arbitrary
      network <- elements allNetworks
      return
        Candidate
          { peer = i,
            connected,
            minPing,
            lastBlockTime,
            lastTxTime,
            relevantServices,
            relayTxs,
            bloomFilter,
            keyedNetGroup,
            preferEvict,
            isLocal,
            network,
            noBan = False,
            inbound = True
          }

-- | The networks that a candidate of upstream may have (@ALL_NETWORKS@):
-- unroutable and internal count here as a network that is not known.
allNetworks :: [AddressNetwork]
allNetworks = [AddrUnknown 0, AddrIPv4, AddrIPv6, AddrTorV3, AddrI2P, AddrCJDNS, AddrUnknown 255]

-- | Candidates after a setup, in any order.
shuffled :: Int -> (Int -> Int -> Candidate Int -> Candidate Int) -> Gen [Candidate Int]
shuffled n f = candidates n >>= shuffle . map (\c -> f n c.peer c)

-- | One call of @IsProtected@.
data ProtectCase = ProtectCase
  { peers :: Int,
    setup :: Int -> Int -> Candidate Int -> Candidate Int,
    protected :: [Int],
    unprotected :: [Int]
  }

-- | The body of @IsProtected@: half of the candidates remain, none of them
-- is one that the case protects, and all those it leaves open are there.
isProtected :: ProtectCase -> Property
isProtected c =
  forAll (shuffled c.peers c.setup) $ \cs ->
    let left = map (.peer) (protectByRatio cs)
        size = length cs
     in conjoin
          [ counterexample "half are protected" (length left === size - size `div` 2),
            counterexample "protected" (filter (`elem` left) c.protected === []),
            counterexample "unprotected" (filter (`notElem` left) c.unprotected === [])
          ]

-- | The number of peers of most cases of upstream.
numPeers :: Int
numPeers = 12

-- | Nothing that every setup has to do: the name is the position.
always :: Int -> Int -> Candidate Int -> Candidate Int
always _ _ c = c

protectCases :: [ProtectCase]
protectCases =
  [ -- Expect half of the peers with greatest uptime (the lowest m_connected) to be protected from
    -- eviction.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = False,
              network = AddrIPv4
            },
        protected = [0, 1, 2, 3, 4, 5],
        unprotected = [6, 7, 8, 9, 10, 11]
      },
    -- Verify in the opposite direction.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (n - i),
              isLocal = False,
              network = AddrIPv6
            },
        protected = [6, 7, 8, 9, 10, 11],
        unprotected = [0, 1, 2, 3, 4, 5]
      },
    -- Expect 1/4 onion peers to be protected from eviction, if no localhost, I2P, or CJDNS peers.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { isLocal = False,
              network = if i == 3 || i == 8 || i == 9 then AddrTorV3 else AddrIPv4
            },
        protected = [3, 8, 9],
        unprotected = []
      },
    -- Expect 1/4 onion peers and 1/4 of the other peers to be protected, sorted by longest uptime (lowest
    -- m_connected), if no localhost, I2P or CJDNS peers.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = False,
              network = if i == 3 || i > 7 then AddrTorV3 else AddrIPv6
            },
        protected = [0, 1, 2, 3, 8, 9],
        unprotected = [4, 5, 6, 7, 10, 11]
      },
    -- Expect 1/4 localhost peers to be protected from eviction, if no onion, I2P, or CJDNS peers.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { isLocal = i == 1 || i == 9 || i == 11,
              network = AddrIPv4
            },
        protected = [1, 9, 11],
        unprotected = []
      },
    -- Expect 1/4 localhost peers and 1/4 of the other peers to be protected, sorted by longest uptime
    -- (lowest m_connected), if no onion, I2P, or CJDNS peers.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i > 6,
              network = AddrIPv6
            },
        protected = [0, 1, 2, 7, 8, 9],
        unprotected = [3, 4, 5, 6, 10, 11]
      },
    -- Expect 1/4 I2P peers to be protected from eviction, if no onion, localhost, or CJDNS peers.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { isLocal = False,
              network = if i == 2 || i == 7 || i == 10 then AddrI2P else AddrIPv4
            },
        protected = [2, 7, 10],
        unprotected = []
      },
    -- Expect 1/4 I2P peers and 1/4 of the other peers to be protected, sorted by longest uptime (lowest
    -- m_connected), if no onion, localhost, or CJDNS peers.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = False,
              network = if i == 4 || i > 8 then AddrI2P else AddrIPv6
            },
        protected = [0, 1, 2, 4, 9, 10],
        unprotected = [3, 5, 6, 7, 8, 11]
      },
    -- Expect 1/4 CJDNS peers to be protected from eviction, if no onion, localhost, or I2P peers.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { isLocal = False,
              network = if i == 2 || i == 7 || i == 10 then AddrCJDNS else AddrIPv4
            },
        protected = [2, 7, 10],
        unprotected = []
      },
    -- Expect 1/4 CJDNS peers and 1/4 of the other peers to be protected, sorted by longest uptime (lowest
    -- m_connected), if no onion, localhost, or I2P peers.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = False,
              network = if i == 4 || i > 8 then AddrCJDNS else AddrIPv6
            },
        protected = [0, 1, 2, 4, 9, 10],
        unprotected = [3, 5, 6, 7, 8, 11]
      },
    -- Combined test: expect having 1 localhost and 1 onion peer out of 4 to protect 1 localhost, 0 onion
    -- and 1 other peer, sorted by longest uptime; stable sort breaks tie with array order of localhost
    -- first.
    ProtectCase
      { peers = 4,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 4,
              network = if i == 3 then AddrTorV3 else AddrIPv4
            },
        protected = [0, 4],
        unprotected = [1, 2]
      },
    -- Combined test: expect having 1 localhost and 1 onion peer out of 7 to protect 1 localhost, 0 onion,
    -- and 2 other peers (3 total), sorted by uptime; stable sort breaks tie with array order of localhost
    -- first.
    ProtectCase
      { peers = 7,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 6,
              network = if i == 5 then AddrTorV3 else AddrIPv4
            },
        protected = [0, 1, 6],
        unprotected = [2, 3, 4, 5]
      },
    -- Combined test: expect having 1 localhost and 1 onion peer out of 8 to protect protect 1 localhost, 1
    -- onion and 2 other peers (4 total), sorted by uptime; stable sort breaks tie with array order of
    -- localhost first.
    ProtectCase
      { peers = 8,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 6,
              network = if i == 5 then AddrTorV3 else AddrIPv4
            },
        protected = [0, 1, 5, 6],
        unprotected = [2, 3, 4, 7]
      },
    -- Combined test: expect having 3 localhost and 3 onion peers out of 12 to protect 2 localhost and 1
    -- onion, plus 3 other peers, sorted by longest uptime; stable sort breaks ties with the array order of
    -- localhost first.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 6 || i == 9 || i == 11,
              network = if i == 7 || i == 8 || i == 10 then AddrTorV3 else AddrIPv6
            },
        protected = [0, 1, 2, 6, 7, 9],
        unprotected = [3, 4, 5, 8, 10, 11]
      },
    -- Combined test: expect having 4 localhost and 1 onion peer out of 12 to protect 2 localhost and 1
    -- onion, plus 3 other peers, sorted by longest uptime.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i > 4 && i < 9,
              network = if i == 10 then AddrTorV3 else AddrIPv4
            },
        protected = [0, 1, 2, 5, 6, 10],
        unprotected = [3, 4, 7, 8, 9, 11]
      },
    -- Combined test: expect having 4 localhost and 2 onion peers out of 16 to protect 2 localhost and 2
    -- onions, plus 4 other peers, sorted by longest uptime.
    ProtectCase
      { peers = 16,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 6 || i == 9 || i == 11 || i == 12,
              network = if i == 8 || i == 10 then AddrTorV3 else AddrIPv6
            },
        protected = [0, 1, 2, 3, 6, 8, 9, 10],
        unprotected = [4, 5, 7, 11, 12, 13, 14, 15]
      },
    -- Combined test: expect having 5 localhost and 1 onion peer out of 16 to protect 3 localhost
    -- (recovering the unused onion slot), 1 onion, and 4 others, sorted by longest uptime.
    ProtectCase
      { peers = 16,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i > 10,
              network = if i == 10 then AddrTorV3 else AddrIPv4
            },
        protected = [0, 1, 2, 3, 10, 11, 12, 13],
        unprotected = [4, 5, 6, 7, 8, 9, 14, 15]
      },
    -- Combined test: expect having 1 localhost and 4 onion peers out of 16 to protect 1 localhost and 3
    -- onions (recovering the unused localhost slot), plus 4 others, sorted by longest uptime.
    ProtectCase
      { peers = 16,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 15,
              network = if i > 6 && i < 11 then AddrTorV3 else AddrIPv6
            },
        protected = [0, 1, 2, 3, 7, 8, 9, 15],
        unprotected = [5, 6, 10, 11, 12, 13, 14]
      },
    -- Combined test: expect having 2 onion and 4 I2P out of 12 peers to protect 2 onion (prioritized for
    -- having fewer candidates) and 1 I2P, plus 3 others, sorted by longest uptime.
    ProtectCase
      { peers = numPeers,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = False,
              network =
                if i == 8 || i == 10 then AddrTorV3 else
                if i == 6 || i == 9 || i == 11 || i == 12 then AddrI2P
                  else AddrIPv4
            },
        protected = [0, 1, 2, 6, 8, 10],
        unprotected = [3, 4, 5, 7, 9, 11]
      },
    -- Combined test: expect having 1 localhost, 1 I2P and 1 onion peer out of 4 to protect 1 I2P, 0
    -- localhost, 0 onion and 1 other peer (2 total), sorted by longest uptime; stable sort breaks tie with
    -- array order of I2P first.
    ProtectCase
      { peers = 4,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 2,
              network = if i == 3 then AddrI2P else if i == 1 then AddrTorV3 else AddrIPv6
            },
        protected = [0, 3],
        unprotected = [1, 2]
      },
    -- Combined test: expect having 1 localhost, 1 I2P and 1 onion peer out of 7 to protect 1 I2P, 0
    -- localhost, 0 onion and 2 other peers (3 total) sorted by longest uptime; stable sort breaks tie with
    -- array order of I2P first.
    ProtectCase
      { peers = 7,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 4,
              network = if i == 6 then AddrI2P else if i == 5 then AddrTorV3 else AddrIPv6
            },
        protected = [0, 1, 6],
        unprotected = [2, 3, 4, 5]
      },
    -- Combined test: expect having 1 localhost, 1 I2P and 1 onion peer out of 8 to protect 1 I2P, 1
    -- localhost, 0 onion and 2 other peers (4 total) sorted by uptime; stable sort breaks tie with array
    -- order of I2P then localhost.
    ProtectCase
      { peers = 8,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 6,
              network = if i == 5 then AddrI2P else if i == 4 then AddrTorV3 else AddrIPv6
            },
        protected = [0, 1, 5, 6],
        unprotected = [2, 3, 4, 7]
      },
    -- Combined test: expect having 4 localhost, 2 I2P, and 2 onion peers out of 16 to protect 1 localhost,
    -- 2 I2P, and 1 onion (4/16 total), plus 4 others for 8 total, sorted by longest uptime.
    ProtectCase
      { peers = 16,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 6 || i > 11,
              network =
                if i == 7 || i == 11 then AddrI2P else
                if i == 9 || i == 10 then AddrTorV3
                  else AddrIPv4
            },
        protected = [0, 1, 2, 3, 6, 7, 9, 11],
        unprotected = [4, 5, 8, 10, 12, 13, 14, 15]
      },
    -- Combined test: expect having 1 localhost, 8 I2P and 1 onion peer out of 24 to protect 1, 4, and 1 (6
    -- total), plus 6 others for 12/24 total, sorted by longest uptime.
    ProtectCase
      { peers = 24,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 12,
              network =
                if i > 14 && i < 23 then AddrI2P else
                if i == 23 then AddrTorV3
                  else AddrIPv6
            },
        protected = [0, 1, 2, 3, 4, 5, 12, 15, 16, 17, 18, 23],
        unprotected = [6, 7, 8, 9, 10, 11, 13, 14, 19, 20, 21, 22]
      },
    -- Combined test: expect having 1 localhost, 3 I2P and 6 onion peers out of 24 to protect 1, 3, and 2
    -- (6 total, I2P has fewer candidates and so gets the unused localhost slot), plus 6 others for 12/24
    -- total, sorted by longest uptime.
    ProtectCase
      { peers = 24,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 15,
              network =
                if i == 12 || i == 14 || i == 17 then AddrI2P else
                if i > 17 then AddrTorV3
                  else AddrIPv4
            },
        protected = [0, 1, 2, 3, 4, 5, 12, 14, 15, 17, 18, 19],
        unprotected = [6, 7, 8, 9, 10, 11, 13, 16, 20, 21, 22, 23]
      },
    -- Combined test: expect having 1 localhost, 7 I2P and 4 onion peers out of 24 to protect 1 localhost,
    -- 2 I2P, and 3 onions (6 total), plus 6 others for 12/24 total, sorted by longest uptime.
    ProtectCase
      { peers = 24,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 13,
              network =
                if i > 16 then AddrI2P else
                if i == 12 || i == 14 || i == 15 || i == 16 then AddrTorV3
                  else AddrIPv6
            },
        protected = [0, 1, 2, 3, 4, 5, 12, 13, 14, 15, 17, 18],
        unprotected = [6, 7, 8, 9, 10, 11, 16, 19, 20, 21, 22, 23]
      },
    -- Combined test: expect having 8 localhost, 4 CJDNS, and 3 onion peers out of 24 to protect 2 of each
    -- (6 total), plus 6 others for 12/24 total, sorted by longest uptime.
    ProtectCase
      { peers = 24,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i > 15,
              network =
                if i > 10 && i < 15 then AddrCJDNS else
                if i > 6 && i < 10 then AddrTorV3
                  else AddrIPv4
            },
        protected = [0, 1, 2, 3, 4, 5, 7, 8, 11, 12, 16, 17],
        unprotected = [6, 9, 10, 13, 14, 15, 18, 19, 20, 21, 22, 23]
      },
    -- Combined test: expect having 1 CJDNS, 1 I2P, 1 localhost and 1 onion peer out of 5 to protect 1
    -- CJDNS, 0 I2P, 0 localhost, 0 onion and 1 other peer (2 total), sorted by longest uptime; stable sort
    -- breaks tie with array order of CJDNS first.
    ProtectCase
      { peers = 5,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 3,
              network =
                if i == 4 then AddrCJDNS else
                if i == 1 then AddrI2P else
                if i == 2 then AddrTorV3
                  else AddrIPv6
            },
        protected = [0, 4],
        unprotected = [1, 2, 3]
      },
    -- Combined test: expect having 1 CJDNS, 1 I2P, 1 localhost and 1 onion peer out of 7 to protect 1
    -- CJDNS, 0, I2P, 0 localhost, 0 onion and 2 other peers (3 total) sorted by longest uptime; stable
    -- sort breaks tie with array order of CJDNS first.
    ProtectCase
      { peers = 7,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 4,
              network =
                if i == 6 then AddrCJDNS else
                if i == 5 then AddrI2P else
                if i == 3 then AddrTorV3
                  else AddrIPv4
            },
        protected = [0, 1, 6],
        unprotected = [2, 3, 4, 5]
      },
    -- Combined test: expect having 1 CJDNS, 1 I2P, 1 localhost and 1 onion peer out of 8 to protect 1
    -- CJDNS, 1 I2P, 0 localhost, 0 onion and 2 other peers (4 total) sorted by longest uptime; stable sort
    -- breaks tie with array order of CJDNS first.
    ProtectCase
      { peers = 8,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 3,
              network =
                if i == 5 then AddrCJDNS else
                if i == 6 then AddrI2P else
                if i == 3 then AddrTorV3
                  else AddrIPv6
            },
        protected = [0, 1, 5, 6],
        unprotected = [2, 3, 4, 7]
      },
    -- Combined test: expect having 2 CJDNS, 2 I2P, 4 localhost, and 2 onion peers out of 16 to protect 1
    -- CJDNS, 1 I2P, 1 localhost, 1 onion (4/16 total), plus 4 others for 8 total, sorted by longest
    -- uptime.
    ProtectCase
      { peers = 16,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i > 5,
              network =
                if i == 11 || i == 15 then AddrCJDNS else
                if i == 10 || i == 14 then AddrI2P else
                if i == 8 || i == 9 then AddrTorV3
                  else AddrIPv4
            },
        protected = [0, 1, 2, 3, 6, 8, 10, 11],
        unprotected = [4, 5, 7, 9, 12, 13, 14, 15]
      },
    -- Combined test: expect having 6 CJDNS, 1 I2P, 1 localhost, and 4 onion peers out of 24 to protect 2
    -- CJDNS, 1 I2P, 1 localhost, and 2 onions (6 total), plus 6 others for 12/24 total, sorted by longest
    -- uptime.
    ProtectCase
      { peers = 24,
        setup = \n i c ->
          always n i c
            { connected = fromIntegral (i),
              isLocal = i == 13,
              network =
                if i > 17 then AddrCJDNS else
                if i == 17 then AddrI2P else
                if i == 12 || i == 14 || i == 15 || i == 16 then AddrTorV3
                  else AddrIPv6
            },
        protected = [0, 1, 2, 3, 4, 5, 12, 13, 14, 17, 18, 19],
        unprotected = [6, 7, 8, 9, 10, 11, 15, 16, 20, 21, 22, 23]
      }
  ]

-- | @IsEvicted@: whether one of the peers named is the one evicted.
isEvicted :: [Int] -> [Candidate Int] -> Bool
isEvicted ids cs = maybe False (`elem` ids) (selectNodeToEvict CoreEviction cs)

-- | One check of the loop of @peer_eviction_test@: with any number of
-- candidates below 200 and this setup, none of the peers named is evicted.
neverEvicted :: String -> (Int -> Int -> Candidate Int -> Candidate Int) -> [Int] -> Spec
neverEvicted what f ids =
  prop what $
    forAll (choose (0, 199)) $ \n ->
      forAll (shuffled n f) $ \cs -> not (isEvicted ids cs)

spec :: Spec
spec = do
  invariants
  describe "peer_protection_test of Bitcoin Core" $
    mapM_
      (\(i, c) -> prop ("case " <> show i) (isProtected c))
      (zip [1 :: Int ..] protectCases)
  describe "peer_eviction_test of Bitcoin Core" $ do
    neverEvicted
      "protects the four highest network groups"
      (\n i c -> c {keyedNetGroup = fromIntegral (n - i)})
      [0 .. 3]
    neverEvicted
      "protects the eight lowest ping times"
      (\_ i c -> c {minPing = fromIntegral i})
      [0 .. 7]
    neverEvicted
      "protects the four that last sent a transaction"
      (\n i c -> c {lastTxTime = fromIntegral (n - i)})
      [0 .. 3]
    neverEvicted
      "protects up to eight that relay no transactions and last sent a block"
      blockRelay
      [0 .. 7]
    neverEvicted
      "protects the four that last sent a block"
      (\n i c -> c {lastBlockTime = fromIntegral (n - i)})
      [0 .. 3]
    neverEvicted "protects both kinds of block peers together" blockRelay [0 .. 11]
    neverEvicted
      "protects all of them together"
      ( \n i c ->
          c
            { keyedNetGroup = fromIntegral (n - i),
              minPing = fromIntegral i,
              lastTxTime = fromIntegral (n - i),
              lastBlockTime = fromIntegral (n - i)
            }
      )
      [0 .. 19]
    prop "evicts one of 29 candidates or more" $
      forAll (choose (29, 199)) $ \n ->
        forAll (candidates n) $ isJust . selectNodeToEvict CoreEviction
    prop "evicts none of 20 candidates or fewer" $
      forAll (choose (0, 20)) $ \n ->
        forAll (candidates n) $ isNothing . selectNodeToEvict CoreEviction
  describe "what the tests of Bitcoin Core leave out" $ do
    prop "evicts a candidate that it was given, inbound and without noban" $ \(Mixed cs) ->
      forAll (elements [CoreEviction, BchnEviction]) $ \rules ->
        case selectNodeToEvict rules cs of
          Nothing -> property True
          Just k -> property (any (\c -> c.peer == k && evictable c) cs)
    prop "considers only the discouraged ones when some are left" $
      forAll (choose (40, 100)) $ \n ->
        forAll (shuffled n (\_ i c -> c {preferEvict = even i})) $ \cs ->
          fmap even (selectNodeToEvict CoreEviction cs) === Just True
    it "picks the first peer of the network group with the most peers" $ do
      let c i g t = (plain i) {keyedNetGroup = g, connected = t}
      -- the larger group, whatever the times
      youngestOfLargestGroup [c 1 1 1, c 2 2 9, c 3 1 0] `shouldBe` Just 1
      -- of two groups of one size, the one whose first peer connected last
      youngestOfLargestGroup [c 1 1 5, c 2 2 9, c 3 1 1, c 4 2 1] `shouldBe` Just 2
      youngestOfLargestGroup [c 1 1 9, c 2 2 5, c 3 1 1, c 4 2 1] `shouldBe` Just 1
      -- and the earlier one when the times are equal too
      youngestOfLargestGroup [c 1 1 5, c 2 2 5, c 3 1 1, c 4 2 1] `shouldBe` Just 1
      youngestOfLargestGroup [c 7 3 0] `shouldBe` Just 7
      youngestOfLargestGroup ([] :: [Candidate Int]) `shouldBe` Nothing
    it "evicts the youngest peer of the largest network group" $ do
      let base i =
            Candidate
              { peer = i :: Int,
                connected = fromIntegral i,
                minPing = 0,
                lastBlockTime = 0,
                lastTxTime = 0,
                relevantServices = False,
                relayTxs = True,
                bloomFilter = False,
                keyedNetGroup = 0,
                preferEvict = False,
                isLocal = False,
                network = AddrIPv4,
                noBan = False,
                inbound = True
              }
          -- every peer is of group 0 but the last ten, which are of group 1
          cs = [(base i) {keyedNetGroup = if i >= 50 then 1 else 0} | i <- [0 .. 59]]
          left = selectNodeToEvict CoreEviction cs
      -- the protections take the four of the highest group value and those
      -- connected longest; the youngest of group 0 that is left goes
      left `shouldSatisfy` isJust
      fmap (< 50) left `shouldBe` Just True
    prop "Bitcoin Cash Node protects the longest connected half of what is left" $
      forAll (choose (0, 100)) $ \n ->
        forAll (shuffled n (\_ i c -> c {connected = fromIntegral i})) $ \cs ->
          let left = selectNodeToEvict BchnEviction cs
           in conjoin
                [ counterexample "evicts with 41 or more" (n < 41 || isJust left),
                  counterexample "evicts none with 20 or fewer" (n > 20 || isNothing left)
                ]
  describe "the slots of -maxconnections" $ do
    it "splits the default as the nodes do" $
      counts (connectionLimits defaultMaxConnections) `shouldBe` (8, 2, 11, 114)
    it "leaves no inbound slot at 11 connections or fewer" $
      map ((.inboundSlots) . connectionLimits) [-1, 0, 5, 8, 9, 10, 11, 12] `shouldBe` [0, 0, 0, 0, 0, 0, 0, 1]
    it "fills the outbound slots first" $
      map ((\l -> (l.outboundFullRelay, l.outboundBlockRelay)) . connectionLimits) [0, 5, 8, 9, 10, 11]
        `shouldBe` [(0, 0), (5, 0), (8, 0), (8, 1), (8, 2), (8, 2)]
    prop "never gives away more than it has, but for the feeler" $ \n ->
      let l = connectionLimits n
       in l.inboundSlots >= 0
            && l.automaticOutbound == l.outboundFullRelay + l.outboundBlockRelay + maxFeeler
            && l.inboundSlots + l.automaticOutbound <= max 0 n + maxFeeler
  describe "an accepted connection" $ do
    let admit slots count noban banned discouraged = admitInbound CoreEviction slots count noban banned discouraged
    it "is kept while there is a slot" $
      admit 2 1 False False False ([] :: [Candidate Int]) `shouldBe` Admit
    it "is dropped when banned, unless it has noban" $ do
      admit 2 0 False True False ([] :: [Candidate Int]) `shouldBe` DropBanned
      admit 2 0 True True False ([] :: [Candidate Int]) `shouldBe` Admit
    it "is dropped when discouraged and it would take the last slot" $ do
      admit 3 1 False False True ([] :: [Candidate Int]) `shouldBe` Admit
      admit 3 2 False False True ([] :: [Candidate Int]) `shouldBe` DropDiscouraged
      admit 3 2 True False True ([] :: [Candidate Int]) `shouldBe` Admit
    it "is dropped when the slots are full and nobody can be evicted" $
      admit 2 2 False False False ([] :: [Candidate Int]) `shouldBe` DropFull
    prop "takes the place of the evicted peer when the slots are full" $
      forAll (candidates 40) $ \cs ->
        admit 40 40 False False False cs
          === maybe DropFull AdmitEvicting (selectNodeToEvict CoreEviction cs)

-- | The four counts of a split, in the order of their fields.
counts :: ConnectionLimits -> (Int, Int, Int, Int)
counts l = (l.outboundFullRelay, l.outboundBlockRelay, l.automaticOutbound, l.inboundSlots)

-- | The invariants of "Haskoin.Node.Eviction" that @docs\/invariants.md@
-- lists, one property each, over candidates of every kind.
invariants :: Spec
invariants = describe "invariants" $ do
  prop "makes an Evictable of exactly the candidates that evictable allows" $ \(Mixed cs) ->
    map (fmap evictableCandidate . toEvictable) cs
      === [if evictable c then Just c else Nothing | c <- cs]
  prop "chooses one of the candidates given, inbound and without noban" $ \(Mixed cs) ->
    forAll (elements [CoreEviction, BchnEviction]) $ \rules ->
      case evictableCandidate <$> selectCandidate rules cs of
        Nothing -> property True
        Just c -> property (c `elem` cs && c.inbound && not c.noBan)
  prop "never chooses one of the four evictable peers of the highest network groups" $
    forAll distinctMixed $ \cs ->
      forAll (elements [CoreEviction, BchnEviction]) $ \rules ->
        let top = take 4 (sortOn (Down . (.keyedNetGroup)) (filter evictable cs))
         in notChosen rules top cs
  prop "never chooses one of the eight evictable peers with the lowest ping" $
    forAll distinctMixed $ \cs ->
      forAll (elements [CoreEviction, BchnEviction]) $ \rules ->
        notChosen rules (take 8 (sortOn (.minPing) (filter evictable cs))) cs
  prop "never chooses one of the four evictable peers that last sent a transaction" $
    forAll distinctMixed $ \cs ->
      forAll (elements [CoreEviction, BchnEviction]) $ \rules ->
        notChosen rules (take 4 (sortOn (Down . (.lastTxTime)) (filter evictable cs))) cs
  prop "chooses a peer whenever 29 are evictable, on Bitcoin Core" $
    forAll (choose (29, 120)) $ \n -> forAll (mixedWith n) $ isJust . selectNodeToEvict CoreEviction
  prop "chooses a peer whenever 21 are evictable, on Bitcoin Cash Node" $
    forAll (choose (21, 120)) $ \n -> forAll (mixedWith n) $ isJust . selectNodeToEvict BchnEviction
  prop "protects half of the candidates by ratio, rounded down, and keeps only candidates given" $
    \(Mixed cs) ->
      let left = protectByRatio cs
       in conjoin
            [ length left === length cs - length cs `div` 2,
              counterexample "not among those given" $
                sort (map (.peer) left) `isSubsequenceOf` sort (map (.peer) cs)
            ]
  prop "splits the connections within their limits, the outbound slots first" $ \n ->
    let l = connectionLimits n
        (full, blocks, automatic, inbound) = counts l
     in conjoin
          [ counterexample "full relay" (full >= 0 && full <= maxOutboundFullRelay),
            counterexample "block relay" (blocks >= 0 && blocks <= maxBlockRelayOnly),
            automatic === full + blocks + maxFeeler,
            counterexample "inbound" (inbound >= 0),
            counterexample "over the total" (full + blocks + inbound <= max 0 n),
            counterexample "inbound before outbound"
              (inbound == 0 || (full, blocks) == (maxOutboundFullRelay, maxBlockRelayOnly))
          ]
  prop "admits beyond the slots only by evicting a candidate, and never a banned address" $
    \(Mixed cs) (NonNegative slots') (NonNegative count) noban banned discouraged ->
      forAll (elements [CoreEviction, BchnEviction]) $ \rules ->
        case admitInbound rules slots' count noban banned discouraged cs of
          Admit -> counterexample "admitted" (count < slots' && (noban || not banned))
          AdmitEvicting k ->
            counterexample "evicting" $
              count >= slots' && (noban || not banned) && any (\c -> c.peer == k && evictable c) cs
          DropBanned -> counterexample "banned" (banned && not noban)
          DropDiscouraged -> counterexample "discouraged" (discouraged && not noban)
          DropFull -> counterexample "full" (count >= slots')
  where
    notChosen rules protected cs =
      counterexample (show (selectNodeToEvict rules cs)) $
        maybe True (`notElem` map (.peer) protected) (selectNodeToEvict rules cs)

-- | Candidates of every kind whose network groups, pings and times of the
-- last transaction are all different, so that which of them a step
-- protects does not depend on ties.
distinctMixed :: Gen [Candidate Int]
distinctMixed = do
  Mixed cs <- arbitrary
  let n = length cs
  groups <- shuffle [0 .. fromIntegral n - 1]
  pings <- shuffle [0 .. fromIntegral n - 1]
  txs <- shuffle [0 .. fromIntegral n - 1]
  return
    [ c {keyedNetGroup = g, minPing = p, lastTxTime = t}
    | (c, g, p, t) <- zip4 cs groups pings txs
    ]

-- | Candidates of every kind, of which so many are evictable.
mixedWith :: Int -> Gen [Candidate Int]
mixedWith n = do
  Mixed others <- arbitrary
  mine <- candidates n
  let renamed = zipWith (\i c -> c {peer = i}) [n ..] (filter (not . evictable) others)
  shuffle (mine <> renamed)

-- | Candidates of every kind: outbound ones and ones with @noban@ too.
newtype Mixed = Mixed [Candidate Int]
  deriving stock (Show)

instance Arbitrary Mixed where
  arbitrary = do
    n <- choose (0, 120)
    cs <- candidates n
    Mixed <$> mapM kind cs
    where
      kind c = do
        noBan <- frequency [(4, return False), (1, return True)]
        inbound <- frequency [(4, return True), (1, return False)]
        return c {noBan, inbound}

-- | The setup of the block-relay-only checks: every peer sent a block, the
-- first ones last, and the first eight relay no transactions.
blockRelay :: Int -> Int -> Candidate Int -> Candidate Int
blockRelay n i c
  | i <= 7 = c' {relayTxs = False, relevantServices = True}
  | otherwise = c'
  where
    c' = c {lastBlockTime = fromIntegral (n - i)}

-- | A candidate with nothing that protects it.
plain :: Int -> Candidate Int
plain i =
  Candidate
    { peer = i,
      connected = 0,
      minPing = 0,
      lastBlockTime = 0,
      lastTxTime = 0,
      relevantServices = False,
      relayTxs = True,
      bloomFilter = False,
      keyedNetGroup = 0,
      preferEvict = False,
      isLocal = False,
      network = AddrIPv4,
      noBan = False,
      inbound = True
    }
