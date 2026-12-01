-- | Bitcoin Core and Bitcoin Cash Node regtest nodes in a Podman container,
-- run by podman-test ("Test.Podman").
--
-- A container holds up to three nodes, which the tests start and stop with
-- @podman exec@. The container is in a pod of its own with no network: each
-- node's peer-to-peer port is bridged to a Unix socket of the pod, and the
-- node under test connects to it as the peer @unix:PATH@. Tests that run at
-- once each have their own sockets, so they never meet and take no port of
-- the machine. Inside the container, where nothing else runs, the ports are
-- fixed, and the nodes reach each other on @127.0.0.1@.
--
-- The image is built from @test\/regtest\/Containerfile@ and the script it
-- runs, read from the package folder, where the tests run. podman-test
-- tags it by a hash of both, and builds it once for every test process of
-- the machine.
module Regtest.Podman
  ( Impl (..),
    implName,
    implNet,
    Container (..),
    podmanUsable,
    withContainer,
    startNode,
    stopNode,
    freezeNode,
    thawNode,
    cli,
    shell,
    copyInto,
    cliCommand,
    misbehaviourLogged,
    logged,
    hostAddress,
    nodeAddress,
    inboundAddress,
    inboundListener,
    mine,
    mineTo,
    mineAddress,
    otherAddress,
  )
where

import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Exception (finally)
import Control.Monad (forever, unless, void)
import Data.ByteString qualified as B
import Data.Char (isHexDigit)
import Haskoin (Network, bchRegTest, btcRegTest)
import Haskoin.Node (Listener, withConnection)
import Network.Socket (SockAddr (SockAddrUnix))
import System.Directory (doesPathExist)
import System.FilePath (takeDirectory, (</>))
import System.Exit (ExitCode (..))
import Test.Podman
  ( Address (..),
    ContainerSpec (..),
    Endpoint (..),
    Image (..),
    ImageSpec (..),
    Pod,
    PodSpec (..),
    address,
    bridgeImage,
    container,
    containerName,
    execWithin,
    pod,
    podmanUsable,
    socketFolder,
    withPod,
  )
import Test.Podman.Command (podmanStatus)

data Impl = BitcoinCore | BitcoinCashNode
  deriving stock (Eq, Show)

implName :: Impl -> String
implName BitcoinCore = "Bitcoin Core"
implName BitcoinCashNode = "Bitcoin Cash Node"

implNet :: Impl -> Network
implNet BitcoinCore = btcRegTest
implNet BitcoinCashNode = bchRegTest

implDir :: Impl -> FilePath
implDir BitcoinCore = "/opt/bitcoin-core/bin/"
implDir BitcoinCashNode = "/opt/bchn/bin/"

-- | A running container for up to three nodes, in its pod.
data Container = Container
  { pod :: !Pod,
    impl :: !Impl
  }

-- | The peer-to-peer port of node number @i@ in the container. They are two
-- apart, and the RPC ports are above them, because a node may listen on the
-- port above its own for Tor.
p2pPort :: Int -> Int
p2pPort i = 18444 + 2 * i

-- | The RPC port of node number @i@ in the container.
rpcPort :: Int -> Int
rpcPort i = 18454 + 2 * i

-- | Number of nodes that can run in a container.
maxNodes :: Int
maxNodes = 3

-- | The name of the container in its pod.
regtest :: String
regtest = "regtest"

-- | The image of the nodes, from the Containerfile and its script in the
-- package folder.
nodeImage :: IO Image
nodeImage = do
  recipe <- B.readFile "test/regtest/Containerfile"
  script <- B.readFile "test/regtest/install-nodes.sh"
  return $
    Built
      ImageSpec
        { name = "haskoin-node-regtest",
          containerfile = recipe,
          files = [("install-nodes.sh", script)]
        }

-- | Run a container, idle until the tests start its nodes, and remove it
-- afterwards. Its pod is ready at once: the bridges listen on the sockets
-- before any node does, and 'startNode' waits for its node. The container
-- may use 2 GiB of memory, for its three nodes at most, so that a node that
-- runs away fails its test instead of taking the memory of the machine.
withContainer :: Impl -> (Container -> IO a) -> IO a
withContainer impl f = do
  image <- nodeImage
  let spec =
        (container regtest image)
          { memory = Just "2g",
            endpoints = [Bridged ("p2p" <> show i) (p2pPort i) | i <- [0 .. maxNodes - 1]]
          }
  withPod (pod "regtest" [spec, relay]) {ready = []} $ \p -> f Container {pod = p, impl}
  where
    -- The way from a node of the pod to a listener of the test: see
    -- 'inboundListener'.
    relay =
      (container "relay" bridgeImage)
        { memory = Just "64m",
          entrypoint = Just "sh",
          command = ["-c", concatMap rendezvous [0 .. maxInbound - 1] <> "while :; do sleep 3600; done"]
        }
    rendezvous k =
      "while :; do socat TCP-LISTEN:"
        <> show (inboundPort k)
        <> ",reuseaddr,bind=127.0.0.1 UNIX-LISTEN:"
        <> inboundSocket socketFolder k
        <> ",mode=777,unlink-early; done & "

-- | The port of the pod that leads to listener number @k@ of the test.
inboundPort :: Int -> Int
inboundPort k = 28444 + k

-- | The socket of the rendezvous number @k@, in a folder.
inboundSocket :: FilePath -> Int -> FilePath
inboundSocket dir k = dir </> ("in" <> show k <> ".sock")

-- | How many listeners a test may have.
maxInbound :: Int
maxInbound = 2

-- | The address, for the nodes of the pod, of listener number @k@ of the
-- test: what to give @addnode@.
inboundAddress :: Int -> String
inboundAddress k = "127.0.0.1:" <> show (inboundPort k)

-- | A listener for the node under test that a node of the pod can connect
-- to, at 'inboundAddress'.
--
-- The pod has no network, and a container may not connect to a socket of a
-- process of the host: SELinux refuses it. So the two meet in the pod. A
-- relay there waits for the node on a TCP port, and only then makes a Unix
-- socket in the folder of the pod, which the host may connect to; it joins
-- the two connections and starts again when they end. This listener waits
-- for the socket to appear, connects to it, and hands the connection over as
-- one that it accepted. It takes one connection at a time.
inboundListener :: Container -> Int -> IO Listener
inboundListener c k = do
  dir <- case address c.pod "p2p0" of
    UnixSocket path -> return (takeDirectory path)
    a -> fail ("The peer-to-peer endpoint of node 0 is not a socket: " <> show a)
  let path = inboundSocket dir k
      sa = SockAddrUnix path
      waitFor present = do
        there <- doesPathExist path
        unless (there == present) (threadDelay 20000 >> waitFor present)
  return $ \handler -> forever $ do
    waitFor True
    done <- newEmptyMVar
    handler sa (\f -> withConnection sa f `finally` putMVar done ())
    takeMVar done
    -- the relay removes the socket when the connection ends
    waitFor False


dataDir :: Int -> FilePath
dataDir i = "/data/node" <> show i

exec :: Container -> [String] -> IO String
exec c = execWithin 120 c.pod regtest

-- | Start node number @i@ in the container with extra arguments. Data
-- persists across restarts.
startNode :: Container -> Int -> [String] -> IO ()
startNode c i extra = do
  void $ exec c ["mkdir", "-p", dataDir i]
  void . exec c $
    [ implDir c.impl <> "bitcoind",
      "-regtest",
      "-daemon",
      "-datadir=" <> dataDir i,
      "-port=" <> show (p2pPort i),
      "-bind=0.0.0.0:" <> show (p2pPort i),
      "-rpcport=" <> show (rpcPort i),
      "-listen=1",
      "-listenonion=0",
      "-fallbackfee=0.0002",
      "-debug=net"
    ]
      <> extra
  void $ cli' 60 c i ["-rpcwait", "getblockcount"]

-- | Stop node number @i@ and wait until it exits.
stopNode :: Container -> Int -> IO ()
stopNode c i = do
  void $ cli c i ["stop"]
  let pidfile = dataDir i <> "/regtest/bitcoind.pid"
      wait n = do
        (code, _, _) <- podmanStatus 60 ["exec", containerName c.pod regtest, "test", "-e", pidfile]
        unless (code /= ExitSuccess || n > (300 :: Int)) $
          threadDelay 100000 >> wait (n + 1)
  wait 0
  threadDelay 500000

-- | Stop node number @i@ in its tracks, with @SIGSTOP@: its connections stay
-- open and it answers nothing on them, as a peer that hangs does. Its RPC
-- does not answer either until 'thawNode'.
freezeNode :: Container -> Int -> IO ()
freezeNode c i = signalNode c i "STOP"

-- | Let node number @i@ go on after 'freezeNode', with @SIGCONT@.
thawNode :: Container -> Int -> IO ()
thawNode c i = signalNode c i "CONT"

signalNode :: Container -> Int -> String -> IO ()
signalNode c i sig =
  void $ exec c ["sh", "-c", "kill -" <> sig <> " $(cat " <> dataDir i <> "/regtest/bitcoind.pid)"]

cli' :: Int -> Container -> Int -> [String] -> IO String
cli' secs c i args =
  execWithin secs c.pod regtest $
    [ implDir c.impl <> "bitcoin-cli",
      "-regtest",
      "-datadir=" <> dataDir i,
      "-rpcport=" <> show (rpcPort i)
    ]
      <> args

-- | Call RPC method on node number @i@.
cli :: Container -> Int -> [String] -> IO String
cli = cli' 120

-- | The command line of @bitcoin-cli@ for node number @i@, for 'shell'.
cliCommand :: Int -> String
cliCommand i = unwords ["bitcoin-cli", "-regtest", "-datadir=" <> dataDir i, "-rpcport=" <> show (rpcPort i)]

-- | Run a shell script in the container, with the programs of the node
-- implementation on the path, for up to ten minutes: for a loop over many
-- calls, which one @podman exec@ each would make slow.
shell :: Container -> String -> IO String
shell c script =
  execWithin 600 c.pod regtest ["sh", "-c", "PATH=" <> implDir c.impl <> ":$PATH; " <> script]

-- | Copy a file of the machine into the container, for its nodes to read,
-- such as a chain for @-loadblock@ ("Regtest.Bulk").
copyInto :: Container -> FilePath -> FilePath -> IO ()
copyInto c from to = do
  (code, _, err) <- podmanStatus 600 ["cp", from, containerName c.pod regtest <> ":" <> to]
  unless (code == ExitSuccess) $ fail ("podman cp " <> from <> ": " <> err)

-- | Whether node number @i@ wrote in its log that a peer misbehaved. Both
-- nodes log the word when they punish a peer, with the category @net@ or
-- without it.
misbehaviourLogged :: Container -> Int -> IO Bool
misbehaviourLogged c i = logged c i "misbehav"

-- | Whether the log of node number @i@ has a line with these words, in
-- either case. The words go to a shell: letters, digits and spaces only.
logged :: Container -> Int -> String -> IO Bool
logged c i wordsWanted = do
  out <- exec c ["sh", "-c", "grep -c -i '" <> wordsWanted <> "' " <> dataDir i <> "/regtest/debug.log || true"]
  return (filter (`elem` ['0' .. '9']) out /= "0")

-- | Address of node number @i@ for other nodes in the container.
nodeAddress :: Container -> Int -> String
nodeAddress _ i = "127.0.0.1:" <> show (p2pPort i)

-- | The peer of node number @i@ for the node under test: the Unix socket
-- of the pod that is bridged to its peer-to-peer port, as @unix:PATH@.
hostAddress :: Container -> Int -> IO String
hostAddress c i = case address c.pod ("p2p" <> show i) of
  UnixSocket path -> return ("unix:" <> path)
  a -> fail ("The peer-to-peer endpoint of node " <> show i <> " is not a socket: " <> show a)

-- | Regtest address valid for both implementations.
mineAddress :: String
mineAddress = "mipcBbFg9gMiCh81Kj8tqqdgoZub1ZJRfn"

-- | Another regtest address. Mining a replacement chain to a different
-- address avoids recreating blocks identical to invalidated ones.
otherAddress :: String
otherAddress = "mfcGAzvis9JQAb6avB6WBGiGrgWzLxuGaC"

-- | Mine blocks on node number @i@ and return their hashes.
mine :: Container -> Int -> Int -> IO [String]
mine c i n = mineTo c i n mineAddress

-- | Mine blocks to an address on node number @i@ and return their hashes.
mineTo :: Container -> Int -> Int -> String -> IO [String]
mineTo c i n addr = do
  out <- cli' 600 c i ["generatetoaddress", show n, addr]
  return (filter is_hash (words (map clean out)))
  where
    clean x
      | isHexDigit x = x
      | otherwise = ' '
    is_hash w = length w == 64
