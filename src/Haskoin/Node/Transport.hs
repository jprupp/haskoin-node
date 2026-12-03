-- |
-- Module      : Haskoin.Node.Transport
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- The encrypted transport of BIP 324 in front of a connection.
--
-- The node knows a connection as two streams of bytes (@Conduits@), and
-- frames messages of the first transport on them. A transport is something
-- that turns one such pair into another: 'v2Connection' puts the machine of
-- haskoin-core ("Haskoin.Network.Transport", @V2Transport@ of Bitcoin Core
-- 32.1) between the socket and the framing. What the peer sends is
-- decrypted and framed again as messages of the first transport, which the
-- rest of the node reads as before; what the node writes is read back into
-- messages and sent encrypted. Nothing else in the node changes, which is
-- the point of the seam: the protocol machines, the peer manager and the
-- tests see the same messages whatever the transport.
--
-- = The two roles
--
-- * __Initiator__, on a connection that the node opens: it sends its key
--   and garbage at once, as Bitcoin Core does. A peer that speaks only the
--   first transport hangs up without a byte; the transport then says so
--   (@shouldReconnectV1@ of "Haskoin.Network.Transport") and the caller is told, so that the next
--   connection to that address uses the first transport, as Bitcoin Core
--   connects again with it.
-- * __Responder__, on a connection that a peer opens: the machine reads the
--   first sixteen bytes, and a peer of the first transport goes on in it
--   (@FallenBackToV1@), its bytes passed through as they came.
--
-- = The cost
--
-- A message the node sends is parsed once more, from the bytes it framed,
-- to be given to the transport; a block it serves as stored is decoded for
-- that. The alternative, a second framing in the node for the encrypted
-- transport, would touch every place that writes to a peer.
--
-- The keys and the garbage are fresh for each connection, from the entropy
-- of the operating system, as Bitcoin Core draws them.
module Haskoin.Node.Transport
  ( v2Connection,
    TransportFailure (..),
  )
where

import Conduit
import Control.Concurrent.Async (link, withAsync)
import Control.Concurrent.STM
import Control.Exception (Exception, throwIO)
import Control.Monad (forM_, forever, unless)
import Crypto.Secp256k1.EllSwift (ellSwiftCreate)
import Data.ByteString (ByteString)
import Data.ByteString qualified as B
import Data.Serialize (decode, encode, runGet)
import Data.Time.Clock.POSIX (getPOSIXTime)
import Haskoin
import Haskoin.Network.Transport qualified as T
import Haskoin.Node.Peer (Conduits (..), WithConnection)
import System.Entropy (getEntropy)

-- | The encrypted transport closed the connection.
newtype TransportFailure = TransportFailure T.TransportError
  deriving stock (Show)

instance Exception TransportFailure

-- | A connection with the encrypted transport of BIP 324 in front of it,
-- in this role. The action is called once, when a connection that the
-- node opened ends before the peer sent a byte after the key of the node:
-- the peer speaks only the first transport.
v2Connection :: Network -> T.Role -> IO () -> WithConnection -> WithConnection
v2Connection net role onlyV1 open session = open $ \raw -> do
  cfg <- newConfig net role
  case T.newTransport cfg of
    Left e -> throwIO (TransportFailure e)
    Right (t0, hello) -> do
      st <- newTVarIO t0
      out <- newTQueueIO
      unless (B.null hello) $ atomically (writeTQueue out hello)
      let pending = forever (liftIO (atomically (readTQueue out)) >>= yield)
          writer = runConduit (pending .| raw.outboundConduit)
      withAsync writer $ \w -> do
        link w
        session
          Conduits
            { inboundConduit = raw.inboundConduit .| received st out,
              outboundConduit = sent st out B.empty
            }
  where
    -- the bytes of the peer, decrypted, as the first transport frames them
    received st out =
      await >>= \case
        Nothing -> do
          t <- liftIO (readTVarIO st)
          liftIO (if T.shouldReconnectV1 t then onlyV1 else return ())
        Just bytes -> do
          o <- liftIO . atomically $ do
            t <- readTVar st
            let (t', o) = T.receiveBytes bytes t
            writeTVar st t'
            unless (B.null o.send) $ writeTQueue out o.send
            return o
          forM_ o.received $ \case
            T.Packet cmd payload -> yield (frame cmd payload)
            T.V1Bytes v1 -> yield v1
            -- the node drops the message and keeps the connection
            T.BadMessageType _ -> return ()
          forM_ o.failure (liftIO . throwIO . TransportFailure)
          received st out
    -- the messages that the node frames, sent through the transport
    sent st out buf =
      case splitFrame buf of
        Just (msgBytes, rest) -> do
          case runGet (getMessage net) msgBytes of
            Right m -> liftIO . atomically $ do
              t <- readTVar st
              case T.sendMessage m t of
                Right (t', o) -> do
                  writeTVar st t'
                  unless (B.null o.send) $ writeTQueue out o.send
                -- a message that the transport cannot carry (a command it
                -- has no room for, contents past three bytes of length)
                -- closes the connection; it was dropped without a word
                Left e -> throwSTM (TransportFailure e)
            -- the node framed it, so it parses
            Left e -> error ("v2Connection: the node framed a message that does not parse: " <> e)
          sent st out rest
        Nothing ->
          await >>= \case
            Nothing -> return ()
            Just more -> sent st out (buf <> more)
    frame cmd payload =
      encode (MessageHeader net.magic cmd (fromIntegral (B.length payload)) (checkSum32 payload)) <> payload

-- | The first whole message of the first transport in some bytes, and the
-- bytes after it.
splitFrame :: ByteString -> Maybe (ByteString, ByteString)
splitFrame buf
  | B.length buf < 24 = Nothing
  | otherwise = case decode (B.take 24 buf) of
      Left _ -> Nothing
      Right (MessageHeader _ _ len _) ->
        let total = 24 + fromIntegral len
         in if B.length buf < total then Nothing else Just (B.splitAt total buf)

-- | Fresh keys and garbage for a connection: a secret key, its public key
-- encoded with 32 random bytes, and from 0 to 4095 bytes of random garbage
-- (@GenerateRandomGarbage@).
newConfig :: Network -> T.Role -> IO T.Config
newConfig net role = do
  k <- key
  aux <- getEntropy 32
  n <- (\bs -> B.foldl' (\a b -> a * 256 + fromIntegral b) (0 :: Int) bs `mod` (T.maxGarbageLength + 1))
    <$> getEntropy 2
  garbage <- getEntropy n
  t <- getPOSIXTime
  case ellSwiftCreate k (Just aux) of
    Nothing -> newConfig net role
    Just ell ->
      return
        T.Config
          { network = net,
            role = role,
            secretKey = k,
            publicKey = ell,
            garbage = garbage,
            decoys = [],
            openedAt = floor (t * 1000000)
          }
  where
    key = getEntropy 32 >>= maybe key return . secKey
