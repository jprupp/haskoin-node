-- |
-- Module      : Haskoin.Node.Compact
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Stability   : experimental
-- Portability : POSIX
--
-- Short ids of compact blocks (BIP 152) as a type of their own.
--
-- haskoin-core makes and rebuilds compact blocks
-- ("Haskoin.Network.CompactBlock": 'compactBlock', 'rebuild', 'fill', the
-- short ids, and SipHash-2-4 in @Haskoin.Crypto.SipHash@); the node used to
-- carry copies of them, and now calls the library. What is left here is the
-- type that says a number is a short id: six bytes, so below 2^48. The
-- messages hold plain 'Word64's, which is what the reference nodes put on
-- the wire; a t'ShortId' is for code of the node that wants the bound in the
-- type ('toShortId' checks it, 'shortIdOf' makes one that keeps it).
module Haskoin.Node.Compact
  ( ShortId,
    toShortId,
    shortIdWord,
    shortIdOf,
  )
where

import Data.Word (Word64)
import Haskoin

-- | A short id: six bytes, held in the low bits of a 'Word64'. Only
-- 'shortIdOf' and 'toShortId' make one, and both keep it below 2^48
-- ('maxShortId'), so a value of this type always fits the six bytes of
-- the message. 'shortIdWord' gives the number that the messages hold.
newtype ShortId = ShortId Word64
  deriving stock (Eq, Ord, Show)

-- | A short id from a number, if it fits in six bytes.
toShortId :: Word64 -> Maybe ShortId
toShortId w
  | w <= maxShortId = Just (ShortId w)
  | otherwise = Nothing

-- | The number of a short id, as the messages hold it.
shortIdWord :: ShortId -> Word64
shortIdWord (ShortId w) = w

-- | The short id of a transaction with the key of a block ('shortId' of
-- haskoin-core, which keeps the six low bytes).
shortIdOf :: ShortIdKind -> (Word64, Word64) -> Tx -> ShortId
shortIdOf kind key tx = ShortId (shortId kind key tx)
