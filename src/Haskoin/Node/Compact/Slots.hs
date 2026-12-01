{-# LANGUAGE CPP #-}
#ifdef LIQUID
{-# OPTIONS_GHC -fplugin=LiquidHaskell #-}
-- The counts of short ids and of gaps are reflected, not measures: a measure
-- of a list of one type of element would be asked of every list. Proof by
-- logical evaluation unfolds them.
{-# OPTIONS_GHC -fplugin-opt=LiquidHaskell:--reflection -fplugin-opt=LiquidHaskell:--ple #-}
#endif

-- |
-- Module      : Haskoin.Node.Compact.Slots
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- The counting at the heart of rebuilding a compact block (BIP 152): laying
-- out its positions, finding the gaps, and filling them. "Haskoin.Node.Compact"
-- calls these functions from 'Haskoin.Node.Compact.rebuild' and
-- 'Haskoin.Node.Compact.fill'.
--
-- A compact block announces how many transactions its block has: one for
-- each short id and one for each transaction it carries whole. Everything
-- that a peer does with it afterwards rests on that count. The positions of
-- the transactions that the node lacks go back to the peer in a
-- @getblocktxn@, whose differential encoding needs them in increasing order
-- and inside the block; the transactions that come back must fill exactly
-- those gaps, no more and no fewer; and the block that comes out must have
-- exactly the announced number of transactions, or its Merkle root would be
-- checked against the wrong list.
--
-- These facts are easy to state and easy to break in a later change, so
-- they are kept apart from the hashing and the types of the messages, in
-- functions over plain lists and maps that Liquid Haskell can read, and the
-- plugin proves them (see @docs\/liquid-haskell.md@ and @scripts\/liquid.sh@):
--
-- * 'placeSlots' returns exactly the announced number of positions, and
--   uses every short id exactly once;
-- * 'gapPositions' returns positions that are strictly increasing and
--   inside the block;
-- * 'allPresent' and 'fillGaps' return exactly one transaction for each
--   position, and 'fillGaps' succeeds only when exactly as many
--   transactions were sent as there are gaps.
--
-- The functions are polymorphic in what a short id and a transaction are,
-- so that the proofs cannot depend on either, and the tests of
-- "Haskoin.Node.Compact" cover them through 'Haskoin.Node.Compact.rebuild'
-- and 'Haskoin.Node.Compact.fill'.
module Haskoin.Node.Compact.Slots
  ( placeSlots,
    gapPositions,
    allPresent,
    fillGaps,

    -- * Counts
    countLeft,
    countGaps,
  )
where

import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Word (Word32)

-- | How many short ids a list of positions holds. The refinements of this
-- module speak of it.
{-@ reflect countLeft @-}
{-@ countLeft :: [Either a b] -> Nat @-}
countLeft :: [Either a b] -> Int
countLeft [] = 0
countLeft (x : xs) = leftOne x + countLeft xs

-- | One for a short id, zero for a transaction.
{-@ reflect leftOne @-}
{-@ leftOne :: Either a b -> Nat @-}
leftOne :: Either a b -> Int
leftOne (Left _) = 1
leftOne (Right _) = 0

-- | How many positions of a list are empty. The refinements of this
-- module speak of it.
{-@ reflect countGaps @-}
{-@ countGaps :: [Maybe a] -> Nat @-}
countGaps :: [Maybe a] -> Int
countGaps [] = 0
countGaps (x : xs) = gapOne x + countGaps xs

-- | One for an empty position, zero for a full one.
{-@ reflect gapOne @-}
{-@ gapOne :: Maybe a -> Nat @-}
gapOne :: Maybe a -> Int
gapOne Nothing = 1
gapOne (Just _) = 0

-- | The positions of a block of @total@ transactions: the transactions
-- given whole, by their position, and the short ids in order in the
-- positions left. 'Nothing' when they do not fit: a transaction placed at
-- or past @total@, or short ids left over or lacking.
--
-- The result has exactly @total@ positions, and as many short ids as were
-- given: none is dropped and none is used twice.
{-@ placeSlots :: total : Word32 -> ids : [s] -> Map Word32 t
               -> Maybe {v : [Either s t] | len v == total && countLeft v == len ids} @-}
placeSlots :: Word32 -> [s] -> Map Word32 t -> Maybe [Either s t]
placeSlots total = placeFrom total 0

-- | 'placeSlots' from position @i@ on.
{-@ placeFrom :: total : Word32 -> i : {i : Word32 | i <= total} -> ids : [s] -> Map Word32 t
              -> Maybe {v : [Either s t] | len v == total - i && countLeft v == len ids}
              / [total - i] @-}
placeFrom :: Word32 -> Word32 -> [s] -> Map Word32 t -> Maybe [Either s t]
placeFrom total i ids given
  | i >= total = case ids of
      [] | Map.null given -> Just []
      _ -> Nothing
  | otherwise = case Map.lookup i given of
      Just tx -> fmap (Right tx :) (placeFrom total (i + 1) ids (Map.delete i given))
      Nothing -> case ids of
        sid : rest -> fmap (Left sid :) (placeFrom total (i + 1) rest given)
        [] -> Nothing

-- | The positions that are empty, counted from @start@: strictly
-- increasing, and each inside the list.
{-@ gapPositions :: start : Word32 -> xs : [Maybe a]
                 -> [{p : Word32 | start <= p && p < start + len xs}]<{\a b -> a < b}> @-}
gapPositions :: Word32 -> [Maybe a] -> [Word32]
gapPositions _ [] = []
gapPositions i (Nothing : rest) = i : gapPositions (i + 1) rest
gapPositions i (Just _ : rest) = gapPositions (i + 1) rest

-- | Every transaction, when no position is empty.
{-@ allPresent :: xs : [Maybe a] -> Maybe {v : [a] | len v == len xs && countGaps xs == 0} @-}
allPresent :: [Maybe a] -> Maybe [a]
allPresent [] = Just []
allPresent (Just x : rest) = fmap (x :) (allPresent rest)
allPresent (Nothing : _) = Nothing

-- | Fill each empty position with the next transaction sent, in order.
-- 'Nothing' unless exactly as many were sent as there are empty positions.
{-@ fillGaps :: xs : [Maybe a] -> sent : [a]
             -> Maybe {v : [a] | len v == len xs && len sent == countGaps xs} @-}
fillGaps :: [Maybe a] -> [a] -> Maybe [a]
fillGaps [] [] = Just []
fillGaps [] (_ : _) = Nothing
fillGaps (Just x : rest) more = fmap (x :) (fillGaps rest more)
fillGaps (Nothing : rest) (x : more) = fmap (x :) (fillGaps rest more)
fillGaps (Nothing : _) [] = Nothing
