-- |
-- Module      : Haskoin.Node.Chain.Receive
-- Copyright   : (c) Haskoin Developers
-- License     : MIT
-- Maintainer  : jprupp@protonmail.ch
-- Stability   : experimental
-- Portability : POSIX
--
-- What the node does with a @headers@ message of a peer it syncs from, as the
-- reference node of the network does it: @ProcessHeadersMessage@ of
-- @src\/net_processing.cpp@, of Bitcoin Core 32.1 on the Bitcoin networks and
-- of Bitcoin Cash Node 29.2.0 on the Bitcoin Cash ones, as pure functions.
--
-- = Why it is here and not in the protocol machines
--
-- The machines of haskoin-core translate the same function for one
-- connection, and "Haskoin.Node.Driver" runs them on the connections that
-- peers open to the node. The headers of the peers that the node opened are
-- synced by "Haskoin.Node.Chain", which asks one peer at a time and stores
-- what it is given; the machine of Bitcoin Core does not keep the
-- commitments of the low-work sync either (it treats any verdict but
-- @HeadersLowWork@ as its end), so it cannot run one. This module is the
-- part of @ProcessHeadersMessage@ that decides, with the low-work sync of
-- "Haskoin.Node.Chain.HeadersSync" inside it; the chain process reads the
-- store, writes it, and sends what this module says.
--
-- = The shape
--
-- A message is taken in two steps, because the second needs answers from
-- the store about what the first leaves of the message:
--
-- 1. 'receiveEarly': the checks that need nothing of the store, and the
--    low-work sync that is running, which may swallow the headers, or give
--    back older ones that are now ready to be stored.
-- 2. 'receiveLate', with a t'Look' at the store: unconnected headers, the
--    anti-DoS threshold, and whether to start a low-work sync. What remains
--    is to validate and store.
--
-- After the headers are validated, 'receiveAfter' says what follows: more
-- @getheaders@, the best block known to the peer, @sendheaders@, and the
-- disconnection of a useless peer during the initial sync.
--
-- = The two nodes
--
-- * __Bitcoin Core__ refuses a chain whose work is below the anti-DoS
--   threshold ('antiDoSThreshold'): a full message of such headers starts a
--   low-work sync, a short one is ignored. Unconnected headers are answered
--   with a @getheaders@, at most one every two minutes, and nothing else:
--   version 32.1 no longer counts them. Every fault of a header disconnects.
-- * __Bitcoin Cash Node__ has no low-work sync and stores every valid
--   header. It counts unconnected announcements and charges 20 for each
--   tenth, charges 10 for a message that does not connect and is too long
--   to be an announcement, and charges each fault its own score; a peer is
--   dropped at 100 ('banScore').
module Haskoin.Node.Chain.Receive
  ( -- * Rules
    Rules (..),
    rulesOf,
    maxHeadersResults,
    maxBlocksToAnnounce,
    maxUnconnectingHeaders,
    banScore,
    antiDoSThreshold,

    -- * A peer
    Receiver (..),
    newReceiver,
    Action (..),

    -- * Steps
    Pending (..),
    Early (..),
    receiveEarly,
    Look (..),
    Late (..),
    receiveLate,
    startLowWork,
    Fault (..),
    classify,
    afterInvalid,
    receiveAfter,
  )
where

import Data.List (isPrefixOf)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as T
import Haskoin
  ( BlockHash,
    BlockHeader (..),
    BlockNode (..),
    ChainFamily (..),
    Network (..),
    headerHash,
    headerWork,
    isValidPOW,
  )
import Haskoin.Node.Chain.HeadersSync

-- | Which reference node's rules apply.
data Rules
  = -- | Bitcoin Core 32.1
    CoreRules
  | -- | Bitcoin Cash Node 29.2.0
    BchnRules
  deriving stock (Eq, Show)

-- | The rules of the family of a network.
rulesOf :: Network -> Rules
rulesOf net = case net.chain of
  Bitcoin -> CoreRules
  BitcoinCash -> BchnRules

-- | @MAX_HEADERS_RESULTS@: the most headers of a message, 2000. A message
-- this long is full: the peer may have more.
maxHeadersResults :: Int
maxHeadersResults = 2000

-- | @MAX_BLOCKS_TO_ANNOUNCE@ of Bitcoin Cash Node: shorter unconnected
-- messages may be announcements.
maxBlocksToAnnounce :: Int
maxBlocksToAnnounce = 8

-- | @MAX_UNCONNECTING_HEADERS@ of Bitcoin Cash Node: every so many
-- unconnected announcements in a row cost 20.
maxUnconnectingHeaders :: Int
maxUnconnectingHeaders = 10

-- | The score at which Bitcoin Cash Node drops a peer (@-banscore@).
banScore :: Int
banScore = 100

-- | @GetAntiDoSWorkThreshold@ of Bitcoin Core: the work a chain must show
-- before its headers are stored. The larger of the minimum chain work and
-- the work of the tip less 144 blocks of the proof of the tip, so that a
-- fork near the tip is taken at once. The tip is that of the blocks that the
-- application has validated, as the active chain of Core is.
antiDoSThreshold :: Network -> BlockNode -> Integer
antiDoSThreshold net tip = max nearTip net.minimumChainWork
  where
    nearTip = tip.work - min (144 * headerWork tip.header) tip.work

-- | What the chain keeps for a peer it syncs headers from.
data Receiver = Receiver
  { -- | the low-work sync with the peer (@m_headers_sync@), Bitcoin Core
    lowWork :: !(Maybe HeadersSyncState),
    -- | unconnected announcements in a row (@nUnconnectingHeaders@),
    -- Bitcoin Cash Node
    unconnecting :: !Int,
    -- | the misbehaviour charged by the chain, Bitcoin Cash Node
    score :: !Int,
    -- | the best header the peer is known to have (@pindexBestKnownBlock@)
    bestKnown :: !(Maybe BlockNode),
    -- | whether @sendheaders@ went out (@m_sent_sendheaders@)
    sentSendHeaders :: !Bool
  }

-- | A peer the chain knows nothing of yet.
newReceiver :: Receiver
newReceiver = Receiver Nothing 0 0 Nothing False

-- | What the chain is to do for a message.
data Action
  = -- | send a @getheaders@ with this locator, unless one is in flight
    -- (@MaybeSendGetHeaders@)
    Ask ![BlockHash]
  | -- | send a @getheaders@ from the best header, unless one is in flight
    AskBest
  | -- | send a @getheaders@ from the best header whatever is in flight, as
    -- Bitcoin Cash Node does for an unconnected announcement
    AskBestNow
  | -- | the request in flight is answered (@m_last_getheaders_timestamp = {}@)
    Answered
  | -- | the peer misbehaved: disconnect it under the rules of Core, charge
    -- this score under those of Bitcoin Cash Node
    Punish !Int !Text
  | -- | disconnect the peer, which has nothing useful (@fDisconnect@)
    LetGo !Text
  | -- | something to log
    Note !Text
  deriving stock (Eq, Show)

-- | Headers left to look at, and what is known of them.
data Pending = Pending
  { headers :: ![BlockHeader],
    -- | the length of the message (@nCount@)
    count :: !Int,
    -- | the work of their chain was checked by a low-work sync
    -- (@already_validated_work@)
    validated :: !Bool,
    -- | a low-work sync is still running (@have_headers_sync@)
    haveSync :: !Bool
  }

-- | The result of 'receiveEarly'.
data Early
  = -- | nothing more to do with the message
    EarlyDone !Receiver ![Action]
  | -- | look these up and go on with 'receiveLate'
    EarlyGo !Receiver ![Action] !Pending

-- | The first part of @ProcessHeadersMessage@. Under the rules of Core: an
-- empty message ends a low-work sync and answers the request
-- (@nCount == 0@); a header that fails its own proof of work, or headers
-- that do not follow one another, are misbehaviour (@CheckHeadersPoW@); a
-- low-work sync that is running takes the headers
-- (@IsContinuationOfLowWorkHeadersSync@). Under those of Bitcoin Cash Node
-- only the empty message is decided here.
receiveEarly :: Network -> [BlockHeader] -> Receiver -> Early
receiveEarly net hs r = case rulesOf net of
  BchnRules
    | null hs -> EarlyDone r [Answered]
    | otherwise -> EarlyGo r [] (Pending hs (length hs) False False)
  CoreRules
    | null hs -> EarlyDone r {lowWork = Nothing} [Answered]
    | not (all (isValidPOW net) hs) -> EarlyDone r [Punish 100 "header with invalid proof of work"]
    | not (continuous hs) -> EarlyDone r [Punish 100 "non-continuous headers sequence"]
    | otherwise ->
        let (r', actions, outcome) = continuation net hs r
         in case outcome of
              Nothing -> EarlyGo r' actions (Pending hs (length hs) False (isJust r'.lowWork))
              Just [] -> EarlyDone r' actions
              Just released -> EarlyGo r' actions (Pending released (length hs) True (isJust r'.lowWork))

-- | @IsContinuationOfLowWorkHeadersSync@: feed a running low-work sync.
-- 'Nothing' when none runs or it failed, and the headers are to be handled
-- as they came; otherwise the headers that it gives back, often none.
continuation :: Network -> [BlockHeader] -> Receiver -> (Receiver, [Action], Maybe [BlockHeader])
continuation net hs r = case r.lowWork of
  Nothing -> (r, [], Nothing)
  Just st ->
    let (res, st') = processNextHeaders net hs (length hs == maxHeadersResults) st
        answered = [Answered | res.success]
        more = [Ask (nextHeadersRequestLocator st') | res.requestMore, not (null (nextHeadersRequestLocator st'))]
        over = phase st' == Final
        notes = case res.aborted of
          Just why -> [Note ("Low-work headers sync ended: " <> T.pack (show why))]
          Nothing
            | over -> [Note "Low-work headers sync complete"]
            | otherwise -> []
        r' = r {lowWork = if over then Nothing else Just st'}
     in (r', answered <> more <> notes, if res.success then Just res.powValidatedHeaders else Nothing)

continuous :: [BlockHeader] -> Bool
continuous hs = and (zipWith (\a b -> b.prev == headerHash a) hs (drop 1 hs))

-- | What 'receiveLate' needs of the store.
data Look = Look
  { -- | the stored header that the first header follows
    -- (@chain_start_header@)
    parent :: !(Maybe BlockNode),
    -- | the last header is stored and is an ancestor of the best header or
    -- of the tip (@IsAncestorOfBestHeaderOrTip@)
    lastOnBest :: !Bool,
    -- | 'antiDoSThreshold' now
    threshold :: !Integer
  }

-- | The result of 'receiveLate'. The headers to process keep 'validated'
-- as the low-work sync set it: a header known on the best chain is taken
-- without the threshold, but brings nothing new.
data Late
  = -- | nothing more to do with the message
    LateDone !Receiver ![Action]
  | -- | start a low-work sync from this header with these headers
    -- ('startLowWork'): the work of their chain is below the threshold
    LateLowWork !Receiver ![Action] !BlockNode
  | -- | validate and store these headers
    LateProcess !Receiver ![Action] !Pending

-- | The middle part of @ProcessHeadersMessage@. Under the rules of Core:
-- headers that do not follow a stored one get a @getheaders@
-- (@HandleUnconnectingHeaders@); those that do answer the request; unless
-- their work was checked, a chain below the threshold starts a low-work sync
-- if the message is full and is ignored if not (@TryLowWorkHeadersSync@).
-- Under those of Bitcoin Cash Node: an unconnected announcement gets a
-- @getheaders@ and is counted, every tenth in a row costing 20; headers that
-- do not follow one another cost 20; an unconnected message too long to be
-- an announcement costs 10 (@prev-blk-not-found@).
receiveLate :: Network -> Look -> Pending -> Receiver -> Late
receiveLate net look p r = case (rulesOf net, look.parent) of
  (CoreRules, Nothing) -> LateDone r [AskBest]
  (CoreRules, Just par)
    | not validated && claimed par < look.threshold ->
        if p.count == maxHeadersResults
          then LateLowWork r [Answered] par
          else LateDone r [Answered, Note "Ignoring low-work chain"]
    | otherwise -> LateProcess r [Answered] p
  (BchnRules, Nothing)
    | p.count < maxBlocksToAnnounce ->
        let n = r.unconnecting + 1
            r' = r {unconnecting = n}
         in if n `mod` maxUnconnectingHeaders == 0
              then LateDone (charge 20 r') [AskBestNow, Punish 20 "too-many-unconnected-headers"]
              else LateDone r' [AskBestNow]
  _
    | rulesOf net == BchnRules && not (continuous p.headers) ->
        LateDone (charge 20 r) [Punish 20 "disconnected-header"]
  (BchnRules, Nothing) -> LateDone (charge 10 r) [Punish 10 "prev-blk-not-found"]
  -- Bitcoin Cash Node keeps no time of its last request; the chain still
  -- counts headers that connect as the answer to its own
  (BchnRules, Just _) -> LateProcess r [Answered] p
  where
    validated = p.validated || look.lastOnBest
    claimed par = par.work + sum (map headerWork p.headers)

-- | Start a low-work sync with the given state, built by the caller from
-- the header where the chain starts ('newHeadersSync'), and feed it the
-- headers of the message, as @TryLowWorkHeadersSync@ does. Whatever comes of
-- it, nothing is stored now.
startLowWork :: Network -> HeadersSyncState -> [BlockHeader] -> Receiver -> (Receiver, [Action])
startLowWork net st hs r =
  let (r', actions, _) = continuation net hs r {lowWork = Just st}
   in (r', Note "Low-work headers sync started" : actions)

-- | A header that the store refused, as the reference node judges the peer.
data Fault = Fault
  { -- | the reason, as the reference node names it
    reason :: !Text,
    -- | the score of Bitcoin Cash Node; under the rules of Core a fault of
    -- score 0 is not punished and any other disconnects
    penalty :: !Int,
    -- | the header was stored before and is marked invalid
    -- (@BLOCK_CACHED_INVALID@, @duplicate@)
    cached :: !Bool
  }
  deriving stock (Eq, Show)

-- | Judge the error of @connectBlocks@ of haskoin-core, or of the
-- checks of the chain before it, as the reference node would
-- (@MaybePunishNodeForBlock@ of Core, the scores of @CValidationState::DoS@
-- of Bitcoin Cash Node). A time too far ahead may be valid later and is not
-- punished by either; nor is a chain below the minimum work, which Core
-- would not have stored either. The time and version checks of Bitcoin Cash
-- Node score 0 too.
classify :: Rules -> String -> Fault
classify rules e
  | starts "Invalid header timestamp" = harmless "time-too-new"
  | starts "Header chain has less work" = harmless "too-little-chainwork"
  | starts "Proof of work failed" = fault "high-hash" 50
  | starts "Incorrect difficulty bits" = fault "bad-diffbits" 100
  | starts "Block timestamp too early for retarget" = fault "time-timewarp-attack" 100
  | starts "Block timestamp too early" = byNode "time-too-old" 0
  | starts "Rewriting pre-checkpoint chain" = fault "bad-fork-prior-to-checkpoint" 100
  | starts "Rejected checkpoint" = fault "checkpoint mismatch" 100
  | starts "Invalid block version" = byNode "bad-version" 0
  | starts "duplicate" = (byNode "duplicate" 0) {cached = True}
  | starts "bad-prevblk" = fault "bad-prevblk" 100
  | starts "bad-header-finalization" = fault "bad-header-finalization" 100
  | otherwise = fault (T.pack e) 100
  where
    starts p = p `isPrefixOf` e
    fault why n = Fault why n False
    harmless why = Fault why 0 False
    -- Bitcoin Cash Node scores these 0, Core disconnects for them
    byNode why n = case rules of
      BchnRules -> Fault why n False
      CoreRules -> Fault why 100 False

-- | What to do with a peer whose headers the store refused. Core
-- disconnects for any fault it punishes, and for a header known invalid
-- from a peer the node chose; Bitcoin Cash Node charges the score, and
-- disconnects an outbound peer that sends a header known invalid
-- (@punish_duplicate_invalid@).
afterInvalid :: Rules -> Fault -> Receiver -> (Receiver, [Action])
afterInvalid rules f r = case rules of
  CoreRules
    | f.penalty > 0 || f.cached -> (r, [Punish 100 f.reason])
    | otherwise -> (r, [Note ("Header not taken: " <> f.reason)])
  BchnRules ->
    let r' = charge f.penalty r
     in (r', [Punish f.penalty f.reason | f.penalty > 0] <> [LetGo f.reason | f.cached])

-- | The end of @ProcessHeadersMessage@, once the headers are stored, given
-- the stored header of the last one, whether the node is in its initial
-- sync, and whether the message brought the peer's whole chain. A full
-- message asks for more unless a low-work sync runs, which asked already;
-- the best block known to the peer moves (@UpdateBlockAvailability@); in
-- the initial sync, a peer whose chain ends below the minimum work is let go
-- (@UpdatePeerStateForReceivedHeaders@); and @sendheaders@ goes out once the
-- peer has shown a chain above the minimum work (@MaybeSendSendHeaders@),
-- under the rules of Core. The locator is that of the last header.
receiveAfter ::
  Network -> Pending -> BlockNode -> [BlockHash] -> Bool -> Receiver -> (Receiver, [Action], Bool)
receiveAfter net p lastNode loc ibd r0 = (r2, more <> dismiss, sendHeaders)
  where
    full = p.count == maxHeadersResults
    more = [Ask loc | full, not p.haveSync]
    -- the best header evaluated: unevaluated, it held the receiver before
    -- it, and each that one held, a receiver and a header a message
    r1 = r0 {unconnecting = 0, bestKnown = Just $! best}
    best = case r0.bestKnown of
      Just b | b.work > lastNode.work -> b
      _ -> lastNode
    dismiss =
      [ LetGo "outbound peer headers chain has insufficient work"
      | ibd,
        not full,
        best.work < net.minimumChainWork
      ]
    sendHeaders = case rulesOf net of
      CoreRules -> not r0.sentSendHeaders && best.work > net.minimumChainWork
      BchnRules -> False
    r2 = r1 {sentSendHeaders = r0.sentSendHeaders || sendHeaders}

charge :: Int -> Receiver -> Receiver
charge n r = r {score = r.score + n}
