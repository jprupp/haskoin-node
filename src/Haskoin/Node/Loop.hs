-- | A replacement for 'Control.Monad.forever' that stays a flat loop in any
-- monad.
--
-- @forever a = let a' = a *> a' in a'@ relies on @*>@ being a tail call. When
-- the monad is only known through a dictionary (a function polymorphic in
-- @m@ that GHC did not specialise), @*>@ is whatever the instance defines.
-- monad-logger's @LoggingT@ leaves it at the default @(id \<$ a) \<*> b@, and
-- @ReaderT@ defines @>>@ as @*>@, so every iteration leaves an @\<*>@
-- continuation frame and two thunks behind for the lifetime of the loop.
--
-- This version sequences with @>>=@ only, which is a tail call in all these
-- stacks, so it never accumulates.
module Haskoin.Node.Loop (loopForever, labelled) where

import Control.Concurrent (myThreadId)
import GHC.Conc (labelThread)

-- | Run an action over and over, forever, discarding its results. Only
-- exceptions stop the loop.
loopForever :: (Monad m) => m a -> m b
loopForever action = go
  where
    go = action >>= \_ -> go
{-# INLINE loopForever #-}

-- | Run an action in a thread named so, for the eventlog of the runtime
-- (@+RTS -l@) and the tools that read it: which thread of the node took the
-- time is then a name, not a number. It costs one call when the thread
-- starts.
labelled :: String -> IO a -> IO a
labelled name action = myThreadId >>= (`labelThread` name) >> action
