// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::panic::Location;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use futures::Future;

use crate::AtomicStaticRef;

/// Progress makes it possible to register some progress.
/// It is used in lieu of healthcheck.
///
/// If no progress is observed until the next heartbeat, the actor will be killed.
#[derive(Clone)]
pub struct Progress(Arc<ProgressInner>);

struct ProgressInner {
    state: AtomicU32,
    // Source location of the innermost protected zone, `None` outside of protected zones.
    protected_zone_location: AtomicStaticRef<Location<'static>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProgressState {
    // No update recorded since the last call to .check_for_update()
    NoUpdate,
    // An update was recorded since the last call to .check_for_update()
    Updated,
    // The actor is in the protected zone.
    //
    // The protected zone should seldom be used. It is useful
    // when calling an external library that is blocking for instance.
    //
    // Another use case is blocking when sending a message to another actor
    // with a saturated message bus.
    // The failure detection is then considered to be the problem of
    // the downstream actor.
    //
    // As long as the actor is in the protected zone, healthchecking won't apply
    // to it.
    //
    // The value inside starts at 0.
    ProtectedZone(u32),
}

#[allow(clippy::from_over_into)]
impl Into<u32> for ProgressState {
    fn into(self) -> u32 {
        match self {
            ProgressState::NoUpdate => 0,
            ProgressState::Updated => 1,
            ProgressState::ProtectedZone(level) => 2 + level,
        }
    }
}

impl From<u32> for ProgressState {
    fn from(level: u32) -> Self {
        match level {
            0 => ProgressState::NoUpdate,
            1 => ProgressState::Updated,
            level => ProgressState::ProtectedZone(level - 2),
        }
    }
}

impl Default for Progress {
    fn default() -> Progress {
        Progress(Arc::new(ProgressInner {
            state: AtomicU32::new(ProgressState::Updated.into()),
            protected_zone_location: AtomicStaticRef::default(),
        }))
    }
}

impl Progress {
    pub fn record_progress(&self) {
        self.0
            .state
            .fetch_max(ProgressState::Updated.into(), Ordering::Relaxed);
    }

    /// Executes a future in a protected zone.
    ///
    /// The protected zone is attributed to the caller's source location (see
    /// [`Progress::protected_zone_location`]). This is a plain function returning a future,
    /// rather than an `async fn`, because `#[track_caller]` has no effect on `async fn`.
    #[track_caller]
    pub fn protect_future<Fut, T>(&self, future: Fut) -> impl Future<Output = T>
    where Fut: Future<Output = T> {
        let location = Location::caller();
        async move {
            let _guard = self.protect_zone_at(location);
            future.await
        }
    }

    /// Enters a protected zone attributed to the caller's source location.
    #[track_caller]
    pub fn protect_zone(&self) -> ProtectedZoneGuard {
        self.protect_zone_at(Location::caller())
    }

    fn protect_zone_at(&self, location: &'static Location<'static>) -> ProtectedZoneGuard {
        loop {
            let previous_state: ProgressState = self.0.state.load(Ordering::SeqCst).into();
            let new_state = match previous_state {
                ProgressState::NoUpdate | ProgressState::Updated => ProgressState::ProtectedZone(0),
                ProgressState::ProtectedZone(level) => ProgressState::ProtectedZone(level + 1),
            };
            if self
                .0
                .state
                .compare_exchange(
                    previous_state.into(),
                    new_state.into(),
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                let previous_location_opt = self
                    .0
                    .protected_zone_location
                    .swap(Some(location), Ordering::Relaxed);
                return ProtectedZoneGuard {
                    inner: self.0.clone(),
                    previous_location_opt,
                };
            }
        }
    }

    /// Returns the source location of the innermost protected zone the owner of this
    /// progress is currently in, or `None` if it is not in a protected zone.
    ///
    /// This is a diagnostic: zones that are exited out of order may report the wrong location.
    pub fn protected_zone_location(&self) -> Option<&'static Location<'static>> {
        self.0.protected_zone_location.load(Ordering::Relaxed)
    }

    /// This method mutates the state as follows and returns true if
    /// the object was in the protected zone or had change registered.
    /// - Updated -> NoUpdate, returns true
    /// - NoUpdate -> NoUpdate, returns false
    /// - ProtectedZone -> ProtectedZone, returns true
    pub fn registered_activity_since_last_call(&self) -> bool {
        let previous_state: ProgressState = self
            .0
            .state
            .compare_exchange(
                ProgressState::Updated.into(),
                ProgressState::NoUpdate.into(),
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .unwrap_or_else(|previous_value| previous_value)
            .into();
        previous_state != ProgressState::NoUpdate
    }
}

pub struct ProtectedZoneGuard {
    inner: Arc<ProgressInner>,
    previous_location_opt: Option<&'static Location<'static>>,
}

impl Drop for ProtectedZoneGuard {
    fn drop(&mut self) {
        self.inner
            .protected_zone_location
            .swap(self.previous_location_opt, Ordering::Relaxed);
        let previous_state: ProgressState = self.inner.state.fetch_sub(1, Ordering::SeqCst).into();
        assert!(matches!(previous_state, ProgressState::ProtectedZone(_)));
    }
}

#[cfg(test)]
mod tests {
    use super::Progress;

    #[test]
    fn test_progress() {
        let progress = Progress::default();
        assert!(progress.registered_activity_since_last_call());
        progress.record_progress();
        assert!(progress.registered_activity_since_last_call());
        assert!(!progress.registered_activity_since_last_call());
    }

    #[test]
    fn test_progress_protect_zone() {
        let progress = Progress::default();
        assert!(progress.registered_activity_since_last_call());
        progress.record_progress();
        assert!(progress.registered_activity_since_last_call());
        {
            let _protect_guard = progress.protect_zone();
            assert!(progress.registered_activity_since_last_call());
            assert!(progress.registered_activity_since_last_call());
        }
        assert!(progress.registered_activity_since_last_call());
        assert!(!progress.registered_activity_since_last_call());
    }

    #[test]
    fn test_progress_several_protect_zone() {
        let progress = Progress::default();
        assert!(progress.registered_activity_since_last_call());
        progress.record_progress();
        assert!(progress.registered_activity_since_last_call());
        let first_protect_guard = progress.protect_zone();
        let second_protect_guard = progress.protect_zone();
        assert!(progress.registered_activity_since_last_call());
        assert!(progress.registered_activity_since_last_call());
        std::mem::drop(first_protect_guard);
        assert!(progress.registered_activity_since_last_call());
        assert!(progress.registered_activity_since_last_call());
        std::mem::drop(second_protect_guard);
        assert!(progress.registered_activity_since_last_call());
        assert!(!progress.registered_activity_since_last_call());
    }

    #[test]
    fn test_progress_protected_zone_location() {
        let progress = Progress::default();
        assert!(progress.protected_zone_location().is_none());
        let outer_guard = progress.protect_zone();
        let outer_line = line!() - 1;
        let outer_location = progress.protected_zone_location().unwrap();
        assert_eq!(outer_location.file(), file!());
        assert_eq!(outer_location.line(), outer_line);
        {
            let _inner_guard = progress.protect_zone();
            let inner_line = line!() - 1;
            assert_eq!(
                progress.protected_zone_location().unwrap().line(),
                inner_line
            );
        }
        assert_eq!(
            progress.protected_zone_location().unwrap().line(),
            outer_line
        );
        drop(outer_guard);
        assert!(progress.protected_zone_location().is_none());
    }

    #[tokio::test]
    async fn test_progress_protect_future_location() {
        let progress = Progress::default();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let progress_clone = progress.clone();
        let protected_line = line!() + 1;
        let task = tokio::spawn(async move { progress_clone.protect_future(rx).await });
        while progress.protected_zone_location().is_none() {
            tokio::task::yield_now().await;
        }
        let location = progress.protected_zone_location().unwrap();
        assert_eq!(location.file(), file!());
        assert_eq!(location.line(), protected_line);
        tx.send(()).unwrap();
        task.await.unwrap().unwrap();
        assert!(progress.protected_zone_location().is_none());
    }
}
