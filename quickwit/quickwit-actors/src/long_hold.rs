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

//! Detection of actors that stay in a single handler for a long time.
//!
//! The progress-based health check cannot see an actor that is stuck inside a protected
//! zone: waiting on a full mailbox, on a semaphore, or in a blocking library call all count as
//! healthy, forever. [`LongHoldTracker`] does not judge whether a long hold is legitimate. It
//! reports it, with the source location of the protected zone the actor is parked in, so that
//! the supervisor can log it.
//!
//! An actor that executes no handler but does not handle the `Observe` message of its supervisor
//! either is reported as holding since that message was enqueued (see
//! [`crate::OBSERVE_PENDING`]): it no longer runs its message loop.
//!
//! Only the oldest hold of the supervised actors is reported. When an actor freezes, the actors
//! upstream of it only start holding once their downstream mailbox is full, so the oldest hold
//! is the root of the chain.

use std::panic::Location;
use std::time::{Duration, Instant};

use crate::Supervisable;
use crate::actor_context::ActorActivity;

/// How long an actor must stay in a single handler before it is reported.
pub const LONG_HOLD_THRESHOLD: Duration = Duration::from_secs(120);

/// How often an ongoing long hold is reported again.
pub const LONG_HOLD_REPEAT_INTERVAL: Duration = Duration::from_secs(600);

/// A long hold, as reported by [`LongHoldTracker::check`].
#[derive(Clone, Debug)]
pub struct LongHold {
    pub actor_name: String,
    /// The type name of the message being handled, or the name of the lifecycle hook.
    pub message: &'static str,
    pub held_for: Duration,
    /// Where the actor entered its innermost protected zone, if it was in one when last seen.
    pub protected_zone_location: Option<&'static Location<'static>>,
    /// The number of supervised actors currently holding for longer than the threshold.
    pub num_holding_actors: usize,
    /// Whether the hold is over: the handler completed, or the actor terminated.
    pub ended: bool,
}

#[derive(Debug)]
struct OldestHold {
    actor_name: String,
    message: &'static str,
    started_at: Instant,
    protected_zone_location: Option<&'static Location<'static>>,
    last_reported_at: Instant,
}

impl OldestHold {
    fn to_long_hold(&self, now: Instant, num_holding_actors: usize, ended: bool) -> LongHold {
        LongHold {
            actor_name: self.actor_name.clone(),
            message: self.message,
            held_for: now.saturating_duration_since(self.started_at),
            protected_zone_location: self.protected_zone_location,
            num_holding_actors,
            ended,
        }
    }
}

/// Tracks the oldest hold among the actors of a pipeline.
///
/// Meant to be called periodically by a supervisor. The oldest hold is reported once it lasts
/// longer than the threshold, then every repeat interval while it lasts, and a last time when it
/// ends. When it ends while other actors still hold, the next oldest hold is reported at the
/// following check.
#[derive(Debug)]
pub struct LongHoldTracker {
    threshold: Duration,
    repeat_interval: Duration,
    oldest_hold_opt: Option<OldestHold>,
}

impl Default for LongHoldTracker {
    fn default() -> Self {
        Self::new(LONG_HOLD_THRESHOLD, LONG_HOLD_REPEAT_INTERVAL)
    }
}

impl LongHoldTracker {
    pub fn new(threshold: Duration, repeat_interval: Duration) -> Self {
        LongHoldTracker {
            threshold,
            repeat_interval,
            oldest_hold_opt: None,
        }
    }

    /// Inspects the supervised actors and returns the long hold to report, if any.
    ///
    /// An actor that is no longer supervised (for instance after a respawn) no longer holds.
    pub fn check(&mut self, supervisables: &[&dyn Supervisable]) -> Option<LongHold> {
        self.check_at(supervisables, Instant::now())
    }

    fn check_at(&mut self, supervisables: &[&dyn Supervisable], now: Instant) -> Option<LongHold> {
        let mut num_holding_actors = 0;
        let mut current_oldest_opt: Option<(&str, ActorActivity)> = None;

        for supervisable in supervisables {
            let Some(activity) = supervisable.activity() else {
                continue;
            };
            if now.saturating_duration_since(activity.handler.started_at) < self.threshold {
                continue;
            }
            num_holding_actors += 1;
            let is_older = match &current_oldest_opt {
                Some((_, current_oldest_activity)) => {
                    activity.handler.started_at < current_oldest_activity.handler.started_at
                }
                None => true,
            };
            if is_older {
                current_oldest_opt = Some((supervisable.name(), activity));
            }
        }
        let Some(mut previous_oldest) = self.oldest_hold_opt.take() else {
            let (actor_name, activity) = current_oldest_opt?;
            let current_oldest = OldestHold {
                actor_name: actor_name.to_string(),
                message: activity.handler.message,
                started_at: activity.handler.started_at,
                protected_zone_location: activity.protected_zone_location,
                last_reported_at: now,
            };
            let long_hold = current_oldest.to_long_hold(now, num_holding_actors, false);
            self.oldest_hold_opt = Some(current_oldest);
            return Some(long_hold);
        };
        let same_activity_opt = match current_oldest_opt {
            Some((actor_name, activity))
                if previous_oldest.actor_name == actor_name
                    && previous_oldest.started_at == activity.handler.started_at =>
            {
                Some(activity)
            }
            _ => None,
        };
        let Some(activity) = same_activity_opt else {
            // Holds that start later cannot become older, so the previous oldest hold has ended.
            // The current oldest hold, if any, is reported at the next check.
            return Some(previous_oldest.to_long_hold(now, num_holding_actors, true));
        };
        previous_oldest.protected_zone_location = activity.protected_zone_location;

        let long_hold_opt = if now.saturating_duration_since(previous_oldest.last_reported_at)
            >= self.repeat_interval
        {
            previous_oldest.last_reported_at = now;
            Some(previous_oldest.to_long_hold(now, num_holding_actors, false))
        } else {
            None
        };
        self.oldest_hold_opt = Some(previous_oldest);
        long_hold_opt
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::actor_context::HandlerInFlight;
    use crate::{ActorState, Health};

    struct FakeActor {
        name: &'static str,
        activity: Mutex<Option<ActorActivity>>,
    }

    impl FakeActor {
        fn new(name: &'static str) -> Self {
            FakeActor {
                name,
                activity: Mutex::new(None),
            }
        }

        #[track_caller]
        fn enter(&self, message: &'static str, started_at: Instant) {
            *self.activity.lock().unwrap() = Some(ActorActivity {
                handler: HandlerInFlight {
                    message,
                    started_at,
                },
                protected_zone_location: Some(Location::caller()),
            });
        }

        fn exit(&self) {
            *self.activity.lock().unwrap() = None;
        }
    }

    impl Supervisable for FakeActor {
        fn name(&self) -> &str {
            self.name
        }

        fn check_health(&self, _check_for_progress: bool) -> Health {
            Health::Healthy
        }

        fn state(&self) -> ActorState {
            ActorState::Running
        }

        fn activity(&self) -> Option<ActorActivity> {
            *self.activity.lock().unwrap()
        }
    }

    const THRESHOLD: Duration = Duration::from_secs(60);
    const REPEAT: Duration = Duration::from_secs(600);

    fn secs(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    #[test]
    fn test_long_hold_tracker_ignores_short_handlers() {
        let mut tracker = LongHoldTracker::new(THRESHOLD, REPEAT);
        let actor = FakeActor::new("indexer");
        let t0 = Instant::now();
        assert!(tracker.check_at(&[&actor], t0).is_none());
        actor.enter("Batch", t0);
        assert!(tracker.check_at(&[&actor], t0 + secs(59)).is_none());
        actor.exit();
        assert!(tracker.check_at(&[&actor], t0 + secs(61)).is_none());
        // A new handler restarts the clock.
        actor.enter("Batch", t0 + secs(61));
        assert!(tracker.check_at(&[&actor], t0 + secs(120)).is_none());
    }

    #[test]
    fn test_long_hold_tracker_reports_start_repeats_and_end() {
        let mut tracker = LongHoldTracker::new(THRESHOLD, REPEAT);
        let actor = FakeActor::new("indexer");
        let t0 = Instant::now();
        actor.enter("Batch", t0);
        let entered_line = line!() - 1;

        let long_hold = tracker.check_at(&[&actor], t0 + secs(60)).unwrap();
        assert_eq!(long_hold.actor_name, "indexer");
        assert_eq!(long_hold.message, "Batch");
        assert_eq!(long_hold.held_for, secs(60));
        assert_eq!(long_hold.num_holding_actors, 1);
        assert!(!long_hold.ended);
        let location = long_hold.protected_zone_location.unwrap();
        assert_eq!(location.file(), file!());
        assert_eq!(location.line(), entered_line);

        assert!(tracker.check_at(&[&actor], t0 + secs(61)).is_none());
        assert!(tracker.check_at(&[&actor], t0 + secs(659)).is_none());
        let long_hold = tracker.check_at(&[&actor], t0 + secs(660)).unwrap();
        assert_eq!(long_hold.held_for, secs(660));
        assert!(!long_hold.ended);

        actor.exit();
        let long_hold = tracker.check_at(&[&actor], t0 + secs(700)).unwrap();
        assert_eq!(long_hold.held_for, secs(700));
        assert_eq!(long_hold.num_holding_actors, 0);
        assert!(long_hold.ended);
        assert!(tracker.check_at(&[&actor], t0 + secs(701)).is_none());
    }

    #[test]
    fn test_long_hold_tracker_reports_only_the_oldest_hold() {
        let mut tracker = LongHoldTracker::new(THRESHOLD, REPEAT);
        let source = FakeActor::new("source");
        let doc_processor = FakeActor::new("doc_processor");
        let indexer = FakeActor::new("indexer");
        let t0 = Instant::now();
        // The indexer freezes first, then the actors upstream block on their full mailboxes.
        indexer.enter("Batch", t0);
        doc_processor.enter("RawDocBatch", t0 + secs(20));
        source.enter("Loop", t0 + secs(40));
        let actors: [&dyn Supervisable; 3] = [&source, &doc_processor, &indexer];

        let long_hold = tracker.check_at(&actors, t0 + secs(60)).unwrap();
        assert_eq!(long_hold.actor_name, "indexer");
        assert_eq!(long_hold.num_holding_actors, 1);

        // The upstream actors crossing the threshold do not trigger a report.
        assert!(tracker.check_at(&actors, t0 + secs(100)).is_none());

        let long_hold = tracker.check_at(&actors, t0 + secs(660)).unwrap();
        assert_eq!(long_hold.actor_name, "indexer");
        assert_eq!(long_hold.num_holding_actors, 3);
    }

    #[test]
    fn test_long_hold_tracker_reports_next_oldest_hold_after_oldest_ends() {
        let mut tracker = LongHoldTracker::new(THRESHOLD, REPEAT);
        let doc_processor = FakeActor::new("doc_processor");
        let indexer = FakeActor::new("indexer");
        let t0 = Instant::now();
        indexer.enter("Batch", t0);
        doc_processor.enter("RawDocBatch", t0 + secs(20));
        let actors: [&dyn Supervisable; 2] = [&doc_processor, &indexer];
        assert!(tracker.check_at(&actors, t0 + secs(100)).is_some());

        indexer.exit();
        let long_hold = tracker.check_at(&actors, t0 + secs(101)).unwrap();
        assert_eq!(long_hold.actor_name, "indexer");
        assert_eq!(long_hold.held_for, secs(101));
        assert_eq!(long_hold.num_holding_actors, 1);
        assert!(long_hold.ended);

        let long_hold = tracker.check_at(&actors, t0 + secs(102)).unwrap();
        assert_eq!(long_hold.actor_name, "doc_processor");
        assert_eq!(long_hold.held_for, secs(82));
        assert_eq!(long_hold.num_holding_actors, 1);
        assert!(!long_hold.ended);
    }

    #[test]
    fn test_long_hold_tracker_next_handler_ends_previous_hold() {
        let mut tracker = LongHoldTracker::new(THRESHOLD, REPEAT);
        let actor = FakeActor::new("indexer");
        let t0 = Instant::now();
        actor.enter("Batch", t0);
        assert!(tracker.check_at(&[&actor], t0 + secs(90)).is_some());
        // The supervisor missed the end of the hold: the actor is already in its next handler.
        actor.enter("CommitTimeout", t0 + secs(95));
        let long_hold = tracker.check_at(&[&actor], t0 + secs(96)).unwrap();
        assert_eq!(long_hold.message, "Batch");
        assert!(long_hold.ended);
    }

    #[test]
    fn test_long_hold_tracker_reports_actors_gone() {
        let mut tracker = LongHoldTracker::new(THRESHOLD, REPEAT);
        let frozen_actor = FakeActor::new("indexer-gen-1");
        let t0 = Instant::now();
        frozen_actor.enter("Batch", t0);
        assert!(tracker.check_at(&[&frozen_actor], t0 + secs(60)).is_some());
        // The pipeline respawned with new actors.
        let respawned_actor = FakeActor::new("indexer-gen-2");
        let long_hold = tracker
            .check_at(&[&respawned_actor], t0 + secs(100))
            .unwrap();
        assert_eq!(long_hold.actor_name, "indexer-gen-1");
        assert!(long_hold.ended);
        assert!(tracker.check_at(&[], t0 + secs(101)).is_none());
    }
}
