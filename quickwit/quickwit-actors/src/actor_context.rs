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

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::ops::Deref;
use std::panic::Location;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use quickwit_common::metrics::IntCounter;
use quickwit_common::{AtomicInstant, KillSwitch, Progress, ProtectedZoneGuard};
use tokio::sync::{oneshot, watch};
use tracing::{debug, error};

#[cfg(any(test, feature = "testsuite"))]
use crate::Universe;
use crate::actor_state::AtomicState;
use crate::registry::ActorRegistry;
use crate::spawn_builder::{SpawnBuilder, SpawnContext};
use crate::{
    Actor, ActorExitStatus, ActorState, AskError, Command, DeferableReplyHandler, Mailbox,
    SendError, TrySendError,
};

// TODO hide all of this public stuff
pub struct ActorContext<A: Actor> {
    inner: Arc<ActorContextInner<A>>,
}

impl<A: Actor> Clone for ActorContext<A> {
    fn clone(&self) -> Self {
        ActorContext {
            inner: self.inner.clone(),
        }
    }
}

impl<A: Actor> Deref for ActorContext<A> {
    type Target = ActorContextInner<A>;

    fn deref(&self) -> &Self::Target {
        self.inner.as_ref()
    }
}

pub struct ActorContextInner<A: Actor> {
    spawn_ctx: SpawnContext,
    self_mailbox: Mailbox<A>,
    progress: Progress,
    actor_state: AtomicState,
    backpressure_micros_counter_opt: Option<IntCounter>,
    observable_state_tx: watch::Sender<A::ObservableState>,
    // When the observe message currently in the actor's high priority queue was enqueued, if any.
    observe_enqueued_at: AtomicInstant,
    // The handler the actor is currently executing, if any.
    handler_in_flight: Mutex<Option<HandlerInFlight>>,
}

/// Describes the handler an actor is currently executing.
#[derive(Clone, Copy, Debug)]
pub struct HandlerInFlight {
    /// The type name of the message being handled, or the name of the lifecycle hook
    /// (`initialize`, `on_drained_messages`).
    pub message: &'static str,
    pub started_at: Instant,
}

/// The pseudo message reported by [`ActorContext::activity`] for an actor that executes no
/// handler but has not handled the `Observe` message enqueued by its supervisor.
pub const OBSERVE_PENDING: &str = "observe-pending";

/// Snapshot of what an actor is busy with, used to report actors that hold on to a
/// single handler for a long time.
#[derive(Clone, Copy, Debug)]
pub struct ActorActivity {
    pub handler: HandlerInFlight,
    /// Where the actor entered its innermost protected zone, if it is in one.
    pub protected_zone_location: Option<&'static Location<'static>>,
}

/// Clears the actor's handler in flight when dropped.
pub(crate) struct HandlerInFlightGuard<'a> {
    handler_in_flight: &'a Mutex<Option<HandlerInFlight>>,
}

impl Drop for HandlerInFlightGuard<'_> {
    fn drop(&mut self) {
        *self
            .handler_in_flight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }
}

/// Yields to the tokio scheduler, once, by waking the task from its own poll.
///
/// `tokio::task::yield_now` defers the wake-up to the worker thread that polled the task: the task
/// becomes runnable again only when that worker runs out of work or runs its maintenance, which
/// happens once every `event_interval` (61 by default) task polls. Until then the task is in no run
/// queue, so idle workers cannot steal it. On a worker that keeps running long polls, which actors
/// with long synchronous handlers do under load, a yielded actor can wait minutes before being
/// polled again, even when the other workers are idle.
///
/// A task that wakes itself while being polled is instead pushed to the back of the run queue of
/// its worker, and an idle worker is notified: any worker can then run it. This is what
/// `tokio::task::yield_now` did before tokio 1.23 (tokio-rs/tokio#5223).
#[derive(Debug, Default)]
struct YieldNow {
    yielded: bool,
}

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            return Poll::Ready(());
        }
        self.yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl<A: Actor> ActorContext<A> {
    pub(crate) fn new(
        self_mailbox: Mailbox<A>,
        spawn_ctx: SpawnContext,
        observable_state_tx: watch::Sender<A::ObservableState>,
        backpressure_micros_counter_opt: Option<IntCounter>,
    ) -> Self {
        ActorContext {
            inner: ActorContextInner {
                self_mailbox,
                spawn_ctx,
                progress: Progress::default(),
                actor_state: AtomicState::default(),
                observable_state_tx,
                backpressure_micros_counter_opt,
                observe_enqueued_at: AtomicInstant::default(),
                handler_in_flight: Mutex::new(None),
            }
            .into(),
        }
    }

    pub fn spawn_ctx(&self) -> &SpawnContext {
        &self.spawn_ctx
    }

    /// Sleeps for a given amount of time.
    ///
    /// That sleep is measured by the universe scheduler, which means that it can be
    /// shortened if `Universe::simulate_sleep(..)` is used.
    ///
    /// While sleeping, an actor is NOT protected from its supervisor.
    /// It is up to the user to call `ActorContext::protect_future(..)`.
    pub async fn sleep(&self, duration: Duration) {
        let scheduler_client = &self.spawn_ctx().scheduler_client;
        scheduler_client.dec_no_advance_time();
        let wake_up_guard_opt = scheduler_client.sleep_and_hold_time(duration).await;
        // Restore the actor's guard before releasing the wake-up one, so that time cannot advance
        // in between.
        scheduler_client.inc_no_advance_time();
        drop(wake_up_guard_opt);
    }

    #[cfg(any(test, feature = "testsuite"))]
    pub fn for_test(
        universe: &Universe,
        actor_mailbox: Mailbox<A>,
        observable_state_tx: watch::Sender<A::ObservableState>,
    ) -> Self {
        Self::new(
            actor_mailbox,
            universe.spawn_ctx.clone(),
            observable_state_tx,
            None,
        )
    }

    pub fn mailbox(&self) -> &Mailbox<A> {
        &self.self_mailbox
    }

    pub(crate) fn registry(&self) -> &ActorRegistry {
        &self.spawn_ctx.registry
    }

    pub fn actor_instance_id(&self) -> &str {
        self.mailbox().actor_instance_id()
    }

    /// This function returns a guard that prevents any supervisor from identifying the
    /// actor as dead.
    /// The protection ends when the `ProtectZoneGuard` is dropped.
    ///
    /// In an ideal world, you should never need to call this function.
    /// It is only useful in some corner cases, like calling a long blocking
    /// from an external library that you trust.
    #[track_caller]
    pub fn protect_zone(&self) -> ProtectedZoneGuard {
        self.progress.protect_zone()
    }

    /// Executes a future in a protected zone.
    ///
    /// This is a plain function returning a future, rather than an `async fn`, so that the
    /// protected zone is attributed to the caller's source location.
    #[track_caller]
    pub fn protect_future<Fut, T>(&self, future: Fut) -> impl Future<Output = T>
    where Fut: Future<Output = T> {
        self.progress.protect_future(future)
    }

    /// Marks the start of a handler. The returned guard marks its end when dropped.
    pub(crate) fn enter_handler(&self, message: &'static str) -> HandlerInFlightGuard<'_> {
        let handler = HandlerInFlight {
            message,
            started_at: Instant::now(),
        };
        *self
            .handler_in_flight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(handler);
        HandlerInFlightGuard {
            handler_in_flight: &self.handler_in_flight,
        }
    }

    /// Returns what the actor is busy with: the handler it is executing or, if it is executing
    /// none, the pending `Observe` message it has not handled yet (see [`OBSERVE_PENDING`]).
    ///
    /// A healthy actor handles an `Observe` message within milliseconds, even when paused. An
    /// `Observe` that stays pending means the actor is not running its message loop, for instance
    /// because its task is never woken up or never polled.
    pub fn activity(&self) -> Option<ActorActivity> {
        let handler_in_flight_opt = *self
            .handler_in_flight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let handler = match handler_in_flight_opt {
            Some(handler) => handler,
            None => {
                let observe_enqueued_at = self.observe_enqueued_at.load(Ordering::Relaxed)?;
                HandlerInFlight {
                    message: OBSERVE_PENDING,
                    started_at: observe_enqueued_at,
                }
            }
        };
        Some(ActorActivity {
            handler,
            protected_zone_location: self.progress.protected_zone_location(),
        })
    }

    /// Cooperatively yields, while keeping the actor protected.
    ///
    /// This is a plain function returning a future, rather than an `async fn`, so that the
    /// protected zone is attributed to the caller's source location.
    ///
    /// It does not use `tokio::task::yield_now`: see [`YieldNow`].
    #[track_caller]
    pub fn yield_now(&self) -> impl Future<Output = ()> {
        self.protect_future(YieldNow::default())
    }

    /// Gets a copy of the actor kill switch.
    /// This should rarely be used.
    ///
    /// For instance, when quitting from the process_message function, prefer simply
    /// returning `Error(ActorExitStatus::Failure(..))`
    pub fn kill_switch(&self) -> &KillSwitch {
        &self.spawn_ctx.kill_switch
    }

    #[must_use]
    pub fn progress(&self) -> &Progress {
        &self.progress
    }

    pub fn spawn_actor<SpawnedActor: Actor>(&self) -> SpawnBuilder<SpawnedActor> {
        self.spawn_ctx.clone().spawn_builder()
    }

    /// Records some progress.
    /// This function is only useful when implementing actors that may take more than
    /// `HEARTBEAT` to process a single message.
    /// In that case, you can call this function in the middle of the process_message method
    /// to prevent the actor from being identified as blocked or dead.
    pub fn record_progress(&self) {
        self.progress.record_progress();
    }

    pub(crate) fn state(&self) -> ActorState {
        self.actor_state.get_state()
    }

    pub fn pause(&self) {
        self.actor_state.pause();
    }

    pub(crate) fn resume(&self) {
        self.actor_state.resume();
    }

    /// Sets the queue as observed and returns the previous value.
    /// This method is used to make sure we do not have Observe messages
    /// stacking up in the observe queue.
    pub(crate) fn set_observe_enqueued_and_return_previous(&self) -> bool {
        self.observe_enqueued_at
            .set_if_none(Instant::now(), Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
    }

    /// Updates the observable state of the actor.
    pub fn observe(&self, actor: &mut A) -> A::ObservableState {
        let obs_state = actor.observable_state();
        self.inner
            .observe_enqueued_at
            .store(None, Ordering::Relaxed);
        let _ = self.observable_state_tx.send(obs_state.clone());
        obs_state
    }

    pub(crate) fn exit(&self, exit_status: &ActorExitStatus) {
        self.actor_state.exit(exit_status.is_success());
        if should_activate_kill_switch(exit_status) {
            error!(actor=%self.actor_instance_id(), exit_status=?exit_status, "exit activating-kill-switch");
            self.kill_switch().kill();
        }
    }

    /// Posts a message in an actor's mailbox.
    ///
    /// This method does not wait for the message to be handled by the
    /// target actor. However, it returns a oneshot receiver that the caller
    /// that makes it possible to `.await` it.
    /// If the reply is important, chances are the `.ask(...)` method is
    /// more indicated.
    ///
    /// Dropping the receiver channel will not cancel the
    /// processing of the message. It is a very common usage.
    /// In fact most actors are expected to send message in a
    /// fire-and-forget fashion.
    ///
    /// Regular messages (as opposed to commands) are queued and guaranteed
    /// to be processed in FIFO order.
    ///
    /// This method hides logic to prevent an actor from being identified
    /// as frozen if the destination actor channel is saturated, and we
    /// are simply experiencing back pressure.
    ///
    /// Like the other sending methods, this is a plain function returning a future, rather than
    /// an `async fn`, so that the protected zone is attributed to the caller's source location.
    #[track_caller]
    pub fn send_message<DestActor, M>(
        &self,
        mailbox: &Mailbox<DestActor>,
        msg: M,
    ) -> impl Future<Output = Result<oneshot::Receiver<DestActor::Reply>, SendError>>
    where
        DestActor: DeferableReplyHandler<M>,
        M: fmt::Debug + Send + 'static,
    {
        self.progress.protect_future(async move {
            debug!(from=%self.self_mailbox.actor_instance_id(), send=%mailbox.actor_instance_id(), msg=?msg);
            mailbox
                .send_message_with_backpressure_counter(
                    msg,
                    self.backpressure_micros_counter_opt.as_ref(),
                )
                .await
        })
    }

    #[track_caller]
    pub fn ask<DestActor, M, T>(
        &self,
        mailbox: &Mailbox<DestActor>,
        msg: M,
    ) -> impl Future<Output = Result<T, AskError<Infallible>>>
    where
        DestActor: DeferableReplyHandler<M, Reply = T>,
        M: fmt::Debug + Send + 'static,
    {
        self.progress.protect_future(async move {
            debug!(from=%self.self_mailbox.actor_instance_id(), send=%mailbox.actor_instance_id(), msg=?msg, "ask");
            mailbox
                .ask_with_backpressure_counter(msg, self.backpressure_micros_counter_opt.as_ref())
                .await
        })
    }

    /// Similar to `send_message`, except this method
    /// waits asynchronously for the actor reply.
    #[track_caller]
    pub fn ask_for_res<DestActor, M, T, E>(
        &self,
        mailbox: &Mailbox<DestActor>,
        msg: M,
    ) -> impl Future<Output = Result<T, AskError<E>>>
    where
        DestActor: DeferableReplyHandler<M, Reply = Result<T, E>>,
        M: fmt::Debug + Send + Sync + 'static,
        E: fmt::Debug,
    {
        self.progress.protect_future(async move {
            debug!(from=%self.self_mailbox.actor_instance_id(), send=%mailbox.actor_instance_id(), msg=?msg, "ask");
            mailbox.ask_for_res(msg).await
        })
    }

    /// Send the Success message to terminate the destination actor with the Success exit status.
    ///
    /// The message is queued like any regular message, so that pending messages will be processed
    /// first.
    #[track_caller]
    pub fn send_exit_with_success<Dest: Actor>(
        &self,
        mailbox: &Mailbox<Dest>,
    ) -> impl Future<Output = Result<(), SendError>> {
        self.progress.protect_future(async move {
            debug!(from=%self.self_mailbox.actor_instance_id(), to=%mailbox.actor_instance_id(), "success");
            mailbox.send_message(Command::ExitWithSuccess).await?;
            Ok(())
        })
    }

    /// Sends a message to an actor's own mailbox.
    ///
    /// Warning: This method is dangerous as it can very easily
    /// cause a deadlock.
    pub async fn send_self_message<M>(
        &self,
        msg: M,
    ) -> Result<oneshot::Receiver<A::Reply>, SendError>
    where
        A: DeferableReplyHandler<M>,
        M: 'static + Sync + Send + fmt::Debug,
    {
        debug!(self=%self.self_mailbox.actor_instance_id(), msg=?msg, "self_send");
        self.self_mailbox.send_message(msg).await
    }

    /// Attempts to send a message to itself.
    /// The message will be queue to self's low_priority queue.
    ///
    /// Warning: This method will always fail if
    /// an actor has a capacity of 0.
    pub fn try_send_self_message<M>(
        &self,
        msg: M,
    ) -> Result<oneshot::Receiver<A::Reply>, TrySendError<M>>
    where
        A: DeferableReplyHandler<M>,
        M: 'static + Sync + Send + fmt::Debug,
    {
        self.self_mailbox.try_send_message(msg)
    }

    /// Schedules a message that will be sent to the high-priority queue of the
    /// actor Mailbox once `after_duration` has elapsed.
    ///
    /// Note that this holds a reference to the actor mailbox until the message
    /// is actually sent.
    pub fn schedule_self_msg<M>(&self, after_duration: Duration, message: M)
    where
        A: DeferableReplyHandler<M>,
        M: Sync + Send + std::fmt::Debug + 'static,
    {
        let self_mailbox = self.mailbox().clone();
        let callback = move || {
            let _ = self_mailbox.send_message_with_high_priority(message);
        };
        self.spawn_ctx().schedule_event(callback, after_duration);
    }
}

/// If an actor exits in an unexpected manner, its kill
/// switch will be activated, and all other actors under the same
/// kill switch will be killed.
fn should_activate_kill_switch(exit_status: &ActorExitStatus) -> bool {
    match exit_status {
        ActorExitStatus::DownstreamClosed => true,
        ActorExitStatus::Failure(_) => true,
        ActorExitStatus::Panicked => true,
        ActorExitStatus::Success => false,
        ActorExitStatus::Quit => false,
        ActorExitStatus::Killed => false,
    }
}
