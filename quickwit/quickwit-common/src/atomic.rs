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

//! Lock-free atomic cells for values that do not fit the standard atomic types.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use std::{fmt, ptr};

/// An atomic `Option<&'static T>`, lock-free.
///
/// Soundness rests on two invariants, both upheld by this type alone:
/// - only `'static` references can be stored, and they are never written through, so every pointer
///   read back is valid forever;
/// - `T: Sync`, so a reference stored by one thread may be used by any other.
///
/// ```
/// use std::sync::atomic::Ordering;
///
/// use quickwit_common::AtomicStaticRef;
///
/// static VALUE: u8 = 42;
/// let atomic_ref: AtomicStaticRef<u8> = AtomicStaticRef::default();
/// atomic_ref.swap(Some(&VALUE), Ordering::Relaxed);
/// assert_eq!(atomic_ref.load(Ordering::Relaxed), Some(&42));
/// ```
///
/// The `T: Sync` bound is on the struct itself, not only on the `impl`, so that a type like
/// `AtomicStaticRef<Cell<u8>>` cannot even be named:
///
/// ```compile_fail
/// use std::cell::Cell;
/// use quickwit_common::AtomicStaticRef;
///
/// let _cell: AtomicStaticRef<Cell<u8>> = AtomicStaticRef::default();
/// ```
pub struct AtomicStaticRef<T: Sync + 'static> {
    ptr: AtomicPtr<T>,
}

impl<T: Sync + 'static> AtomicStaticRef<T> {
    pub const fn new(value: Option<&'static T>) -> Self {
        AtomicStaticRef {
            ptr: AtomicPtr::new(to_ptr(value)),
        }
    }

    pub fn load(&self, ordering: Ordering) -> Option<&'static T> {
        let ptr = self.ptr.load(ordering);
        // SAFETY: the pointer is null or was obtained from a `&'static T` and is never written
        // through, and `T: Sync` makes the reference valid to use from any thread.
        unsafe { ptr.as_ref() }
    }

    pub fn swap(&self, value: Option<&'static T>, ordering: Ordering) -> Option<&'static T> {
        let previous_ptr = self.ptr.swap(to_ptr(value), ordering);
        // SAFETY: same as in `load`.
        unsafe { previous_ptr.as_ref() }
    }
}

impl<T: Sync + 'static> Default for AtomicStaticRef<T> {
    fn default() -> Self {
        Self::new(None)
    }
}

impl<T: Sync + fmt::Debug + 'static> fmt::Debug for AtomicStaticRef<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("AtomicStaticRef")
            .field(&self.load(Ordering::Relaxed))
            .finish()
    }
}

const fn to_ptr<T>(value: Option<&'static T>) -> *mut T {
    match value {
        // The pointer is only ever read through, never written through.
        Some(reference) => ptr::from_ref(reference).cast_mut(),
        None => ptr::null_mut(),
    }
}

/// The instant `AtomicInstant` values are measured from. It is set when the first
/// `AtomicInstant` is created.
static EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

/// An atomic `Option<Instant>`, lock-free.
///
/// The value is stored as the number of nanoseconds elapsed since a process-wide epoch, plus one,
/// so that zero can stand for `None`. The epoch is set when the first `AtomicInstant` is created:
/// an instant from before that is stored as the epoch itself. A `u64` of nanoseconds covers about
/// 584 years after the epoch.
pub struct AtomicInstant {
    nanos_since_epoch_plus_one: AtomicU64,
}

impl AtomicInstant {
    pub fn new(value: Option<Instant>) -> Self {
        LazyLock::force(&EPOCH);
        AtomicInstant {
            nanos_since_epoch_plus_one: AtomicU64::new(encode_instant(value)),
        }
    }

    pub fn load(&self, ordering: Ordering) -> Option<Instant> {
        decode_instant(self.nanos_since_epoch_plus_one.load(ordering))
    }

    pub fn store(&self, value: Option<Instant>, ordering: Ordering) {
        self.nanos_since_epoch_plus_one
            .store(encode_instant(value), ordering);
    }

    /// Stores `value` if the cell holds `None`.
    ///
    /// Returns `Ok(())` if `value` was stored, and the instant the cell holds otherwise. The
    /// orderings have the same meaning as in [`AtomicU64::compare_exchange`].
    pub fn set_if_none(
        &self,
        value: Instant,
        success: Ordering,
        failure: Ordering,
    ) -> Result<(), Instant> {
        match self.nanos_since_epoch_plus_one.compare_exchange(
            0,
            encode_instant(Some(value)),
            success,
            failure,
        ) {
            Ok(_) => Ok(()),
            Err(current) => Err(decode_instant(current)
                .expect("the cell holds an instant since the exchange from `None` failed")),
        }
    }
}

impl Default for AtomicInstant {
    fn default() -> Self {
        Self::new(None)
    }
}

impl fmt::Debug for AtomicInstant {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("AtomicInstant")
            .field(&self.load(Ordering::Relaxed))
            .finish()
    }
}

fn encode_instant(value: Option<Instant>) -> u64 {
    let Some(instant) = value else {
        return 0;
    };
    let nanos_since_epoch = instant.saturating_duration_since(*EPOCH).as_nanos();
    // Saturating keeps the encoding of an instant distinct from that of `None` (0).
    u64::try_from(nanos_since_epoch)
        .unwrap_or(u64::MAX)
        .saturating_add(1)
}

fn decode_instant(nanos_since_epoch_plus_one: u64) -> Option<Instant> {
    let nanos_since_epoch = nanos_since_epoch_plus_one.checked_sub(1)?;
    Some(*EPOCH + Duration::from_nanos(nanos_since_epoch))
}

#[cfg(test)]
mod tests {
    use std::panic::Location;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    use super::{AtomicInstant, AtomicStaticRef};

    static ONE: u64 = 1;
    static TWO: u64 = 2;

    #[test]
    fn test_atomic_static_ref_load_swap() {
        let atomic_ref = AtomicStaticRef::<u64>::default();
        assert!(atomic_ref.load(Ordering::Relaxed).is_none());

        assert!(atomic_ref.swap(Some(&ONE), Ordering::Relaxed).is_none());
        assert_eq!(atomic_ref.load(Ordering::Relaxed), Some(&1));

        let previous = atomic_ref.swap(Some(&TWO), Ordering::Relaxed).unwrap();
        assert!(std::ptr::eq(previous, &ONE));
        assert_eq!(atomic_ref.load(Ordering::Relaxed), Some(&2));

        assert_eq!(atomic_ref.swap(None, Ordering::Relaxed), Some(&2));
        assert!(atomic_ref.load(Ordering::Relaxed).is_none());
    }

    #[test]
    fn test_atomic_static_ref_new() {
        static ATOMIC_REF: AtomicStaticRef<u64> = AtomicStaticRef::new(Some(&ONE));
        assert_eq!(ATOMIC_REF.load(Ordering::Relaxed), Some(&1));
    }

    #[test]
    fn test_atomic_static_ref_across_threads() {
        let atomic_ref = Arc::new(AtomicStaticRef::<Location<'static>>::default());
        let atomic_ref_clone = atomic_ref.clone();
        let stored_location = std::thread::spawn(move || {
            let location = Location::caller();
            atomic_ref_clone.swap(Some(location), Ordering::Release);
            location
        })
        .join()
        .unwrap();
        let loaded_location = atomic_ref.load(Ordering::Acquire).unwrap();
        assert!(std::ptr::eq(loaded_location, stored_location));
    }

    #[test]
    fn test_atomic_instant_load_store() {
        let atomic_instant = AtomicInstant::default();
        assert!(atomic_instant.load(Ordering::Relaxed).is_none());

        let instant = Instant::now();
        atomic_instant.store(Some(instant), Ordering::Relaxed);
        assert_eq!(atomic_instant.load(Ordering::Relaxed), Some(instant));

        let later_instant = instant + Duration::from_secs(3600);
        atomic_instant.store(Some(later_instant), Ordering::Relaxed);
        assert_eq!(atomic_instant.load(Ordering::Relaxed), Some(later_instant));

        atomic_instant.store(None, Ordering::Relaxed);
        assert!(atomic_instant.load(Ordering::Relaxed).is_none());
    }

    #[test]
    fn test_atomic_instant_set_if_none() {
        let atomic_instant = AtomicInstant::new(None);
        let first_instant = Instant::now();
        assert_eq!(
            atomic_instant.set_if_none(first_instant, Ordering::Relaxed, Ordering::Relaxed),
            Ok(())
        );
        let second_instant = first_instant + Duration::from_secs(1);
        assert_eq!(
            atomic_instant.set_if_none(second_instant, Ordering::Relaxed, Ordering::Relaxed),
            Err(first_instant)
        );
        assert_eq!(atomic_instant.load(Ordering::Relaxed), Some(first_instant));
    }

    #[test]
    fn test_atomic_instant_before_epoch_is_clamped() {
        let atomic_instant = AtomicInstant::default();
        let epoch = *super::EPOCH;
        let Some(before_epoch) = epoch.checked_sub(Duration::from_secs(1)) else {
            // The monotonic clock started less than a second ago.
            return;
        };
        atomic_instant.store(Some(before_epoch), Ordering::Relaxed);
        assert_eq!(atomic_instant.load(Ordering::Relaxed), Some(epoch));
    }
}
