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

use std::sync::atomic::{AtomicPtr, Ordering};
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

#[cfg(test)]
mod tests {
    use std::panic::Location;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use super::AtomicStaticRef;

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
}
