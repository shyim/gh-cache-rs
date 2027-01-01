//! Stands in for the few things that Bun's zstd codec uses of the rest of Bun.

pub mod vec {
    use bun_pod::Zeroable;

    pub struct AllocError;

    pub fn try_zeroed<T: Zeroable>(len: usize) -> Result<Vec<T>, AllocError> {
        let Ok(layout) = std::alloc::Layout::array::<T>(len) else {
            return Err(AllocError);
        };
        if layout.size() == 0 {
            // SAFETY: no byte has to be valid for no elements, or for elements without bytes.
            return Ok((0..len).map(|_| unsafe { std::mem::zeroed() }).collect());
        }
        // SAFETY: the layout has a size.
        let start = unsafe { std::alloc::alloc_zeroed(layout) };
        if start.is_null() {
            return Err(AllocError);
        }
        // SAFETY: allocated as a `Vec` does, and zeros are a valid `T`.
        Ok(unsafe { Vec::from_raw_parts(start.cast(), len, len) })
    }
}

/// Bun's debug builds can decompress all that they compress. Here the tests do.
pub mod round_trip {
    pub enum Failure {
        OutOfMemory,
        Damaged,
    }

    pub enum Written {
        Nothing,
        Part,
        Flushed,
        Whole,
    }

    #[derive(Default)]
    pub struct RoundTrip;

    impl RoundTrip {
        #[inline(always)]
        pub fn new<D: Send + Sync + 'static>(
            _: impl FnOnce() -> Option<D>,
            _: fn(&mut D, &mut &[u8], &mut Vec<u8>, usize) -> Result<bool, Failure>,
        ) -> Self {
            Self
        }

        #[inline(always)]
        pub fn check(&mut self, _: &[u8], _: &[u8], _: Written) {}
    }
}

/// Bun uses it to leave code out of the executables it makes.
#[macro_export]
macro_rules! removable_definition {
    ($($ignored:tt)*) => {};
}

pub struct Guarded<T>(std::sync::Mutex<T>);

pub type Guard<'a, T> = std::sync::MutexGuard<'a, T>;

impl<T> Guarded<T> {
    pub const fn new(value: T) -> Self {
        Self(std::sync::Mutex::new(value))
    }

    pub fn lock(&self) -> Guard<'_, T> {
        self.0.lock().unwrap_or_else(|it| it.into_inner())
    }
}

#[derive(Default)]
pub struct Condition(std::sync::Condvar);

impl Condition {
    pub const fn new() -> Self {
        Self(std::sync::Condvar::new())
    }

    pub fn signal(&self) {
        self.0.notify_one();
    }

    pub fn broadcast(&self) {
        self.0.notify_all();
    }

    pub fn wait_guarded<T>(&self, guard: &mut Guard<'_, T>) {
        // `Condvar::wait` takes the guard by value.
        // SAFETY: the guard is read once and written back. `wait` panics only if a condition is used
        // with two mutexes, and then the process aborts instead of dropping the guard twice.
        unsafe {
            let owned = std::ptr::read(guard);
            let abort = AbortOnDrop;
            let owned = self.0.wait(owned).unwrap_or_else(|it| it.into_inner());
            std::mem::forget(abort);
            std::ptr::write(guard, owned);
        }
    }
}

struct AbortOnDrop;

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        std::process::abort();
    }
}
