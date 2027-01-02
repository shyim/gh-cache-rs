//! Work that threads do in any order, and whose results are taken in order.

use std::collections::BTreeMap;
use std::sync::{Condvar, Mutex, MutexGuard};

use anyhow::{Error, Result, anyhow};

struct State<T> {
    /// The next one to be worked on, and to be taken.
    claimed: usize,
    taken: usize,
    ready: BTreeMap<usize, T>,
    error: Option<Error>,
    is_over: bool,
}

pub struct Ordered<T> {
    count: usize,
    /// How far the work gets ahead of what was taken. This bounds the memory.
    window: usize,
    state: Mutex<State<T>>,
    not_full: Condvar,
    ready_next: Condvar,
}

impl<T> Ordered<T> {
    pub fn new(count: usize, window: usize) -> Self {
        Self {
            count,
            window: window.max(1),
            state: Mutex::new(State {
                claimed: 0,
                taken: 0,
                ready: BTreeMap::new(),
                error: None,
                is_over: false,
            }),
            not_full: Condvar::new(),
            ready_next: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(|it| it.into_inner())
    }

    fn wait<'a>(condvar: &Condvar, state: MutexGuard<'a, State<T>>) -> MutexGuard<'a, State<T>> {
        condvar.wait(state).unwrap_or_else(|it| it.into_inner())
    }

    /// Works until nothing is left, or someone fails or stops. Any number of threads can do this.
    pub fn work(&self, mut run: impl FnMut(usize) -> Result<T>) {
        loop {
            let mut state = self.lock();
            while !state.is_over
                && state.claimed < self.count
                && state.claimed >= state.taken + self.window
            {
                state = Self::wait(&self.not_full, state);
            }
            if state.is_over || state.claimed >= self.count {
                return;
            }
            let index = state.claimed;
            state.claimed += 1;
            drop(state);

            let result = run(index);
            let mut state = self.lock();
            match result {
                Ok(value) => {
                    let is_next = index == state.taken;
                    state.ready.insert(index, value);
                    drop(state);
                    if is_next {
                        self.ready_next.notify_one();
                    }
                }
                Err(error) => {
                    state.error.get_or_insert(error);
                    state.is_over = true;
                    drop(state);
                    self.not_full.notify_all();
                    self.ready_next.notify_all();
                }
            }
        }
    }

    /// `None` after the last one.
    pub fn take(&self) -> Result<Option<T>> {
        let mut state = self.lock();
        loop {
            if let Some(error) = state.error.take() {
                return Err(error);
            }
            if state.taken == self.count {
                return Ok(None);
            }
            if state.is_over {
                return Err(anyhow!("stopped early"));
            }
            let index = state.taken;
            if let Some(value) = state.ready.remove(&index) {
                state.taken += 1;
                drop(state);
                self.not_full.notify_one();
                return Ok(Some(value));
            }
            state = Self::wait(&self.ready_next, state);
        }
    }

    /// Lets the threads go. Has to happen before they are joined.
    pub fn stop(&self) {
        self.lock().is_over = true;
        self.not_full.notify_all();
        self.ready_next.notify_all();
    }

    /// Stops when it is dropped, so that a scope does not wait forever after an early return.
    pub fn stop_on_drop(&self) -> impl Drop + '_ {
        struct Guard<'a, T>(&'a Ordered<T>);
        impl<T> Drop for Guard<'_, T> {
            fn drop(&mut self) {
                self.0.stop();
            }
        }
        Guard(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_order() {
        let ordered = Ordered::new(500, 7);
        std::thread::scope(|scope| {
            let _guard = ordered.stop_on_drop();
            for _ in 0..8 {
                scope.spawn(|| ordered.work(|index| Ok(index * 2)));
            }
            for index in 0..500 {
                assert_eq!(ordered.take().unwrap(), Some(index * 2));
            }
            assert_eq!(ordered.take().unwrap(), None);
        });
    }

    #[test]
    fn reports_failure_and_lets_go() {
        let ordered = Ordered::new(500, 4);
        std::thread::scope(|scope| {
            let _guard = ordered.stop_on_drop();
            for _ in 0..4 {
                scope.spawn(|| {
                    ordered.work(|index| {
                        if index == 20 {
                            Err(anyhow!("no luck"))
                        } else {
                            Ok(index)
                        }
                    })
                });
            }
            let error = loop {
                match ordered.take() {
                    Ok(Some(_)) => {}
                    Ok(None) => panic!("went through"),
                    Err(error) => break error,
                }
            };
            assert_eq!(error.to_string(), "no luck");
        });
    }
}
