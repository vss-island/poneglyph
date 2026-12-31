//! Keeps the compiler from looking into the same types again and again.

use std::ops::Deref;
use std::sync::Arc;

/// An [`Arc`] that can go to other threads, whatever is in it.
///
/// The functions that the library calls are generic over the client. For each value that such a function holds while it
/// waits, the compiler checks that all of its parts can go to another thread, and it doesn't remember the answers from one
/// generic function to the next. For a session, which leads to nearly all types of the SQL layer, that took most of the time
/// that the whole library needs to compile. Behind `dyn`, it checks them once, in [`Shared::new`].
///
/// So the generic functions here only hold this, and leave everything with a session to functions that aren't generic and
/// return a [`BoxFuture`](futures::future::BoxFuture).
pub(super) struct Shared<T: 'static>(Arc<dyn Holds<T>>);

trait Holds<T>: Send + Sync {
    fn held(&self) -> &T;
}

struct Holder<T>(T);

impl<T: Send + Sync> Holds<T> for Holder<T> {
    fn held(&self) -> &T {
        &self.0
    }
}

impl<T: Send + Sync> Shared<T> {
    pub fn new(value: T) -> Self {
        Self(Arc::new(Holder(value)))
    }
}

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Deref for Shared<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0.held()
    }
}
