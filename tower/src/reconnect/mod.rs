//! Reconnect services when they fail.
//!
//! Reconnect takes some [`MakeService`] and transforms it into a
//! [`Service`]. It then attempts to lazily connect and
//! reconnect on failure. The `Reconnect` service becomes unavailable
//! when the inner `MakeService::poll_ready` returns an error. When the
//! connection future returned from `MakeService::call` fails this will be
//! returned in the next call to `Reconnect::call`. This allows the user to
//! call the service again even if the inner `MakeService` was unable to
//! connect on the last call.
//!
//! [`MakeService`]: crate::make::MakeService
//! [`Service`]: crate::Service

mod future;

pub use future::ResponseFuture;

use crate::make::MakeService;
use std::fmt;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use tower_service::Service;
use tracing::trace;

/// Reconnect to failed services.
pub struct Reconnect<M, Target>
where
    M: Service<Target>,
{
    mk_service: M,
    state: State<M::Future, M::Response>,
    target: Target,
    error: Option<M::Error>,
}

#[derive(Debug)]
enum State<F, S> {
    Idle,
    Connecting(F),
    Connected(S),
}

impl<M, Target> Reconnect<M, Target>
where
    M: Service<Target>,
{
    /// Lazily connect and reconnect to a [`Service`].
    pub const fn new(mk_service: M, target: Target) -> Self {
        Reconnect {
            mk_service,
            state: State::Idle,
            target,
            error: None,
        }
    }

    /// Reconnect to a already connected [`Service`].
    pub const fn with_connection(init_conn: M::Response, mk_service: M, target: Target) -> Self {
        Reconnect {
            mk_service,
            state: State::Connected(init_conn),
            target,
            error: None,
        }
    }
}

impl<M, Target, S, Request> Service<Request> for Reconnect<M, Target>
where
    M: Service<Target, Response = S>,
    S: Service<Request>,
    M::Future: Unpin,
    crate::BoxError: From<M::Error> + From<S::Error>,
    Target: Clone,
{
    type Response = S::Response;
    type Error = crate::BoxError;
    type Future = ResponseFuture<S::Future, M::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.error.is_some() {
            return Poll::Ready(Ok(()));
        }
        let mut connected_in_this_poll = false;
        loop {
            match &mut self.state {
                State::Idle => {
                    trace!("poll_ready; idle");
                    match self.mk_service.poll_ready(cx) {
                        Poll::Ready(r) => r?,
                        Poll::Pending => {
                            trace!("poll_ready; MakeService not ready");
                            return Poll::Pending;
                        }
                    }

                    let fut = self.mk_service.make_service(self.target.clone());
                    self.state = State::Connecting(fut);
                    continue;
                }
                State::Connecting(ref mut f) => {
                    trace!("poll_ready; connecting");
                    match Pin::new(f).poll(cx) {
                        Poll::Ready(Ok(service)) => {
                            self.state = State::Connected(service);
                            connected_in_this_poll = true;
                        }
                        Poll::Pending => {
                            trace!("poll_ready; not ready");
                            return Poll::Pending;
                        }
                        Poll::Ready(Err(e)) => {
                            trace!("poll_ready; error");
                            self.state = State::Idle;
                            self.error = Some(e);
                            break;
                        }
                    }
                }
                State::Connected(ref mut inner) => {
                    trace!("poll_ready; connected");
                    match inner.poll_ready(cx) {
                        Poll::Ready(Ok(())) => {
                            trace!("poll_ready; ready");
                            return Poll::Ready(Ok(()));
                        }
                        Poll::Pending => {
                            trace!("poll_ready; not ready");
                            return Poll::Pending;
                        }
                        Poll::Ready(Err(e)) => {
                            trace!("poll_ready; error");
                            self.state = State::Idle;
                            if connected_in_this_poll {
                                return Poll::Ready(Err(e.into()));
                            }
                        }
                    }
                }
            }
        }

        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        if let Some(error) = self.error.take() {
            return ResponseFuture::error(error);
        }

        let service = match self.state {
            State::Connected(ref mut service) => service,
            _ => panic!("service not ready; poll_ready must be called first"),
        };

        let fut = service.call(request);
        ResponseFuture::new(fut)
    }
}

impl<M, Target> fmt::Debug for Reconnect<M, Target>
where
    M: Service<Target> + fmt::Debug,
    M::Future: fmt::Debug,
    M::Response: fmt::Debug,
    Target: fmt::Debug,
{
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        fmt.debug_struct("Reconnect")
            .field("mk_service", &self.mk_service)
            .field("state", &self.state)
            .field("target", &self.target)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll};

    struct InnerSvc {
        ready_err: bool,
        calls: Arc<AtomicUsize>,
    }

    impl Service<()> for InnerSvc {
        type Response = ();
        type Error = &'static str;
        type Future = std::future::Ready<Result<(), &'static str>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            if self.ready_err {
                Poll::Ready(Err("inner_ready_err"))
            } else {
                Poll::Ready(Ok(()))
            }
        }

        fn call(&mut self, _: ()) -> Self::Future {
            self.calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(()))
        }
    }

    struct CountingMake {
        make_calls: Arc<AtomicUsize>,
        inner_calls: Arc<AtomicUsize>,
        fail_first: bool,
        inner_ready_err: bool,
    }

    impl Service<()> for CountingMake {
        type Response = InnerSvc;
        type Error = &'static str;
        type Future = std::future::Ready<Result<InnerSvc, &'static str>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: ()) -> Self::Future {
            let n = self.make_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_first && n == 0 {
                std::future::ready(Err("connect_err"))
            } else {
                std::future::ready(Ok(InnerSvc {
                    ready_err: self.inner_ready_err,
                    calls: self.inner_calls.clone(),
                }))
            }
        }
    }

    #[test]
    fn poll_ready_is_idempotent_with_pending_connect_error() {
        let make_calls = Arc::new(AtomicUsize::new(0));
        let inner_calls = Arc::new(AtomicUsize::new(0));
        let mk = CountingMake {
            make_calls: make_calls.clone(),
            inner_calls: inner_calls.clone(),
            fail_first: true,
            inner_ready_err: false,
        };
        let mut svc = Reconnect::new(mk, ());
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        // First poll_ready fails make_service and defers error to call().
        assert!(matches!(svc.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        assert_eq!(make_calls.load(Ordering::SeqCst), 1);

        // Second poll_ready before call() must be idempotent: it must NOT call
        // make_service again and leak a connected service while self.error is set.
        assert!(matches!(svc.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        assert_eq!(
            make_calls.load(Ordering::SeqCst),
            1,
            "second poll_ready unexpectedly called make_service while connect error was pending"
        );

        // call() surfaces the deferred connect error.
        let mut fut = svc.call(());
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Ready(Err(_))));
        assert_eq!(inner_calls.load(Ordering::SeqCst), 0);

        // Next poll_ready + call now connects cleanly and succeeds.
        assert!(matches!(svc.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        assert_eq!(make_calls.load(Ordering::SeqCst), 2);
        let mut fut2 = svc.call(());
        assert!(matches!(Pin::new(&mut fut2).poll(&mut cx), Poll::Ready(Ok(()))));
        assert_eq!(inner_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn poll_ready_does_not_spin_forever_when_fresh_service_errors() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let make_calls = Arc::new(AtomicUsize::new(0));
            let inner_calls = Arc::new(AtomicUsize::new(0));
            let mk = CountingMake {
                make_calls: make_calls.clone(),
                inner_calls,
                fail_first: false,
                inner_ready_err: true,
            };
            let mut svc = Reconnect::new(mk, ());
            let waker = futures::task::noop_waker();
            let mut cx = Context::from_waker(&waker);
            let res = svc.poll_ready(&mut cx);
            let _ = tx.send((res.is_ready(), make_calls.load(Ordering::SeqCst)));
        });

        let (is_ready, calls) = rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("Reconnect::poll_ready spun infinitely when freshly connected service failed poll_ready");
        assert!(is_ready);
        assert_eq!(calls, 1);
    }
}

