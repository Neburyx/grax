//! What the host waits on while it serves: a request to stop, or a listener that ends by itself.

use std::future::{pending, poll_fn, Future};
use std::pin::pin;
use std::task::Poll;

use super::{report, ExitClass, Failure, HostStop};
use crate::{Listener, ListenerOutcome};

/// Wait until a stop is asked for, or until a listener ends before one was. The second is a failure
/// of the run, which the caller says and answers with its ordinary shutdown.
///
/// A listener only ends when the service's shutdown asks it to, so one that ends here ended by
/// itself. It keeps its outcome, so the shutdown can ask for it again.
pub(super) async fn stop_or_listener_end(
    stop: &HostStop,
    http: Option<&mut Listener>,
    grpc: Option<&mut Listener>,
) -> Option<Failure> {
    let mut requested = pin!(stop.requested());
    let mut http = pin!(ended(http));
    let mut grpc = pin!(ended(grpc));
    poll_fn(|context| {
        // A stop that has been asked for is what ends the wait, whatever else is ready.
        if requested.as_mut().poll(context).is_ready() {
            return Poll::Ready(None);
        }
        if let Poll::Ready(outcome) = http.as_mut().poll(context) {
            return Poll::Ready(Some(failure("http", outcome)));
        }
        grpc.as_mut()
            .poll(context)
            .map(|outcome| Some(failure("grpc", outcome)))
    })
    .await
}

/// How the listener ended. One that was never bound does not end.
async fn ended(listener: Option<&mut Listener>) -> ListenerOutcome {
    match listener {
        Some(listener) => listener.completed().await,
        None => pending().await,
    }
}

fn failure(protocol: &str, outcome: ListenerOutcome) -> Failure {
    let class = match outcome {
        ListenerOutcome::Panicked => ExitClass::TaskPanicked,
        _ => ExitClass::ShutdownStepFailed,
    };
    let outcome = report::outcome_name(Some(outcome));
    Failure {
        class,
        detail: "listener",
        fields: format!("protocol={protocol} outcome={outcome}"),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::ListenerError;

    const BOUND: Duration = Duration::from_secs(10);

    fn run<F: Future<Output = ()>>(scenario: F) {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime")
            .block_on(async { tokio::time::timeout(BOUND, scenario).await })
            .expect("the wait ended in time");
    }

    fn serving_on() -> Listener {
        Listener::of_task(pending())
    }

    type Ending = (fn() -> Listener, ListenerOutcome, ExitClass, &'static str);

    const ENDINGS: [Ending; 3] = [
        (
            || Listener::of_task(async { panic!("a listener panics") }),
            ListenerOutcome::Panicked,
            ExitClass::TaskPanicked,
            "Panicked",
        ),
        (
            || {
                Listener::of_task(async {
                    Err(ListenerError::Io(std::io::Error::other("accept failed")))
                })
            },
            ListenerOutcome::TransportError,
            ExitClass::ShutdownStepFailed,
            "TransportError",
        ),
        (
            || Listener::of_task(async { Ok(()) }),
            ListenerOutcome::Stopped,
            ExitClass::ShutdownStepFailed,
            "Stopped",
        ),
    ];

    #[test]
    fn a_listener_that_ends_before_a_stop_ends_the_wait_with_its_class() {
        run(async {
            for (ending, outcome, class, name) in ENDINGS {
                for protocol in ["http", "grpc"] {
                    let (mut http, mut grpc) = (serving_on(), serving_on());
                    let ends = if protocol == "http" {
                        &mut http
                    } else {
                        &mut grpc
                    };
                    *ends = ending();
                    let stop = HostStop::new();

                    let failure = stop_or_listener_end(&stop, Some(&mut http), Some(&mut grpc))
                        .await
                        .expect("no stop was asked for");

                    assert_eq!(failure.class, class);
                    assert_eq!(failure.detail, "listener");
                    assert_eq!(
                        failure.fields,
                        format!("protocol={protocol} outcome={name}")
                    );
                    let ends = if protocol == "http" { http } else { grpc };
                    let deadline = std::time::Instant::now() + BOUND;
                    assert_eq!(ends.join_until(deadline).await, outcome, "asked again");
                }
            }
        });
    }

    #[test]
    fn a_stop_that_was_asked_for_ends_the_wait_without_a_failure() {
        run(async {
            let mut http = Listener::of_task(async { Ok(()) });
            http.completed().await;
            let stop = HostStop::new();
            stop.request();
            let failure = stop_or_listener_end(&stop, Some(&mut http), None).await;
            assert!(failure.is_none());
        });
    }

    #[test]
    fn listeners_that_serve_leave_the_wait_to_the_stop() {
        run(async {
            let (mut http, mut grpc) = (serving_on(), serving_on());
            let stop = HostStop::new();
            let asked = stop.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                asked.request();
            });
            let failure = stop_or_listener_end(&stop, Some(&mut http), Some(&mut grpc)).await;
            assert!(failure.is_none() && stop.is_requested());
        });
    }
}
