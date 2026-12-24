//! The public listener handle against a running service: where it is bound, how it ends, and that
//! only shutdown stops it.

use std::net::{SocketAddr, TcpStream};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use grax::Database;
use grax_server::{
    shutdown_hosted, ExecutionService, GrpcConfig, GrpcListenerError, HostedOptions, HttpConfig,
    Listener, ListenerError, ListenerOutcome, ReleaseStatus, ServerConfig,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// A limit only a hang reaches.
const PATIENT: Duration = Duration::from_secs(30);

/// Run `scenario` on its own thread, so one that never returns fails the test instead of hanging
/// it.
fn bounded(scenario: impl FnOnce() + Send + 'static) {
    let (done_tx, done) = mpsc::channel::<()>();
    let runner = std::thread::spawn(move || {
        let _done = done_tx;
        scenario();
    });
    assert_eq!(
        done.recv_timeout(2 * PATIENT),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "scenario did not finish"
    );
    if let Err(payload) = runner.join() {
        std::panic::resume_unwind(payload);
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

fn over_a_service<F, Fut>(tag: &str, scenario: F)
where
    F: FnOnce(Arc<ExecutionService>) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let cleanup =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).expect("reserve"));
    let db = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
        .expect("create database");
    let service = ExecutionService::start(db.handle().clone(), ServerConfig::default())
        .expect("service starts");
    let runtime = runtime();
    runtime.block_on(scenario(service));
    // Dropping the runtime ends any server still running, and with it its hold on the service.
    drop(runtime);
    db.close().expect("close database");
}

async fn both(service: &Arc<ExecutionService>) -> (Listener, Listener) {
    let http = Listener::bind_http(Arc::clone(service), HttpConfig::default())
        .await
        .expect("HTTP binds");
    let grpc = Listener::bind_grpc(Arc::clone(service), GrpcConfig::default())
        .await
        .expect("gRPC binds");
    (http, grpc)
}

fn connects(addr: SocketAddr) {
    assert_ne!(addr.port(), 0, "the real port");
    TcpStream::connect_timeout(&addr, PATIENT).expect("listening");
}

async fn shut_down(service: Arc<ExecutionService>) {
    grax_server::shutdown(service).await.expect("shutdown runs");
}

#[test]
fn both_listeners_stop_with_the_service() {
    bounded(|| {
        over_a_service("listeners-stop", |service| async move {
            let (mut http, grpc) = both(&service).await;
            connects(http.bound_addr());
            connects(grpc.bound_addr());
            assert_ne!(http.bound_addr(), grpc.bound_addr());

            shut_down(service).await;

            assert_eq!(http.completed().await, ListenerOutcome::Stopped);
            let deadline = Instant::now() + PATIENT;
            assert_eq!(http.join_until(deadline).await, ListenerOutcome::Stopped);
            assert_eq!(grpc.join_until(deadline).await, ListenerOutcome::Stopped);
        });
    });
}

#[test]
fn a_listener_nobody_stopped_times_out_and_keeps_serving() {
    bounded(|| {
        over_a_service("listeners-unstopped", |service| async move {
            let (http, grpc) = both(&service).await;
            let addresses = [http.bound_addr(), grpc.bound_addr()];
            let deadline = Instant::now() + Duration::from_millis(50);
            assert_eq!(http.join_until(deadline).await, ListenerOutcome::TimedOut);
            assert_eq!(grpc.join_until(deadline).await, ListenerOutcome::TimedOut);
            // Give an abort, had there been one, the chance to close the sockets.
            for _ in 0..16 {
                tokio::task::yield_now().await;
            }
            addresses.into_iter().for_each(connects);

            shut_down(service).await;
        });
    });
}

#[test]
fn a_listener_bound_after_shutdown_stops_at_once() {
    bounded(|| {
        over_a_service("listeners-late", |service| async move {
            shut_down(Arc::clone(&service)).await;
            let (http, grpc) = both(&service).await;
            let deadline = Instant::now() + PATIENT;
            assert_eq!(http.join_until(deadline).await, ListenerOutcome::Stopped);
            assert_eq!(grpc.join_until(deadline).await, ListenerOutcome::Stopped);
        });
    });
}

#[test]
fn a_refused_address_binds_nothing() {
    bounded(|| {
        over_a_service("listeners-refused", |service| async move {
            let open = SocketAddr::from(([0, 0, 0, 0], 0));
            let http = HttpConfig {
                bind_addr: open,
                ..HttpConfig::default()
            };
            assert!(matches!(
                Listener::bind_http(Arc::clone(&service), http).await,
                Err(ListenerError::InvalidConfiguration)
            ));
            let grpc = GrpcConfig {
                bind_addr: open,
                ..GrpcConfig::default()
            };
            assert!(matches!(
                Listener::bind_grpc(Arc::clone(&service), grpc).await,
                Err(GrpcListenerError::InvalidConfiguration)
            ));
            assert_eq!(Arc::strong_count(&service), 1, "nothing kept the service");
        });
    });
}

#[test]
fn a_hosted_shutdown_with_both_listeners_is_clean() {
    bounded(|| {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("listeners-hosted").expect("reserve"),
        );
        let db = Database::create(cleanup.path().expect("reserved path")).expect("create");
        let service =
            ExecutionService::start_hosted(db, ServerConfig::default(), HostedOptions::default())
                .expect("hosted start");
        runtime().block_on(async {
            let (http, grpc) = both(&service).await;
            let outcome = shutdown_hosted(&service, Some(http), Some(grpc))
                .await
                .expect("shutdown runs");
            assert_eq!(outcome.http, Some(ListenerOutcome::Stopped));
            assert_eq!(outcome.grpc, Some(ListenerOutcome::Stopped));
            assert_eq!(
                outcome.report.release_status(),
                Some(ReleaseStatus::Released { overran: false })
            );
            assert!(outcome.clean(), "{outcome:?}");
        });
        drop(service);
        cleanup.checked_cleanup().expect("clean up");
    });
}
