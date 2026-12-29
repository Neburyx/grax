//! The HTTP port's server: each accepted connection is served on a task of its own, as HTTP/1 or
//! HTTP/2, until it ends or the listener is told to stop.

use std::convert::Infallible;
use std::future::Future;
use std::pin::pin;

use axum::body::Body;
use axum::extract::connect_info::ConnectInfo;
use axum::http::header::{HeaderValue, CONNECTION};
use axum::http::{HeaderMap, Request, Response, StatusCode, Version};
use axum::Router;
use hyper::body::Incoming;
use hyper::service::{service_fn, Service as _};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use tokio::sync::watch;
use tonic::transport::server::Connected as _;

use crate::write_limit::{ConnectionHandle, WriteLimited, WriteLimitedListener};

const MAX_HEAD_BYTES: usize = 16 * 1024;
const MAX_HEADER_FIELDS: usize = 64;

/// Whether a head of `line` bytes before these `headers` is more than is taken. It is measured as
/// parsed: a repeated `Content-Length` and the blanks around a value are gone by then.
pub(crate) fn head_is_too_large(line: usize, headers: &HeaderMap) -> bool {
    // Each field with its colon, space and line end.
    let fields = headers.iter();
    let bytes: usize = fields
        .map(|(name, value)| name.as_str().len() + value.len() + 4)
        .sum();
    headers.len() > MAX_HEADER_FIELDS || line + bytes > MAX_HEAD_BYTES
}

/// Serve `router` on `listener` until `stop` resolves, and then until every connection has ended:
/// nothing more is accepted, and each connection closes once what it is working on is answered.
pub(crate) async fn serve(
    mut listener: WriteLimitedListener,
    router: Router,
    stop: impl Future<Output = ()> + Send + 'static,
) {
    let (signal, mut stopping) = watch::channel(false);
    // On a task of its own, so that connections are told also if this future has been dropped.
    tokio::spawn(async move {
        stop.await;
        signal.send_replace(true);
    });
    let (ended, open) = watch::channel(());
    loop {
        let (io, _) = tokio::select! {
            accepted = axum::serve::Listener::accept(&mut listener) => accepted,
            _ = stopping.wait_for(|stop| *stop) => break,
        };
        tokio::spawn(connection(
            io,
            router.clone(),
            stopping.clone(),
            open.clone(),
        ));
    }
    drop((listener, open));
    ended.closed().await;
}

async fn connection(
    io: WriteLimited,
    router: Router,
    mut stopping: watch::Receiver<bool>,
    _open: watch::Receiver<()>,
) {
    let handle = io.connect_info();
    let routes = TowerToHyperService::new(router);
    let service = service_fn(move |request| answer(&routes, &handle, request));
    let builder = Builder::new(TokioExecutor::new());
    let mut served = pin!(builder.serve_connection_with_upgrades(TokioIo::new(io), service));
    let mut stop = pin!(async move {
        let _ = stopping.wait_for(|stop| *stop).await;
    });
    let mut asked = false;
    loop {
        tokio::select! {
            // How it ended is the client's matter.
            _ = &mut served => break,
            () = &mut stop, if !asked => {
                asked = true;
                served.as_mut().graceful_shutdown();
            }
        }
    }
}

fn answer(
    routes: &TowerToHyperService<Router>,
    connection: &ConnectionHandle,
    mut request: Request<Incoming>,
) -> impl Future<Output = Result<Response<Body>, Infallible>> {
    // The method, the target and the version, with their spaces and line end.
    let uri = request.uri();
    let target = uri
        .scheme_str()
        .map_or(0, |scheme| scheme.len() + "://".len())
        + uri.authority().map_or(0, |a| a.as_str().len())
        + uri.path_and_query().map_or(0, |p| p.as_str().len());
    let line = request.method().as_str().len() + target + 12;
    // Refused before it is a call, so it does not keep its connection.
    let served = if head_is_too_large(line, request.headers()) {
        let mut refused = Response::new(Body::empty());
        *refused.status_mut() = StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE;
        if request.version() != Version::HTTP_2 {
            let close = HeaderValue::from_static("close");
            refused.headers_mut().insert(CONNECTION, close);
        }
        Err(refused)
    } else {
        request
            .extensions_mut()
            .insert(ConnectInfo(connection.clone()));
        Ok(routes.call(request.map(Body::new)))
    };
    async move {
        match served {
            Ok(served) => served.await,
            Err(refused) => Ok(refused),
        }
    }
}
