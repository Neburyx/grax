//! A request body that does not arrive in time ends its own request, on either port.

#![cfg(test)]

use axum::http::{Request, Response};
use h2::client::SendRequest;
use h2::RecvStream;

use grax_core::MemoryOwner;

use super::*;

/// Sends `body` on a connection shared with other calls, and ends it only if `whole`.
async fn call(
    sender: &SendRequest<Bytes>,
    path: &str,
    content_type: &str,
    body: &[u8],
    whole: bool,
) -> (h2::client::ResponseFuture, h2::SendStream<Bytes>) {
    let request = Request::post(format!("http://localhost{path}"))
        .header("content-type", content_type)
        .header("te", "trailers")
        .body(())
        .expect("a request");
    let mut sender = bounded(sender.clone().ready()).await.expect("ready");
    let (response, mut sent) = sender.send_request(request, false).expect("a request");
    sent.send_data(Bytes::copy_from_slice(body), whole)
        .expect("the body");
    (response, sent)
}

fn assert_timed_out(response: &Response<RecvStream>, grpc: bool) {
    if grpc {
        // DEADLINE_EXCEEDED
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["grpc-status"], "4");
    } else {
        assert_eq!(response.status(), 408);
        assert!(!response.headers().contains_key("connection"));
    }
}

#[tokio::test]
async fn a_body_that_stops_ends_its_request_and_not_the_others_of_the_connection() {
    let db = TemporaryDatabase::create("body-time");
    let database = db.handle();
    let (service, held) = holding_service(&db);
    let limits = Limits {
        body: Duration::from_millis(300),
        ..Limits::default()
    };
    let connections = Connections::with_limits(4, limits);
    let (http, grpc) = both(&service, &connections).await;
    let reserved = service.reserved_bytes();
    let dropped = query().replace("RETURN 1 AS n", "CREATE (:Dropped)");

    let mut socket = connect(&http).await;
    let request = format!(
        "POST /query HTTP/1.1\r\nhost: localhost\r\nContent-Type: application/json\r\n\
         content-length: {}\r\n\r\n{}",
        dropped.len(),
        &dropped[..dropped.len() / 2]
    );
    socket.write_all(request.as_bytes()).await.expect("sent");
    // The answer, then the end of the connection: the rest of the body was never read.
    let answer = read_to_the_end(&mut socket).await;
    assert!(answer.starts_with("HTTP/1.1 408"), "{answer}");
    assert!(answer.contains("connection: close\r\n"), "{answer}");
    until("the slot is given back", || connections.open() == 0).await;

    let run = run_of("CREATE (:Dropped)", proto::ExecutionMode::Write);
    let read = run_of("RETURN 1 AS n", proto::ExecutionMode::Read);
    let json = "application/json";
    let proto = "application/grpc";
    // Less of a gRPC message than its five leading bytes is refused on another path.
    let cases = [
        (false, vec![dropped.len() / 2]),
        (true, vec![run.len() / 2, 3]),
    ];
    let mut others = Vec::new();
    for (case, (over_grpc, cuts)) in cases.into_iter().enumerate() {
        let (listener, path, content_type) = if over_grpc {
            (&grpc, "/grax.v1.Grax/Run", proto)
        } else {
            (&http, "/query", json)
        };
        let (sender, connection) = bounded(h2::client::handshake(connect(listener).await))
            .await
            .expect("h2");
        let connection = tokio::spawn(connection);
        let held_body = if over_grpc {
            read.clone()
        } else {
            query().into_bytes()
        };
        let (other, _sent) = call(&sender, path, content_type, &held_body, true).await;
        held.arrivals(1).await;

        let body = if over_grpc {
            &run[..]
        } else {
            dropped.as_bytes()
        };
        for cut in cuts {
            let (response, mut stalled) =
                call(&sender, path, content_type, &body[..cut], false).await;
            let response = bounded(response).await.expect("answered");
            assert_timed_out(&response, over_grpc);
            let reset = std::future::poll_fn(|cx| stalled.poll_reset(cx));
            bounded(reset).await.expect("the stream is reset");
        }
        assert_eq!(service.active_reads(), case + 1, "the other call goes on");
        others.push((other, connection));
    }
    held.0.open();
    for (other, connection) in others {
        let other = bounded(other).await.expect("answered");
        assert_eq!(other.status(), 200);
        assert_eq!(other.headers().get("grpc-status"), None);
        connection.abort();
    }
    until("every slot is given back", || connections.open() == 0).await;

    assert_eq!(service.query_registry_counts_for_test().0, 0);
    assert_eq!(service.reserved_bytes(), reserved);
    assert_eq!(database.storage().node_count().expect("count"), 0);
    drop(database);
    stop(service, (http, grpc)).await;
}

#[tokio::test]
async fn a_grpc_message_that_stops_is_logged_once_and_gives_its_room_back() {
    use crate::querylog_capture::{begin_session, TARGET_ACCESS, TARGET_KEY};

    let capture = begin_session();
    let db = TemporaryDatabase::create("body-time-room");
    let (service, _held) = holding_service(&db);
    let limits = Limits {
        body: Duration::from_secs(2),
        ..Limits::default()
    };
    let connections = Connections::with_limits(4, limits);
    let (http, grpc) = both(&service, &connections).await;
    let charged = || service.governor().in_use_by(MemoryOwner::Query);
    let before = charged();

    let (sender, connection) = bounded(h2::client::handshake(connect(&grpc).await))
        .await
        .expect("h2");
    let connection = tokio::spawn(connection);
    let run = run_of("CREATE (:Dropped)", proto::ExecutionMode::Write);
    let path = "/grax.v1.Grax/Run";
    let half = &run[..run.len() / 2];
    let (response, _stalled) = call(&sender, path, "application/grpc", half, false).await;
    until("what has arrived is charged", || charged() > before).await;
    assert_timed_out(&bounded(response).await.expect("answered"), true);
    until("the room is given back", || charged() == before).await;
    let access: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(TARGET_ACCESS))
        .collect();
    assert_eq!(access.len(), 1, "one access line: {access:?}");
    assert_eq!(access[0]["status"], "4");
    assert_eq!(access[0]["code"], "Some(DeadlineExceeded)");

    connection.abort();
    stop(service, (http, grpc)).await;
}
