//! One query over HTTP, to a binary that is serving.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use grax_wire::{WireQueryHandle, WIRE_VERSION};

pub const BOUND: Duration = Duration::from_secs(20);

/// A handle of its own for each call: the server takes one with every query.
pub fn handle(call: u8) -> String {
    WireQueryHandle::from_bytes([call; 16]).as_str().to_owned()
}

/// The body answered to `statement` over HTTP.
pub fn http(address: SocketAddr, call: u8, statement: &str, mode: &str) -> String {
    let handle = handle(call);
    let body = format!(
        r#"{{"query_handle":"{handle}","statement":{statement:?},"params":{{}},"mode":"{mode}","framing":"json","format_version":{}}}"#,
        WIRE_VERSION.0
    );
    let mut stream = TcpStream::connect_timeout(&address, BOUND).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    let length = body.len();
    let request = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {length}\r\nConnection: close\r\n\r\n{body}"
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    answer
}
