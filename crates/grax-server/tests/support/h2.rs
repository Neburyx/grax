//! Unary-request gRPC calls written by hand, as the server's gRPC library is built without a client.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

#[allow(dead_code)] // not every file that includes this one asks for health
const HEALTH: &str = "/grax.v1.Grax/Health";
/// An uncompressed message of two bytes: `format_version` 3, the wire version.
#[allow(dead_code)]
const MESSAGE: [u8; 7] = [0, 0, 0, 0, 2, 0x08, 0x03];

const DATA: u8 = 0;
const HEADERS: u8 = 1;
const SETTINGS: u8 = 4;
const END_STREAM: u8 = 1;
const END_HEADERS: u8 = 4;

fn frame(kind: u8, flags: u8, stream: u8, body: &[u8]) -> Vec<u8> {
    let length = u32::try_from(body.len()).unwrap().to_be_bytes();
    let head = [
        length[1], length[2], length[3], kind, flags, 0, 0, 0, stream,
    ];
    [&head[..], body].concat()
}

/// A header spelled out, with neither a table nor compression.
fn header(block: &mut Vec<u8>, name: &str, value: &str) {
    block.push(0);
    for text in [name, value] {
        block.push(u8::try_from(text.len()).unwrap());
        block.extend_from_slice(text.as_bytes());
    }
}

/// Open a connection and send the call. Unless `whole`, its body never ends.
#[allow(dead_code)]
pub fn call(address: SocketAddr, whole: bool) -> TcpStream {
    send(address, HEALTH, whole.then_some(&MESSAGE[..]))
}

/// Send a call to `path` with one message, already behind its five bytes, or with none.
fn send(address: SocketAddr, path: &str, message: Option<&[u8]>) -> TcpStream {
    let bound = Duration::from_secs(20);
    let mut stream = TcpStream::connect_timeout(&address, bound).unwrap();
    stream.set_read_timeout(Some(bound)).unwrap();
    let mut block = Vec::new();
    header(&mut block, ":method", "POST");
    header(&mut block, ":scheme", "http");
    header(&mut block, ":path", path);
    header(&mut block, ":authority", &address.to_string());
    header(&mut block, "content-type", "application/grpc");
    header(&mut block, "te", "trailers");
    let mut bytes = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    bytes.extend(frame(SETTINGS, 0, 0, &[]));
    bytes.extend(frame(HEADERS, END_HEADERS, 1, &block));
    if let Some(message) = message {
        bytes.extend(frame(DATA, END_STREAM, 1, message));
    }
    stream.write_all(&bytes).unwrap();
    stream
}

/// The message answered, or nothing if the stream or the connection ended without one.
#[allow(dead_code)]
pub fn health(address: SocketAddr) -> Vec<u8> {
    answer(call(address, true))
        .into_iter()
        .next()
        .unwrap_or_default()
}

/// Call `path` with the protobuf message `request`, and give the messages answered.
#[allow(dead_code)] // not every file that includes this one asks for more than its health
pub fn request(address: SocketAddr, path: &str, request: &[u8]) -> Vec<Vec<u8>> {
    let length = u32::try_from(request.len()).unwrap().to_be_bytes();
    let message = [&[0][..], &length, request].concat();
    answer(send(address, path, Some(&message)))
}

/// Read to the end of the stream or the connection, and split its data into messages.
fn answer(mut stream: TcpStream) -> Vec<Vec<u8>> {
    let mut data = Vec::new();
    loop {
        let mut head = [0; 9];
        if stream.read_exact(&mut head).is_err() {
            break;
        }
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut body = vec![0; length as usize];
        if stream.read_exact(&mut body).is_err() {
            break;
        }
        let (kind, flags, id) = (head[3], head[4], head[8]);
        if kind == DATA && id == 1 {
            data.extend_from_slice(&body);
        }
        // The trailers, or a reset.
        if id == 1 && (kind == HEADERS && flags & END_STREAM != 0 || kind == 3) {
            break;
        }
    }
    // Each message is behind a flag byte and its length.
    let mut messages = Vec::new();
    let mut rest = data.as_slice();
    while let [_, a, b, c, d, after @ ..] = rest {
        let length = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
        let Some((message, after)) = after.split_at_checked(length) else {
            break;
        };
        messages.push(message.to_vec());
        rest = after;
    }
    messages
}
