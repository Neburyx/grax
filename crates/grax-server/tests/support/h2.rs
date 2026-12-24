//! One gRPC `Health` call written by hand, as the server's gRPC library is built without a client.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

const PATH: &str = "/grax.v1.Grax/Health";
/// An uncompressed message of two bytes: `format_version` 2, the wire version.
const MESSAGE: [u8; 7] = [0, 0, 0, 0, 2, 0x08, 0x02];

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
pub fn call(address: SocketAddr, whole: bool) -> TcpStream {
    let bound = Duration::from_secs(20);
    let mut stream = TcpStream::connect_timeout(&address, bound).unwrap();
    stream.set_read_timeout(Some(bound)).unwrap();
    let mut block = Vec::new();
    header(&mut block, ":method", "POST");
    header(&mut block, ":scheme", "http");
    header(&mut block, ":path", PATH);
    header(&mut block, ":authority", "test");
    header(&mut block, "content-type", "application/grpc");
    header(&mut block, "te", "trailers");
    let mut bytes = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    bytes.extend(frame(SETTINGS, 0, 0, &[]));
    bytes.extend(frame(HEADERS, END_HEADERS, 1, &block));
    if whole {
        bytes.extend(frame(DATA, END_STREAM, 1, &MESSAGE));
    }
    stream.write_all(&bytes).unwrap();
    stream
}

/// The message answered, or nothing if the stream or the connection ended without one.
pub fn health(address: SocketAddr) -> Vec<u8> {
    let mut stream = call(address, true);
    let mut message = Vec::new();
    loop {
        let mut head = [0; 9];
        if stream.read_exact(&mut head).is_err() {
            return message;
        }
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut body = vec![0; length as usize];
        if stream.read_exact(&mut body).is_err() {
            return message;
        }
        let (kind, flags, id) = (head[3], head[4], head[8]);
        if kind == DATA && id == 1 {
            // Past the five bytes before a gRPC message.
            message.extend_from_slice(&body[5..]);
        }
        // The trailers, or a reset.
        if id == 1 && (kind == HEADERS && flags & END_STREAM != 0 || kind == 3) {
            return message;
        }
    }
}
