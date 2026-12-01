use proxyv2::ThreadPool;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::{thread, time::Duration};

const BACKEND: &str = "127.0.0.1:8080";

fn main() {
    let listener = TcpListener::bind("127.0.0.1:7878").expect("failed to bind listener");
    let pool = ThreadPool::new(4);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                pool.execute(move || {
                    handle_connection(stream);
                });
            }
            Err(e) => eprintln!("accept error: {e}"),
        }
    }
}

fn handle_connection(mut stream: TcpStream) {
    let reader_half = match stream.try_clone() {
        Ok(h) => h,
        Err(e) => {
            eprintln!("could not clone client socket for reading: {e}");
            return;
        }
    };

    let mut buf_reader = BufReader::new(reader_half);
    let mut request_line = String::new();
    if buf_reader.read_line(&mut request_line).is_err() || request_line.is_empty() {
        return;
    }

    let request_line = request_line.trim_end_matches(['\r', '\n']).to_string();

    let mut header_lines: Vec<String> = Vec::new();
    loop {
        let mut line = String::new();
        match buf_reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) => {
                eprintln!("error reading request headers: {e}");
                return;
            }
        }
        let line = line.trim_end_matches(['\r', '\n']).to_string();
        if line.is_empty() {
            break;
        }
        header_lines.push(line);
    }

    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 3 {
        respond_plain(
            &mut stream,
            400,
            "Bad Request",
            b"Malformed request line.",
        );
        return;
    }

    match &request_line[..] {
        "GET / HTTP/1.1" => {
            if let Err(e) = forward_get(&mut stream, &request_line, &header_lines) {
                eprintln!("upstream error: {e}");
                respond_bad_gateway(&mut stream);
            }
        }
        "GET /sleep HTTP/1.1" => {
            thread::sleep(Duration::from_secs(5));
            if let Err(e) = forward_get(&mut stream, &request_line, &header_lines) {
                eprintln!("upstream error: {e}");
                respond_bad_gateway(&mut stream);
            }
        }
        line if line.starts_with("GET ") => {
            if let Err(e) = forward_get(&mut stream, &request_line, &header_lines) {
                eprintln!("upstream error: {e}");
                respond_bad_gateway(&mut stream);
            }
        }
        _ => {
            if parts[0].eq_ignore_ascii_case("GET") {
                respond_plain(
                    &mut stream,
                    400,
                    "Bad Request",
                    b"Malformed GET request line.",
                );
            } else {
                respond_plain(
                    &mut stream,
                    501,
                    "Not Implemented",
                    b"This proxy only supports GET.",
                );
            }
        }
    }
}

fn respond_plain(stream: &mut TcpStream, code: u16, reason: &str, body: &[u8]) {
    let head = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

fn respond_bad_gateway(stream: &mut TcpStream) {
    respond_plain(
        stream,
        502,
        "Bad Gateway",
        b"Could not connect to the origin server.",
    );
}

fn forward_get(
    stream: &mut TcpStream,
    request_line: &str,
    header_lines: &[String],
) -> io::Result<()> {
    let mut upstream = TcpStream::connect(BACKEND)?;
    upstream.write_all(format!("{request_line}\r\n").as_bytes())?;

    for line in header_lines {
        if header_name_eq(line, "host") || header_name_eq(line, "connection") {
            continue;
        }
        upstream.write_all(line.as_bytes())?;
        upstream.write_all(b"\r\n")?;
    }

    upstream.write_all(format!("Host: {BACKEND}\r\n").as_bytes())?;
    upstream.write_all(b"Connection: close\r\n\r\n")?;
    upstream.flush()?;

    io::copy(&mut upstream, stream)?;
    Ok(())
}

fn header_name_eq(line: &str, name: &str) -> bool {
    let Some(colon) = line.find(':') else {
        return false;
    };
    line[..colon].trim().eq_ignore_ascii_case(name)
}
