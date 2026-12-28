//! A Postgres client that does as little as possible, because it shares the CPUs with the server.
//! Each connection is used by one thread, which sends one prepared statement at a time.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

pub struct Client {
    stream: TcpStream,
    outgoing: Vec<u8>,
    incoming: Vec<u8>,
    /// How much of `incoming` was already used.
    used: usize,
}

/// What came back before the server was ready for the next statement.
#[derive(Default)]
pub struct Reply {
    /// The first column of the first row, as text or binary.
    pub value: Option<Vec<u8>>,
    pub error: Option<String>,
}

impl Reply {
    fn into_result(self) -> io::Result<Option<Vec<u8>>> {
        match self.error {
            Some(e) => Err(io::Error::other(e)),
            None => Ok(self.value),
        }
    }
}

impl Client {
    pub fn connect(address: SocketAddr) -> io::Result<Self> {
        let stream = TcpStream::connect(address)?;
        stream.set_nodelay(true)?;
        // No statement here takes that long, so the server must hang.
        stream.set_read_timeout(Some(Duration::from_secs(120)))?;
        let mut client = Self {
            stream,
            outgoing: Vec::new(),
            incoming: Vec::new(),
            used: 0,
        };
        let mut startup = 196_608_i32.to_be_bytes().to_vec();
        startup.extend(b"user\0postgres\0database\0postgres\0\0");
        client
            .outgoing
            .extend((startup.len() as i32 + 4).to_be_bytes());
        client.outgoing.extend(startup);
        client.finish()?;
        Ok(client)
    }

    fn message(&mut self, tag: u8, body: impl FnOnce(&mut Vec<u8>)) {
        self.outgoing.push(tag);
        let start = self.outgoing.len();
        self.outgoing.extend([0; 4]);
        body(&mut self.outgoing);
        let len = (self.outgoing.len() - start) as i32;
        self.outgoing[start..start + 4].copy_from_slice(&len.to_be_bytes());
    }

    /// Runs statements without parameters, and returns the first value.
    pub fn query(&mut self, sql: &str) -> io::Result<Option<String>> {
        let value = self.run(sql)?.into_result()?;
        Ok(value.map(|v| String::from_utf8_lossy(&v).into_owned()))
    }

    /// Runs statements without parameters, which are one transaction.
    pub fn run(&mut self, sql: &str) -> io::Result<Reply> {
        self.message(b'Q', |body| {
            body.extend(sql.as_bytes());
            body.push(0);
        });
        self.reply()
    }

    /// Prepares the statement that [`Self::execute`] runs.
    pub fn prepare(&mut self, sql: &str) -> io::Result<()> {
        self.message(b'P', |body| {
            body.extend(b"s\0");
            body.extend(sql.as_bytes());
            body.extend([0; 3]);
        });
        self.message(b'S', |_| ());
        self.finish().map(drop)
    }

    /// Runs the prepared statement with binary parameters.
    pub fn execute<'a>(
        &mut self,
        params: impl ExactSizeIterator<Item = &'a [u8]>,
    ) -> io::Result<Reply> {
        self.message(b'B', |body| {
            body.extend(b"\0s\0");
            body.extend([0, 1, 0, 1]);
            body.extend((params.len() as i16).to_be_bytes());
            for param in params {
                body.extend((param.len() as i32).to_be_bytes());
                body.extend(param);
            }
            body.extend([0, 1, 0, 1]);
        });
        self.message(b'E', |body| body.extend([0; 5]));
        self.message(b'S', |_| ());
        self.reply()
    }

    fn finish(&mut self) -> io::Result<Option<Vec<u8>>> {
        self.reply()?.into_result()
    }

    /// Sends what is waiting, and reads until the server is ready again.
    fn reply(&mut self) -> io::Result<Reply> {
        self.stream.write_all(&self.outgoing)?;
        self.outgoing.clear();
        let mut reply = Reply::default();
        loop {
            let rest = &self.incoming[self.used..];
            let len = rest
                .get(1..5)
                .map(|l| i32::from_be_bytes(l.try_into().unwrap()));
            let message = len.and_then(|len| rest.get(..1 + len as usize));
            let Some(message) = message else {
                self.incoming.drain(..self.used);
                self.used = 0;
                let old = self.incoming.len();
                self.incoming.resize(old + 8192, 0);
                let read = self.stream.read(&mut self.incoming[old..])?;
                self.incoming.truncate(old + read);
                if read == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                continue;
            };
            self.used += message.len();
            let body = &message[5..];
            match message[0] {
                b'Z' => return Ok(reply),
                b'E' => reply.error = Some(error_text(body)),
                b'D' if reply.value.is_none() && body[..2] != [0, 0] => {
                    let len = i32::from_be_bytes(body[2..6].try_into().unwrap());
                    reply.value = usize::try_from(len)
                        .ok()
                        .map(|len| body[6..6 + len].to_vec());
                }
                _ => {}
            }
        }
    }
}

/// The code and the message of an error.
fn error_text(body: &[u8]) -> String {
    let fields = body
        .split(|b| *b == 0)
        .filter(|f| matches!(f.first(), Some(b'C' | b'M')));
    let fields: Vec<_> = fields.map(|f| String::from_utf8_lossy(&f[1..])).collect();
    fields.join(" ")
}
