//! The parts of the MySQL protocol that the driver, the simulated database and the reference cache need.

use anyhow::{Result, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::io;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const CONNECT_WITH_DB: u32 = 1 << 3;
pub const SSL: u32 = 1 << 11;
const PLUGIN_AUTH: u32 = 1 << 19;
const AUTH_LENENC: u32 = 1 << 21;
/// No TLS, compression or DEPRECATE_EOF: every result has the same, oldest form.
const CAPS: u32 =
    1 | 1 << 2 | CONNECT_WITH_DB | 1 << 8 | 1 << 9 | 1 << 13 | 1 << 15 | 1 << 17 | PLUGIN_AUTH | AUTH_LENENC;
const NATIVE: &str = "mysql_native_password";

pub const COM_QUIT: u8 = 1;
pub const COM_INIT_DB: u8 = 2;
pub const COM_QUERY: u8 = 3;
pub const COM_PING: u8 = 14;
pub const COM_CHANGE_USER: u8 = 17;
pub const COM_RESET: u8 = 31;
pub const COM_PREPARE: u8 = 22;
pub const COM_EXECUTE: u8 = 23;
pub const COM_CLOSE: u8 = 25;

pub struct Conn {
    pub s: TcpStream,
    pub buf: BytesMut,
    /// Speaks the protocol of PostgreSQL.
    pub pg: bool,
}

pub fn u32_at(b: &[u8]) -> u32 {
    u32::from_le_bytes(b[..4].try_into().unwrap())
}
pub fn len3(b: &[u8]) -> usize {
    b[0] as usize | (b[1] as usize) << 8 | (b[2] as usize) << 16
}

pub fn put_packet(out: &mut BytesMut, seq: &mut u8, p: &[u8]) {
    debug_assert!(p.len() < 0xff_ffff);
    out.put_uint_le(p.len() as u64, 3);
    out.put_u8(*seq);
    *seq = seq.wrapping_add(1);
    out.extend_from_slice(p);
}

impl Conn {
    pub fn new(s: TcpStream, pg: bool) -> Self {
        let _ = s.set_nodelay(true);
        Conn { s, buf: BytesMut::new(), pg }
    }
    pub async fn connect(addr: &str, pg: bool) -> io::Result<Self> {
        Ok(Self::new(TcpStream::connect(addr).await?, pg))
    }
    pub async fn login(&mut self, user: &str, pw: &str, db: &str) -> Result<()> {
        if self.pg { crate::pg::login(self, user, pw, db).await } else { login(self, user, pw, db).await }
    }
    /// Length of the packet that starts in the buffer, if its header is there.
    fn length(&self) -> Option<usize> {
        let b = &self.buf;
        match self.pg {
            true => b.get(1..5).map(|l| 1 + u32::from_be_bytes(l.try_into().unwrap()) as usize),
            false => (b.len() >= 4).then(|| 4 + len3(b)),
        }
    }
    /// Next packet including its header. None if the peer closed the connection between packets.
    pub async fn frame(&mut self) -> io::Result<Option<Bytes>> {
        loop {
            if let Some(n) = self.length() {
                if self.buf.len() >= n {
                    return Ok(Some(self.buf.split_to(n).freeze()));
                }
                self.buf.reserve(n - self.buf.len());
            }
            self.buf.reserve(16 << 10);
            if self.s.read_buf(&mut self.buf).await? == 0 {
                return if self.buf.is_empty() { Ok(None) } else { Err(io::ErrorKind::UnexpectedEof.into()) };
            }
        }
    }
    /// Like `frame`, where the peer has no reason to close.
    pub async fn need(&mut self) -> io::Result<Bytes> {
        self.frame().await?.ok_or_else(|| io::ErrorKind::UnexpectedEof.into())
    }
    /// Next packet without its header.
    pub async fn packet(&mut self) -> io::Result<Bytes> {
        Ok(self.need().await?.slice(4..))
    }
    /// Is a complete packet already here?
    pub fn buffered(&self) -> bool {
        self.length().is_some_and(|n| self.buf.len() >= n)
    }
    pub async fn send(&mut self, b: &[u8]) -> io::Result<()> {
        self.s.write_all(b).await
    }
    pub async fn send_packet(&mut self, mut seq: u8, p: &[u8]) -> io::Result<()> {
        let mut out = BytesMut::with_capacity(p.len() + 4);
        put_packet(&mut out, &mut seq, p);
        self.send(&out).await
    }
    pub async fn command(&mut self, c: u8, text: &[u8]) -> io::Result<()> {
        let mut p = Vec::with_capacity(text.len() + 1);
        p.push(c);
        p.extend_from_slice(text);
        self.send_packet(0, &p).await
    }
}

pub fn get_lenenc(b: &mut &[u8]) -> Option<u64> {
    let first = *b.first()?;
    b.advance(1);
    let n = match first {
        0xfc => 2,
        0xfd => 3,
        0xfe => 8,
        0xfb | 0xff => return None,
        v => return Some(v as u64),
    };
    (b.len() >= n).then(|| b.get_uint_le(n))
}
pub fn get_str<'a>(b: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = get_lenenc(b)? as usize;
    let s = b.get(..n)?;
    b.advance(n);
    Some(s)
}
pub fn put_str(b: &mut BytesMut, s: &[u8]) {
    match s.len() {
        n @ 0..=250 => b.put_u8(n as u8),
        n @ 251..=0xffff => {
            b.put_u8(0xfc);
            b.put_u16_le(n as u16)
        }
        n => {
            b.put_u8(0xfd);
            b.put_uint_le(n as u64, 3)
        }
    }
    b.extend_from_slice(s);
}
fn get_nul<'a>(b: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = b.iter().position(|c| *c == 0)?;
    let s = &b[..n];
    b.advance(n + 1);
    Some(s)
}

pub fn ok() -> &'static [u8] {
    &[0, 0, 0, 2, 0, 0, 0]
}
pub fn eof(warnings: u16) -> [u8; 5] {
    let w = warnings.to_le_bytes();
    [0xfe, w[0], w[1], 2, 0]
}
pub fn is_eof(p: &[u8]) -> bool {
    p.first() == Some(&0xfe) && p.len() < 9
}
pub fn err(code: u16, msg: &str) -> Vec<u8> {
    let mut p = vec![0xff];
    p.extend_from_slice(&code.to_le_bytes());
    p.extend_from_slice(b"#HY000");
    p.extend_from_slice(msg.as_bytes());
    p
}
pub fn err_code(p: &[u8]) -> u16 {
    if p.len() >= 3 { u16::from_le_bytes([p[1], p[2]]) } else { 0 }
}
pub fn column(name: &str) -> BytesMut {
    let mut b = BytesMut::new();
    for s in ["def", "bench", "obj", "obj", name, name] {
        put_str(&mut b, s.as_bytes());
    }
    b.put_u8(12);
    b.put_u16_le(45);
    b.put_u32_le(65535);
    b.put_u8(0xfd);
    b.put_u16_le(1);
    b.put_slice(&[0, 0, 0]);
    b
}

fn native(pw: &str, scramble: &[u8]) -> Vec<u8> {
    if pw.is_empty() {
        return vec![];
    }
    let h1 = Sha1::digest(pw);
    let h2 = Sha1::digest(h1);
    let x = Sha1::new().chain_update(scramble).chain_update(h2).finalize();
    h1.iter().zip(x).map(|(a, b)| a ^ b).collect()
}
fn sha2(pw: &str, scramble: &[u8]) -> Vec<u8> {
    if pw.is_empty() {
        return vec![];
    }
    let h1 = Sha256::digest(pw);
    let x = Sha256::new().chain_update(Sha256::digest(h1)).chain_update(scramble).finalize();
    h1.iter().zip(x).map(|(a, b)| a ^ b).collect()
}
fn answer(plugin: &[u8], pw: &str, scramble: &[u8]) -> Result<Vec<u8>> {
    Ok(match plugin {
        b"mysql_native_password" => native(pw, scramble),
        b"caching_sha2_password" => sha2(pw, scramble),
        p => bail!("login plugin {} is not supported", String::from_utf8_lossy(p)),
    })
}

/// Log in as a client.
pub async fn login(c: &mut Conn, user: &str, pw: &str, db: &str) -> Result<()> {
    let g = c.packet().await?;
    if g.first() == Some(&0xff) {
        bail!("refused: {}", String::from_utf8_lossy(&g[3..]));
    }
    let mut b = &g[1..];
    let _version = get_nul(&mut b);
    anyhow::ensure!(b.len() >= 44, "short greeting");
    let mut scramble = b[4..12].to_vec();
    scramble.extend_from_slice(&b[31..43]);
    let mut p = &b[44..];
    let plugin = get_nul(&mut p).unwrap_or(NATIVE.as_bytes());
    let auth = answer(plugin, pw, &scramble)?;
    let mut r = BytesMut::new();
    r.put_u32_le(CAPS);
    r.put_u32_le(1 << 30);
    r.put_u8(45);
    r.put_bytes(0, 23);
    r.extend_from_slice(user.as_bytes());
    r.put_u8(0);
    put_str(&mut r, &auth);
    r.extend_from_slice(db.as_bytes());
    r.put_u8(0);
    r.extend_from_slice(plugin);
    r.put_u8(0);
    c.send_packet(1, &r).await?;
    loop {
        let f = c.need().await?;
        let (seq, p) = (f[3], &f[4..]);
        match p.first() {
            Some(0) => return Ok(()),
            Some(0xfe) => {
                let mut b = &p[1..];
                let plugin = get_nul(&mut b).unwrap_or_default();
                let a = answer(plugin, pw, b.strip_suffix(&[0]).unwrap_or(b))?;
                c.send_packet(seq.wrapping_add(1), &a).await?;
            }
            Some(1) if p.get(1) == Some(&3) => {} // caching_sha2: password known, OK follows
            Some(1) => {
                bail!("caching_sha2_password: log in once over TLS first, so that the server knows the password")
            }
            _ => bail!("login failed: {}", String::from_utf8_lossy(p.get(3..).unwrap_or_default())),
        }
    }
}

/// Greet a client as a server. Any password is accepted. Returns the user name.
pub async fn accept(c: &mut Conn, id: u32) -> Result<String> {
    let scramble = b"cachebenchcachebench";
    let mut g = BytesMut::new();
    g.put_u8(10);
    g.put_slice(b"8.4.0-cache-bench\0");
    g.put_u32_le(id);
    g.put_slice(&scramble[..8]);
    g.put_u8(0);
    g.put_u16_le(CAPS as u16);
    g.put_u8(45);
    g.put_u16_le(2);
    g.put_u16_le((CAPS >> 16) as u16);
    g.put_u8(21);
    g.put_bytes(0, 10);
    g.put_slice(&scramble[8..]);
    g.put_u8(0);
    g.put_slice(NATIVE.as_bytes());
    g.put_u8(0);
    c.send_packet(0, &g).await?;
    let f = c.need().await?;
    let seq = f[3];
    let mut b = &f[4..];
    anyhow::ensure!(b.len() > 32, "short login packet");
    let caps = b.get_u32_le();
    b.advance(28);
    let user = String::from_utf8_lossy(get_nul(&mut b).unwrap_or_default()).into_owned();
    if caps & AUTH_LENENC != 0 {
        get_str(&mut b);
    } else if let Some(&n) = b.first() {
        b.advance((n as usize + 1).min(b.len()));
    }
    if caps & CONNECT_WITH_DB != 0 {
        get_nul(&mut b);
    }
    let seq = if caps & PLUGIN_AUTH != 0 && get_nul(&mut b).is_some_and(|p| p != NATIVE.as_bytes()) {
        switch(c, seq.wrapping_add(1), scramble).await?
    } else {
        seq
    };
    c.send_packet(seq.wrapping_add(1), ok()).await?;
    Ok(user)
}
/// Ask for the answer of the native plugin; returns the sequence number of the reply.
async fn switch(c: &mut Conn, seq: u8, scramble: &[u8]) -> Result<u8> {
    let mut p = vec![0xfe];
    p.extend_from_slice(NATIVE.as_bytes());
    p.push(0);
    p.extend_from_slice(scramble);
    p.push(0);
    c.send_packet(seq, &p).await?;
    Ok(c.need().await?[3])
}
/// COM_CHANGE_USER as a server. Returns the new user.
pub async fn change_user(c: &mut Conn, p: &[u8]) -> Result<String> {
    let mut b = &p[1..];
    let user = String::from_utf8_lossy(get_nul(&mut b).unwrap_or_default()).into_owned();
    let seq = switch(c, 1, b"cachebenchcachebench").await?;
    c.send_packet(seq.wrapping_add(1), ok()).await?;
    Ok(user)
}

/// Unsigned number after `name=` in a statement.
pub fn number(sql: &[u8], name: &[u8]) -> Option<u64> {
    let at = sql.windows(name.len()).position(|w| w == name)? + name.len();
    let d = sql[at..].iter().take_while(|c| c.is_ascii_digit());
    let mut v = None;
    for c in d {
        v = Some(v.unwrap_or(0u64).checked_mul(10)?.checked_add((c - b'0') as u64)?);
    }
    v
}

/// The statement text with the parameters of a COM_STMT_EXECUTE put in. `types`: from an earlier execution, because
/// clients send them only once.
pub fn fill_in(sql: &[u8], p: &[u8], types: &mut Vec<u8>) -> Option<Vec<u8>> {
    let n = sql.iter().filter(|c| **c == b'?').count();
    if n == 0 {
        return Some(sql.to_vec());
    }
    let nulls = p.get(10..10 + n.div_ceil(8))?;
    let mut b = &p[10 + n.div_ceil(8)..];
    if *b.first()? == 1 {
        *types = b.get(1..1 + 2 * n)?.to_vec();
        b = &b[2 * n..];
    }
    b = &b[1..];
    let mut out = vec![];
    let mut i = 0;
    for c in sql {
        if *c != b'?' {
            out.push(*c);
            continue;
        }
        if nulls[i / 8] >> (i % 8) & 1 == 1 {
            out.extend_from_slice(b"NULL");
        } else {
            let len = match types.get(2 * i)? {
                1 => 1,
                2 | 13 => 2,
                3 | 9 => 4,
                8 => 8,
                _ => 0,
            };
            if len == 0 {
                out.extend_from_slice(get_str(&mut b)?); // text or DECIMAL; only numbers are used here
            } else {
                let v = b.get(..len)?.iter().rev().fold(0u64, |v, x| v << 8 | *x as u64);
                out.extend_from_slice(v.to_string().as_bytes());
                b = &b[len..];
            }
        }
        i += 1;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parameters() {
        let mut types = vec![];
        let head = [0x17, 1, 0, 0, 0, 0, 1, 0, 0, 0];
        let p = [&head[..], &[0, 1, 8, 0, 253, 0], &300u64.to_le_bytes(), &[2, b'4', b'2']].concat();
        assert_eq!(fill_in(b"a=? b=?", &p, &mut types).unwrap(), b"a=300 b=42");
        let p = [&head[..], &[2, 0], &7u64.to_le_bytes()].concat();
        assert_eq!(fill_in(b"a=? b=?", &p, &mut types).unwrap(), b"a=7 b=NULL");
        assert_eq!(fill_in(b"a", &head, &mut types).unwrap(), b"a");
        assert!(fill_in(b"a=?", &head, &mut types).is_none());
    }
    #[test]
    fn numbers() {
        let q = b"/* sqlcache: ttl=500ms */ SELECT * FROM obj WHERE id=17 AND cost_ms=5";
        assert_eq!(number(q, b" id="), Some(17));
        assert_eq!(number(q, b"ttl="), Some(500));
        assert_eq!(number(q, b"cost_ms="), Some(5));
        assert_eq!(number(q, b"bytes="), None);
    }
    #[test]
    fn strings() {
        for n in [0, 250, 251, 65535, 65536] {
            let mut b = BytesMut::new();
            put_str(&mut b, &vec![7; n]);
            let mut r = &b[..];
            assert_eq!(get_str(&mut r).unwrap().len(), n);
            assert!(r.is_empty());
        }
    }
}
