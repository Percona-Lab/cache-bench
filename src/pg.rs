//! The same for PostgreSQL: the parts of its protocol that the driver, the simulated database and the reference cache
//! need.

use crate::wire::Conn;
use anyhow::{Context, Result, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use tokio::io::AsyncReadExt;

pub fn put(out: &mut BytesMut, kind: u8, body: &[u8]) {
    out.put_u8(kind);
    out.put_u32(body.len() as u32 + 4);
    out.extend_from_slice(body);
}
pub fn build(kind: u8, body: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(body.len() + 5);
    put(&mut b, kind, body);
    b.freeze()
}
pub fn query(sql: &str) -> Bytes {
    build(b'Q', &[sql.as_bytes(), b"\0"].concat())
}
pub fn error(code: &str, text: &str) -> Bytes {
    build(b'E', format!("SERROR\0VERROR\0C{code}\0M{text}\0\0").as_bytes())
}
pub fn notice(text: &str) -> Bytes {
    build(b'N', format!("SWARNING\0VWARNING\0C01000\0M{text}\0\0").as_bytes())
}
/// SQLSTATE and text of an error message.
pub fn error_of(body: &[u8]) -> (String, String) {
    let get = |k: u8| {
        let f = body.split(|c| *c == 0).find(|f| f.first() == Some(&k)).unwrap_or(b" ");
        String::from_utf8_lossy(&f[1..]).into_owned()
    };
    (get(b'C'), get(b'M'))
}
pub fn cstr(b: &[u8]) -> Option<(&[u8], &[u8])> {
    let n = b.iter().position(|c| *c == 0)?;
    Some((&b[..n], &b[n + 1..]))
}
/// All columns are text.
pub fn columns(names: &[&str], binary: bool) -> Bytes {
    let mut b = BytesMut::new();
    b.put_u16(names.len() as u16);
    for n in names {
        b.extend_from_slice(n.as_bytes());
        b.put_u8(0);
        b.put_u32(0);
        b.put_u16(0);
        b.put_u32(25);
        b.put_i16(-1);
        b.put_i32(-1);
        b.put_u16(binary as u16);
    }
    build(b'T', &b)
}
pub fn put_str(b: &mut BytesMut, s: &[u8]) {
    b.put_u32(s.len() as u32);
    b.extend_from_slice(s);
}
pub fn get_str<'a>(b: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = u32::from_be_bytes(b.get(..4)?.try_into().ok()?) as usize;
    let s = b.get(4..)?.get(..n)?;
    b.advance(4 + n);
    Some(s)
}

const V3: u32 = 196_608;
const CANCEL: u32 = 80_877_102;
const SSL: u32 = 80_877_103;
const GSS: u32 = 80_877_104;
/// Is this the request for an encrypted connection, after which the client starts again?
pub fn asks_for_encryption(first: &[u8]) -> bool {
    first.get(4..8).is_some_and(|c| [SSL, GSS].contains(&u32::from_be_bytes(c.try_into().unwrap())))
}

/// Log in as a client.
pub async fn login(c: &mut Conn, user: &str, pw: &str, db: &str) -> Result<()> {
    let p = format!("user\0{user}\0database\0{db}\0application_name\0cache-bench\0\0");
    let mut b = BytesMut::new();
    b.put_u32(p.len() as u32 + 8);
    b.put_u32(V3);
    b.extend_from_slice(p.as_bytes());
    c.send(&b).await?;
    let mut scram = None;
    loop {
        let f = c.need().await?;
        let m = &f[5..];
        match f[0] {
            b'Z' => return Ok(()),
            b'E' => {
                let (code, text) = error_of(m);
                bail!("refused: {code} {text}");
            }
            b'R' => match (u32::from_be_bytes(m[..4].try_into()?), &m[4..]) {
                (0, _) => {}
                (3, _) => c.send(&build(b'p', format!("{pw}\0").as_bytes())).await?,
                (10, list) if list.split(|c| *c == 0).any(|n| n == b"SCRAM-SHA-256") => {
                    let first = format!("n=,r={:016x}{:016x}", fastrand::u64(..), fastrand::u64(..));
                    let mut b = BytesMut::from(&b"SCRAM-SHA-256\0"[..]);
                    put_str(&mut b, format!("n,,{first}").as_bytes());
                    c.send(&build(b'p', &b)).await?;
                    scram = Some(first);
                }
                (11, s) => {
                    let first = scram.take().context("login out of order")?;
                    c.send(&build(b'p', proof(pw, &first, std::str::from_utf8(s)?)?.as_bytes())).await?;
                }
                (12, _) => {}
                (n, _) => bail!("login method {n} is not supported"),
            },
            _ => {}
        }
    }
}

fn mac(key: &[u8], text: &[u8]) -> [u8; 32] {
    let pad = |x: u8| -> [u8; 64] { std::array::from_fn(|i| key.get(i).copied().unwrap_or(0) ^ x) };
    let inner = Sha256::new().chain_update(pad(0x36)).chain_update(text).finalize();
    Sha256::new().chain_update(pad(0x5c)).chain_update(inner).finalize().into()
}
const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
fn base64(b: &[u8]) -> String {
    let mut o = String::new();
    for c in b.chunks(3) {
        let n = c.iter().fold(0u32, |n, x| n << 8 | *x as u32) << (8 * (3 - c.len()));
        for i in 0..4 {
            o.push(if i <= c.len() { DIGITS[(n >> (18 - 6 * i) & 63) as usize] as char } else { '=' });
        }
    }
    o
}
fn unbase64(s: &str) -> Option<Vec<u8>> {
    let (mut o, mut n, mut bits) = (vec![], 0u32, 0);
    for c in s.trim_end_matches('=').bytes() {
        n = n << 6 | DIGITS.iter().position(|d| *d == c)? as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            o.push((n >> bits) as u8);
        }
    }
    Some(o)
}
/// The last message of the client for SCRAM-SHA-256, RFC 5802.
fn proof(pw: &str, first: &str, server: &str) -> Result<String> {
    let get = |k: &str| server.split(',').find_map(|p| p.strip_prefix(k)).context("bad SCRAM message");
    let (nonce, salt, n) = (get("r=")?, get("s=")?, get("i=")?.parse::<u32>()?);
    // Slow by design, and the same for each connection of a user.
    static SALTED: Mutex<Vec<(String, [u8; 32])>> = Mutex::new(vec![]);
    let name = format!("{salt} {n} {pw}");
    let known = SALTED.lock().iter().find(|s| s.0 == name).map(|s| s.1);
    let salted = match known {
        Some(s) => s,
        None => {
            let mut u = mac(pw.as_bytes(), &[&unbase64(salt).context("bad salt")?[..], &[0, 0, 0, 1]].concat());
            let mut s = u;
            for _ in 1..n {
                u = mac(pw.as_bytes(), &u);
                s.iter_mut().zip(u).for_each(|(a, b)| *a ^= b);
            }
            SALTED.lock().push((name, s));
            s
        }
    };
    let key = mac(&salted, b"Client Key");
    let last = format!("c=biws,r={nonce}");
    let sign = mac(&Sha256::digest(key), format!("{first},{server},{last}").as_bytes());
    let p: Vec<u8> = key.iter().zip(sign).map(|(a, b)| a ^ b).collect();
    Ok(format!("{last},p={}", base64(&p)))
}

/// Let in a client as a server. No password is asked for. Returns user and database.
pub async fn accept(c: &mut Conn, id: u32) -> Result<(String, String)> {
    loop {
        while c.buf.len() < 8 || c.buf.len() < u32::from_be_bytes(c.buf[..4].try_into()?) as usize {
            if c.s.read_buf(&mut c.buf).await? == 0 {
                bail!("closed before the login");
            }
        }
        let n = u32::from_be_bytes(c.buf[..4].try_into()?) as usize;
        anyhow::ensure!((8..10_000).contains(&n), "bad startup packet");
        let f = c.buf.split_to(n).freeze();
        if asks_for_encryption(&f) {
            c.send(b"N").await?;
            continue;
        }
        anyhow::ensure!(f[4..8] != CANCEL.to_be_bytes(), "cancel requests are ignored");
        let mut b = &f[8..];
        let mut all = HashMap::new();
        while let Some((k, r)) = cstr(b).filter(|k| !k.0.is_empty()) {
            let Some((v, r)) = cstr(r) else { break };
            all.insert(String::from_utf8_lossy(k).into_owned(), String::from_utf8_lossy(v).into_owned());
            b = r;
        }
        let user = all.remove("user").context("no user name")?;
        let db = all.remove("database").unwrap_or_else(|| user.clone());
        let mut out = BytesMut::new();
        put(&mut out, b'R', &[0, 0, 0, 0]);
        for (k, v) in [
            ("server_version", "18.1"),
            ("server_encoding", "UTF8"),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("IntervalStyle", "postgres"),
            ("TimeZone", "Etc/UTC"),
            ("integer_datetimes", "on"),
            ("standard_conforming_strings", "on"),
            ("is_superuser", "off"),
            ("session_authorization", &user),
            ("in_hot_standby", "off"),
            ("default_transaction_read_only", "off"),
            ("search_path", "\"$user\", public"),
        ] {
            put(&mut out, b'S', format!("{k}\0{v}\0").as_bytes());
        }
        put(&mut out, b'K', &[id.to_be_bytes(), id.to_be_bytes()].concat());
        put(&mut out, b'Z', b"I");
        c.send(&out).await?;
        return Ok((user, db));
    }
}

/// Number that a column is compared with. Proxies can write the same condition differently: `id=7`, `"id" = (7)`.
pub fn number(sql: &[u8], name: &str) -> Option<u64> {
    let name = name.as_bytes();
    let word = |c: Option<&u8>| c.is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_');
    let skip = |b: &mut &[u8], chars: &[u8]| {
        while b.first().is_some_and(|c| chars.contains(c)) {
            b.advance(1);
        }
    };
    for at in 0..sql.len().saturating_sub(name.len()) {
        if !sql[at..].starts_with(name) || word(sql.get(at + name.len())) || at > 0 && word(sql.get(at - 1)) {
            continue;
        }
        let mut b = &sql[at + name.len()..];
        skip(&mut b, b"\" ");
        if b.first() != Some(&b'=') {
            continue;
        }
        skip(&mut b, b"= ('");
        let n = b.iter().take_while(|c| c.is_ascii_digit()).count();
        if n > 0 {
            return std::str::from_utf8(&b[..n]).ok()?.parse().ok();
        }
    }
    None
}
/// Is this a statement of the benchmark, perhaps with parameters?
pub fn is_obj(sql: &[u8]) -> bool {
    let has = |w: &[u8]| sql.windows(w.len()).any(|x| x.eq_ignore_ascii_case(w));
    has(b"obj") && has(b"cost_ms") && has(b"bytes") && has(b"select")
}

/// Statements of the benchmark that were prepared in a connection.
#[derive(Default)]
pub struct Statements {
    all: HashMap<Vec<u8>, Vec<u8>>,
    /// Text with the parameters, and whether the client wants binary values.
    portals: HashMap<Vec<u8>, (Vec<u8>, bool)>,
}
#[derive(Debug, PartialEq)]
pub enum Seen {
    /// Not about a statement of the benchmark.
    Other,
    Prepared,
    Bound,
    /// Describe the statement with this many parameters, or the portal.
    Describe(Option<usize>, bool),
    Run(Vec<u8>),
    Closed,
}
impl Statements {
    pub fn see(&mut self, kind: u8, m: &[u8]) -> Seen {
        self.look(kind, m).unwrap_or(Seen::Other)
    }
    fn look(&mut self, kind: u8, m: &[u8]) -> Option<Seen> {
        Some(match kind {
            b'P' => {
                let (name, r) = cstr(m)?;
                let (sql, _) = cstr(r)?;
                self.all.remove(name);
                if !is_obj(sql) {
                    return None;
                }
                self.all.insert(name.to_vec(), sql.to_vec());
                Seen::Prepared
            }
            b'B' => {
                let (portal, r) = cstr(m)?;
                let (name, r) = cstr(r)?;
                self.portals.remove(portal);
                let x = fill_in(self.all.get(name)?, r)?;
                self.portals.insert(portal.to_vec(), x);
                Seen::Bound
            }
            b'D' | b'C' => {
                let (name, _) = cstr(m.get(1..)?)?;
                let d = match m[0] {
                    b'S' => Seen::Describe(Some(params(self.all.get(name)?)), false),
                    _ => Seen::Describe(None, self.portals.get(name)?.1),
                };
                if kind == b'C' {
                    _ = if m[0] == b'S' {
                        self.all.remove(name).is_some()
                    } else {
                        self.portals.remove(name).is_some()
                    };
                    return Some(Seen::Closed);
                }
                d
            }
            b'E' => Seen::Run(self.portals.get(cstr(m)?.0)?.0.clone()),
            _ => return None,
        })
    }
}
fn params(sql: &[u8]) -> usize {
    let after =
        |i: usize| sql[i + 1..].iter().take_while(|c| c.is_ascii_digit()).fold(0, |n, c| n * 10 + (c - b'0') as usize);
    (0..sql.len()).filter(|i| sql[*i] == b'$').map(after).max().unwrap_or(0)
}
/// The text with the parameters of a Bind message, from their formats on.
fn fill_in(sql: &[u8], mut b: &[u8]) -> Option<(Vec<u8>, bool)> {
    let short = |b: &mut &[u8]| (b.len() >= 2).then(|| b.get_u16());
    let formats: Vec<u16> = (0..short(&mut b)?).map_while(|_| short(&mut b)).collect();
    let mut values: Vec<Vec<u8>> = vec![];
    for i in 0..short(&mut b)? as usize {
        if b.starts_with(&[0xff; 4]) {
            b.advance(4);
            values.push(b"NULL".to_vec());
            continue;
        }
        let v = get_str(&mut b)?;
        let binary = formats.get(if formats.len() == 1 { 0 } else { i }) == Some(&1);
        values.push(match v.len() {
            2 | 4 | 8 if binary => v.iter().fold(0u64, |n, x| n << 8 | *x as u64).to_string().into_bytes(),
            _ => v.to_vec(),
        });
    }
    let results: Vec<u16> = (0..short(&mut b)?).map_while(|_| short(&mut b)).collect();
    let (mut out, mut i) = (vec![], 0);
    while i < sql.len() {
        let n = sql[i + 1..].iter().take_while(|c| c.is_ascii_digit()).count();
        if sql[i] == b'$' && n > 0 {
            let no: usize = std::str::from_utf8(&sql[i + 1..=i + n]).ok()?.parse().ok()?;
            out.extend_from_slice(values.get(no.checked_sub(1)?)?);
            i += n;
        } else {
            out.push(sql[i]);
        }
        i += 1;
    }
    Some((out, results.first() == Some(&1)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numbers() {
        let q = b"/* sqlcache: ttl=5ms */ SELECT \"id\", bytes FROM \"obj\" WHERE ((\"obj\".\"id\" = 17) AND cost_ms=5 AND (bytes = (30)))";
        assert_eq!(["id", "cost_ms", "bytes", "warn"].map(|n| number(q, n)), [Some(17), Some(5), Some(30), None]);
        assert!(is_obj(q) && !is_obj(b"select relname from pg_class where relname = 'obj'"));
    }
    #[test]
    fn prepared() {
        let mut s = Statements::default();
        assert_eq!(
            s.see(b'P', b"a\0select * from obj where id = $1 and cost_ms = $2 and bytes = 3\0\0\0"),
            Seen::Prepared
        );
        assert_eq!(s.see(b'D', b"Sa\0"), Seen::Describe(Some(2), false));
        let values =
            [&b"\0a\0\0\x02\0\x01\0\0\0\x02\0\0\0\x08"[..], &300u64.to_be_bytes(), b"\0\0\0\x0242\0\x01\0\x01"]
                .concat();
        assert_eq!(s.see(b'B', &values), Seen::Bound);
        assert_eq!(s.see(b'D', b"P\0"), Seen::Describe(None, true));
        let Seen::Run(q) = s.see(b'E', b"\0\0\0\0\0") else { panic!() };
        assert_eq!(q, b"select * from obj where id = 300 and cost_ms = 42 and bytes = 3");
        assert_eq!(s.see(b'P', b"a\0select 1\0\0\0"), Seen::Other);
        assert_eq!(s.see(b'B', &values), Seen::Other);
    }
    #[test]
    fn scram() {
        // The example of RFC 7677, which has another user name than we send.
        let first = "n=user,r=rOprNGfwEbeRWgbNEkqO";
        let server = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        assert!(proof("pencil", first, server).unwrap().ends_with("p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="));
    }
}
