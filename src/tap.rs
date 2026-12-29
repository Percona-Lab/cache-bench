//! Forwards connections to the database, counts the statements that get through, and causes trouble on request.

use crate::now_us;
use crate::wire::{self, len3};
use anyhow::Result;
use bytes::{Buf, BytesMut};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone, Copy, Debug)]
pub struct Seen {
    pub at: u64,
    /// Last byte of the response so far.
    pub last_byte: u64,
}

#[derive(Default)]
pub struct Tap {
    /// Statements that name an id, i.e. those of the benchmark.
    pub log: Mutex<Vec<Seen>>,
    /// Break the connection in the middle of the next response for these ids.
    pub cut: Mutex<HashSet<u64>>,
    /// Bytes of the response to let through before that.
    pub cut_after: AtomicU64,
    /// Added before each statement.
    pub delay_ms: AtomicU64,
}

impl Tap {
    pub async fn serve(self: Arc<Self>, l: TcpListener, to: String) {
        while let Ok((s, _)) = l.accept().await {
            let (me, to) = (self.clone(), to.clone());
            tokio::spawn(async move { me.session(s, to).await });
        }
    }
    async fn session(&self, mut c: TcpStream, to: String) -> Result<()> {
        let mut b = TcpStream::connect(to).await?;
        c.set_nodelay(true)?;
        b.set_nodelay(true)?;
        let (mut cr, mut cw) = c.split();
        let (mut br, mut bw) = b.split();
        let (mut from_c, mut from_b) = (BytesMut::new(), BytesMut::new());
        let mut greeted = false;
        let mut prepared: Vec<(Vec<u8>, Vec<u8>)> = vec![]; // text and parameter types
        let mut current = None; // position in the log
        let mut left = None; // bytes until the cut
        let mut skip = 0; // rest of a packet whose start was already forwarded
        loop {
            tokio::select! {
                n = br.read_buf(&mut from_b) => {
                    if n? == 0 { return Ok(()); }
                    if !greeted {
                        if from_b.len() < 4 || from_b.len() < 4 + len3(&from_b) { continue; }
                        no_tls(&mut from_b[4..]);
                        greeted = true;
                    }
                    if let Some(i) = current {
                        let l: &mut Seen = &mut self.log.lock()[i];
                        l.last_byte = now_us();
                    }
                    if let Some(l) = &mut left {
                        if from_b.len() as u64 >= *l {
                            cw.write_all(&from_b[..*l as usize]).await?;
                            return Ok(());
                        }
                        *l -= from_b.len() as u64;
                    }
                    cw.write_all(&from_b).await?;
                    from_b.clear();
                    if from_b.capacity() < 64 << 10 { from_b.reserve(256 << 10); }
                }
                n = cr.read_buf(&mut from_c) => {
                    if n? == 0 { return Ok(()); }
                    while !from_c.is_empty() {
                        if skip > 0 {
                            let n = skip.min(from_c.len());
                            bw.write_all(&from_c[..n]).await?;
                            from_c.advance(n);
                            skip -= n;
                            continue;
                        }
                        if from_c.len() < 5 { break; }
                        let n = 4 + len3(&from_c);
                        if from_c[3] == 0 && matches!(from_c[4], wire::COM_QUERY | wire::COM_PREPARE | wire::COM_EXECUTE) {
                            if from_c.len() < n.min(64 << 10) { break; }
                            let q = &from_c[5..n.min(from_c.len())];
                            current = None;
                            let sql = match from_c[4] {
                                // Servers number the statements of a connection from 1.
                                wire::COM_PREPARE => { prepared.push((q.to_vec(), vec![])); None }
                                wire::COM_EXECUTE => q.get(..4)
                                    .and_then(|b| prepared.get_mut(wire::u32_at(b).wrapping_sub(1) as usize))
                                    .and_then(|s| wire::fill_in(&s.0, &from_c[4..n.min(from_c.len())], &mut s.1)),
                                _ => Some(q.to_vec()),
                            };
                            if let Some(id) = sql.and_then(|q| wire::number(&q, b" id=")) {
                                let mut l = self.log.lock();
                                current = Some(l.len());
                                l.push(Seen { at: now_us(), last_byte: 0 });
                                left = self.cut.lock().remove(&id).then(|| self.cut_after.load(Relaxed).max(1));
                            }
                            let d = self.delay_ms.load(Relaxed);
                            if d > 0 { tokio::time::sleep(Duration::from_millis(d)).await; }
                        }
                        skip = n;
                    }
                }
            }
        }
    }
}

/// Clear the TLS flag in the server's greeting, so that the traffic stays readable.
fn no_tls(g: &mut [u8]) {
    if g.first() == Some(&10)
        && let Some(v) = g.iter().position(|c| *c == 0)
        && let Some(hi) = g.get_mut(v + 1 + 4 + 8 + 1 + 1)
    {
        *hi &= !((wire::SSL >> 8) as u8);
    }
}
