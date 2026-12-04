//! The I/O loop that owns the helper's socket.

use super::{Failed, ReplyTx, Request, Transferred, UploadNotice, UploadTally, diagnostic_uri};
use barca_proc::protocol::{FrameReader, TransferReply, TransferRequest, encode_message};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tokio::sync::mpsc;

/// Owns the socket: writes requests, routes replies to their waiters. On
/// disconnect, every outstanding waiter is failed (dropping its sender), so
/// no caller can hang on a dead helper.
///
/// Full duplex in one task (#1001). Replies are read through a [`FrameReader`], which keeps a
/// partly received reply when another branch of the `select!` wins. Requests are queued as
/// encoded bytes and written as the socket accepts them, so a request waiting for room never
/// stops the loop reading replies: the helper sends replies while it reads requests, and a
/// loop that only read between whole writes could fill both directions of the socket and
/// wait on the helper while the helper waited on it.
pub(super) async fn io_task(
    mut stream: tokio::net::UnixStream,
    mut req_rx: mpsc::UnboundedReceiver<Request>,
) {
    use tokio::io::AsyncWriteExt;
    let trace = std::env::var("BARCA_TRACE_TIMING").is_ok();
    type Waiter = (
        ReplyTx,
        Option<UploadNotice>,
        Option<Arc<UploadTally>>,
        Instant,
        String,
    );
    let mut pending: HashMap<u64, Waiter> = HashMap::new();
    let (mut reader, mut writer) = stream.split();
    let mut replies = FrameReader::new();
    // Encoded requests not yet taken by the socket.
    let mut outgoing: Vec<u8> = Vec::new();
    let mut requests_open = true;
    loop {
        tokio::select! {
            req = req_rx.recv(), if requests_open => {
                let Some(Request { frame: req, reply: tx, uploaded, tally }) = req else {
                    // No more requests: send what is queued, then stop.
                    requests_open = false;
                    if outgoing.is_empty() { break }
                    continue;
                };
                let entry = match &req {
                    TransferRequest::Put { id, remote, .. } => Some((*id, format!("put {}", diagnostic_uri(remote)))),
                    TransferRequest::Get { id, remote, .. } => Some((*id, format!("get {}", diagnostic_uri(remote)))),
                    TransferRequest::Probe { id, root } => Some((*id, format!("probe {}", diagnostic_uri(root)))),
                    TransferRequest::Stat { id, remote } => Some((*id, format!("stat {}", diagnostic_uri(remote)))),
                    TransferRequest::Shutdown => None,
                };
                match encode_message(&req) {
                    Ok(frame) => outgoing.extend_from_slice(&frame),
                    Err(_) => {
                        let _ = tx.send(Err(Failed::helper_exited()));
                        continue;
                    }
                }
                if let Some((id, what)) = entry {
                    pending.insert(id, (tx, uploaded, tally, Instant::now(), what));
                }
            }
            // `write` is cancel safe: when another branch wins, nothing was written.
            written = writer.write(&outgoing), if !outgoing.is_empty() => {
                match written {
                    Ok(n) if n > 0 => {
                        outgoing.drain(..n);
                        if outgoing.is_empty() {
                            if !requests_open { break }
                            // Do not keep a burst's buffer for the life of the run.
                            outgoing.shrink_to(64 * 1024);
                        }
                    }
                    // The helper is gone: the requests waiting in `pending` fail below.
                    _ => break,
                }
            }
            reply = replies.next::<_, TransferReply>(&mut reader) => {
                let (id, result) = match reply {
                    Ok(Some(TransferReply::Done { id, size_bytes, sha256, fetched, mismatch })) => {
                        (id, Ok(Transferred { bytes: size_bytes, sha256, fetched, mismatch }))
                    }
                    Ok(Some(TransferReply::Error { id, message, attempts, missing })) => {
                        (id, Err(Failed { message, attempts, missing }))
                    }
                    Ok(None) | Err(_) => break,
                };
                if let Some((tx, uploaded, tally, t0, what)) = pending.remove(&id) {
                    if let Some(tally) = tally {
                        if let Ok(t) = &result {
                            tally.bytes.fetch_add(t.bytes, Ordering::Relaxed);
                        }
                        tally.answered.fetch_add(1, Ordering::Relaxed);
                    }
                    if trace {
                        barca_model::errln!(
                            "[trace]  transfer {what} {} in {:.1}ms",
                            if result.is_ok() { "done" } else { "FAILED" },
                            t0.elapsed().as_secs_f64() * 1000.0
                        );
                    }
                    if let (Ok(transferred), Some(uploaded)) = (&result, uploaded) {
                        uploaded(transferred);
                    }
                    let _ = tx.send(result);
                }
            }
        }
    }
    // Fail everything still waiting, plus requests that arrive later.
    drop(pending);
    req_rx.close();
    while let Some(Request { reply: tx, .. }) = req_rx.recv().await {
        let _ = tx.send(Err(Failed::helper_exited()));
    }
}
