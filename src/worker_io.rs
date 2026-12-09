//! Actor-owned, cancellation-safe outgoing JSONL framing and response metadata.
//! Exactly one frame can be partial; stdout and lifecycle processing stay live.
use crate::{
    live::{Delivery, DEADLINE},
    pi::Messages,
    pi_rpc::{Command, Correlator, Record, Ticket},
};
use anyhow::{ensure, Context, Result};
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    time::{timeout_at, Instant},
};
pub(crate) enum Request {
    Input(Delivery),
    Prompt,
    Probe(u64),
    ObsoleteProbe,
}
struct Frame {
    ticket: Ticket,
    bytes: Vec<u8>,
    offset: usize,
    request: Request,
    expires: Instant,
}
#[derive(Default)]
pub(crate) struct Requests {
    writing: Option<Frame>,
    pending: Correlator<Request>,
    written_inputs: usize,
}
impl Requests {
    pub fn writing(&self) -> bool {
        self.writing.is_some()
    }
    pub fn full(&self) -> bool {
        self.pending.len() >= 64
    }
    pub fn drained(&self) -> bool {
        self.written_inputs == 0
            && !matches!(
                &self.writing,
                Some(Frame {
                    request: Request::Input(_),
                    ..
                })
            )
    }
    // A stale read-only probe is not a delivery. Forget its ID and deadline;
    // finish a partial probe frame solely to preserve JSONL framing.
    pub fn invalidate_probe(&mut self) {
        self.pending.forget(|r| matches!(r, Request::Probe(_)));
        if let Some(f) = self.writing.as_mut() {
            if matches!(f.request, Request::Probe(_)) {
                if f.offset == 0 {
                    self.writing = None;
                } else {
                    f.request = Request::ObsoleteProbe;
                }
            }
        }
    }
    pub fn seal(&mut self) {
        if matches!(
            &self.writing,
            Some(Frame {
                offset: 0,
                request: Request::Input(_),
                ..
            })
        ) {
            self.writing = None;
        }
    }
    fn stage(&mut self, cmd: (Ticket, Vec<u8>), request: Request, expires: Instant) -> Result<()> {
        ensure!(!self.writing(), "overlapping native frame writes");
        self.writing = Some(Frame {
            ticket: cmd.0,
            bytes: cmd.1,
            request,
            expires,
            offset: 0,
        });
        Ok(())
    }
    pub fn prompt(&mut self, message: &str) -> Result<()> {
        self.stage(
            Command::Prompt(message).frame()?,
            Request::Prompt,
            Instant::now() + DEADLINE,
        )
    }
    pub fn probe(&mut self, epoch: u64) -> Result<()> {
        self.stage(
            Command::State.frame()?,
            Request::Probe(epoch),
            Instant::now() + DEADLINE,
        )
    }
    pub fn input(&mut self, d: Delivery) -> Result<()> {
        let Some(id) = d.allocate_id(Command::input_id) else {
            return Ok(());
        };
        let cmd = Command::input_frame(d.kind, &d.message, id)?;
        let expires = d.expires;
        self.stage(cmd, Request::Input(d), expires)
    }
    pub async fn write_chunk<W: AsyncWrite + Unpin>(&mut self, w: &mut W) -> Result<()> {
        let f = self.writing.as_mut().unwrap();
        let bytes = &f.bytes[f.offset..];
        let n = timeout_at(f.expires, async {
            match &f.request {
                Request::Input(d) => d.write_chunk(w, bytes).await,
                _ => w.write(bytes).await,
            }
        })
        .await
        .unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into()));
        if f.offset == 0
            && matches!(&f.request, Request::Input(_))
            && n.as_ref()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::TimedOut)
        {
            self.writing = None;
            return Ok(());
        }
        let n = n.context("native JSONL write failed; transport invalid")?;
        ensure!(n > 0, "native JSONL write returned zero");
        f.offset += n;
        if f.offset == f.bytes.len() {
            let f = self.writing.take().unwrap();
            if matches!(&f.request, Request::Input(_)) {
                self.written_inputs += 1;
            }
            if !matches!(f.request, Request::ObsoleteProbe) {
                self.pending.track(f.ticket, f.request);
            }
        }
        Ok(())
    }
    pub fn decode(&mut self, line: &str, messages: &mut Messages) -> Result<Record<Request>> {
        let item = self.pending.decode(line, messages)?;
        if matches!(&item, Record::Response(_, Request::Input(_), _)) {
            self.written_inputs -= 1;
        }
        Ok(item)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{pi::Event, pi_rpc::Reply};
    use serde_json::{json, Value};
    use tokio::io::{AsyncBufReadExt, BufReader};

    #[tokio::test]
    async fn invalidation_finishes_only_the_obsolete_partial_frame() {
        let mut requests = Requests::default();
        let (mut w, r) = tokio::io::duplex(1);
        requests.probe(1).unwrap();
        requests.write_chunk(&mut w).await.unwrap(); // only the first byte fits
        requests.invalidate_probe();
        assert!(requests.drained() && requests.writing());
        let write = async {
            while requests.writing() {
                requests.write_chunk(&mut w).await.unwrap();
            }
            requests.probe(2).unwrap();
            while requests.writing() {
                requests.write_chunk(&mut w).await.unwrap();
            }
        };
        let read = async {
            let mut lines = BufReader::new(r).lines();
            let mut ids = Vec::new();
            for _ in 0..2 {
                let frame: Value =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                assert_eq!(frame["type"], "get_state");
                ids.push(frame["id"].clone());
            }
            ids
        };
        let (_, ids) = tokio::join!(write, read);
        assert_ne!(ids[0], ids[1]);
        let mut m = Messages::default();
        assert!(matches!(
            requests
                .decode(&json!({"type":"response","id":ids[0]}).to_string(), &mut m)
                .unwrap(),
            Record::Event(Event::Other)
        ));
        let reply = json!({"type":"response","id":ids[1],"command":"get_state","success":true,"data":{"sessionId":"s","sessionFile":"f","isStreaming":false,"isCompacting":false,"pendingMessageCount":0}});
        assert!(matches!(
            requests.decode(&reply.to_string(), &mut m).unwrap(),
            Record::Response(_, Request::Probe(2), Reply::State(_))
        ));
    }
}
