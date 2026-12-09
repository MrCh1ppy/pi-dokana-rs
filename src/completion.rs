//! Logical permission to hand one settlement to the supervisor. No admission,
//! native ticket ownership, result classification, timers, or persistence here.
#[cfg(test)]
mod tests;
use anyhow::{ensure, Result};
use std::time::Duration;
use tokio::time::Instant;

/// Sampled by the actor after the current activation / transport transition.
#[derive(Clone, Copy)]
pub(crate) struct Facts {
    pub epoch: u64,
    pub awaiting_start: bool,
    pub proven: bool,
    pub inputs_drained: bool,
    pub writer_free: bool,
}
struct Candidate<C> {
    epoch: u64,
    outcome: C,
}
enum Phase<C> {
    Watching,
    Candidate(Candidate<C>),
    Probing {
        candidate: Candidate<C>,
        deadline: Instant,
    },
    AwaitingActivity {
        deadline: Option<Instant>,
    },
}
enum PromptAck {
    Pending(Option<Instant>),
    Accepted,
}
pub(crate) enum Notice<C> {
    Prompt,
    StartedReply,
    Active,
    NativeStart,
    BeforeIdle,
    FenceConfirmed,
    LaggingSettlement,
    Settled(C),
    Compaction(bool),
}
#[derive(Debug, PartialEq)]
pub(crate) enum Advance {
    Wait,
    IssueProbe(u64),
}
#[derive(Debug, PartialEq)]
pub(crate) struct Verified<C> {
    pub epoch: u64,
    pub outcome: C,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Expiry {
    StartWitness,
    PromptAck,
    Reconciliation,
    Probe,
    Activity,
}
impl Expiry {
    pub fn message(self) -> &'static str {
        match self {
            Self::StartWitness => "Pi activation start witness deadline exceeded",
            _ => "Pi prompt, final probe or input fence reconciliation deadline exceeded; unconfirmed delivery status unknown",
        }
    }
}
pub(crate) struct CompletionProof<C> {
    phase: Phase<C>,
    prompt: PromptAck,
    start_witness: Option<Instant>,
    reconciliation: Option<Instant>,
    compacting: bool,
    window: Duration,
}
impl<C> CompletionProof<C> {
    pub fn new(window: Duration) -> Self {
        Self {
            phase: Phase::Watching,
            prompt: PromptAck::Pending(None),
            start_witness: None,
            reconciliation: None,
            compacting: false,
            window,
        }
    }
    pub fn observe(&mut self, event: Notice<C>, facts: Facts, now: Instant) {
        let until = now + self.window;
        match event {
            Notice::Prompt => {
                self.phase = Phase::Watching;
                self.prompt = PromptAck::Pending(None);
                self.start_witness = None;
                self.reconciliation = None;
            }
            Notice::StartedReply => {
                self.prompt = PromptAck::Accepted;
                if facts.awaiting_start {
                    self.start_witness.get_or_insert(until);
                }
            }
            Notice::Active => {
                self.phase = Phase::Watching;
                self.reconciliation = None;
                if facts.awaiting_start {
                    self.start_witness.get_or_insert(until);
                }
                if let PromptAck::Pending(deadline) = &mut self.prompt {
                    deadline.get_or_insert(until);
                }
            }
            Notice::NativeStart => {
                self.phase = Phase::Watching;
                if !facts.awaiting_start {
                    self.start_witness = None;
                }
            }
            Notice::BeforeIdle => self.reconciliation = Some(until),
            Notice::FenceConfirmed => self.reconciliation = None,
            Notice::LaggingSettlement => {
                self.start_witness.get_or_insert(until);
            }
            Notice::Settled(outcome) => {
                self.start_witness = None;
                // Only matching native settlement is supplied. A repeat during a
                // correlated probe replaces the candidate, not the ticket/clock.
                if let Phase::Probing { candidate, .. } = &mut self.phase {
                    debug_assert_eq!(candidate.epoch, facts.epoch);
                    candidate.outcome = outcome;
                } else {
                    self.phase = Phase::Candidate(Candidate {
                        epoch: facts.epoch,
                        outcome,
                    });
                }
                if !facts.inputs_drained {
                    self.reconciliation.get_or_insert(until);
                }
            }
            Notice::Compaction(active) => {
                self.compacting = active;
                if let Phase::AwaitingActivity { deadline } = &mut self.phase {
                    *deadline = (!active).then_some(until);
                }
            }
        }
    }
    pub fn advance(&mut self, facts: Facts, now: Instant) -> Result<Advance> {
        if !matches!(self.phase, Phase::Candidate(_))
            || !matches!(self.prompt, PromptAck::Accepted)
            || !facts.inputs_drained
            || !facts.writer_free
        {
            return Ok(Advance::Wait);
        }
        ensure!(facts.proven, "missing successful final input fence");
        let Phase::Candidate(candidate) = std::mem::replace(&mut self.phase, Phase::Watching)
        else {
            unreachable!()
        };
        ensure!(candidate.epoch == facts.epoch, "obsolete final settlement");
        self.phase = Phase::Probing {
            candidate,
            deadline: now + self.window,
        };
        self.reconciliation = None;
        Ok(Advance::IssueProbe(facts.epoch))
    }
    pub fn expects_probe(&self, epoch: u64, facts: Facts) -> bool {
        facts.epoch == epoch
            && matches!(&self.phase, Phase::Probing {candidate,..} if candidate.epoch == epoch)
    }
    /// The adapter has validated identity and queue state. Busy discards the
    /// candidate; it never causes a periodic probe or a synthetic prompt.
    pub fn probe_reply(
        &mut self,
        epoch: u64,
        idle: bool,
        facts: Facts,
        now: Instant,
    ) -> Option<Verified<C>> {
        if !self.expects_probe(epoch, facts) {
            return None;
        }
        let Phase::Probing { candidate, .. } = std::mem::replace(&mut self.phase, Phase::Watching)
        else {
            unreachable!()
        };
        if idle && facts.proven {
            return Some(Verified {
                epoch,
                outcome: candidate.outcome,
            });
        }
        self.phase = Phase::AwaitingActivity {
            deadline: (!self.compacting).then(|| now + self.window),
        };
        None
    }
    fn deadlines(&self) -> impl Iterator<Item = (Instant, Expiry)> {
        let phase = match self.phase {
            Phase::Probing { deadline, .. } => Some((deadline, Expiry::Probe)),
            Phase::AwaitingActivity { deadline } => deadline.map(|t| (t, Expiry::Activity)),
            _ => None,
        };
        [
            self.start_witness.map(|t| (t, Expiry::StartWitness)),
            match self.prompt {
                PromptAck::Pending(d) => d.map(|t| (t, Expiry::PromptAck)),
                PromptAck::Accepted => None,
            },
            self.reconciliation.map(|t| (t, Expiry::Reconciliation)),
            phase,
        ]
        .into_iter()
        .flatten()
    }
    pub fn next_deadline(&self) -> Option<Instant> {
        self.deadlines().map(|(t, _)| t).min()
    }
    pub fn expired(&self, now: Instant) -> Option<Expiry> {
        self.deadlines()
            .filter(|(t, _)| *t <= now)
            .min_by_key(|(t, _)| *t)
            .map(|(_, kind)| kind)
    }
}
