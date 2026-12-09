use super::*;
use crate::activation::{Activation, Boundary};

const D: Duration = Duration::from_secs(5);
fn facts(epoch: u64) -> Facts {
    Facts {
        epoch,
        awaiting_start: false,
        proven: true,
        inputs_drained: true,
        writer_free: true,
    }
}
fn acked(t: Instant) -> CompletionProof<&'static str> {
    let mut proof = CompletionProof::new(D);
    proof.observe(Notice::StartedReply, facts(1), t);
    proof
}
fn probe(p: &mut CompletionProof<&'static str>, f: Facts, t: Instant, answer: &'static str) {
    p.observe(Notice::Settled(answer), f, t);
    assert_eq!(p.advance(f, t).unwrap(), Advance::IssueProbe(f.epoch));
    assert_eq!(p.advance(f, t).unwrap(), Advance::Wait);
}
#[test]
fn readiness_uses_evidence_not_prompt_age() {
    let t = Instant::now();
    let starting = Facts {
        awaiting_start: true,
        proven: false,
        ..facts(1)
    };
    let paired = Facts {
        awaiting_start: false,
        ..starting
    };
    let mut p = CompletionProof::<()>::new(D);
    p.observe(Notice::Prompt, starting, t);
    let late = t + D * 10;
    assert_eq!(p.expired(late), None);
    p.observe(Notice::StartedReply, starting, late);
    assert_eq!(p.expired(late + D), Some(Expiry::StartWitness));
    p.observe(Notice::Active, starting, late + D / 2);
    p.observe(Notice::Compaction(true), starting, late + D / 2);
    assert_eq!(p.next_deadline(), Some(late + D));
    p.observe(Notice::NativeStart, paired, late + D / 2);
    assert_eq!(p.expired(late + D * 20), None);

    p.observe(Notice::Prompt, starting, late);
    p.observe(Notice::Active, starting, late);
    p.observe(Notice::LaggingSettlement, starting, late + D / 3);
    p.observe(Notice::Active, starting, late + D / 3);
    p.observe(Notice::NativeStart, paired, late + D / 2);
    assert_eq!(p.expired(late + D), Some(Expiry::PromptAck));
    p.observe(Notice::StartedReply, paired, late + D / 2);
    assert_eq!(p.expired(late + D * 20), None);
}
#[test]
fn fence_drain_and_writer_freedom_are_independent_prerequisites() {
    let t = Instant::now();
    for fence_first in [false, true] {
        let mut p = acked(t);
        let pending = Facts {
            inputs_drained: false,
            proven: false,
            ..facts(1)
        };
        if fence_first {
            p.observe(Notice::BeforeIdle, pending, t);
        }
        p.observe(Notice::Settled("answer"), pending, t + D / 4);
        if !fence_first {
            p.observe(Notice::BeforeIdle, pending, t + D / 2);
        }
        let fence_due = if fence_first { t + D } else { t + D / 2 + D };
        assert_eq!(p.next_deadline(), Some(fence_due));
        assert_eq!(p.expired(fence_due), Some(Expiry::Reconciliation));
        // No frontend-receipt event: its expiry does not change native drain facts.
        assert_eq!(p.advance(pending, t + D / 2).unwrap(), Advance::Wait);
        // Native receipts have arrived; the actor has ACKed and confirmed the fence.
        p.observe(Notice::FenceConfirmed, facts(1), t + D / 2);
        let partial_writer = Facts {
            writer_free: false,
            ..facts(1)
        };
        assert_eq!(p.advance(partial_writer, t + D / 2).unwrap(), Advance::Wait);
        assert_eq!(
            p.advance(facts(1), t + D / 2).unwrap(),
            Advance::IssueProbe(1)
        );
        assert_eq!(p.advance(facts(1), t + D / 2).unwrap(), Advance::Wait);
        assert_eq!(p.expired(t + D / 2 + D), Some(Expiry::Probe));
        assert_eq!(
            p.probe_reply(1, true, facts(1), t + D / 2),
            Some(Verified {
                epoch: 1,
                outcome: "answer"
            })
        );
        assert_eq!(p.probe_reply(1, true, facts(1), t + D / 2), None);
        assert_eq!(p.next_deadline(), None);
        let f = facts(2);
        p.observe(Notice::Prompt, f, t + D);
        p.observe(Notice::Settled("resumed"), f, t + D);
        assert_eq!(p.advance(f, t + D).unwrap(), Advance::Wait); // new prompt owes its own receipt
    }
}
#[test]
fn missing_or_broken_fence_never_issues_a_probe() {
    let t = Instant::now();
    let f = Facts {
        proven: false,
        ..facts(1)
    };
    for before_idle in [true, false] {
        let mut p = acked(t);
        if before_idle {
            p.observe(Notice::BeforeIdle, f, t);
        }
        // Missing hook, or ACK send failed: Activation cannot attest a fence.
        p.observe(Notice::Settled("unverified"), f, t);
        assert!(p.advance(f, t).is_err());
        assert_eq!(p.probe_reply(1, true, f, t), None);
    }
    // In normal Pi order the successful fence can precede stdout settlement.
    let mut p = acked(t);
    p.observe(Notice::BeforeIdle, f, t);
    p.observe(Notice::FenceConfirmed, facts(1), t);
    assert_eq!(p.advance(facts(1), t).unwrap(), Advance::Wait);
    probe(&mut p, facts(1), t, "answer");
}
#[test]
fn only_accepted_new_activation_invalidates_a_probe() {
    let t = Instant::now();
    let mut a = Activation::default();
    let active = Boundary {
        version: 1,
        sequence: 1,
        activation: None,
    };
    a.prompt().unwrap();
    a.active(&active, 8).unwrap();
    a.observed_start().unwrap();
    a.before_idle(
        &Boundary {
            version: 1,
            sequence: 2,
            activation: Some(1),
        },
        8,
    )
    .unwrap();
    a.confirm_fence().unwrap();
    let mut p = acked(t);
    probe(&mut p, facts(a.epoch), t, "old");
    assert!(a.active(&active, 8).is_err());
    assert!(p.expects_probe(1, facts(a.epoch)));
    a.active(
        &Boundary {
            version: 1,
            sequence: 3,
            activation: None,
        },
        8,
    )
    .unwrap();
    p.observe(
        Notice::Active,
        Facts {
            awaiting_start: a.awaiting_start(),
            ..facts(a.epoch)
        },
        t + D / 2,
    );
    a.observed_start().unwrap();
    p.observe(Notice::NativeStart, facts(a.epoch), t + D / 2);
    assert_eq!(p.expired(t + D * 9), None);
    probe(&mut p, facts(2), t + D * 9, "new");
    assert_eq!(p.probe_reply(1, true, facts(2), t + D * 9), None);
    assert_eq!(
        p.probe_reply(2, true, facts(2), t + D * 9),
        Some(Verified {
            epoch: 2,
            outcome: "new"
        })
    );
}
#[test]
fn busy_discards_candidate_and_only_compaction_defers_transition() {
    let t = Instant::now();
    for already_compacting in [true, false] {
        let mut p = acked(t);
        if already_compacting {
            p.observe(Notice::Compaction(true), facts(1), t);
        }
        p.observe(Notice::Active, facts(2), t);
        probe(&mut p, facts(2), t, "discard me");
        assert_eq!(p.probe_reply(2, false, facts(2), t), None);
        if !already_compacting {
            assert_eq!(p.expired(t + D), Some(Expiry::Activity));
            p.observe(Notice::Compaction(true), facts(2), t + D / 2);
        }
        let late = t + D * 10;
        assert_eq!(p.expired(late), None);
        assert_eq!(p.advance(facts(2), late).unwrap(), Advance::Wait);
        assert_eq!(p.probe_reply(2, true, facts(2), late), None);
        p.observe(Notice::Compaction(false), facts(2), late);
        assert_eq!(p.expired(late + D), Some(Expiry::Activity));
        if already_compacting {
            p.observe(
                Notice::Active,
                Facts {
                    awaiting_start: true,
                    ..facts(3)
                },
                late + D / 2,
            );
            p.observe(Notice::NativeStart, facts(3), late + D / 2);
            assert_eq!(p.expired(late + D * 10), None);
        } else {
            probe(&mut p, facts(2), late + D / 2, "fresh settlement");
            assert_eq!(p.expired(late + D), None);
            assert_eq!(
                p.probe_reply(2, true, facts(2), late + D),
                Some(Verified {
                    epoch: 2,
                    outcome: "fresh settlement"
                })
            );
        }
    }
}
