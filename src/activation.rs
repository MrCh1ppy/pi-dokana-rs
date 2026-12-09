//! Per-process lifecycle. Epochs never reset on a resumed prompt. Native starts
//! and bridge activations are counted independently: their channels can drain
//! in different orders, but Pi awaits each hook before emitting its native start.
use anyhow::{ensure, Result};
use serde::Deserialize;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Boundary {
    pub version: u8,
    pub sequence: u64,
    pub activation: Option<u64>,
}
#[derive(Default, PartialEq)]
enum Gate {
    #[default]
    Parked,
    AwaitingActive,
    Open,
    Closing,
    Proven,
}
#[derive(Default)]
pub(crate) struct Activation {
    pub epoch: u64,
    sequence: u64,
    observed: u64,
    gate: Gate,
    owner: Option<u64>,
}
impl Activation {
    pub fn prompt(&mut self) -> Result<()> {
        ensure!(self.gate == Gate::Parked, "overlapping worker prompts");
        self.gate = Gate::AwaitingActive;
        Ok(())
    }
    pub fn parked(&mut self) {
        self.gate = Gate::Parked;
    }
    pub fn owned_by(&self, connection: u64) -> bool {
        self.owner == Some(connection)
    }
    pub fn active(&mut self, b: &Boundary, connection: u64) -> Result<()> {
        ensure!(
            b.version == 1
                && !matches!(self.gate, Gate::Closing | Gate::Parked)
                && b.activation.is_none()
                && b.sequence == self.sequence + 1
                && self.owner.is_none_or(|id| id == connection),
            "stale or unsupported Active"
        );
        self.owner = Some(connection);
        self.sequence = b.sequence;
        self.epoch += 1;
        self.gate = Gate::Open;
        Ok(())
    }
    pub fn before_idle(&mut self, b: &Boundary, connection: u64) -> Result<()> {
        ensure!(
            b.version == 1
                && self.owned_by(connection)
                && self.gate == Gate::Open
                && b.sequence == self.sequence + 1
                && b.activation == Some(self.epoch),
            "stale or unsupported BeforeIdle"
        );
        self.sequence = b.sequence;
        self.gate = Gate::Closing;
        Ok(())
    }
    pub fn confirm_fence(&mut self) -> Result<()> {
        ensure!(self.gate == Gate::Closing, "no matching open fence");
        self.gate = Gate::Proven;
        Ok(())
    }
    pub fn observed_start(&mut self) -> Result<()> {
        self.observed += 1;
        ensure!(
            self.observed <= self.epoch,
            "native start without authenticated Active hook"
        );
        Ok(())
    }
    pub fn awaiting_start(&self) -> bool {
        self.gate == Gate::AwaitingActive || self.observed < self.epoch
    }
    pub fn admitting(&self) -> bool {
        self.gate == Gate::Open && self.observed == self.epoch
    }
    pub fn settled_epoch(&self) -> Result<Option<u64>> {
        ensure!(
            !matches!(self.gate, Gate::Parked | Gate::AwaitingActive)
                && self.observed <= self.epoch,
            "Pi settled without matching Active hook"
        );
        Ok((self.epoch == self.observed).then_some(self.epoch))
    }
    pub fn proven(&self) -> bool {
        self.observed == self.epoch && self.gate == Gate::Proven
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn epoch_survives_wait_and_is_bound_to_single_authenticated_stream() {
        let mut a = Activation::default();
        let b = |sequence, activation| Boundary {
            version: 1,
            sequence,
            activation,
        };
        a.prompt().unwrap();
        a.active(&b(1, None), 7).unwrap();
        assert!(a.active(&b(1, None), 7).is_err());
        a.observed_start().unwrap();
        a.before_idle(&b(2, Some(1)), 7).unwrap();
        assert!(a.active(&b(3, None), 7).is_err());
        a.confirm_fence().unwrap();
        assert!(a.proven());
        a.parked();
        assert!(a.active(&b(3, None), 7).is_err());
        a.prompt().unwrap();
        assert!(!a.proven());
        assert!(a.before_idle(&b(2, Some(1)), 7).is_err());
        assert!(a.active(&b(1, None), 7).is_err());
        assert!(a.active(&b(3, None), 8).is_err());
        assert!(a.active(&b(3, Some(42)), 7).is_err());
        a.active(&b(3, None), 7).unwrap();
        assert_eq!(a.settled_epoch().unwrap(), None);
        a.observed_start().unwrap();
        assert!(!a.proven());
        assert!(a.before_idle(&b(4, Some(1)), 7).is_err());
        a.before_idle(&b(4, Some(2)), 7).unwrap();
        assert!(a.before_idle(&b(4, Some(2)), 7).is_err());
        a.confirm_fence().unwrap();
        assert!(a.proven());
    }
}
