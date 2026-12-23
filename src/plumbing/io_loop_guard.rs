// [LAYER: PLUMBING]
//! Hard-bounded I/O & sweep cycle loop guard (0% I/O, leaf plumbing).
//! Mirrors GALXAI `src/plumbing/io_loop_guard.rs` (`ADR-0014`).

/// Hard limits for any single sweep, compaction, or cleanup cycle.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct IoCycleBudget {
    pub max_read_ops: usize,
    pub max_write_ops: usize,
    pub max_read_bytes: u64,
    pub max_write_bytes: u64,
    pub max_zero_progress_steps: usize,
    pub max_write_amplification: f64,
}

impl Default for IoCycleBudget {
    fn default() -> Self {
        Self {
            max_read_ops: 2_048,
            max_write_ops: 512,
            max_read_bytes: 32 * 1024 * 1024,
            max_write_bytes: 16 * 1024 * 1024,
            max_zero_progress_steps: 4,
            max_write_amplification: 8.0,
        }
    }
}

/// Deterministic I/O & sweep cycle breaker enforcing hard resource and progress invariants.
#[derive(Debug, Clone)]
pub struct IoCycleGuard {
    budget: IoCycleBudget,
    read_ops: usize,
    write_ops: usize,
    read_bytes: u64,
    write_bytes: u64,
    logical_bytes: u64,
    zero_progress_streak: usize,
    tripped_reason: Option<&'static str>,
}

impl IoCycleGuard {
    pub fn new(budget: IoCycleBudget) -> Self {
        Self {
            budget,
            read_ops: 0,
            write_ops: 0,
            read_bytes: 0,
            write_bytes: 0,
            logical_bytes: 0,
            zero_progress_streak: 0,
            tripped_reason: None,
        }
    }

    pub fn try_record_read(&mut self, bytes: u64) -> Result<(), &'static str> {
        if let Some(reason) = self.tripped_reason {
            return Err(reason);
        }
        let next_ops = self.read_ops.saturating_add(1);
        let next_bytes = self.read_bytes.saturating_add(bytes);
        if next_ops > self.budget.max_read_ops {
            self.tripped_reason = Some("max_read_ops_exceeded");
            return Err("max_read_ops_exceeded");
        }
        if next_bytes > self.budget.max_read_bytes {
            self.tripped_reason = Some("max_read_bytes_exceeded");
            return Err("max_read_bytes_exceeded");
        }
        self.read_ops = next_ops;
        self.read_bytes = next_bytes;
        Ok(())
    }

    pub fn try_record_write(
        &mut self,
        physical_bytes: u64,
        logical_bytes: u64,
    ) -> Result<(), &'static str> {
        if let Some(reason) = self.tripped_reason {
            return Err(reason);
        }
        let next_ops = self.write_ops.saturating_add(1);
        let next_phys = self.write_bytes.saturating_add(physical_bytes);
        let next_log = self.logical_bytes.saturating_add(logical_bytes);
        if next_ops > self.budget.max_write_ops {
            self.tripped_reason = Some("max_write_ops_exceeded");
            return Err("max_write_ops_exceeded");
        }
        if next_phys > self.budget.max_write_bytes {
            self.tripped_reason = Some("max_write_bytes_exceeded");
            return Err("max_write_bytes_exceeded");
        }
        if next_log >= 4096 {
            let amp = next_phys as f64 / next_log as f64;
            if amp > self.budget.max_write_amplification {
                self.tripped_reason = Some("write_amplification_exceeded");
                return Err("write_amplification_exceeded");
            }
        }
        self.write_ops = next_ops;
        self.write_bytes = next_phys;
        self.logical_bytes = next_log;
        Ok(())
    }

    pub fn try_record_progress(&mut self, made_progress: bool) -> Result<(), &'static str> {
        if let Some(reason) = self.tripped_reason {
            return Err(reason);
        }
        if made_progress {
            self.zero_progress_streak = 0;
            return Ok(());
        }
        self.zero_progress_streak = self.zero_progress_streak.saturating_add(1);
        if self.zero_progress_streak >= self.budget.max_zero_progress_steps.max(1) {
            self.tripped_reason = Some("zero_progress_loop");
            return Err("zero_progress_loop");
        }
        Ok(())
    }

    pub fn read_ops(&self) -> usize {
        self.read_ops
    }
    pub fn write_ops(&self) -> usize {
        self.write_ops
    }
    pub fn read_bytes(&self) -> u64 {
        self.read_bytes
    }
    pub fn write_bytes(&self) -> u64 {
        self.write_bytes
    }
    pub fn is_tripped(&self) -> bool {
        self.tripped_reason.is_some()
    }
    pub fn tripped_reason(&self) -> Option<&'static str> {
        self.tripped_reason
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_cycle_guard_enforces_all_dimensions() {
        let mut g = IoCycleGuard::new(IoCycleBudget {
            max_read_ops: 2,
            max_write_ops: 2,
            max_read_bytes: 1024,
            max_write_bytes: 65_536,
            max_zero_progress_steps: 2,
            max_write_amplification: 2.0,
        });
        assert!(g.try_record_read(512).is_ok());
        assert!(g.try_record_read(512).is_ok());
        assert_eq!(g.try_record_read(1), Err("max_read_ops_exceeded"));
        assert!(g.is_tripped());

        let mut g2 = IoCycleGuard::new(IoCycleBudget {
            max_zero_progress_steps: 2,
            ..Default::default()
        });
        assert!(g2.try_record_progress(false).is_ok());
        assert_eq!(g2.try_record_progress(false), Err("zero_progress_loop"));

        let mut g3 = IoCycleGuard::new(IoCycleBudget {
            max_write_amplification: 2.0,
            ..Default::default()
        });
        assert_eq!(
            g3.try_record_write(20_000, 4_096),
            Err("write_amplification_exceeded")
        );
    }
}
