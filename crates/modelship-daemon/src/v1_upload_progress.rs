//! ACK throughput for one execution attempt. Reconciled offsets never become new traffic.
use std::collections::VecDeque;
use std::time::Duration;

use tokio::time::Instant;

const WINDOW: Duration = Duration::from_secs(5);
const BUCKET: Duration = Duration::from_millis(250);
const MIN_SPAN: Duration = Duration::from_secs(1);
const MAX_SAMPLES: usize = 32;

struct Sample {
    at: Instant,
    bucket: u128,
    credited: u64,
}

pub(super) struct UploadRate {
    epoch: Instant,
    credited: u64,
    last_done: u64,
    samples: VecDeque<Sample>,
}

impl UploadRate {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            epoch: now,
            credited: 0,
            last_done: 0,
            samples: VecDeque::from([Sample {
                at: now,
                bucket: 0,
                credited: 0,
            }]),
        }
    }

    pub(super) fn reconcile(&mut self, done: u64, now: Instant) {
        if done < self.last_done {
            *self = Self::new(now);
        }
        self.last_done = done;
    }

    pub(super) fn acknowledge(&mut self, done: u64, new_bytes: u64, now: Instant) {
        if done < self.last_done {
            *self = Self::new(now);
            self.last_done = done;
            return;
        }
        self.last_done = done;
        self.credited = self.credited.saturating_add(new_bytes);
        let bucket = now.saturating_duration_since(self.epoch).as_nanos() / BUCKET.as_nanos();
        // Preserve the initial zero-credit baseline, even for an ACK in its first bucket.
        if self.samples.len() > 1 && self.samples.back().is_some_and(|s| s.bucket == bucket) {
            self.samples.pop_back();
        }
        self.samples.push_back(Sample {
            at: now,
            bucket,
            credited: self.credited,
        });
        while self.samples.len() > MAX_SAMPLES
            || (self.samples.len() > 1
                && self
                    .samples
                    .front()
                    .is_some_and(|s| now.saturating_duration_since(s.at) > WINDOW))
        {
            self.samples.pop_front();
        }
    }

    pub(super) fn metrics(
        &self,
        done: u64,
        total: u64,
        now: Instant,
    ) -> (Option<u64>, Option<u64>) {
        if total == 0 || done >= total {
            return (None, None);
        }
        let Some(first) = self
            .samples
            .iter()
            .find(|s| now.saturating_duration_since(s.at) <= WINDOW)
        else {
            return (None, None);
        };
        let last = self
            .samples
            .back()
            .expect("rate baseline is always present");
        let span = last.at.saturating_duration_since(first.at);
        if span < MIN_SPAN {
            return (None, None);
        }
        let speed = u128::from(last.credited.saturating_sub(first.credited)) * 1_000_000_000
            / span.as_nanos();
        let speed = u64::try_from(speed).unwrap_or(u64::MAX);
        if speed == 0 {
            return (None, None);
        }
        (Some(speed), Some((total - done).div_ceil(speed)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ack_speed_excludes_restored_offsets_and_page_reconciliation() {
        let start = Instant::now();
        let mut rate = UploadRate::new(start);
        rate.reconcile(900_000, start);
        assert_eq!(rate.metrics(900_000, 1_000_000, start), (None, None));
        rate.acknowledge(901_000, 1000, start + Duration::from_secs(1));
        assert_eq!(
            rate.metrics(901_000, 1_000_000, start + Duration::from_secs(1)),
            (Some(1000), Some(99))
        );
        rate.reconcile(910_000, start + Duration::from_millis(1100));
        rate.acknowledge(911_000, 1000, start + Duration::from_secs(2));
        assert_eq!(
            rate.metrics(911_000, 1_000_000, start + Duration::from_secs(2)),
            (Some(1000), Some(89))
        );
    }

    #[test]
    fn startup_rollback_idle_and_finish_have_no_guessed_eta() {
        let start = Instant::now();
        let mut rate = UploadRate::new(start);
        rate.acknowledge(10, 10, start + Duration::from_millis(900));
        assert_eq!(
            rate.metrics(10, 100, start + Duration::from_millis(900)),
            (None, None)
        );
        rate.acknowledge(20, 10, start + Duration::from_secs(1));
        assert_eq!(
            rate.metrics(20, 100, start + Duration::from_secs(1)),
            (Some(20), Some(4))
        );
        assert_eq!(
            rate.metrics(100, 100, start + Duration::from_secs(1)),
            (None, None)
        );
        assert_eq!(rate.metrics(1, 0, start), (None, None));
        assert_eq!(
            rate.metrics(20, 100, start + Duration::from_secs(10)),
            (None, None)
        );
        rate.reconcile(0, start + Duration::from_secs(11));
        assert_eq!(
            rate.metrics(0, 100, start + Duration::from_secs(11)),
            (None, None)
        );
        rate.acknowledge(10, 10, start + Duration::from_secs(12));
        assert_eq!(
            rate.metrics(10, 100, start + Duration::from_secs(12)),
            (Some(10), Some(9))
        );
        rate.acknowledge(1, 1, start + Duration::from_secs(13));
        assert_eq!(
            rate.metrics(1, 100, start + Duration::from_secs(13)),
            (None, None)
        );
    }

    #[test]
    fn high_frequency_acks_are_bounded_and_use_a_recent_window() {
        let start = Instant::now();
        let mut rate = UploadRate::new(start);
        for ms in 1..=20_000 {
            rate.acknowledge(ms * 10, 10, start + Duration::from_millis(ms));
            assert!(rate.samples.len() <= MAX_SAMPLES);
        }
        assert_eq!(
            rate.metrics(200_000, 210_001, start + Duration::from_secs(20)),
            (Some(10_000), Some(2))
        );
        // A fresh attempt or restarted executor owns a new baseline.
        let fresh = UploadRate::new(start + Duration::from_secs(20));
        assert_eq!(
            fresh.metrics(0, 210_001, start + Duration::from_secs(20)),
            (None, None)
        );
    }
}
