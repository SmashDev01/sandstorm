use std::collections::HashSet;
use std::time::Duration;

#[derive(Debug, Default)]
pub struct PendingMetrics {
    seen: HashSet<String>,
    pub total_notifications: u64,
    pub unique_transactions: u64,
    pub duplicate_notifications: u64,
}

impl PendingMetrics {
    pub fn record(&mut self, hash: &str) -> bool {
        self.total_notifications += 1;
        if self.seen.insert(hash.to_ascii_lowercase()) {
            self.unique_transactions += 1;
            true
        } else {
            self.duplicate_notifications += 1;
            false
        }
    }

    pub fn unique_count(&self) -> usize {
        self.seen.len()
    }

    pub fn summary(&self) -> String {
        format!(
            "notifications={} unique={} duplicates={}",
            self.total_notifications,
            self.unique_transactions,
            self.duplicate_notifications
        )
    }
}

pub fn summary_interval() -> Duration {
    Duration::from_secs(30)
}

#[cfg(test)]
mod tests {
    use super::PendingMetrics;

    #[test]
    fn counts_unique_hashes_and_duplicates_case_insensitively() {
        let mut metrics = PendingMetrics::default();
        assert!(metrics.record("0xAbC"));
        assert!(!metrics.record("0xabc"));
        assert!(metrics.record("0xdef"));
        assert_eq!(metrics.total_notifications, 3);
        assert_eq!(metrics.unique_transactions, 2);
        assert_eq!(metrics.duplicate_notifications, 1);
        assert_eq!(metrics.unique_count(), 2);
    }
}
