//! Metrics history: periodic snapshots of the cumulative request total, persisted
//! to a JSONL file so range views survive restarts. Snapshots older than the
//! retention window are pruned on each append.

use core::sync::atomic::{AtomicU64, Ordering};
use std::path::PathBuf;
use tokio::sync::RwLock;

use serde::{Deserialize, Serialize};

/// Default seconds between snapshots (5 minutes). Overridable for tests.
pub const SAMPLE_SECS: u64 = 300;

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct Snapshot {
    /// Unix seconds.
    pub t: u64,
    /// Cumulative request count at that time.
    pub total: u64,
}

#[derive(Debug)]
pub struct History {
    path: Option<PathBuf>,
    /// Atomic so a settings change takes effect on the next snapshot. Every
    /// other setting applies live; this one silently needed a restart, which is
    /// worse than not being settable at all.
    retention_secs: AtomicU64,
    snapshots: RwLock<Vec<Snapshot>>,
}

impl History {
    /// Load prior snapshots from `path` (if any) and set retention (`0` days = keep
    /// forever).
    #[must_use]
    pub fn load(path: Option<PathBuf>, retention_days: u32) -> Self {
        let retention_secs = if retention_days == 0 {
            u64::MAX
        } else {
            u64::from(retention_days) * 86_400
        };
        let mut snapshots = Vec::new();
        if let Some(p) = &path
            && let Ok(content) = std::fs::read_to_string(p)
        {
            for line in content.lines() {
                if let Ok(s) = serde_json::from_str::<Snapshot>(line) {
                    snapshots.push(s);
                }
            }
        }
        History {
            path,
            retention_secs: AtomicU64::new(retention_secs),
            snapshots: RwLock::new(snapshots),
        }
    }

    /// Change the retention window at runtime. Takes effect on the next append,
    /// which also prunes anything the new, shorter window excludes.
    pub fn set_retention_days(&self, days: u32) {
        let secs = if days == 0 {
            u64::MAX
        } else {
            u64::from(days) * 86_400
        };
        self.retention_secs.store(secs, Ordering::Relaxed);
    }

    /// Append a snapshot, prune expired ones, and persist. Retention keeps the file
    /// small (≈8.6k lines at 30 days × 5-min), so a full rewrite each tick is cheap.
    pub async fn append(&self, t: u64, total: u64) {
        let serialized = {
            let mut snaps = self.snapshots.write().await;
            snaps.push(Snapshot { t, total });
            let cutoff = t.saturating_sub(self.retention_secs.load(Ordering::Relaxed));
            snaps.retain(|s| s.t >= cutoff);
            self.path.as_ref().map(|_| {
                let mut out = String::new();
                for s in snaps.iter() {
                    if let Ok(line) = serde_json::to_string(s) {
                        out.push_str(&line);
                        out.push('\n');
                    }
                }
                out
            })
        };
        if let (Some(p), Some(out)) = (&self.path, serialized) {
            let _ = std::fs::write(p, out);
        }
    }

    /// Snapshots within `[from, to]`, downsampled to at most `max` points.
    pub async fn range(&self, from: u64, to: u64, max: usize) -> Vec<Snapshot> {
        let snaps = self.snapshots.read().await;
        let filtered: Vec<Snapshot> = snaps
            .iter()
            .copied()
            .filter(|s| s.t >= from && s.t <= to)
            .collect();
        downsample(filtered, max)
    }
}

fn downsample(v: Vec<Snapshot>, max: usize) -> Vec<Snapshot> {
    if max == 0 || v.len() <= max {
        return v;
    }
    let step = (v.len() / max).max(1);
    v.into_iter().step_by(step).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn append_range_roundtrips() {
        let h = History::load(None, 30);
        h.append(100, 5).await;
        h.append(200, 9).await;
        let all = h.range(0, 1000, 100).await;
        assert_eq!(all.len(), 2);
        assert_eq!(all[1].total, 9);
        // Range filtering.
        assert_eq!(h.range(150, 1000, 100).await.len(), 1);
    }

    /// Retention is offered as a live setting, so it has to behave like one.
    #[tokio::test]
    async fn shortening_retention_prunes_on_the_next_append() {
        let h = History::load(None, 0); // keep forever
        h.append(1_000, 1).await;
        h.append(200_000, 2).await;
        assert_eq!(h.range(0, u64::MAX, 100).await.len(), 2);

        h.set_retention_days(1); // 86400s
        h.append(200_001, 3).await;
        let kept = h.range(0, u64::MAX, 100).await;
        assert_eq!(kept.len(), 2, "the 1_000s snapshot is now out of window");
        assert_eq!(kept[0].t, 200_000);
    }

    #[tokio::test]
    async fn prunes_beyond_retention() {
        let h = History::load(None, 1); // 1 day = 86400s
        h.append(1_000, 1).await;
        h.append(1_000 + 200_000, 2).await; // 200k s later — first is now expired
        let all = h.range(0, u64::MAX, 100).await;
        assert_eq!(all.len(), 1, "old snapshot should have been pruned");
        assert_eq!(all[0].total, 2);
    }

    #[tokio::test]
    async fn persists_and_reloads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.jsonl");
        {
            let h = History::load(Some(path.clone()), 30);
            h.append(10, 1).await;
            h.append(20, 4).await;
        }
        let reloaded = History::load(Some(path), 30);
        assert_eq!(reloaded.range(0, 1000, 100).await.len(), 2);
    }

    #[tokio::test]
    async fn downsamples_to_max() {
        let h = History::load(None, 0);
        for i in 0..1000 {
            h.append(i, i).await;
        }
        assert!(h.range(0, u64::MAX, 50).await.len() <= 50);
    }
}
