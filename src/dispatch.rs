//! Global FIFO dispatcher: hands out rate slots across the pool in arrival order,
//! waiting on the soonest-free lane when every lane is saturated. Because the head
//! of the queue holds the fairness gate while it waits, no later request can jump
//! ahead of an earlier one.

use alloc::sync::Arc;
use core::time::Duration;
use std::time::Instant;

use crate::config::ProtocolShape;
use crate::pool::{Lane, PoolHandle};

/// A granted rate slot: which lane won, and where to send the request.
pub struct Permit {
    pub lane: Arc<Lane>,
}

impl core::ops::Deref for Permit {
    type Target = Lane;
    fn deref(&self) -> &Self::Target {
        &self.lane
    }
}

#[derive(Debug)]
pub struct Dispatcher {
    pool: PoolHandle,
    /// Tokio's mutex is fair, so waiters are served strictly in arrival order.
    gate: tokio::sync::Mutex<()>,
}

impl Dispatcher {
    pub fn new(pool: PoolHandle) -> Self {
        Self {
            pool,
            gate: tokio::sync::Mutex::new(()),
        }
    }

    /// Acquire any rate slot, blocking until one is available. Convenience for
    /// callers that don't care which provider or lane serves them.
    ///
    /// # Panics
    ///
    /// Panics if the pool contains no eligible lanes.
    pub async fn acquire(&self) -> Permit {
        self.acquire_internal(None, None, None, None)
            .await
            .expect("acquire on a non-empty pool")
    }

    /// Acquire a slot on a lane matching `provider` (any provider if `None`).
    /// Blocks while eligible lanes are saturated; returns `None`
    /// immediately when *no* eligible lane exists, so the caller can fall through to
    /// the next routing target. Fair (FIFO) via the gate; a dropped caller yields.
    pub async fn acquire_for(
        &self,
        provider: Option<&str>,
        session: Option<u64>,
        protocol: Option<ProtocolShape>,
    ) -> Option<Permit> {
        self.acquire_internal(None, provider, session, protocol)
            .await
    }

    pub async fn acquire_for_alias(
        &self,
        alias: &str,
        session: Option<u64>,
        protocol: Option<ProtocolShape>,
    ) -> Option<Permit> {
        self.acquire_internal(Some(alias), None, session, protocol)
            .await
    }

    async fn acquire_internal(
        &self,
        alias: Option<&str>,
        provider: Option<&str>,
        session: Option<u64>,
        protocol: Option<ProtocolShape>,
    ) -> Option<Permit> {
        loop {
            let fifo = self.gate.lock().await;
            let pool = self.pool.load();
            let now = Instant::now();
            let mut soonest: Option<Instant> = None;
            let mut eligible = false;

            let tiers: Vec<Vec<&Arc<Lane>>> = alias.map_or_else(
                || vec![pool.lanes().values().collect()],
                |a| {
                    pool.lanes_for_alias(a)
                        .iter()
                        .map(|t| t.iter().collect())
                        .collect()
                },
            );

            let mut best_cooldown: Option<Instant> = None;
            for tier in &tiers {
                for lane in tier {
                    if provider.is_some_and(|p| lane.provider != p)
                        || protocol.is_some_and(|w| lane.protocol.shape() != w)
                    {
                        continue;
                    }
                    eligible = true;
                    let cooldown = lane.cooldown_ends(now).unwrap_or(now);
                    best_cooldown = Some(best_cooldown.map_or(cooldown, |c| c.min(cooldown)));
                }
            }

            if !eligible {
                return None;
            }

            let threshold = best_cooldown.unwrap_or(now) + Duration::from_secs(5);

            let mut choice: Option<&Arc<Lane>> = None;
            for tier in &tiers {
                let mut candidates = Vec::new();
                for lane in tier {
                    if provider.is_some_and(|p| lane.provider != p)
                        || protocol.is_some_and(|w| lane.protocol.shape() != w)
                    {
                        continue;
                    }
                    let cooldown = lane.cooldown_ends(now).unwrap_or(now);
                    if cooldown <= threshold {
                        let load = lane.load(now);
                        if load < lane.rpm {
                            candidates.push((load, *lane));
                        } else if let Err(retry_at) = lane.try_acquire(now) {
                            soonest = Some(soonest.map_or(retry_at, |s| s.min(retry_at)));
                        }
                    }
                }

                if !candidates.is_empty() {
                    choice = session
                        .and_then(|s| {
                            use core::hash::{Hash, Hasher};
                            use std::hash::DefaultHasher;
                            candidates
                                .iter()
                                .max_by_key(|&(_, lane)| {
                                    let mut h = DefaultHasher::new();
                                    s.hash(&mut h);
                                    lane.provider.hash(&mut h);
                                    lane.key.hash(&mut h);
                                    lane.model.hash(&mut h);
                                    h.finish()
                                })
                                .map(|&(_, lane)| lane)
                        })
                        .or_else(|| {
                            candidates
                                .iter()
                                .min_by(|(a_load, a_lane), (b_load, b_lane)| {
                                    a_load.cmp(b_load).then_with(|| {
                                        (&a_lane.provider, &a_lane.key, &a_lane.model).cmp(&(
                                            &b_lane.provider,
                                            &b_lane.key,
                                            &b_lane.model,
                                        ))
                                    })
                                })
                                .map(|&(_, lane)| lane)
                        });

                    if choice.is_some() {
                        break;
                    }
                }
            }

            if let Some(lane) = choice
                && lane.try_acquire(now).is_ok()
            {
                return Some(Permit { lane: lane.clone() });
            }

            // if soonest.is_none() {
            //     soonest = best_cooldown;
            // }

            // let wait = match soonest {
            //     Some(t) => t.saturating_duration_since(Instant::now()),
            //     None => Duration::from_millis(100),
            // };
            drop(fifo);
            // tokio::time::sleep(wait).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Protocol;
    use crate::pool::LaneTierSpec;
    use crate::pool::{LaneSpec, Pool};
    use alloc::sync::Arc;

    fn spec(name: &str, rpm: usize) -> LaneSpec {
        LaneSpec {
            provider: name.into(),
            base_url: format!("http://{name}.test"),
            key: format!("{name}-key"),
            model: format!("models/{name}-fav"),
            rpm,
            protocol: Protocol::default(),
            no_v1: false,
        }
    }

    fn specs_map(specs: Vec<LaneSpec>) -> std::collections::HashMap<String, Vec<LaneTierSpec>> {
        std::collections::HashMap::from([("default".into(), vec![specs])])
    }

    fn handle(pool: Pool) -> PoolHandle {
        Arc::new(arc_swap::ArcSwap::from_pointee(pool))
    }

    #[tokio::test]
    async fn grants_immediately_and_spreads_across_lanes() {
        let pool = Pool::with_window(
            specs_map(vec![spec("a", 1), spec("b", 1)]),
            Duration::from_millis(300),
        );
        let d = Dispatcher::new(handle(pool));
        let t0 = Instant::now();
        let p1 = d.acquire().await;
        let p2 = d.acquire().await;
        assert!(
            t0.elapsed() < Duration::from_millis(100),
            "both should be immediate"
        );
        assert_ne!(p1.key, p2.key, "second should spill to the other lane");
    }

    #[tokio::test]
    async fn affinity_pins_a_session_to_one_lane_then_spills_when_full() {
        let pool = Pool::with_window(
            specs_map(vec![spec("a", 2), spec("b", 2)]),
            Duration::from_secs(60),
        );
        let d = Dispatcher::new(handle(pool));
        let s = Some(0xBEEFu64);
        let first = d
            .acquire_for_alias("default", s, None)
            .await
            .unwrap()
            .key
            .clone();
        let second = d
            .acquire_for_alias("default", s, None)
            .await
            .unwrap()
            .key
            .clone();
        assert_eq!(first, second, "a session should stay on its own lane");
        // That lane is now at its rpm of 2, so the third has to spill.
        let third = d
            .acquire_for_alias("default", s, None)
            .await
            .unwrap()
            .key
            .clone();
        assert_ne!(third, first, "a full affinity lane must spill, not block");
    }

    #[tokio::test]
    async fn spillover_spreads_across_lanes_instead_of_filling_the_first() {
        // Both lanes have room throughout, so a first-fit scan would put every
        // request on lane 0 and leave key 1 idle. Least-loaded alternates.
        let pool = Pool::with_window(
            specs_map(vec![spec("a", 3), spec("b", 3)]),
            Duration::from_secs(60),
        );
        let d = Dispatcher::new(handle(pool));
        let mut on_lane = std::collections::HashMap::new();
        for _ in 0..4 {
            *on_lane.entry(d.acquire().await.key.clone()).or_insert(0) += 1;
        }
        assert_eq!(on_lane.values().sum::<usize>(), 4);
        assert!(on_lane.values().all(|&v| v > 0), "load should spread");
    }

    #[tokio::test]
    async fn a_benched_lane_is_skipped_for_a_healthy_one() {
        let pool = Pool::with_window(
            specs_map(vec![spec("a", 40), spec("b", 40)]),
            Duration::from_secs(60),
        );
        let b_key = {
            let lanes: Vec<_> = pool.lanes().values().collect();
            lanes[0].bench(Instant::now() + Duration::from_secs(30));
            lanes[1].key.clone()
        };
        let d = Dispatcher::new(handle(pool));
        for _ in 0..3 {
            assert_eq!(
                d.acquire().await.key,
                b_key,
                "a lane the provider told us to back off from must be routed around"
            );
        }
    }

    #[tokio::test]
    async fn a_short_bench_within_the_threshold_remains_eligible() {
        let pool = Pool::with_window(specs_map(vec![spec("a", 40)]), Duration::from_secs(60));
        pool.lanes()
            .values()
            .next()
            .unwrap()
            .bench(Instant::now() + Duration::from_millis(200));
        let d = Dispatcher::new(handle(pool));
        let t0 = Instant::now();

        assert!(d.acquire().await.key.contains("a-key"));
        assert!(
            t0.elapsed() < Duration::from_millis(100),
            "a short bench inside the dispatcher threshold is not a hard exclusion"
        );
    }

    #[tokio::test]
    async fn paces_when_saturated() {
        let pool = Pool::with_window(specs_map(vec![spec("a", 1)]), Duration::from_millis(300));
        let d = Dispatcher::new(handle(pool));
        let t0 = Instant::now();
        let _p1 = d.acquire().await; // immediate
        let _p2 = d.acquire().await; // must wait ~window for the lane to free
        assert!(
            t0.elapsed() >= Duration::from_millis(250),
            "second grant should be paced by the window"
        );
    }
}
