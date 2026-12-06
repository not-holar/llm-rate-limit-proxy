//! Provider-aware key pool. One "lane" per enabled API key across all configured
//! providers, each governed by an exact sliding-window limiter: N requests per
//! rolling window, matching a real provider's limiter rather than a burstable
//! token bucket.

use alloc::collections::VecDeque;
use alloc::sync::Arc;
use arc_swap::ArcSwap;
use core::fmt::Display;
use core::hash::{Hash, Hasher};
use core::time::Duration;
use std::collections::HashMap;
use std::hash::DefaultHasher;
use std::sync::Mutex;
use std::time::Instant;

use crate::config::{Protocol, StoredConfig};

/// A provider's real per-key rate window; requests are limited per this span.
pub const PROVIDER_WINDOW: Duration = Duration::from_secs(60);

/// Slack added to the enforcement window so a boundary-timed request can't land
/// inside the provider's real window after forwarding latency or clock skew.
pub const JITTER_MARGIN: Duration = Duration::from_secs(1);

/// Exact "N requests per rolling `window`" limiter. Time is injected so behavior
/// is deterministically testable without real waiting.
#[derive(Debug, Clone)]
pub struct SlidingWindow {
    limit: usize,
    window: Duration,
    hits: VecDeque<Instant>,
}

impl SlidingWindow {
    #[must_use]
    pub fn new(limit: usize, window: Duration) -> Self {
        Self {
            limit,
            window,
            hits: VecDeque::new(),
        }
    }

    fn prune(&mut self, now: Instant) {
        let cutoff = now.checked_sub(self.window);
        while let Some(&front) = self.hits.front() {
            match cutoff {
                Some(c) if front <= c => {
                    self.hits.pop_front();
                }
                _ => break,
            }
        }
    }

    /// Hits still inside the window — how much of this key's budget is spent.
    #[must_use]
    pub fn load(&self, now: Instant) -> usize {
        let cutoff = now.checked_sub(self.window);
        match cutoff {
            Some(c) => self.hits.iter().filter(|&&t| t > c).count(),
            None => self.hits.len(),
        }
    }

    /// Grant a slot at `now`, or report when the next slot frees.
    /// `Ok(())` records a hit and grants; `Err(retry_at)` means saturated.
    ///
    /// # Errors
    ///
    /// Returns `Err(retry_at)` when the window is saturated, indicating the
    /// earliest [`Instant`] at which the next slot will become available.
    pub fn try_acquire(&mut self, now: Instant) -> Result<(), Instant> {
        self.prune(now);
        if self.hits.len() < self.limit {
            self.hits.push_back(now);
            Ok(())
        } else {
            // The oldest hit leaves the window at oldest + window; a slot frees then.
            match self.hits.front() {
                Some(&oldest) => Err(oldest + self.window),
                None => Err(now + self.window), // limit == 0: never grants
            }
        }
    }
}
/// A smaller subset of [`Lane`]. For comparing, hashing, etc.
#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub struct LaneSkeleton {
    pub base_url: String,
    pub key: String,
    pub model: String,
    pub protocol: Protocol,
    pub no_v1: bool,
}

impl From<&Lane> for LaneSkeleton {
    fn from(lane: &Lane) -> Self {
        LaneSkeleton {
            base_url: lane.base_url.clone(),
            key: lane.key.clone(),
            model: lane.model.clone(),
            protocol: lane.protocol,
            no_v1: lane.no_v1.to_owned(),
        }
    }
}

impl From<&Arc<Lane>> for LaneSkeleton {
    fn from(lane: &Arc<Lane>) -> Self {
        LaneSkeleton {
            base_url: lane.base_url.clone(),
            key: lane.key.clone(),
            model: lane.model.clone(),
            protocol: lane.protocol,
            no_v1: lane.no_v1.to_owned(),
        }
    }
}

impl Display for LaneSkeleton {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "{:?}, \"{}\" with Key …{} on \"{}\"{}",
            self.protocol,
            self.model,
            key_to_string_censored(&self.key),
            self.base_url,
            if self.no_v1 { " (no /v1/)" } else { "" }
        )
    }
}

/// One upstream lane: a model on an API key on a provider, with its own limiter.
#[derive(Debug)]
pub struct Lane {
    pub provider: String,
    pub base_url: String,
    pub key: String,
    pub model: String,
    pub rpm: usize,
    pub protocol: Protocol,
    pub no_v1: bool,
    limiter: ArcSwap<SlidingWindow>,
    cooldown_until: Mutex<Option<Instant>>,
}

impl Lane {
    fn new(spec: LaneSpec, window: Duration) -> Self {
        Self {
            limiter: ArcSwap::from_pointee(SlidingWindow::new(spec.rpm, window)),
            cooldown_until: Mutex::new(None),
            model: spec.model,
            provider: spec.provider,
            base_url: spec.base_url,
            key: spec.key,
            rpm: spec.rpm,
            protocol: spec.protocol,
            no_v1: spec.no_v1,
        }
    }

    /// Take this lane out of rotation until `until`. A key that just answered 429
    /// or 5xx will answer the same way to the next request, so the rebuff has to
    /// be remembered by the pool rather than only by the request that found it.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    pub fn bench(&self, until: Instant) {
        let mut saved_cooldown = self.cooldown_until.lock().unwrap();
        // Never shorten a bench already in force: concurrent failures on the same
        // lane must not let a smaller backoff cancel a larger one.
        *saved_cooldown = Some(saved_cooldown.map_or(until, |current| current.max(until)));
    }

    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    #[must_use]
    pub fn is_benched(&self, now: Instant) -> bool {
        self.cooldown_until
            .lock()
            .unwrap()
            .is_some_and(|until| until > now)
    }

    /// When this lane's cooldown ends, if it is benched right now.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    #[must_use]
    pub fn cooldown_ends(&self, now: Instant) -> Option<Instant> {
        self.cooldown_until
            .lock()
            .unwrap()
            .filter(|&until| until > now)
    }

    /// Try to acquire a rate-limit slot on this lane at `now`.
    ///
    /// # Errors
    ///
    /// Returns `Err(retry_at)` when this lane's window is saturated.
    pub fn try_acquire(&self, now: Instant) -> Result<(), Instant> {
        let mut outcome = Ok(());
        self.limiter.rcu(|old| {
            let mut next = (**old).clone();
            outcome = next.try_acquire(now);
            next
        });
        outcome
    }

    /// Spent budget in the current window, for picking the least-loaded lane.
    #[must_use]
    pub fn load(&self, now: Instant) -> usize {
        self.limiter.load().load(now)
    }

    /// Adopt another lane's spent budget and cooldown. Only the hits are copied,
    /// not the limit, so a key whose rpm was just lowered is held to the new
    /// figure immediately rather than from the next window.
    fn carry_from(&self, old: &Lane) {
        let old_limiter = old.limiter.load();
        self.limiter.rcu(|current| {
            let mut next = (**current).clone();
            next.hits.clone_from(&old_limiter.hits);
            next
        });
        *self.cooldown_until.lock().unwrap() = *old.cooldown_until.lock().unwrap();
    }

    pub fn to_string_brief(&self) -> String {
        format!(
            "\"{}\" with Key …{} on \"{}\"",
            self.model,
            key_to_string_censored(&self.key),
            self.provider
        )
    }
}

#[must_use]
pub fn key_to_string_censored(key: &str) -> &str {
    key.char_indices()
        .nth_back(3)
        .map_or(key, |(i, _)| &key[i..])
}

#[derive(Clone, Debug, PartialEq)]
pub struct LaneSpec {
    pub provider: String,
    pub base_url: String,
    pub key: String,
    pub model: String,
    pub rpm: usize,
    pub protocol: Protocol,
    pub no_v1: bool,
}

pub type LaneTierSpec = Vec<LaneSpec>;

/// Group every enabled, non-zero-rpm alias target model across all matching provider-key combinations into lane specs, keyed by alias name and grouped by target tier.
#[must_use]
pub fn lane_specs(sc: &StoredConfig) -> HashMap<String, Vec<LaneTierSpec>> {
    sc.aliases
        .iter()
        .map(|alias| {
            (
                alias.name.clone(),
                alias
                    .targets
                    .iter()
                    .filter_map(|target| {
                        sc.providers
                            .iter()
                            .find(|p| p.name == target.provider)
                            .map(|provider| {
                                provider
                                    .keys
                                    .iter()
                                    .filter(|k| k.enabled && k.rpm > 0)
                                    .map(|key| LaneSpec {
                                        provider: provider.name.clone(),
                                        base_url: provider.base_url.clone(),
                                        key: key.key.clone(),
                                        model: target.model.clone(),
                                        rpm: key.rpm,
                                        protocol: provider.protocol,
                                        no_v1: provider.no_v1,
                                    })
                                    .collect::<LaneTierSpec>()
                            })
                            .filter(|specs| !specs.is_empty())
                    })
                    .collect(),
            )
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub struct ModelKeyProvider {
    pub model: String,
    pub key: String,
    pub provider: String,
}

impl From<&LaneSpec> for ModelKeyProvider {
    fn from(spec: &LaneSpec) -> Self {
        Self {
            model: spec.model.clone(),
            key: spec.key.clone(),
            provider: spec.provider.clone(),
        }
    }
}

impl From<&Lane> for ModelKeyProvider {
    fn from(lane: &Lane) -> Self {
        Self {
            model: lane.model.clone(),
            key: lane.key.clone(),
            provider: lane.provider.clone(),
        }
    }
}

pub type LaneTier = Vec<Arc<Lane>>;

#[derive(Debug)]
pub struct Pool {
    lanes_by_alias: HashMap<String, Vec<LaneTier>>,
    all_lanes: HashMap<ModelKeyProvider, Arc<Lane>>,
    window: Duration,
}

impl Pool {
    #[must_use]
    pub fn new(specs: HashMap<String, Vec<LaneTierSpec>>) -> Self {
        Self::for_provider_window(specs, PROVIDER_WINDOW)
    }

    /// Build lanes that enforce over the provider window *plus* the jitter margin,
    /// keeping the proxy strictly under the provider's real per-key limit.
    #[must_use]
    pub fn for_provider_window(
        specs: HashMap<String, Vec<LaneTierSpec>>,
        provider_window: Duration,
    ) -> Self {
        Self::with_window(specs, provider_window + JITTER_MARGIN)
    }

    /// Build with an exact enforcement window (no margin) — tests use this to
    /// exercise pacing without waiting a real minute.
    #[must_use]
    pub fn with_window(specs: HashMap<String, Vec<LaneTierSpec>>, window: Duration) -> Self {
        let mut all_lanes: HashMap<ModelKeyProvider, Arc<Lane>> = HashMap::new();
        let mut lanes_by_alias = HashMap::with_capacity(specs.len());

        for (alias_name, alias_tiers) in specs {
            let mut tiers = Vec::with_capacity(alias_tiers.len());
            for tier_specs in alias_tiers {
                let mut lanes = Vec::with_capacity(tier_specs.len());
                for spec in tier_specs {
                    let key = ModelKeyProvider::from(&spec);
                    let lane = all_lanes
                        .entry(key)
                        .or_insert_with(|| Arc::new(Lane::new(spec, window)))
                        .clone();
                    lanes.push(lane);
                }
                tiers.push(lanes);
            }
            lanes_by_alias.insert(alias_name, tiers);
        }

        Self {
            lanes_by_alias,
            all_lanes,
            window,
        }
    }

    /// Build a replacement pool, carrying each kept key's spent budget and
    /// cooldown across the swap.
    ///
    /// Without this a settings save hands every key a fresh window, and the
    /// requests immediately after it exceed the provider's limit — which is
    /// precisely when someone is editing settings, because they are at capacity
    /// and adding keys. A key is matched by provider and secret, so renaming or
    /// reordering keeps its state and a genuinely new key starts clean.
    #[must_use]
    pub fn rebuild(&self, specs: HashMap<String, Vec<LaneTierSpec>>) -> Self {
        let mut all_lanes: HashMap<ModelKeyProvider, Arc<Lane>> = HashMap::new();
        let mut lanes_by_alias = HashMap::with_capacity(specs.len());

        for (alias_name, alias_tiers) in specs {
            let mut tiers = Vec::with_capacity(alias_tiers.len());
            for tier_specs in alias_tiers {
                let mut lanes = Vec::with_capacity(tier_specs.len());
                for spec in tier_specs {
                    let key = ModelKeyProvider::from(&spec);
                    let lane = all_lanes
                        .entry(key.clone())
                        .or_insert_with(|| {
                            let new_lane = Lane::new(spec, self.window);
                            if let Some(old) = self.all_lanes.get(&key).or_else(|| {
                                self.all_lanes.values().find(|l| {
                                    l.provider == new_lane.provider && l.key == new_lane.key
                                })
                            }) {
                                new_lane.carry_from(old);
                            }
                            Arc::new(new_lane)
                        })
                        .clone();
                    lanes.push(lane);
                }
                tiers.push(lanes);
            }
            lanes_by_alias.insert(alias_name, tiers);
        }

        Self {
            lanes_by_alias,
            all_lanes,
            window: self.window,
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.all_lanes.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.all_lanes.is_empty()
    }

    /// Aggregate requests-per-minute the whole pool can sustain.
    #[must_use]
    pub fn capacity_rpm(&self) -> usize {
        self.all_lanes.values().map(|l| l.rpm).sum()
    }

    #[must_use]
    pub fn rpms(&self) -> Vec<usize> {
        self.all_lanes.values().map(|l| l.rpm).collect()
    }

    #[must_use]
    pub fn lanes(&self) -> &HashMap<ModelKeyProvider, Arc<Lane>> {
        &self.all_lanes
    }

    #[must_use]
    pub fn lanes_for_alias(&self, alias: &str) -> &[LaneTier] {
        self.lanes_by_alias.get(alias).map_or(&[], Vec::as_slice)
    }

    /// Sticky-lane hint: rendezvous (highest-random-weight) hash, so the lane
    /// maximizing `hash(session, lane identity)` wins. Pinning a conversation to
    /// one key keeps any upstream prefix cache warm across its turns.
    ///
    /// Weighting by the lane's *identity* rather than its index is what makes
    /// this survive pool changes: reordering lanes moves nothing, and adding or
    /// removing a key relocates only that key's share of conversations. Plain
    /// `hash % lanes` would remap nearly every conversation on any size change
    /// and dump every warm cache at once.
    ///
    /// Purely an optimization — correctness never depends on which key serves a
    /// request, so callers are free to spill elsewhere when this lane is full.
    #[must_use]
    pub fn affinity_lane(&self, session: u64) -> Option<&Arc<Lane>> {
        Self::affinity_among_lanes(session, self.all_lanes.values())
    }

    /// Affinity restricted to `candidates`. Routing may narrow the eligible set
    /// to one provider or exclude lanes that already failed this request, and a
    /// conversation should stick within whatever set actually remains rather
    /// than losing its lane entirely.
    pub fn affinity_among<'a>(
        session: u64,
        candidates: impl Iterator<Item = (usize, &'a Arc<Lane>)>,
    ) -> Option<usize> {
        candidates
            .max_by_key(|&(_, lane)| {
                let mut h = DefaultHasher::new();
                session.hash(&mut h);
                lane.provider.hash(&mut h);
                lane.key.hash(&mut h);
                lane.model.hash(&mut h);
                h.finish()
            })
            .map(|(i, _)| i)
    }

    fn affinity_among_lanes<'a>(
        session: u64,
        candidates: impl Iterator<Item = &'a Arc<Lane>>,
    ) -> Option<&'a Arc<Lane>> {
        candidates.max_by_key(|lane| {
            let mut h = DefaultHasher::new();
            session.hash(&mut h);
            lane.provider.hash(&mut h);
            lane.key.hash(&mut h);
            lane.model.hash(&mut h);
            h.finish()
        })
    }
}

/// A hot-swappable pool handle: settings can replace the pool without a restart.
pub type PoolHandle = alloc::sync::Arc<arc_swap::ArcSwap<Pool>>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_allows_limit_then_blocks_then_recovers() {
        let base = Instant::now();
        let mut w = SlidingWindow::new(2, Duration::from_secs(60));
        assert!(w.try_acquire(base).is_ok());
        assert!(w.try_acquire(base + Duration::from_secs(1)).is_ok());
        let blocked = w.try_acquire(base + Duration::from_secs(2));
        assert_eq!(blocked.unwrap_err(), base + Duration::from_secs(60));
        assert!(w.try_acquire(base + Duration::from_secs(61)).is_ok());
    }

    #[test]
    fn window_zero_limit_never_grants() {
        let mut w = SlidingWindow::new(0, Duration::from_secs(60));
        assert!(w.try_acquire(Instant::now()).is_err());
    }

    // fn provider(name: &str, rpm: usize, enabled: bool) -> Provider {
    //     Provider {
    //         name: name.into(),
    //         base_url: format!("http://{name}.test"),
    //         protocol: Protocol::default(),
    //         keys: vec![ProviderKey {
    //             key: format!("{name}-key"),
    //             enabled,
    //             rpm,
    //             owner: "admin".into(),
    //         }],
    //         no_v1: false,
    //     }
    // }

    /*
    #[test]
    fn pool_flattens_enabled_keys_across_providers() {
        let sc = StoredConfig {
            providers: vec![
                provider("nim", 40, true),
                provider("groq", 20, true),
                provider("off", 30, false),
            ],
            ..Default::default()
        };
        let pool = Pool::new(lane_specs(&sc));
        assert_eq!(pool.len(), 2);
        assert_eq!(pool.capacity_rpm(), 60);
        assert_eq!(pool.rpms(), vec![40, 20]);
    }

    #[tokio::test]
    async fn pool_lane_carries_provider_routing() {
        let sc = StoredConfig {
            providers: vec![provider("nim", 40, true)],
            ..Default::default()
        };
        let pool = Pool::new(lane_specs(&sc));
        let lane = &pool.lanes()[0];
        assert_eq!(lane.base_url, "http://nim.test");
        assert_eq!(lane.key, "nim-key");
        assert!(lane.try_acquire(Instant::now()).await.is_ok());
    }
    */

    fn specs(n: usize) -> HashMap<String, Vec<LaneTierSpec>> {
        let mut map = HashMap::new();
        let specs = (0..n)
            .map(|i| {
                vec![LaneSpec {
                    provider: "nim".into(),
                    base_url: "http://nim.test".into(),
                    key: format!("key-{i}"),
                    model: format!("models/{i}"),
                    rpm: 40,
                    protocol: Protocol::default(),
                    no_v1: false,
                }]
            })
            .collect();
        map.insert("default".into(), specs);
        map
    }

    fn key_for(pool: &Pool, session: u64) -> String {
        pool.affinity_lane(session).unwrap().key.clone()
    }

    #[test]
    fn affinity_is_stable_for_the_same_session() {
        let pool = Pool::new(specs(5));
        let first = pool.affinity_lane(0x00C0_FFEE).unwrap().key.clone();
        for _ in 0..10 {
            assert_eq!(pool.affinity_lane(0x00C0_FFEE).unwrap().key, first);
        }
    }

    #[test]
    fn affinity_spreads_sessions_over_every_lane() {
        let pool = Pool::new(specs(4));
        let mut hit = std::collections::HashSet::new();
        for s in 0..500u64 {
            hit.insert(pool.affinity_lane(s).unwrap().key.clone());
        }
        assert_eq!(hit.len(), 4, "every lane should attract some sessions");
    }

    #[test]
    fn affinity_on_an_empty_pool_is_none() {
        assert!(Pool::new(HashMap::new()).affinity_lane(1).is_none());
    }

    /// The reason for rendezvous hashing over `hash % lanes`: adding a key must
    /// relocate only the new lane's share of conversations, not nearly all of
    /// them. Modulo would move ~5/6 here and dump every warm prefix cache at once.
    #[test]
    fn growing_the_pool_relocates_only_the_new_lanes_share() {
        let before = Pool::new(specs(5));
        let after = Pool::new(specs(6));
        let moved = (0..1200u64)
            .filter(|&s| key_for(&before, s) != key_for(&after, s))
            .count();
        assert!(
            moved < 300,
            "relocated {moved}/1200 sessions; expected ~1/6 (200)"
        );
    }

    #[test]
    fn a_benched_lane_is_out_of_rotation_until_its_cooldown_expires() {
        let pool = Pool::new(specs(1));
        let lane = &pool.lanes_for_alias("default")[0][0];
        let now = Instant::now();
        lane.bench(now + Duration::from_secs(5));
        assert!(lane.is_benched(now));
        assert!(!lane.is_benched(now + Duration::from_secs(6)));
    }

    /// Two requests can discover the same sick key at once. The shorter of their
    /// two backoffs must not cancel the longer one already in force.
    #[test]
    fn benching_a_lane_again_never_shortens_its_cooldown() {
        let pool = Pool::new(specs(1));
        let lane = &pool.lanes_for_alias("default")[0][0];
        let now = Instant::now();
        lane.bench(now + Duration::from_secs(30));
        lane.bench(now + Duration::from_secs(2));
        assert!(lane.is_benched(now + Duration::from_secs(10)));
    }

    /// A settings save must not hand every key a fresh rate window. Without
    /// carryover, editing anything at all lets the very next requests exceed the
    /// provider's limit — and editing settings is exactly what someone does while
    /// they are already at capacity and trying to add keys.
    #[test]
    fn a_rebuilt_pool_keeps_each_kept_keys_spent_budget() {
        let pool = Pool::with_window(specs(2), Duration::from_secs(60));
        let now = Instant::now();
        for _ in 0..3 {
            assert!(
                pool.lanes_for_alias("default")[0][0]
                    .try_acquire(now)
                    .is_ok()
            );
        }
        assert_eq!(pool.lanes_for_alias("default")[0][0].load(now), 3);

        let rebuilt = pool.rebuild(specs(2));
        assert_eq!(
            rebuilt.lanes_for_alias("default")[0][0].load(now),
            3,
            "the spent budget must survive the swap"
        );
        assert_eq!(
            rebuilt.lanes_for_alias("default")[1][0].load(now),
            0,
            "an untouched key is unaffected"
        );
    }

    #[test]
    fn a_rebuilt_pool_keeps_a_benched_lane_benched() {
        let pool = Pool::with_window(specs(1), Duration::from_secs(60));
        let now = Instant::now();
        pool.lanes_for_alias("default")[0][0].bench(now + Duration::from_secs(30));
        assert!(pool.rebuild(specs(1)).lanes_for_alias("default")[0][0].is_benched(now));
    }

    #[test]
    fn a_newly_added_key_starts_with_a_clean_window() {
        let pool = Pool::with_window(specs(1), Duration::from_secs(60));
        let now = Instant::now();
        assert!(
            pool.lanes_for_alias("default")[0][0]
                .try_acquire(now)
                .is_ok()
        );
        let grown = pool.rebuild(specs(2));
        assert_eq!(
            grown.lanes_for_alias("default")[0][0].load(now),
            1,
            "the existing key carries over"
        );
        assert_eq!(
            grown.lanes_for_alias("default")[1][0].load(now),
            0,
            "the new key is fresh"
        );
    }

    /// Affinity is keyed on lane identity, not lane index, so a pool rebuild that
    /// reorders lanes (disabling a key, adding a provider) keeps every
    /// conversation on the key it was already warm on.
    #[test]
    fn reordering_lanes_relocates_nothing() {
        let pool = Pool::new(specs(4));
        let mut reordered_specs = specs(4);
        if let Some(v) = reordered_specs.get_mut("default") {
            v.reverse();
        }
        let shuffled = Pool::new(reordered_specs);
        for s in 0..300u64 {
            assert_eq!(
                key_for(&pool, s),
                key_for(&shuffled, s),
                "session {s} moved when only lane order changed"
            );
        }
    }

    #[test]
    fn lanes_for_alias_preserves_config_priority_and_shares_identical_lanes() {
        use crate::config::{Alias, AliasTarget, Provider, ProviderKey};

        let sc = StoredConfig {
            providers: vec![
                Provider {
                    name: "p1".into(),
                    base_url: "http://p1.test".into(),
                    protocol: Protocol::default(),
                    keys: vec![
                        ProviderKey {
                            key: "p1-k1".into(),
                            enabled: true,
                            rpm: 10,
                            owner: "admin".into(),
                        },
                        ProviderKey {
                            key: "p1-k2".into(),
                            enabled: true,
                            rpm: 20,
                            owner: "admin".into(),
                        },
                    ],
                    no_v1: false,
                },
                Provider {
                    name: "p2".into(),
                    base_url: "http://p2.test".into(),
                    protocol: Protocol::default(),
                    keys: vec![ProviderKey {
                        key: "p2-k1".into(),
                        enabled: true,
                        rpm: 30,
                        owner: "admin".into(),
                    }],
                    no_v1: false,
                },
            ],
            aliases: vec![
                Alias {
                    name: "primary".into(),
                    targets: vec![
                        AliasTarget {
                            provider: "p2".into(),
                            model: "m2".into(),
                        },
                        AliasTarget {
                            provider: "p1".into(),
                            model: "m1".into(),
                        },
                    ],
                },
                Alias {
                    name: "secondary".into(),
                    targets: vec![AliasTarget {
                        provider: "p1".into(),
                        model: "m1".into(),
                    }],
                },
            ],
            ..Default::default()
        };

        let pool = Pool::new(lane_specs(&sc));
        assert_eq!(pool.len(), 3);

        let primary = pool.lanes_for_alias("primary");
        assert_eq!(primary.len(), 2);
        assert_eq!(primary[0][0].key, "p2-k1");
        assert_eq!(primary[1][0].key, "p1-k1");
        assert_eq!(primary[1][1].key, "p1-k2");

        let secondary = pool.lanes_for_alias("secondary");
        assert_eq!(secondary.len(), 1);
        assert!(Arc::ptr_eq(&primary[1][0], &secondary[0][0]));
        assert!(Arc::ptr_eq(&primary[1][1], &secondary[0][1]));
    }
}
