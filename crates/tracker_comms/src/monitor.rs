use std::{collections::HashMap, net::SocketAddr, time::Duration};

use parking_lot::Mutex;
use serde_derive::Serialize;
use tokio::{sync::watch, time::Instant};
use url::Url;

const MAX_RESUME_PEERS: usize = 64;

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct TrackerStats {
    pub pending: usize,
    pub with_peers: usize,
    pub empty: usize,
    pub failed: usize,
}

struct Outcome {
    received: Instant,
    interval: Duration,
    minimum: Duration,
    tracker_floor: Duration,
    peers: Option<Vec<SocketAddr>>,
    refreshed: bool,
    failures: u32,
}

#[derive(Default)]
pub struct TrackerMonitor {
    outcomes: Mutex<HashMap<Url, Option<Outcome>>>,
    demand: watch::Sender<Option<(u64, u64)>>,
}

impl TrackerMonitor {
    pub fn request_discovery(&self, progress: u64, fetched: u64) {
        self.demand.send_if_modified(|value| {
            let next = Some((progress, fetched));
            if *value == next {
                return false;
            }
            *value = next;
            true
        });
    }

    pub fn cancel_discovery(&self) {
        self.demand.send_if_modified(|value| value.take().is_some());
    }

    pub fn discovery_requested(&self) -> bool {
        self.demand.borrow().is_some()
    }

    pub(crate) fn start<'a>(&self, urls: impl Iterator<Item = &'a Url>) {
        let mut outcomes = self.outcomes.lock();
        *outcomes = urls
            .map(|url| (url.clone(), outcomes.remove(url).flatten()))
            .collect();
    }

    pub(crate) fn failures(&self, url: &Url) -> u32 {
        self.outcomes
            .lock()
            .get(url)
            .and_then(Option::as_ref)
            .map_or(0, |o| o.failures)
    }

    pub(crate) fn failed(&self, url: &Url, interval: Duration, minimum: Duration) {
        if let Some(slot) = self.outcomes.lock().get_mut(url) {
            let previous = slot.as_ref();
            let tracker_floor = previous.map_or(Duration::ZERO, |o| o.tracker_floor);
            *slot = Some(Outcome {
                received: Instant::now(),
                interval: interval.max(tracker_floor),
                minimum: minimum.max(tracker_floor),
                tracker_floor,
                peers: None,
                failures: previous.map_or(1, |o| o.failures.saturating_add(1)),
                refreshed: previous.is_some_and(|o| o.refreshed),
            });
        }
    }

    pub(crate) fn accepted_udp(
        &self,
        url: &Url,
        round: Instant,
        interval: Duration,
        peers: &[SocketAddr],
    ) {
        let mut outcomes = self.outcomes.lock();
        let Some(slot) = outcomes.get_mut(url) else {
            return;
        };
        let received = Instant::now();
        if let Some(current) = slot
            && current.received >= round
            && let Some(cached) = current.peers.as_mut()
        {
            let remaining = current
                .interval
                .saturating_sub(received.duration_since(current.received));
            current.received = received;
            current.interval = interval.max(remaining);
            current.minimum = current.interval;
            cached.extend(peers.iter().take(MAX_RESUME_PEERS - cached.len()));
            return;
        }
        *slot = Some(Outcome {
            received,
            interval,
            minimum: interval,
            tracker_floor: Duration::ZERO,
            failures: 0,
            refreshed: false,
            peers: Some(peers.iter().take(MAX_RESUME_PEERS).copied().collect()),
        });
    }

    pub(crate) fn accepted_http(
        &self,
        url: &Url,
        interval: Duration,
        minimum: Duration,
        refresh: bool,
        peers: impl Iterator<Item = SocketAddr>,
    ) {
        if let Some(slot) = self.outcomes.lock().get_mut(url) {
            let tracker_floor = minimum.min(interval);
            let minimum = if refresh {
                let seconds = if slot.as_ref().is_some_and(|o| o.refreshed) {
                    12
                } else {
                    8
                };
                minimum.max(Duration::from_millis(rand::random_range(
                    seconds * 1000..=seconds * 1250,
                )))
            } else {
                minimum
            };
            *slot = Some(Outcome {
                received: Instant::now(),
                interval,
                minimum: minimum.min(interval),
                tracker_floor,
                failures: 0,
                refreshed: refresh,
                peers: Some(peers.take(MAX_RESUME_PEERS).collect()),
            });
        }
    }

    pub(crate) fn resume_peers(&self, url: &Url) -> Vec<SocketAddr> {
        self.outcomes
            .lock()
            .get(url)
            .and_then(Option::as_ref)
            .and_then(|o| o.peers.clone())
            .unwrap_or_default()
    }

    pub(crate) async fn wait(&self, url: &Url, still_stalled: impl Fn(u64, u64) -> bool) -> bool {
        let mut demand = self.demand.subscribe();
        loop {
            let request = *demand.borrow_and_update();
            let active =
                request.is_some_and(|(progress, fetched)| still_stalled(progress, fetched));
            let delay = {
                let outcomes = self.outcomes.lock();
                let Some(Some(outcome)) = outcomes.get(url) else {
                    return false;
                };
                let elapsed = outcome.received.elapsed();
                if elapsed >= outcome.interval {
                    return false;
                }
                if active && elapsed >= outcome.minimum {
                    return true;
                }
                let deadline = if active {
                    outcome.minimum
                } else {
                    outcome.interval
                };
                deadline - elapsed
            };
            tokio::select! {
                _ = tokio::time::sleep(delay) => {},
                _ = demand.changed() => {},
            }
        }
    }

    pub async fn demand_active(&self, still_stalled: impl Fn(u64, u64) -> bool) {
        let mut demand = self.demand.subscribe();
        loop {
            let request = *demand.borrow_and_update();
            if request.is_some_and(|(progress, fetched)| still_stalled(progress, fetched)) {
                return;
            }
            if demand.changed().await.is_err() {
                return;
            }
        }
    }

    pub fn snapshot(&self) -> TrackerStats {
        let mut stats = TrackerStats::default();
        for outcome in self.outcomes.lock().values() {
            match outcome {
                None => stats.pending += 1,
                Some(Outcome { peers: None, .. }) => stats.failed += 1,
                Some(Outcome {
                    peers: Some(peers), ..
                }) if peers.is_empty() => stats.empty += 1,
                Some(_) => stats.with_peers += 1,
            }
        }
        stats
    }
}
