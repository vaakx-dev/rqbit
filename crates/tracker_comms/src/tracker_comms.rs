use std::collections::HashSet;
use std::net::SocketAddr;
use std::net::SocketAddrV4;
use std::net::SocketAddrV6;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use anyhow::bail;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::Either;
use futures::stream::BoxStream;
use futures::stream::FuturesUnordered;
use tracing::Instrument;
use tracing::debug;
use tracing::debug_span;
use tracing::trace;
use tracing::trace_span;
use url::Url;

use crate::monitor::TrackerMonitor;
use crate::tracker_comms_http;
use crate::tracker_comms_udp;
use crate::tracker_comms_udp::UdpTrackerClient;
use librqbit_core::hash_id::Id20;

pub struct TrackerComms {
    info_hash: Id20,
    peer_id: Id20,
    stats: Box<dyn TorrentStatsProvider>,
    monitor: Arc<TrackerMonitor>,
    force_tracker_interval: Option<Duration>,
    tx: Sender,
    // This MUST be set as trackers don't work with 0 port.
    announce_port: u16,
    reqwest_client: reqwest::Client,
    key: u32,
}

#[derive(Default)]
pub enum TrackerCommsStatsState {
    #[default]
    None,
    Initializing,
    Paused,
    Live,
}

#[derive(Default)]
pub struct TrackerCommsStats {
    pub uploaded_bytes: u64,
    pub downloaded_bytes: u64,
    pub fetched_bytes: u64,
    pub total_bytes: u64,
    pub torrent_state: TrackerCommsStatsState,
}

impl TrackerCommsStats {
    pub fn get_left_to_download_bytes(&self) -> u64 {
        let total = self.total_bytes;
        let down = self.downloaded_bytes;
        if total >= down {
            return total - down;
        }
        0
    }

    pub fn is_completed(&self) -> bool {
        self.downloaded_bytes >= self.total_bytes
    }
}

pub trait TorrentStatsProvider: Send + Sync {
    fn get(&self) -> TrackerCommsStats;
    fn tracker_monitor(&self) -> Arc<TrackerMonitor> {
        Arc::default()
    }
}

impl TorrentStatsProvider for () {
    fn get(&self) -> TrackerCommsStats {
        Default::default()
    }
}

type Sender = tokio::sync::mpsc::Sender<SocketAddr>;

enum HttpReply {
    Accepted(Vec<SocketAddr>),
    RetryAfter(Duration),
}

enum SupportedTracker {
    Udp(Url),
    Http(Url),
}

impl SupportedTracker {
    fn url(&self) -> &Url {
        match self {
            Self::Udp(url) | Self::Http(url) => url,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum UdpTrackerResolveResult {
    One(SocketAddr),
    Two(SocketAddrV4, SocketAddrV6),
}

async fn udp_tracker_to_socket_addrs(
    host: url::Host<&str>,
    port: u16,
) -> anyhow::Result<UdpTrackerResolveResult> {
    let res = match host {
        url::Host::Domain(name) => {
            // Use the first IPv4 and the first IPv6 addresses only.

            let mut v4: Option<SocketAddrV4> = None;
            let mut v6: Option<SocketAddrV6> = None;
            for addr in tokio::net::lookup_host((name, port))
                .await
                .with_context(|| format!("error looking up hostname {name}"))?
            {
                match (v4, v6, addr) {
                    (None, _, SocketAddr::V4(addr)) => v4 = Some(addr),
                    (_, None, SocketAddr::V6(addr)) => v6 = Some(addr),
                    _ => continue,
                }
            }
            let res = match (v4, v6) {
                (Some(v4), Some(v6)) => UdpTrackerResolveResult::Two(v4, v6),
                (Some(v4), None) => UdpTrackerResolveResult::One(v4.into()),
                (None, Some(v6)) => UdpTrackerResolveResult::One(v6.into()),
                _ => anyhow::bail!("zero addresses returned looking up {name}"),
            };
            trace!(?res, "resolved");
            res
        }
        url::Host::Ipv4(addr) => UdpTrackerResolveResult::One((addr, port).into()),
        url::Host::Ipv6(addr) => UdpTrackerResolveResult::One((addr, port).into()),
    };
    Ok(res)
}

impl TrackerComms {
    // TODO: fix too many args
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        info_hash: Id20,
        peer_id: Id20,
        trackers: HashSet<Url>,
        stats: Box<dyn TorrentStatsProvider>,
        force_interval: Option<Duration>,
        announce_port: u16,
        reqwest_client: reqwest::Client,
        udp_client: UdpTrackerClient,
    ) -> Option<BoxStream<'static, SocketAddr>> {
        let trackers = trackers
            .into_iter()
            .filter_map(|t| match t.scheme() {
                "http" | "https" => Some(SupportedTracker::Http(t)),
                "udp" => Some(SupportedTracker::Udp(t)),
                _ => {
                    debug!("unsupported tracker scheme");
                    None
                }
            })
            .collect::<Vec<_>>();
        let monitor = stats.tracker_monitor();
        monitor.start(trackers.iter().map(SupportedTracker::url));
        if trackers.is_empty() {
            debug!(?info_hash, "trackers list is empty");
            return None;
        }

        let (tx, mut rx) = tokio::sync::mpsc::channel::<SocketAddr>(16);

        let s = async_stream::stream! {
            use futures::StreamExt;
            let comms = Arc::new(Self {
                info_hash,
                peer_id,
                stats,
                monitor,
                force_tracker_interval: force_interval,
                tx,
                announce_port,
                reqwest_client,
                key: rand::random(),
            });
            let mut futures = FuturesUnordered::new();
            for (index, tracker) in trackers.into_iter().enumerate() {
                futures.push(comms.add_tracker(index, tracker, &udp_client))
            }
            while !(futures.is_empty()) {
                tokio::select! {
                    addr = rx.recv() => {
                        if let Some(addr) = addr {
                            yield addr;
                        }
                    }
                    e = futures.next(), if !futures.is_empty() => {
                        if let Some(Err(e)) = e {
                            debug!("error: {e}");
                        }
                    }
                }
            }
        };

        Some(s.boxed())
    }

    fn add_tracker(
        &self,
        index: usize,
        url: SupportedTracker,
        client: &UdpTrackerClient,
    ) -> Either<
        impl std::future::Future<Output = anyhow::Result<()>> + '_ + Send,
        impl std::future::Future<Output = anyhow::Result<()>> + '_ + Send,
    > {
        let info_hash = self.info_hash;
        match url {
            SupportedTracker::Udp(url) => {
                let span = debug_span!(parent: None, "udp_tracker", index, info_hash = ?info_hash);
                self.task_single_tracker_monitor_udp(url, client.clone())
                    .instrument(span)
                    .right_future()
            }
            SupportedTracker::Http(url) => {
                let span = debug_span!(
                    parent: None,
                    "http_tracker",
                    index,
                    info_hash = ?info_hash
                );
                self.task_single_tracker_monitor_http(url)
                    .instrument(span)
                    .left_future()
            }
        }
    }

    async fn resume(&self, url: &Url) -> anyhow::Result<()> {
        for peer in self.monitor.resume_peers(url) {
            self.tx.send(peer).await?;
        }
        Ok(())
    }

    fn still_stalled(&self, progress: u64, fetched: u64) -> bool {
        let stats = self.stats.get();
        let eligible = match stats.torrent_state {
            TrackerCommsStatsState::None => stats.total_bytes == 0,
            TrackerCommsStatsState::Live => !stats.is_completed(),
            _ => false,
        };
        eligible && stats.downloaded_bytes == progress && stats.fetched_bytes == fetched
    }

    async fn task_single_tracker_monitor_http(&self, tracker_url: Url) -> anyhow::Result<()> {
        self.resume(&tracker_url).await?;
        let mut event = Some(tracker_comms_http::TrackerRequestEvent::Started);
        loop {
            let refresh = self
                .monitor
                .wait(&tracker_url, |p, f| self.still_stalled(p, f))
                .await;
            let failures = self.monitor.failures(&tracker_url);
            let attempt = self.tracker_one_request_http(&tracker_url, event, refresh);
            let deadline = async {
                let seconds = match failures {
                    0 => 3,
                    1 => 6,
                    _ => 10,
                };
                tokio::time::sleep(Duration::from_secs(seconds)).await;
                self.monitor
                    .demand_active(|p, f| self.still_stalled(p, f))
                    .await;
            };
            let result = tokio::select! {
                biased;
                result = attempt => result,
                _ = deadline => Err(anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::TimedOut))),
            };
            let base = 10u64 << failures.min(6);
            let backoff = Duration::from_secs(rand::random_range(base..=base * 2).min(600));
            match result {
                Ok(HttpReply::RetryAfter(retry_after)) => {
                    let delay = backoff.max(retry_after);
                    self.monitor.failed(&tracker_url, delay, delay);
                }
                Ok(HttpReply::Accepted(peers)) => {
                    event = None;
                    for peer in peers {
                        self.tx.send(peer).await?;
                    }
                }
                Err(error) => {
                    let transport = error.is::<std::io::Error>()
                        || error.downcast_ref::<reqwest::Error>().is_some_and(|e| {
                            e.is_connect() || e.is_timeout() || e.is_body() || e.is_request()
                        });
                    let minimum = if transport {
                        let millis = 1000u64 << failures.min(3);
                        Duration::from_millis(rand::random_range(millis..=millis * 5 / 4))
                    } else {
                        backoff
                    };
                    self.monitor.failed(&tracker_url, backoff, minimum);
                }
            }
        }
    }

    async fn tracker_one_request_http(
        &self,
        tracker_url: &Url,
        event: Option<tracker_comms_http::TrackerRequestEvent>,
        refresh: bool,
    ) -> anyhow::Result<HttpReply> {
        let stats = self.stats.get();
        let request = tracker_comms_http::TrackerRequest {
            info_hash: &self.info_hash,
            peer_id: &self.peer_id,
            port: self.announce_port,
            uploaded: stats.uploaded_bytes,
            downloaded: stats.downloaded_bytes,
            left: stats.get_left_to_download_bytes(),
            compact: true,
            no_peer_id: false,
            event,
            ip: None,
            numwant: None,
            key: Some(self.key),
            trackerid: None,
        };

        let mut url = tracker_url.clone();

        let mut queries = request.as_querystring();
        if let Some(url_query) = url.query() {
            queries.push_str(&format!("&{}", url_query));
        }
        url.set_query(Some(&queries));

        let response: reqwest::Response = self
            .reqwest_client
            .get(url)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        if !response.status().is_success() {
            if let Some(value) = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
            {
                let delay = value
                    .parse::<u64>()
                    .map(Duration::from_secs)
                    .ok()
                    .or_else(|| {
                        httpdate::parse_http_date(value)
                            .ok()?
                            .duration_since(std::time::SystemTime::now())
                            .ok()
                    });
                if let Some(delay) = delay {
                    return Ok(HttpReply::RetryAfter(delay));
                }
            }
            anyhow::bail!("tracker responded with {:?}", response.status());
        }
        let bytes = response.bytes().await?;
        if let Ok((error, _)) =
            bencode::from_bytes_with_rest::<tracker_comms_http::TrackerError>(&bytes)
        {
            anyhow::bail!(
                "tracker returned failure. Failure reason: {}",
                error.failure_reason
            )
        };
        let response = bencode::from_bytes_with_rest::<tracker_comms_http::TrackerResponse>(&bytes)
            .map_err(|e| e.into_kind())?
            .0;

        let interval = self
            .force_tracker_interval
            .unwrap_or(Duration::from_secs(response.interval));
        let interval = interval.max(Duration::from_secs(
            response.min_interval.unwrap_or_default().max(1),
        ));
        let minimum = Duration::from_secs(response.min_interval.unwrap_or(3).max(1));
        self.monitor.accepted_http(
            tracker_url,
            interval,
            minimum,
            refresh,
            response.iter_peers(),
        );
        Ok(HttpReply::Accepted(response.iter_peers().collect()))
    }

    async fn task_single_tracker_monitor_udp(
        &self,
        url: Url,
        client: UdpTrackerClient,
    ) -> anyhow::Result<()> {
        self.resume(&url).await?;
        if url.scheme() != "udp" {
            bail!("expected UDP scheme in {}", url);
        }
        let (Some(host), Some(port)) = (url.host(), url.port()) else {
            self.monitor.failed(&url, Duration::ZERO, Duration::ZERO);
            bail!("missing tracker host or port");
        };

        let mut prev_addrs: Option<UdpTrackerResolveResult> = None;
        loop {
            self.monitor.wait(&url, |_, _| false).await;
            let addrs = udp_tracker_to_socket_addrs(host.clone(), port)
                .instrument(trace_span!("resolve", ?host))
                .await
                .or_else(|err| prev_addrs.ok_or(err));
            let Ok(addrs) = addrs else {
                let retry = Duration::from_secs(15 << self.monitor.failures(&url).min(2));
                self.monitor.failed(&url, retry, retry);
                continue;
            };
            prev_addrs = Some(addrs);

            let round = tokio::time::Instant::now();
            let response = match addrs {
                UdpTrackerResolveResult::One(addr) => {
                    self.tracker_one_request_udp(&url, round, addr, &client)
                        .instrument(trace_span!("udp request", ?addr))
                        .await
                }
                UdpTrackerResolveResult::Two(v4, v6) => {
                    let (r4, r6) = tokio::join!(
                        self.tracker_one_request_udp(&url, round, v4.into(), &client)
                            .instrument(trace_span!("udp request", addr=?v4)),
                        self.tracker_one_request_udp(&url, round, v6.into(), &client)
                            .instrument(trace_span!("udp request", addr=?v6))
                    );
                    r4.or(r6)
                }
            };
            if let Err(error) = response {
                let mut retry = Duration::from_secs(15 << self.monitor.failures(&url).min(8));
                if error.is::<tokio::time::error::Elapsed>() {
                    retry = retry.saturating_sub(tracker_comms_udp::REQUEST_TIMEOUT);
                }
                self.monitor.failed(&url, retry, retry);
            }
        }
    }

    async fn tracker_one_request_udp(
        &self,
        url: &Url,
        round: tokio::time::Instant,
        addr: SocketAddr,
        client: &UdpTrackerClient,
    ) -> anyhow::Result<()> {
        use tracker_comms_udp::*;

        let stats = self.stats.get();
        let request = AnnounceFields {
            info_hash: self.info_hash,
            peer_id: self.peer_id,
            downloaded: stats.downloaded_bytes,
            left: stats.get_left_to_download_bytes(),
            uploaded: stats.uploaded_bytes,
            event: match stats.torrent_state {
                TrackerCommsStatsState::None => EVENT_NONE,
                TrackerCommsStatsState::Initializing => EVENT_STARTED,
                TrackerCommsStatsState::Paused => EVENT_STOPPED,
                TrackerCommsStatsState::Live => {
                    if stats.is_completed() {
                        EVENT_COMPLETED
                    } else {
                        EVENT_STARTED
                    }
                }
            },
            key: self.key,
            port: self.announce_port,
        };

        let response = client.announce(addr, request).await?;
        let interval = Duration::from_secs(response.interval.max(5) as u64);
        self.monitor
            .accepted_udp(url, round, interval, &response.addrs);
        for addr in response.addrs {
            self.tx.send(addr).await.context("rx closed")?;
        }
        Ok(())
    }
}
