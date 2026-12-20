use std::{
    collections::{HashSet, VecDeque},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use buffers::ByteBufOwned;
use futures::{Stream, StreamExt, stream::FuturesUnordered};
use librqbit_core::torrent_metainfo::TorrentMetaV1Info;
use tokio::time::{Instant, sleep_until};
use tracing::{Instrument, debug, debug_span};

use crate::{
    peer_connection::PeerConnectionOptions, peer_info_reader, spawn_utils::BlockingSpawner,
    stream_connect::StreamConnector,
};
use librqbit_core::hash_id::Id20;

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum ReadMetainfoResult<Rx> {
    Found {
        info: TorrentMetaV1Info<ByteBufOwned>,
        info_bytes: ByteBufOwned,
        rx: Rx,
        seen: HashSet<SocketAddr>,
    },
    ChannelClosed {
        #[allow(dead_code)]
        seen: HashSet<SocketAddr>,
    },
}

const MAX_PENDING_RETRIES: usize = 32;
const MAX_RETRY_CONNECTIONS: usize = 4;
const RETRY_SPACING: Duration = Duration::from_millis(500);
const MAX_FRESH_CONNECTIONS: usize = 16;
const FRESH_SPACING: Duration = Duration::from_millis(100);

struct Retry {
    address: SocketAddr,
    delay: Duration,
    ready: Instant,
}

fn transient(error: &anyhow::Error) -> bool {
    use crate::Error::*;
    matches!(
        error.downcast_ref::<crate::Error>(),
        Some(
            TcpConnect(_)
                | UtpConnect(_)
                | Connect { .. }
                | Timeout(_)
                | ReadHandshake(_)
                | WriteHandshake(_)
                | PeerDisconnectedReadingHandshake
                | Read(_)
                | Write(_)
                | PeerDisconnected
        )
    )
}

pub async fn read_metainfo_from_peer_receiver<A: Stream<Item = SocketAddr> + Unpin>(
    peer_id: Id20,
    info_hash: Id20,
    active_discovery: bool,
    addrs_stream: A,
    peer_connection_options: Option<PeerConnectionOptions>,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
) -> ReadMetainfoResult<A> {
    let mut seen = HashSet::<SocketAddr>::new();
    let mut addrs = addrs_stream;

    let read_info = |addr, previous_delay: Option<Duration>| {
        let connector = connector.clone();
        let client_name_and_version = client_name_and_version.clone();
        async move {
            let result = peer_info_reader::read_metainfo_from_peer(
                addr,
                peer_id,
                info_hash,
                peer_connection_options,
                BlockingSpawner::new(1),
                connector,
                client_name_and_version,
            )
            .instrument(debug_span!("read_metainfo_from_peer", ?addr))
            .await
            .with_context(|| format!("error reading metainfo from {addr}"));
            (addr, previous_delay, result)
        }
    };
    let mut connections = FuturesUnordered::new();
    let mut retries = VecDeque::<Retry>::new();
    let mut retry_connections = 0;
    let mut next_retry = Instant::now();
    let mut next_fresh = Instant::now();
    let fresh_limit = if active_discovery {
        MAX_FRESH_CONNECTIONS
    } else {
        128
    };
    let mut addrs_completed = false;

    loop {
        if addrs_completed && connections.is_empty() && retries.is_empty() {
            return ReadMetainfoResult::ChannelClosed { seen };
        }
        let fresh_connections = connections.len() - retry_connections;
        tokio::select! {
            Some(attempt) = connections.next(), if !connections.is_empty() => {
                let (address, previous_delay, result): (_, Option<Duration>, _) = attempt;
                if previous_delay.is_some() {
                    retry_connections -= 1;
                }
                let error = match result {
                    Ok((info, info_bytes)) => return ReadMetainfoResult::Found { info, info_bytes, seen, rx: addrs },
                    Err(error) => error,
                };
                debug!("{:#}", error);
                if !active_discovery || !transient(&error) {
                    continue;
                }
                if retries.len() == MAX_PENDING_RETRIES {
                    seen.remove(&address);
                    continue;
                }
                let delay = previous_delay.map_or(crate::peer_connection::FIRST_RETRY_DELAY, |last| (last * 2).min(Duration::from_secs(8)));
                let jitter = Duration::from_millis(rand::random_range(0..=500));
                retries.push_back(Retry {address, delay, ready: Instant::now() + delay + jitter});
            }
            _ = async {sleep_until(retries.front().unwrap().ready.max(next_retry)).await},
                if !retries.is_empty() && retry_connections < MAX_RETRY_CONNECTIONS => {
                let retry = retries.pop_front().unwrap();
                next_retry = Instant::now() + RETRY_SPACING;
                retry_connections += 1;
                connections.push(read_info(retry.address, Some(retry.delay)));
            }
            next = async {
                if next_fresh > Instant::now() { sleep_until(next_fresh).await; }
                addrs.next().await
            }, if !addrs_completed && fresh_connections < fresh_limit => {
                let Some(address) = next else {
                    addrs_completed = true;
                    continue;
                };
                if seen.insert(address) {
                    if active_discovery {
                        next_fresh = Instant::now() + FRESH_SPACING;
                    }
                    connections.push(read_info(address, None));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use dht::{DhtBuilder, Id20};
    use librqbit_core::peer_id::generate_peer_id;

    use super::*;
    use std::{
        str::FromStr,
        sync::{Arc, Once},
    };

    static LOG_INIT: Once = Once::new();

    fn init_logging() {
        #[allow(unused_must_use)]
        LOG_INIT.call_once(|| {
            // pretty_env_logger::try_init();
        })
    }

    #[tokio::test]
    #[ignore]
    async fn read_metainfo_from_dht() {
        init_logging();

        let info_hash = Id20::from_str("cab507494d02ebb1178b38f2e9d7be299c86b862").unwrap();
        let dht = DhtBuilder::new().await.unwrap();

        let peer_rx = dht.get_peers(info_hash, None);
        let peer_id = generate_peer_id(b"-xx1234-");
        match read_metainfo_from_peer_receiver(
            peer_id,
            info_hash,
            false,
            peer_rx,
            None,
            Arc::new(StreamConnector::new(Default::default()).await.unwrap()),
            crate::client_name_and_version().to_owned(),
        )
        .await
        {
            ReadMetainfoResult::Found { info, .. } => dbg!(info),
            ReadMetainfoResult::ChannelClosed { .. } => todo!("should not have happened"),
        };
    }
}
