//! In-process mesh: drains every node's outbound, optionally delays and
//! partitions, and feeds the destination node's inbound.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sonocast::model::DeviceId;
use sonocast::runtime::{Inbound, NodeHandle, Outbound};
use tokio::sync::mpsc;

#[derive(Clone)]
pub struct Mesh {
    links: Arc<Mutex<BTreeMap<DeviceId, mpsc::Sender<Inbound>>>>,
    partitions: Arc<Mutex<BTreeSet<(DeviceId, DeviceId)>>>,
    delay_ms: u64,
    jitter_ms: u64,
}

impl Mesh {
    /// `delay_ms` base one-way delay plus up to `jitter_ms` extra per
    /// message (asymmetric, modeled as added delay).
    pub fn new(delay_ms: u64, jitter_ms: u64) -> Self {
        Mesh {
            links: Arc::new(Mutex::new(BTreeMap::new())),
            partitions: Arc::new(Mutex::new(BTreeSet::new())),
            delay_ms,
            jitter_ms,
        }
    }

    /// Start draining `handle`'s outbound through the mesh.
    pub fn attach(&self, id: DeviceId, handle: &mut NodeHandle) {
        let inbound = handle.inbound_sender();
        self.links.lock().unwrap().insert(id, inbound);
        let links = self.links.clone();
        let partitions = self.partitions.clone();
        let node_out = handle.take_outbound();
        let delay = self.delay_ms;
        let jitter = self.jitter_ms;
        let mut rng =
            0x9E3779B97F4A7C15u64 ^ (u64::from(id.0[0]) << 24) ^ (u64::from(id.0[1]) << 16);
        tokio::spawn(async move {
            while let Some(Outbound { to, msg }) = node_out.lock().await.recv().await {
                let blocked = partitions
                    .lock()
                    .unwrap()
                    .contains(&(id.min(to), id.max(to)));
                if blocked {
                    continue;
                }
                let Some(dst) = links.lock().unwrap().get(&to).cloned() else {
                    continue;
                };
                let from = id;
                let extra = if jitter > 0 {
                    // xorshift64*; delay grows by a bounded random amount.
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    (rng >> 33) % (jitter + 1)
                } else {
                    0
                };
                let deliver = async move {
                    let _ = dst.send(Inbound::Msg { from, msg }).await;
                };
                let wait = Duration::from_millis(delay + extra);
                if wait > Duration::ZERO {
                    tokio::spawn(async move {
                        tokio::time::sleep(wait).await;
                        deliver.await;
                    });
                } else {
                    deliver.await;
                }
            }
        });
    }

    /// Bidirectional cut between two nodes.
    pub fn sever(&self, a: DeviceId, b: DeviceId) {
        self.partitions.lock().unwrap().insert((a.min(b), a.max(b)));
    }

    pub fn heal(&self, a: DeviceId, b: DeviceId) {
        self.partitions
            .lock()
            .unwrap()
            .remove(&(a.min(b), a.max(b)));
    }
}
