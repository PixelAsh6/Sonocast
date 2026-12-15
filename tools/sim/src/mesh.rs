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
}

impl Mesh {
    pub fn new(delay_ms: u64) -> Self {
        Mesh {
            links: Arc::new(Mutex::new(BTreeMap::new())),
            partitions: Arc::new(Mutex::new(BTreeSet::new())),
            delay_ms,
        }
    }

    /// Start draining `handle`'s outbound through the mesh.
    pub fn attach(&self, id: DeviceId, handle: &mut NodeHandle) {
        let inbound = handle.inbound_sender();
        self.links.lock().unwrap().insert(id, inbound);
        let links = self.links.clone();
        let partitions = self.partitions.clone();
        let mut rx = handle.take_outbound();
        let delay = self.delay_ms;
        tokio::spawn(async move {
            while let Some(Outbound { to, msg }) = rx.recv().await {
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
                let deliver = async move {
                    let _ = dst.send(Inbound::Msg { from, msg }).await;
                };
                if delay > 0 {
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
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
