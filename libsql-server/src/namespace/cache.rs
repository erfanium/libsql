use std::collections::HashMap;
use std::sync::{Arc, Weak};

use async_lock::RwLock;
use moka::future::Cache;
use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::time::Duration;

use crate::error::Error;

use super::{Namespace, NamespaceName};

type Entry = Arc<RwLock<Option<Namespace>>>;

pub(super) struct NamespaceCache {
    residents: Cache<NamespaceName, Arc<NamespaceLease>>,
    slots: Arc<Slots>,
}

struct Slots {
    state: Mutex<State>,
    runtime: Handle,
    snapshot_at_shutdown: bool,
}

#[derive(Default)]
struct State {
    entries: HashMap<NamespaceName, Slot>,
    closed: bool,
}

#[derive(Default)]
struct Slot {
    entry: Entry,
    lease: Weak<NamespaceLease>,
}

/// The cache and each user hold a lease. An evicted namespace stays open until
/// its last lease is released, and lookups still share its on-disk database.
pub(crate) struct NamespaceLease {
    pub(super) entry: Entry,
    name: NamespaceName,
    slots: Weak<Slots>,
}

impl NamespaceCache {
    pub(super) fn new(capacity: usize, snapshot_at_shutdown: bool) -> Self {
        let residents = Cache::<NamespaceName, Arc<NamespaceLease>>::builder()
            .eviction_listener(|name, _, cause| {
                tracing::debug!("evicting namespace `{name}`: {cause:?}");
            })
            .max_capacity(capacity as u64)
            .time_to_idle(Duration::from_secs(86400))
            .build();
        Self {
            residents,
            slots: Arc::new(Slots {
                state: Mutex::new(State::default()),
                runtime: Handle::current(),
                snapshot_at_shutdown,
            }),
        }
    }

    pub(super) fn pin(&self, name: &NamespaceName) -> crate::Result<Arc<NamespaceLease>> {
        let mut state = self.slots.state.lock();
        if state.closed {
            return Err(Error::NamespaceStoreShutdown);
        }
        let slot = state.entries.entry(name.clone()).or_default();
        if let Some(lease) = slot.lease.upgrade() {
            return Ok(lease);
        }
        let lease = Arc::new(NamespaceLease {
            entry: slot.entry.clone(),
            name: name.clone(),
            slots: Arc::downgrade(&self.slots),
        });
        slot.lease = Arc::downgrade(&lease);
        Ok(lease)
    }

    pub(super) async fn retain(&self, lease: &Arc<NamespaceLease>) {
        self.residents
            .get_with(lease.name.clone(), async { lease.clone() })
            .await;
    }

    pub(super) fn ensure_running(&self) -> crate::Result<()> {
        if self.slots.state.lock().closed {
            return Err(Error::NamespaceStoreShutdown);
        }
        Ok(())
    }

    pub(super) fn close(&self) -> Vec<Entry> {
        let mut state = self.slots.state.lock();
        state.closed = true;
        state
            .entries
            .values()
            .map(|slot| slot.entry.clone())
            .collect()
    }

    pub(super) async fn invalidate(&self, name: &NamespaceName) {
        self.residents.invalidate(name).await;
        self.residents.run_pending_tasks().await;
    }

    pub(super) async fn clear(&self) {
        self.residents.invalidate_all();
        self.residents.run_pending_tasks().await;
    }
}

impl Drop for NamespaceLease {
    fn drop(&mut self) {
        let Some(slots) = self.slots.upgrade() else {
            return;
        };
        let mut state = slots.state.lock();
        if state.closed
            || !state
                .entries
                .get(&self.name)
                .is_some_and(|slot| std::ptr::eq(slot.lease.as_ptr(), self))
        {
            return;
        }

        // A previous close can still hold this slot's lock. Its task is
        // responsible for removing the slot if no new user is waiting.
        let Some(mut entry) = self.entry.try_write_arc() else {
            return;
        };
        let Some(namespace) = entry.take() else {
            state.entries.remove(&self.name);
            return;
        };
        let name = self.name.clone();
        let snapshot = slots.snapshot_at_shutdown;
        let state_owner = slots.clone();
        slots.runtime.spawn(async move {
            tracing::info!("namespace `{name}` deallocated");
            if let Err(error) = namespace.shutdown(snapshot).await {
                tracing::error!("error deallocating `{name}`: {error}");
            }
            // Hold the write lock through shutdown so another lookup cannot
            // open the same database while its old instance is still closing.
            let mut state = state_owner.state.lock();
            if state
                .entries
                .get(&name)
                .is_some_and(|slot| slot.lease.strong_count() == 0)
            {
                state.entries.remove(&name);
            }
            drop(entry);
        });
    }
}
