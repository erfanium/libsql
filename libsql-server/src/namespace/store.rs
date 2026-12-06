use std::sync::Arc;

use async_lock::{RwLockReadGuard, RwLockWriteGuard};
use chrono::NaiveDateTime;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_stream::wrappers::BroadcastStream;

use crate::broadcaster::BroadcastMsg;
use crate::connection::config::DatabaseConfig;
use crate::database::DatabaseKind;
use crate::error::Error;
use crate::metrics::NAMESPACE_LOAD_LATENCY;
use crate::namespace::{NamespaceBottomlessDbId, NamespaceBottomlessDbIdInit, NamespaceName};
use crate::replication::ReplicationInfo;
use crate::stats::Stats;

use super::broadcasters::{BroadcasterHandle, BroadcasterRegistry};
use super::cache::{NamespaceCache, NamespaceLease};
use super::configurator::{DynConfigurator, NamespaceConfigurators};
use super::managed_schema;
use super::meta_store::{MetaStore, MetaStoreHandle};
use super::{Namespace, ResetCb, ResetOp, ResolveNamespacePathFn, RestoreOption};

/// Stores and manage a set of namespaces.
pub struct NamespaceStore {
    pub inner: Arc<NamespaceStoreInner>,
}

impl Clone for NamespaceStore {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

pub struct NamespaceStoreInner {
    store: NamespaceCache,
    metadata: MetaStore,
    allow_lazy_creation: bool,
    snapshot_at_shutdown: bool,
    broadcasters: BroadcasterRegistry,
    configurators: NamespaceConfigurators,
    db_kind: DatabaseKind,
}

impl NamespaceStore {
    pub(crate) async fn new(
        allow_lazy_creation: bool,
        snapshot_at_shutdown: bool,
        max_active_namespaces: usize,
        metadata: MetaStore,
        configurators: NamespaceConfigurators,
        db_kind: DatabaseKind,
    ) -> crate::Result<Self> {
        tracing::trace!("Max active namespaces: {max_active_namespaces}");
        Ok(Self {
            inner: Arc::new(NamespaceStoreInner {
                store: NamespaceCache::new(max_active_namespaces, snapshot_at_shutdown),
                metadata,
                allow_lazy_creation,
                snapshot_at_shutdown,
                broadcasters: Default::default(),
                configurators,
                db_kind,
            }),
        })
    }

    pub async fn exists(&self, namespace: &NamespaceName) -> bool {
        self.inner.metadata.exists(namespace).await
    }

    pub async fn destroy(&self, namespace: NamespaceName, prune_all: bool) -> crate::Result<()> {
        let lease = self.inner.store.pin(&namespace)?;
        let mut entry = lease.entry.write().await;
        self.inner.store.ensure_running()?;

        // destroy on-disk database and backups
        let db_config = tokio::task::spawn_blocking({
            let inner = self.inner.clone();
            let namespace = namespace.clone();
            move || {
                inner
                    .metadata
                    .remove(namespace.clone())?
                    .ok_or_else(|| crate::Error::NamespaceDoesntExist(namespace.to_string()))
            }
        })
        .await??;

        let mut bottomless_db_id_init = NamespaceBottomlessDbIdInit::FetchFromConfig;
        if let Some(ns) = entry.take() {
            bottomless_db_id_init = NamespaceBottomlessDbIdInit::Provided(
                NamespaceBottomlessDbId::from_config(&ns.db_config_store.get()),
            );
            ns.destroy().await?;
        }

        self.cleanup(&namespace, &db_config, prune_all, bottomless_db_id_init)
            .await?;
        self.inner.store.invalidate(&namespace).await;

        tracing::info!("destroyed namespace: {namespace}");

        Ok(())
    }

    pub async fn checkpoint(&self, namespace: NamespaceName) -> crate::Result<()> {
        let lease = self.inner.store.pin(&namespace)?;
        let lock = lease.entry.read().await;
        if let Some(ns) = &*lock {
            self.inner.store.retain(&lease).await;
            ns.checkpoint().await?;
        }
        Ok(())
    }

    pub async fn compact(&self, namespace: NamespaceName) -> crate::Result<bool> {
        let lease = self.inner.store.pin(&namespace)?;
        let lock = lease.entry.read().await;
        if let Some(ns) = &*lock {
            self.inner.store.retain(&lease).await;
            return Ok(ns.compact().await?);
        }
        Ok(false)
    }

    pub async fn replication_info(
        &self,
        namespace: NamespaceName,
    ) -> crate::Result<ReplicationInfo> {
        self.with(namespace, |ns| ns.replication_info()).await
    }

    pub async fn reset(
        &self,
        namespace: NamespaceName,
        restore_option: RestoreOption,
    ) -> anyhow::Result<()> {
        let lease = self.inner.store.pin(&namespace)?;
        let mut lock = lease.entry.write().await;
        self.inner.store.ensure_running()?;
        if let Some(ns) = lock.take() {
            ns.destroy().await?;
        }

        let db_config = self.inner.metadata.handle(namespace.clone()).await;
        // destroy on-disk database
        self.cleanup(
            &namespace,
            &db_config.get(),
            false,
            NamespaceBottomlessDbIdInit::FetchFromConfig,
        )
        .await?;
        let ns = self
            .make_namespace(&namespace, db_config, restore_option)
            .await?;

        lock.replace(ns);
        self.inner.store.retain(&lease).await;

        Ok(())
    }

    // This is only called on replica
    fn make_reset_cb(&self) -> ResetCb {
        let this = self.clone();
        Box::new(move |op| {
            let this = this.clone();
            tokio::spawn(async move {
                match op {
                    ResetOp::Reset(ns) => {
                        tracing::info!("received reset signal for: {ns}");
                        if let Err(e) = this.reset(ns.clone(), RestoreOption::Latest).await {
                            tracing::error!("error resetting namespace `{ns}`: {e}");
                        }
                    }
                }
            });
        })
    }

    pub async fn fork(
        &self,
        from: NamespaceName,
        to: NamespaceName,
        to_config: DatabaseConfig,
        timestamp: Option<NaiveDateTime>,
    ) -> crate::Result<()> {
        // check that the source namespace exists
        if !self.inner.metadata.exists(&from).await {
            return Err(crate::error::Error::NamespaceDoesntExist(from.to_string()));
        }

        let to_lease = self.inner.store.pin(&to)?;
        let mut to_lock = to_lease.entry.write().await;
        self.inner.store.ensure_running()?;
        if to_lock.is_some() || self.inner.metadata.exists(&to).await {
            return Err(crate::error::Error::NamespaceAlreadyExist(to.to_string()));
        }

        let from_lease = self.inner.store.pin(&from)?;
        let from_lock = self.load_namespace(&from, &from_lease).await?;
        let from_ns = from_lock.as_ref().expect("loaded source namespace");
        let from_config = self.inner.metadata.handle(from.clone()).await;

        struct Bomb {
            store: MetaStore,
            ns: NamespaceName,
            should_delete: bool,
        }

        impl Drop for Bomb {
            fn drop(&mut self) {
                if self.should_delete {
                    // we need to block in place because the inner connection may blocking, or
                    // unsing tokio's blocking methods (bottomless), which would cause a panic.
                    if let Err(e) =
                        tokio::task::block_in_place(|| self.store.remove(self.ns.clone()))
                    {
                        tracing::error!("failed to clean handle while forking: {e}");
                    }
                }
            }
        }

        let mut bomb = Bomb {
            store: self.inner.metadata.clone(),
            ns: to.clone(),
            should_delete: true,
        };

        let handle = self.inner.metadata.handle(to.clone()).await;
        handle
            .store_and_maybe_flush(Some(to_config.into()), false)
            .await?;
        let to_ns = self
            .get_configurator()
            .fork(
                from_ns,
                from_config,
                to.clone(),
                handle.clone(),
                timestamp,
                self.clone(),
            )
            .await?;

        to_lock.replace(to_ns);
        handle.flush().await?;
        // defuse
        bomb.should_delete = false;
        self.inner.store.retain(&to_lease).await;

        Ok(())
    }

    pub async fn with<Fun, R>(&self, namespace: NamespaceName, f: Fun) -> crate::Result<R>
    where
        Fun: FnOnce(&Namespace) -> R,
    {
        let (result, _) = self.with_lease(namespace, f).await?;
        Ok(result)
    }

    pub(crate) async fn with_lease<Fun, R>(
        &self,
        namespace: NamespaceName,
        f: Fun,
    ) -> crate::Result<(R, Arc<NamespaceLease>)>
    where
        Fun: FnOnce(&Namespace) -> R,
    {
        self.check_exists(&namespace).await?;
        let lease = self.inner.store.pin(&namespace)?;
        let lock = self.load_namespace(&namespace, &lease).await?;
        let ns = lock.as_ref().expect("loaded namespace");
        managed_schema::migrate_to_latest(ns, &self.inner.metadata).await?;
        let result = f(ns);
        drop(lock);
        Ok((result, lease))
    }

    async fn check_exists(&self, namespace: &NamespaceName) -> crate::Result<()> {
        if namespace != &NamespaceName::default()
            && !self.inner.allow_lazy_creation
            && !self.inner.metadata.exists(namespace).await
        {
            return Err(Error::NamespaceDoesntExist(namespace.to_string()));
        }
        Ok(())
    }

    fn resolve_attach_fn(&self) -> ResolveNamespacePathFn {
        let store = Arc::downgrade(&self.inner);
        Arc::new(move |ns: &NamespaceName| {
            let inner = store.upgrade().ok_or(Error::NamespaceStoreShutdown)?;
            tokio::runtime::Handle::current()
                .block_on(Self { inner }.with(ns.clone(), |ns| ns.path.clone()))
        })
    }

    pub(crate) async fn make_namespace(
        &self,
        namespace: &NamespaceName,
        config: MetaStoreHandle,
        restore_option: RestoreOption,
    ) -> crate::Result<Namespace> {
        let ns = self
            .get_configurator()
            .setup(
                config,
                restore_option,
                namespace,
                self.make_reset_cb(),
                self.resolve_attach_fn(),
                self.clone(),
                self.broadcaster(namespace.clone()),
            )
            .await?;

        Ok(ns)
    }

    async fn load_namespace<'a>(
        &self,
        namespace: &NamespaceName,
        lease: &'a Arc<NamespaceLease>,
    ) -> crate::Result<RwLockReadGuard<'a, Option<Namespace>>> {
        let before_load = Instant::now();
        let lock = lease.entry.read().await;
        let lock = if lock.is_some() {
            lock
        } else {
            drop(lock);
            let mut lock = lease.entry.write().await;
            if lock.is_none() {
                self.inner.store.ensure_running()?;
                self.check_exists(namespace).await?;
                let config = self.inner.metadata.handle(namespace.clone()).await;
                let ns = self
                    .make_namespace(namespace, config, RestoreOption::Latest)
                    .await?;
                lock.replace(ns);
            }
            RwLockWriteGuard::downgrade(lock)
        };
        self.inner.store.retain(lease).await;
        NAMESPACE_LOAD_LATENCY.record(before_load.elapsed());

        Ok(lock)
    }

    #[tracing::instrument(skip_all, fields(namespace))]
    pub async fn create(
        &self,
        namespace: NamespaceName,
        restore_option: RestoreOption,
        db_config: DatabaseConfig,
    ) -> crate::Result<()> {
        let lease = self.inner.store.pin(&namespace)?;
        let mut lock = lease.entry.write().await;
        self.inner.store.ensure_running()?;

        // With namespaces disabled, the default namespace can be auto-created,
        // otherwise it's an error.
        // FIXME: move the default namespace check out of this function.
        if self.inner.allow_lazy_creation || namespace == NamespaceName::default() {
            tracing::trace!("auto-creating the namespace");
        } else if self.inner.metadata.exists(&namespace).await {
            return Err(Error::NamespaceAlreadyExist(namespace.to_string()));
        }

        let db_config = Arc::new(db_config);
        let handle = self.inner.metadata.handle(namespace.clone()).await;
        tracing::debug!("storing db config");
        handle.store(db_config).await?;
        tracing::debug!("completed storing db config, loading namespace");
        if lock.is_none() {
            let ns = self
                .make_namespace(&namespace, handle, restore_option)
                .await?;
            lock.replace(ns);
        }
        let ns = lock.as_ref().expect("created namespace");
        managed_schema::migrate_to_latest(ns, &self.inner.metadata).await?;
        self.inner.store.retain(&lease).await;

        tracing::debug!("completed loading namespace");

        Ok(())
    }

    pub async fn shutdown(self) -> crate::Result<()> {
        let mut set = JoinSet::new();
        for entry in self.inner.store.close() {
            let snapshot_at_shutdown = self.inner.snapshot_at_shutdown;
            set.spawn(async move {
                let mut lock = entry.write().await;
                if let Some(ns) = lock.take() {
                    ns.shutdown(snapshot_at_shutdown).await?;
                }
                Ok::<_, anyhow::Error>(())
            });
        }

        while let Some(_) = set.join_next().await.transpose()?.transpose()? {}

        self.inner.metadata.shutdown().await?;
        self.inner.store.clear().await;
        Ok(())
    }

    pub(crate) async fn stats(&self, namespace: NamespaceName) -> crate::Result<Arc<Stats>> {
        self.with(namespace, |ns| ns.stats.clone()).await
    }

    pub(crate) fn broadcaster(&self, namespace: NamespaceName) -> BroadcasterHandle {
        self.inner.broadcasters.handle(namespace)
    }

    pub(crate) fn subscribe(
        &self,
        namespace: NamespaceName,
        table: String,
    ) -> BroadcastStream<BroadcastMsg> {
        self.inner.broadcasters.subscribe(namespace, table)
    }

    pub(crate) fn unsubscribe(&self, namespace: NamespaceName, table: &String) {
        self.inner.broadcasters.unsubscribe(namespace, table);
    }

    pub(crate) async fn config_store(
        &self,
        namespace: NamespaceName,
    ) -> crate::Result<MetaStoreHandle> {
        self.with(namespace, |ns| ns.db_config_store.clone()).await
    }

    pub(crate) fn meta_store(&self) -> &MetaStore {
        &self.inner.metadata
    }

    fn get_configurator(&self) -> &DynConfigurator {
        match self.inner.db_kind {
            DatabaseKind::Primary => self.inner.configurators.configure_primary().unwrap(),
            DatabaseKind::Replica => self.inner.configurators.configure_replica().unwrap(),
        }
    }

    async fn cleanup(
        &self,
        namespace: &NamespaceName,
        db_config: &DatabaseConfig,
        prune_all: bool,
        bottomless_db_id_init: NamespaceBottomlessDbIdInit,
    ) -> crate::Result<()> {
        self.get_configurator()
            .cleanup(namespace, db_config, prune_all, bottomless_db_id_init)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use libsql_replication::rpc::replication::sync_response::Message;
    use tokio::sync::{mpsc, Semaphore};
    use tokio::time::Duration;
    use tokio_stream::StreamExt;

    use super::*;
    use crate::namespace::configurator::BaseNamespaceConfig;
    use crate::namespace::meta_store::metastore_connection_maker;
    use crate::rpc::replication::replication_log::{ReplicationLogService, SyncQuery};
    use crate::Server;

    #[tokio::test]
    async fn sync_survives_namespace_eviction_during_lookup() {
        let dir = tempfile::tempdir().unwrap();
        let server: Server = Server {
            path: dir.path().into(),
            disable_namespaces: false,
            ..Default::default()
        };
        let (connect, wal_manager) = metastore_connection_maker(None, &server.path)
            .await
            .unwrap();
        let metadata = MetaStore::new(
            server.meta_store_config.clone(),
            &server.path,
            connect().unwrap(),
            wal_manager,
        )
        .await
        .unwrap();
        let (stats_sender, _stats_receiver) = mpsc::channel(16);
        let base_config = BaseNamespaceConfig {
            base_path: server.path.clone(),
            extensions: Arc::new([]),
            stats_sender,
            max_response_size: server.db_config.max_response_size,
            max_total_response_size: server.db_config.max_total_response_size,
            max_concurrent_connections: Arc::new(Semaphore::new(server.max_concurrent_connections)),
            max_concurrent_requests: server.db_config.max_concurrent_requests,
            encryption_config: None,
            disable_intelligent_throttling: server.db_config.disable_intelligent_throttling,
            connection_creation_timeout: None,
        };
        let (configurators, _) = server
            .legacy_configurators(base_config, None, None)
            .await
            .unwrap();
        let store = NamespaceStore::new(
            false,
            false,
            1,
            metadata,
            configurators,
            DatabaseKind::Primary,
        )
        .await
        .unwrap();
        let namespace = NamespaceName::from_string("tenant".to_owned()).unwrap();
        store
            .create(namespace.clone(), RestoreOption::Latest, Default::default())
            .await
            .unwrap();

        let cache = &store.inner.store;
        let entry = cache.pin(&namespace).unwrap().entry.clone();
        // Stop sync between the cache lookup and reading the entry.
        let guard = entry.write().await;
        let replication = ReplicationLogService::new(store.clone(), None, false, false);
        let sync = replication.sync(namespace.clone(), SyncQuery::default());
        tokio::pin!(sync);
        assert!(futures::poll!(&mut sync).is_pending());

        // Explicit invalidation runs the same listener as capacity eviction.
        let evict = cache.invalidate(&namespace);
        tokio::pin!(evict);
        drop(guard);

        // Poll eviction first so it can clear the entry before the waiting sync reads it.
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            match futures::poll!(&mut evict) {
                Poll::Ready(()) => sync.await,
                Poll::Pending => tokio::join!(evict, sync).1,
            }
        })
        .await
        .expect("eviction and sync should both finish");
        let mut sync =
            result.expect("evicting an existing namespace must not break its initial sync");
        assert!(store.exists(&namespace).await);

        cache.invalidate(&namespace).await;
        assert!(entry.read().await.is_some(), "the sync still holds a lease");
        let mut trailer = None;
        while let Some(message) = sync.messages.next().await {
            if let Some(Message::Trailer(value)) = message.unwrap().message {
                trailer = Some(value);
            }
        }
        assert!(!trailer.unwrap().log_id.is_empty());
        store.clone().shutdown().await.unwrap();
    }
}
