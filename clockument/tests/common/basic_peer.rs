use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use automerge::Automerge;
use clockument::{
    dependency::MaterializationCache,
    document_ref::DocumentRef,
    gated_storage::{DocumentSyncer, GatedStorage},
    heads::Heads,
};
use future_form::Sendable;
use sedimentree_core::{
    depth::CountLeadingZeroBytes,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::Sedimentree,
};
use subduction_core::{
    minimized_tree_store::memory::MemoryMinimizedTreeStore,
    peer::id::PeerId,
    storage::{
        memory::{MemoryStorage, MemoryStorageError},
        traits::Storage,
    },
};
use subduction_crypto::verified_meta::VerifiedMeta;
use thiserror::Error;

use crate::common::{
    fixture::{Peer, StorageBackend, StorageMode, TestIdentifier, TestResolver, apply_blobs},
    utils::{put_in_storage, seal_fragments},
};

impl<Syncer: DocumentSyncer, Cache: MaterializationCache> StorageBackend<Syncer, Cache> {
    pub async fn save_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> usize {
        match self {
            StorageBackend::Gated(s) => s.save_batch(id, commits, fragments).await.unwrap(),
            StorageBackend::NotGated(s) => {
                Storage::<Sendable>::save_batch(s, id, commits, fragments)
                    .await
                    .unwrap()
            }
        }
    }

    pub async fn load_loose_commits(&self, id: SedimentreeId) -> Vec<VerifiedMeta<LooseCommit>> {
        match self {
            StorageBackend::Gated(s) => s.load_loose_commits(id).await.unwrap(),
            StorageBackend::NotGated(s) => Storage::<Sendable>::load_loose_commits(s, id)
                .await
                .unwrap(),
        }
    }
    pub async fn load_fragments(&self, id: SedimentreeId) -> Vec<VerifiedMeta<Fragment>> {
        match self {
            StorageBackend::Gated(s) => s.load_fragments(id).await.unwrap(),
            StorageBackend::NotGated(s) => {
                Storage::<Sendable>::load_fragments(s, id).await.unwrap()
            }
        }
    }
}

#[derive(Debug)]
pub struct BasicCache {
    pub storage: OnceLock<StorageBackend<BasicSyncer, Self>>,
}

#[derive(thiserror::Error, Debug)]
pub enum BasicCacheError {
    #[error(transparent)]
    Storage(#[from] MemoryStorageError),
}

#[async_trait]
impl MaterializationCache for BasicCache {
    type Error = BasicCacheError;

    async fn materialize_document(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<Arc<Automerge>>, Self::Error> {
        // Naive implementation: Always materialize directly from sedimentree storage
        let mut blobs = Vec::new();

        let commits = self.storage.get().unwrap().load_loose_commits(id).await;
        for verified in commits {
            blobs.push(verified.blob().clone());
        }
        let frags = self.storage.get().unwrap().load_fragments(id).await;
        for verified in frags {
            blobs.push(verified.blob().clone());
        }

        if blobs.is_empty() {
            return Ok(None);
        }

        let mut doc = Automerge::new();

        apply_blobs(blobs, &mut doc);

        Ok(Some(Arc::new(doc)))
    }

    async fn has_heads(&self, id: SedimentreeId, heads: &Heads) -> Result<bool, Self::Error> {
        let Some(doc) = self.materialize_document(id).await? else {
            return Ok(false);
        };
        if heads
            .iter()
            .any(|h| doc.get_change_meta_by_hash(h).is_none())
        {
            return Ok(false);
        }
        // TODO: ensure no shared ancestry between heads?
        Ok(true)
    }

    async fn size(&self, id: SedimentreeId) -> Result<usize, Self::Error> {
        let Some(doc) = self.materialize_document(id).await? else {
            return Ok(0usize);
        };
        let saved = doc.save_nocompress();
        Ok(saved.len())
    }
}

#[derive(Debug)]
pub struct BasicSyncer {
    pub peer: OnceLock<Arc<BasicPeer>>,
}

#[derive(Error, Debug)]
pub enum BasicSyncerError {
    #[error("no such peer")]
    NoSuchPeer,
    #[error("sync of this document with this peer is blocked (simulated failure)")]
    Blocked,
}

#[async_trait]
impl DocumentSyncer for BasicSyncer {
    type Error = BasicSyncerError;
    async fn sync(&self, peer: PeerId, id: SedimentreeId) -> Result<Vec<CommitId>, Self::Error> {
        let this_peer = self.peer.get().unwrap().clone();
        let peer = {
            let peers = this_peer.peers.lock().unwrap();
            peers.get(&peer).cloned()
        };
        if let Some(p) = peer {
            if this_peer.link_blocked(&p, id) {
                return Err(BasicSyncerError::Blocked);
            }
            this_peer.sync(p.clone(), id).await;
            let commits = p.storage.load_loose_commits(id).await;
            let frags = p.storage.load_fragments(id).await;
            let tree = Sedimentree::new(
                frags.into_iter().map(|c| c.into_full_parts().1).collect(),
                commits.into_iter().map(|c| c.into_full_parts().1).collect(),
            );
            return Ok(tree.heads(&CountLeadingZeroBytes));
        } else {
            Err(BasicSyncerError::NoSuchPeer)
        }
    }

    async fn peers(&self) -> HashSet<PeerId> {
        self.peer
            .get()
            .unwrap()
            .peers
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }
}

pub struct BasicPeer {
    pub storage: StorageBackend<BasicSyncer, BasicCache>,
    pub cache: Arc<BasicCache>,
    peers: Arc<std::sync::Mutex<HashMap<PeerId, Arc<BasicPeer>>>>,
    ping: Duration,
    last_peer_id: AtomicUsize,
    sync_count: AtomicUsize,
    /// (address of other peer, document) pairs where sync should fail
    blocked: std::sync::Mutex<HashSet<(usize, SedimentreeId)>>,
}

impl fmt::Debug for BasicPeer {
    fn fmt(&self, _f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        Ok(())
    }
}

impl BasicPeer {
    pub async fn new_with_data(
        ping: Duration,
        mode: StorageMode,
        max_search_depth: Option<usize>,
        data: Vec<(SedimentreeId, Automerge)>,
    ) -> Arc<Self> {
        let inner_storage = MemoryStorage::new();
        put_in_storage(&inner_storage, data).await;
        match mode {
            StorageMode::Gated => {
                let syncer = Arc::new(BasicSyncer {
                    peer: Default::default(),
                });
                let cache = Arc::new(BasicCache {
                    storage: Default::default(),
                });

                let storage = StorageBackend::Gated(GatedStorage::new(
                    Arc::new(inner_storage.clone()),
                    Arc::new(TestIdentifier {}),
                    cache.clone(),
                    syncer.clone(),
                    Arc::new(TestResolver { max_search_depth }),
                    Arc::new(MemoryMinimizedTreeStore::new()),
                ));

                let this = Arc::new(Self {
                    storage: storage.clone(),
                    ping,
                    cache: cache.clone(),
                    peers: Default::default(),
                    last_peer_id: Default::default(),
                    sync_count: Default::default(),
                    blocked: Default::default(),
                });
                syncer.peer.set(this.clone()).expect("didn't work");
                cache.storage.set(storage.clone()).expect("didn't work");
                this
            }
            StorageMode::NotGated => {
                let storage =
                    StorageBackend::<BasicSyncer, BasicCache>::NotGated(inner_storage.clone());
                let lock = OnceLock::new();
                lock.set(storage.clone()).unwrap();
                let cache = Arc::new(BasicCache { storage: lock });
                Arc::new(Self {
                    storage,
                    cache,
                    ping,
                    peers: Default::default(),
                    last_peer_id: Default::default(),
                    sync_count: Default::default(),
                    blocked: Default::default(),
                })
            }
        }
    }

    pub async fn new(
        ping: Duration,
        mode: StorageMode,
        max_search_depth: Option<usize>,
    ) -> Arc<Self> {
        Self::new_with_data(ping, mode, max_search_depth, Default::default()).await
    }

    fn insert_connection(&self, other: Arc<BasicPeer>) {
        let id = self.last_peer_id.fetch_add(1usize, Ordering::Relaxed);
        let mut peers = self.peers.lock().unwrap();
        let mut id_bytes = Vec::from(id.to_le_bytes());
        id_bytes.resize(32, 0);
        let id = PeerId::new(id_bytes.try_into().unwrap());

        peers.insert(id, other);

        // todo: should we do a catchup here? or in the test?
    }

    fn remove_connection(&self, other: Arc<BasicPeer>) {
        let mut peers = self.peers.lock().unwrap();

        let peer_id = peers
            .iter()
            .find_map(|(id, peer)| Arc::ptr_eq(peer, &other).then_some(*id));

        if let Some(peer_id) = peer_id {
            peers.remove(&peer_id);
        }
    }
    async fn sync(&self, other: Arc<Self>, id: SedimentreeId) {
        tokio::time::sleep(self.ping + other.ping).await;
        if !self.sync_from(other.clone(), id).await {
            return;
        }

        // Automatically request a sync from the other side.
        // This might interact weirdly with some tests, since it's doing a lot of heavy lifting.
        // It's also backwards from the real world: in reality the other peer would receive a notification over the wire
        // and then decide whether to attempt a sync, and inform GatedStorage then.
        other.request_sync(id).await;
    }

    /// Download stuff from other, and insert into ourself.
    /// This had better be triggered from something in gated storage! (through DocumentSyncer)
    async fn sync_from(&self, other: Arc<Self>, id: SedimentreeId) -> bool {
        if self.link_blocked(&other, id) {
            return false;
        }
        self.sync_count.fetch_add(1, Ordering::Relaxed);
        let other_commits = other.storage.load_loose_commits(id).await;
        let other_fragments = other.storage.load_fragments(id).await;

        let self_commits = self.storage.load_loose_commits(id).await;
        let self_fragments = self.storage.load_fragments(id).await;

        let commits: Vec<_> = other_commits
            .iter()
            .filter(|other| {
                !self_commits
                    .iter()
                    .any(|verified| verified.payload() == other.payload())
            })
            .cloned()
            .collect();

        let fragments: Vec<_> = other_fragments
            .iter()
            .filter(|other| {
                !self_fragments
                    .iter()
                    .any(|verified| verified.payload() == other.payload())
            })
            .cloned()
            .collect();

        let rev_commits: Vec<_> = self_commits
            .iter()
            .filter(|other| {
                !other_commits
                    .iter()
                    .any(|verified| verified.payload() == other.payload())
            })
            .cloned()
            .collect();

        let rev_fragments: Vec<_> = self_fragments
            .iter()
            .filter(|other| {
                !other_fragments
                    .iter()
                    .any(|verified| verified.payload() == other.payload())
            })
            .cloned()
            .collect();

        if commits.len() == 0
            && fragments.len() == 0
            && rev_fragments.len() == 0
            && rev_commits.len() == 0
        {
            return false;
        }

        self.storage.save_batch(id, commits, fragments).await;
        return true;
    }

    fn link_blocked(&self, other: &BasicPeer, id: SedimentreeId) -> bool {
        let mine = self
            .blocked
            .lock()
            .unwrap()
            .contains(&(other as *const BasicPeer as usize, id));
        let theirs = other
            .blocked
            .lock()
            .unwrap()
            .contains(&(self as *const BasicPeer as usize, id));
        mine || theirs
    }
}

#[async_trait]
impl Peer for BasicPeer {
    async fn connect(peer_a: Arc<Self>, peer_b: Arc<Self>) {
        // not sure if this estimation is particularly correct
        tokio::time::sleep(peer_a.ping + peer_b.ping).await;
        peer_a.insert_connection(peer_b.clone());
        peer_b.insert_connection(peer_a);
    }

    async fn disconnect(peer_a: Arc<Self>, peer_b: Arc<Self>) {
        // this should be instant I think? since peer_a is initiating the disconnection
        peer_a.remove_connection(peer_b.clone());
        // it should take a second for peer_b to get the memo...
        tokio::time::sleep(peer_b.ping).await;
        peer_b.remove_connection(peer_a);
    }

    async fn request_sync(&self, id: SedimentreeId) {
        match &self.storage {
            // For peers with gated storage, all syncs must happen by request.
            StorageBackend::Gated(s) => {
                s.sync(id).await.unwrap();
            }
            // For regular storage, we can sync directly
            StorageBackend::NotGated(_s) => {
                let peers = self.peers.lock().unwrap().clone();
                for (_, peer) in peers {
                    self.sync_from(peer, id).await;
                }
            }
        };
    }
    async fn track_insert(&self, doc: &DocumentRef) {
        match &self.storage {
            StorageBackend::Gated(s) => s.track_insert(doc).await,
            StorageBackend::NotGated(_) => {}
        };
    }

    async fn store_doc(&self, doc: Automerge, id: SedimentreeId) {
        let verified = seal_fragments(doc, id).await;
        // todo: do we need to somehow handle loose commits?
        self.storage.save_batch(id, Vec::new(), verified).await;
    }

    fn block_doc_with(&self, other: &Arc<BasicPeer>, id: SedimentreeId) {
        self.blocked
            .lock()
            .unwrap()
            .insert((Arc::as_ptr(other) as usize, id));
    }

    fn sync_count(&self) -> usize {
        self.sync_count.load(Ordering::Relaxed)
    }

    async fn has_heads(&self, doc: &DocumentRef) -> bool {
        self.cache
            .has_heads(doc.id(), doc.heads())
            .await
            .expect("has heads failed")
    }
}
