use std::{
    collections::{BTreeSet, HashMap, HashSet},
    error::Error,
    fmt,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use automerge::{Automerge, transaction::Transaction};
use autosurgeon::{Hydrate, Reconcile};
use clockument::{
    dependency::{DependencyResolver, MaterializationCache},
    document_ref::DocumentRef,
    gated_storage::{ClockumentIdentification, ClockumentIdentifier, DocumentSyncer, GatedStorage},
    heads::Heads,
};
use future_form::Sendable;
use sedimentree_core::{
    blob::{Blob, verified::VerifiedBlobMeta},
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
use subduction_crypto::{signer::memory::MemorySigner, verified_meta::VerifiedMeta};
use thiserror::Error;

#[derive(Hydrate, Reconcile)]
pub struct DocumentData {
    pub deps: Vec<DocumentRef>,
    pub data: u32,
    pub is_clockument: bool,
}

#[derive(Debug)]
struct TestIdentifier {}

impl ClockumentIdentifier for TestIdentifier {
    fn size_limit(&self) -> usize {
        99999usize
    }

    fn identify(&self, tx: &Transaction<'_>) -> ClockumentIdentification {
        let data: DocumentData = autosurgeon::hydrate(tx).unwrap();
        if data.is_clockument {
            ClockumentIdentification::Yes
        } else {
            ClockumentIdentification::No
        }
    }
}

#[derive(Debug)]
pub struct TestMaterializationCache {
    storage: MemoryStorage,
}

#[derive(thiserror::Error, Debug)]
pub enum TestMaterializationCacheError {
    #[error(transparent)]
    Storage(#[from] MemoryStorageError),
}

fn apply_blobs(blobs: Vec<Blob>, doc: &mut Automerge) {
    let mut blobs = blobs;
    // Sort the blob by size, because Brooke told me to (I forgor why)
    blobs.sort_by(|a, b| b.contents().len().cmp(&a.contents().len()));
    let concat =
        blobs
            .into_iter()
            .map(|b| b.as_slice().to_vec())
            .fold(Vec::new(), |mut acc, el| {
                acc.extend(el);
                acc
            });
    doc.load_incremental(&concat)
        .expect("automerge error occurred");
}

#[async_trait]
impl MaterializationCache for TestMaterializationCache {
    type Error = TestMaterializationCacheError;

    async fn materialize_document(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<Arc<Automerge>>, Self::Error> {
        // Naive implementation: Always materialize directly from sedimentree storage
        let mut blobs = Vec::new();

        let commits_fut = Storage::<Sendable>::load_loose_commits(&self.storage, id);
        for verified in commits_fut.await.map_err(|e| Self::Error::Storage(e))? {
            blobs.push(verified.blob().clone());
        }

        let fragments_fut = Storage::<Sendable>::load_fragments(&self.storage, id);
        for verified in fragments_fut.await.map_err(|e| Self::Error::Storage(e))? {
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
pub struct TestSyncer {
    peer: OnceLock<Arc<BasicPeer>>,
}

#[derive(Error, Debug)]
pub enum TestSyncerError {
    #[error("no such peer")]
    NoSuchPeer,
    #[error("sync of this document with this peer is blocked (simulated failure)")]
    Blocked,
}

#[async_trait]
impl DocumentSyncer for TestSyncer {
    type Error = TestSyncerError;
    async fn sync(&self, peer: PeerId, id: SedimentreeId) -> Result<Vec<CommitId>, Self::Error> {
        let this_peer = self.peer.get().unwrap().clone();
        let peer = {
            let peers = this_peer.peers.lock().unwrap();
            peers.get(&peer).cloned()
        };
        if let Some(p) = peer {
            if this_peer.link_blocked(&p, id) {
                return Err(TestSyncerError::Blocked);
            }
            this_peer.sync(p.clone(), id).await;
            let commits = p.storage.load_loose_commits(id).await.unwrap();
            let frags = p.storage.load_fragments(id).await.unwrap();
            let tree = Sedimentree::new(
                frags.into_iter().map(|c| c.into_full_parts().1).collect(),
                commits.into_iter().map(|c| c.into_full_parts().1).collect(),
            );
            return Ok(tree.heads(&CountLeadingZeroBytes));
        } else {
            Err(TestSyncerError::NoSuchPeer)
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

#[derive(Debug)]
pub struct TestResolver {
    max_search_depth: Option<usize>,
}

impl DependencyResolver for TestResolver {
    fn get_dependencies(&self, tx: &Transaction) -> HashSet<DocumentRef> {
        if Heads::from(tx.get_heads()) == Heads::default() {
            return HashSet::new();
        }
        let data: DocumentData = autosurgeon::hydrate(tx).unwrap();
        data.deps.into_iter().collect()
    }

    fn max_search_depth(&self) -> Option<usize> {
        self.max_search_depth
    }
}

type BoxError = Box<dyn Error + Send + Sync>;

#[async_trait]
pub trait DynStorage: Send + Sync {
    async fn load_loose_commits(
        &self,
        id: SedimentreeId,
    ) -> Result<Vec<VerifiedMeta<LooseCommit>>, BoxError>;

    async fn load_fragments(
        &self,
        id: SedimentreeId,
    ) -> Result<Vec<VerifiedMeta<Fragment>>, BoxError>;

    async fn save_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> Result<(), BoxError>;
}

pub struct GatedDynStorage {
    storage: GatedStorage<
        MemoryStorage,
        TestIdentifier,
        TestMaterializationCache,
        TestSyncer,
        TestResolver,
        MemoryMinimizedTreeStore,
    >,
}

impl GatedDynStorage {
    pub fn new(
        syncer: Arc<TestSyncer>,
        cache: Arc<TestMaterializationCache>,
        inner_storage: Arc<MemoryStorage>,
        max_search_depth: Option<usize>,
    ) -> Self {
        Self {
            // TODO: probably fix the arc spam
            storage: GatedStorage::new(
                inner_storage,
                Arc::new(TestIdentifier {}),
                cache,
                syncer,
                Arc::new(TestResolver { max_search_depth }),
                Arc::new(MemoryMinimizedTreeStore::new()),
            ),
        }
    }
}

#[async_trait]
impl DynStorage for GatedDynStorage {
    async fn load_loose_commits(
        &self,
        id: SedimentreeId,
    ) -> Result<Vec<VerifiedMeta<LooseCommit>>, BoxError> {
        self.storage
            .load_loose_commits(id)
            .await
            .map_err(|e| BoxError::from(e))
    }

    async fn load_fragments(
        &self,
        id: SedimentreeId,
    ) -> Result<Vec<VerifiedMeta<Fragment>>, BoxError> {
        self.storage
            .load_fragments(id)
            .await
            .map_err(|e| BoxError::from(e))
    }

    async fn save_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> Result<(), BoxError> {
        self.storage
            .save_batch(id, commits, fragments)
            .await
            .map_err(|e| BoxError::from(e))?;
        Ok(())
    }
}
pub struct MemoryDynStorage {
    storage: MemoryStorage,
}

impl MemoryDynStorage {
    pub fn new() -> Self {
        Self {
            storage: MemoryStorage::new(),
        }
    }
}

#[async_trait]
impl DynStorage for MemoryDynStorage {
    async fn load_loose_commits(
        &self,
        id: SedimentreeId,
    ) -> Result<Vec<VerifiedMeta<LooseCommit>>, BoxError> {
        Storage::<Sendable>::load_loose_commits(&self.storage, id)
            .await
            .map_err(|e| BoxError::from(e))
    }

    async fn load_fragments(
        &self,
        id: SedimentreeId,
    ) -> Result<Vec<VerifiedMeta<Fragment>>, BoxError> {
        Storage::<Sendable>::load_fragments(&self.storage, id)
            .await
            .map_err(|e| BoxError::from(e))
    }

    async fn save_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> Result<(), BoxError> {
        Storage::<Sendable>::save_batch(&self.storage, id, commits, fragments)
            .await
            .map_err(|e| BoxError::from(e))?;
        Ok(())
    }
}

pub struct BasicPeer {
    // this is AWFUL but it's just for tests so who cares
    pub storage: Arc<dyn DynStorage>,
    pub cache: Arc<TestMaterializationCache>,
    gated_storage: Option<Arc<GatedDynStorage>>,
    peers: Arc<std::sync::Mutex<HashMap<PeerId, Arc<BasicPeer>>>>,
    ping: Duration,
    last_peer_id: AtomicUsize,
    sync_count: AtomicUsize,
    raw_storage: MemoryStorage,
    /// (address of other peer, document) pairs where sync should fail
    blocked: std::sync::Mutex<HashSet<(usize, SedimentreeId)>>,
}

impl fmt::Debug for BasicPeer {
    fn fmt(&self, _f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        Ok(())
    }
}

pub enum StorageMode {
    Gated,
    NotGated,
}

impl BasicPeer {
    pub fn new(ping: Duration, mode: StorageMode, max_search_depth: Option<usize>) -> Arc<Self> {
        match mode {
            StorageMode::Gated => {
                let syncer = Arc::new(TestSyncer {
                    peer: Default::default(),
                });
                // this is technically unnecessary... I'm spamming arc a lil too much I think
                let inner_storage = Arc::new(MemoryStorage::new());
                let cache = Arc::new(TestMaterializationCache {
                    storage: (*inner_storage).clone(),
                });
                let raw = (*inner_storage).clone();
                let dyn_storage = Arc::new(GatedDynStorage::new(
                    syncer.clone(),
                    cache.clone(),
                    inner_storage,
                    max_search_depth,
                ));
                let this = Arc::new(Self {
                    storage: dyn_storage.clone(),
                    ping,
                    cache,
                    gated_storage: Some(dyn_storage),
                    peers: Default::default(),
                    last_peer_id: Default::default(),
                    sync_count: Default::default(),
                    raw_storage: raw,
                    blocked: Default::default(),
                });
                syncer.peer.set(this.clone()).expect("didn't work");
                this
            }
            StorageMode::NotGated => {
                let storage = Arc::new(MemoryDynStorage::new());
                let cache = Arc::new(TestMaterializationCache {
                    storage: storage.storage.clone(),
                });
                let raw = storage.storage.clone();
                Arc::new(Self {
                    storage,
                    cache,
                    ping,
                    gated_storage: None,
                    peers: Default::default(),
                    last_peer_id: Default::default(),
                    sync_count: Default::default(),
                    raw_storage: raw,
                    blocked: Default::default(),
                })
            }
        }
    }
    pub async fn connect(peer_a: Arc<Self>, peer_b: Arc<Self>) {
        // not sure if this estimation is particularly correct
        tokio::time::sleep(peer_a.ping + peer_b.ping).await;
        peer_a.insert_connection(peer_b.clone());
        peer_b.insert_connection(peer_a);
    }

    pub async fn disconnect(peer_a: Arc<Self>, peer_b: Arc<Self>) {
        // this should be instant I think? since peer_a is initiating the disconnection
        peer_a.remove_connection(peer_b.clone());
        // it should take a second for peer_b to get the memo...
        tokio::time::sleep(peer_b.ping).await;
        peer_b.remove_connection(peer_a);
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

    pub async fn request_sync(&self, id: SedimentreeId) {
        // For peers with gated storage, all syncs must happen by request.
        if let Some(storage) = &self.gated_storage {
            storage.storage.sync(id).await.unwrap();
        }
        // For regular storage, we can sync directly
        else {
            let peers = self.peers.lock().unwrap().clone();
            for (_, peer) in peers {
                self.sync_from(peer, id).await;
            }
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
    // TOOD (ask brooke?): Does this even work?
    async fn sync_from(&self, other: Arc<Self>, id: SedimentreeId) -> bool {
        if self.link_blocked(&other, id) {
            return false;
        }
        self.sync_count.fetch_add(1, Ordering::Relaxed);
        let other_commits = other
            .storage
            .load_loose_commits(id)
            .await
            .expect("storage error");
        let other_fragments = other
            .storage
            .load_fragments(id)
            .await
            .expect("storage error");

        let self_commits = self
            .storage
            .load_loose_commits(id)
            .await
            .expect("storage error");
        let self_fragments = self
            .storage
            .load_fragments(id)
            .await
            .expect("storage error");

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

        self.storage
            .save_batch(id, commits, fragments)
            .await
            .expect("storage error");
        return true;
    }

    /// Simulate a broken link: syncing document `id` between `self` and `other` fails in both directions.
    /// Other documents, and other peers, are unaffected.
    pub fn block_doc_with(&self, other: &Arc<BasicPeer>, id: SedimentreeId) {
        self.blocked
            .lock()
            .unwrap()
            .insert((Arc::as_ptr(other) as usize, id));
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

    pub fn sync_count(&self) -> usize {
        self.sync_count.load(Ordering::Relaxed)
    }

    pub async fn has_heads(&self, doc: &DocumentRef) -> bool {
        self.cache
            .has_heads(doc.id(), doc.heads())
            .await
            .expect("has heads failed")
    }

    pub async fn track_insert(&self, doc: &DocumentRef) {
        if let Some(gated) = &self.gated_storage {
            gated.storage.track_insert(doc).await;
        }
    }

    pub async fn store_doc(&self, doc: Automerge, id: SedimentreeId) {
        let verified = Self::seal_fragments(doc, id).await;
        // todo: do we need to somehow handle loose commits?
        // todo (ask brooke): does this even work?
        // todo (ask brooke): do we ever need to call save_sedimentree_id
        self.storage
            .save_batch(id, Vec::new(), verified)
            .await
            .expect("storage error");
    }

    // bypass gated storage
    pub async fn store_doc_ungated(&self, doc: Automerge, id: SedimentreeId) {
        let verified = Self::seal_fragments(doc, id).await;
        Storage::<Sendable>::save_batch(&self.raw_storage, id, Vec::new(), verified)
            .await
            .expect("storage error");
    }

    async fn seal_fragments(doc: Automerge, id: SedimentreeId) -> Vec<VerifiedMeta<Fragment>> {
        let frags = doc.fragments(..);
        let bundle = doc.bundle_fragments(frags.clone());
        let mut verified = Vec::new();
        for (frag, blob) in frags.into_iter().zip(bundle) {
            let mut boundary = BTreeSet::new();
            for bound in frag.boundary {
                boundary.insert(CommitId::new(bound.0));
            }

            let checkpoints = frag
                .checkpoints
                .into_iter()
                .map(|c| CommitId::new(c.0))
                .collect::<Vec<_>>();

            // todo: probably don't generate every time; keep it per peer
            let verified_meta: VerifiedMeta<Fragment> = VerifiedMeta::seal::<Sendable, _>(
                &MemorySigner::generate(),
                (
                    id,
                    CommitId::new(frag.head.0),
                    boundary,
                    checkpoints.to_vec(),
                ),
                VerifiedBlobMeta::new(Blob::new(blob)),
            )
            .await
            .expect("signing error");
            verified.push(verified_meta);
        }
        verified
    }
}
