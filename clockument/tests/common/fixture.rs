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
use automerge::{Automerge, Prop, ReadDoc, transaction::Transaction};
use autosurgeon::{Hydrate, Reconcile};
use clockument::{
    dependency::{DependencyResolver, MaterializationCache},
    document_ref::DocumentRef,
    gated_storage::{ClockumentIdentification, ClockumentIdentifier, DocumentSyncer, GatedStorage},
    heads::Heads,
};
use future_form::Sendable;
use futures::future::BoxFuture;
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
    remote_heads::RemoteHeads,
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

impl DocumentData {
    fn touch(tx: &mut Transaction) {
        let mut this: Self = autosurgeon::hydrate(tx).expect("hydrate failure");
        this.data += 1;
        autosurgeon::reconcile(tx, this).expect("reconcile failure");
    }
}

#[derive(Debug)]
struct TestIdentifier {}

impl ClockumentIdentifier for TestIdentifier {
    fn size_limit(&self) -> usize {
        99999usize
    }

    fn identify(&self, tx: &Transaction<'_>) -> ClockumentIdentification {
        match tx
            .get(automerge::ROOT, Prop::Map("type".into()))
            .expect("automerge error")
        {
            Some((val, _id)) => match val.as_str() {
                Some(s) => {
                    if s == "clockument" {
                        ClockumentIdentification::Yes
                    } else {
                        ClockumentIdentification::No
                    }
                }
                None => ClockumentIdentification::No,
            },
            None => ClockumentIdentification::No,
        }
    }
}

#[derive(Debug)]
struct TestMaterializationCache {
    storage: MemoryStorage,
}

#[derive(thiserror::Error, Debug)]
enum TestMaterializationCacheError {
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
struct TestSyncer {
    peer: OnceLock<Arc<Peer>>,
}

#[derive(Error, Debug)]
enum TestSyncerError {
    #[error("no such peer")]
    NoSuchPeer,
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
            Peer::sync(this_peer.clone(), p.clone(), id).await;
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
struct TestResolver {}

impl DependencyResolver for TestResolver {
    fn get_dependencies(&self, tx: &Transaction) -> HashSet<DocumentRef> {
        let data: DocumentData = autosurgeon::hydrate(tx).unwrap();
        data.deps.into_iter().collect()
    }

    fn max_search_depth(&self) -> Option<usize> {
        None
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
    ) -> Self {
        Self {
            // TODO: probably fix the arc spam
            storage: GatedStorage::new(
                inner_storage,
                Arc::new(TestIdentifier {}),
                cache,
                syncer,
                Arc::new(TestResolver {}),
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

pub struct Peer {
    pub storage: Arc<dyn DynStorage>,
    pub cache: Arc<TestMaterializationCache>,
    peers: Arc<std::sync::Mutex<HashMap<PeerId, Arc<Peer>>>>,
    ping: Duration,
    last_peer_id: AtomicUsize,
    sync_count: AtomicUsize,
}

impl fmt::Debug for Peer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        Ok(())
    }
}

pub enum StorageMode {
    Gated,
    NotGated,
}

impl Peer {
    pub fn new(ping: Duration, mode: StorageMode) -> Arc<Self> {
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
                let this = Arc::new(Self {
                    storage: Arc::new(GatedDynStorage::new(
                        syncer.clone(),
                        cache.clone(),
                        inner_storage,
                    )),
                    ping,
                    cache,
                    peers: Default::default(),
                    last_peer_id: Default::default(),
                    sync_count: Default::default(),
                });
                syncer.peer.set(this.clone());
                this
            }
            StorageMode::NotGated => {
                let storage = Arc::new(MemoryDynStorage::new());
                let cache = Arc::new(TestMaterializationCache {
                    storage: storage.storage.clone(),
                });
                Arc::new(Self {
                    storage,
                    cache,
                    ping,
                    peers: Default::default(),
                    last_peer_id: Default::default(),
                    sync_count: Default::default(),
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

    fn insert_connection(&self, other: Arc<Peer>) {
        let id = self.last_peer_id.fetch_add(1usize, Ordering::Relaxed);
        let mut peers = self.peers.lock().unwrap();
        let mut id_bytes = Vec::from(id.to_le_bytes());
        id_bytes.resize(32, 0);
        let id = PeerId::new(id_bytes.try_into().unwrap());

        peers.insert(id, other);

        // todo: should we do a catchup here? or in the test?
    }

    fn remove_connection(&self, other: Arc<Peer>) {
        let mut peers = self.peers.lock().unwrap();

        let peer_id = peers
            .iter()
            .find_map(|(id, peer)| Arc::ptr_eq(peer, &other).then_some(*id));

        if let Some(peer_id) = peer_id {
            peers.remove(&peer_id);
        }
    }

    pub async fn sync(peer_a: Arc<Self>, peer_b: Arc<Self>, id: SedimentreeId) {
        tokio::time::sleep(peer_a.ping + peer_b.ping).await;
        peer_a.sync_from(peer_b.clone(), id).await;
        peer_b.sync_from(peer_a, id).await;
    }

    async fn sync_from(&self, other: Arc<Self>, id: SedimentreeId) {
        self.sync_count.fetch_add(1, Ordering::Relaxed);
        let commits = other
            .storage
            .load_loose_commits(id)
            .await
            .expect("storage error");
        let fragments = other
            .storage
            .load_fragments(id)
            .await
            .expect("storage error");
        self.storage
            .save_batch(id, commits, fragments)
            .await
            .expect("storage error");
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

    pub async fn store_doc(&self, doc: Automerge, id: SedimentreeId) {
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
        // todo: do we need to somehow handle loose commits?
        // todo (ask brooke): does this even work?
        // todo (ask brooke): do we ever need to call save_sedimentree_id
        self.storage
            .save_batch(id, Vec::new(), verified)
            .await
            .expect("storage error");
    }
}
