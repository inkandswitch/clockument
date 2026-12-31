use std::{
    collections::{BTreeSet, HashMap, HashSet},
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
    blob::{Blob, BlobMeta},
    collections::Set,
    depth::CountLeadingZeroBytes,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::Sedimentree,
};
use subduction_core::{
    authenticated::{Authenticated, Direction},
    connection::test_utils::{ChannelTransport, InstantTimeout, TokioSpawn},
    effects::config::Config,
    handler::sync::SyncHandler,
    minimized_tree_store::memory::MemoryMinimizedTreeStore,
    peer::id::PeerId,
    policy::open::OpenPolicy,
    remote_heads::RemoteHeads,
    storage::{memory::MemoryStorage, traits::Storage},
    subduction::{Subduction, builder::SubductionBuilder},
    timeout::call::CallTimeout,
    transport::message::MessageTransport,
};
use subduction_crypto::signer::memory::MemorySigner;
use thiserror::Error;

use crate::common::{
    fixture::{Peer, StorageBackend, StorageMode, TestIdentifier, TestResolver, apply_blobs},
    utils::put_in_storage,
};

type Mst = MemoryMinimizedTreeStore<256>;
type Cfg<S> = Config<S, OpenPolicy, MemorySigner, InstantTimeout, TokioSpawn, Mst>;
type Conn = MessageTransport<ChannelTransport>;
type TestSyncHandler<S> = SyncHandler<Sendable, Cfg<S>, Conn, CountLeadingZeroBytes>;
type Subd<S> =
    Arc<Subduction<'static, Sendable, Cfg<S>, Conn, TestSyncHandler<S>, CountLeadingZeroBytes>>;

/// Result of ingesting an Automerge document.
pub struct IngestResult {
    pub sedimentree: Sedimentree,
    pub blobs: Vec<Blob>,
}

/// Ingest an Automerge document into a [`Sedimentree`].
///
/// Thin adapter over [`Automerge::fragments`] and
/// [`Automerge::bundle_fragments`]: maps each level-1+ `automerge::Fragment`
/// into a sedimentree [`Fragment`] and each level-0 fragment into a
/// [`LooseCommit`].
pub fn ingest_automerge(doc: &Automerge, sedimentree_id: SedimentreeId) -> IngestResult {
    let cached = doc.fragments(1..);
    let loose = doc.fragments(0..=0);
    let cached_bytes = doc.bundle_fragments(cached.iter().cloned());
    let loose_bytes = doc.bundle_fragments(loose.iter().cloned());

    let mut fragments = Vec::with_capacity(cached.len());
    let mut blobs = Vec::with_capacity(cached.len() + loose.len());
    let mut covered: Set<CommitId> = Set::new();
    for (f, raw) in cached.iter().zip(cached_bytes) {
        for m in &f.members {
            covered.insert(CommitId::new(m.0));
        }
        let blob = Blob::new(raw);
        let boundary: BTreeSet<CommitId> = f.boundary.iter().map(|h| CommitId::new(h.0)).collect();
        let checkpoints: Vec<CommitId> = f.checkpoints.iter().map(|h| CommitId::new(h.0)).collect();
        let meta = BlobMeta::new(&blob);
        fragments.push(
            Fragment::new(
                sedimentree_id,
                CommitId::new(f.head.0),
                boundary,
                &checkpoints,
                meta,
            )
            .unwrap(),
        );
        blobs.push(blob);
    }

    let mut loose_commits = Vec::with_capacity(loose.len());
    for (f, raw) in loose.iter().zip(loose_bytes) {
        let head = CommitId::new(f.head.0);
        let parents: BTreeSet<CommitId> = f.boundary.iter().map(|p| CommitId::new(p.0)).collect();
        let blob = Blob::new(raw);
        let meta = BlobMeta::new(&blob);
        loose_commits.push(LooseCommit::new(sedimentree_id, head, parents, meta).unwrap());
        blobs.push(blob);
    }

    IngestResult {
        sedimentree: Sedimentree::new(fragments, loose_commits),
        blobs,
    }
}

#[derive(Debug)]
pub struct SubdSyncer {
    peer: OnceLock<Arc<SubductionPeer>>,
}

#[async_trait]
impl DocumentSyncer for SubdSyncer {
    type Error = SubdSyncerError;
    async fn sync(&self, peer_id: PeerId, id: SedimentreeId) -> Result<Vec<CommitId>, Self::Error> {
        let this_peer = self.peer.get().unwrap().clone();
        let peer = {
            let peers = this_peer.peers.lock().await;
            peers
                .get(&peer_id)
                .cloned()
                .ok_or(SubdSyncerError::NoSuchPeer)?
        };

        if this_peer.link_blocked(&peer, id) {
            return Err(SubdSyncerError::Blocked);
        }
        let remote_heads = this_peer.sync_from(peer, id).await;
        return Ok(remote_heads.heads);
    }

    async fn peers(&self) -> HashSet<PeerId> {
        self.peer
            .get()
            .unwrap()
            .peers
            .lock()
            .await
            .keys()
            .cloned()
            .collect()
    }
}

#[derive(Error, Debug)]
pub enum SubdSyncerError {
    #[error("no such peer")]
    NoSuchPeer,
    #[error("sync of this document with this peer is blocked (simulated failure)")]
    Blocked,
}

#[derive(Debug)]
pub struct SubdCache {
    subd: OnceLock<SubdBackend>,
}

#[derive(Error, Debug)]
pub enum SubdCacheError {}

impl SubdCache {
    async fn materialize_generic<S>(
        &self,
        s: Subd<S>,
        id: SedimentreeId,
    ) -> Result<Option<Arc<Automerge>>, SubdCacheError>
    where
        S: Send + Sync + Storage<Sendable> + 'static,
        <S as Storage<Sendable>>::Error: Send + 'static,
    {
        let Some(blobs) = s.get_blobs(id).await.unwrap() else {
            return Ok(None);
        };

        let mut doc = Automerge::new();

        apply_blobs(blobs.into(), &mut doc);

        Ok(Some(Arc::new(doc)))
    }
}

#[async_trait]
impl MaterializationCache for SubdCache {
    type Error = SubdCacheError;

    async fn materialize_document(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<Arc<Automerge>>, Self::Error> {
        match &self.subd.get().unwrap() {
            SubdBackend::NotGated(s) => self.materialize_generic(s.clone(), id).await,
            SubdBackend::Gated(s) => self.materialize_generic(s.clone(), id).await,
        }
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

#[derive(Debug, Clone)]
enum SubdBackend {
    NotGated(Subd<MemoryStorage>),
    Gated(
        Subd<GatedStorage<MemoryStorage, TestIdentifier, SubdCache, SubdSyncer, TestResolver, Mst>>,
    ),
}

#[derive(Debug)]
pub struct SubductionPeer {
    storage: StorageBackend<SubdSyncer, SubdCache>,
    pub cache: Arc<SubdCache>,
    peers: Arc<tokio::sync::Mutex<HashMap<PeerId, Arc<Self>>>>,
    // TODO: Make a transport type that sleeps for fake lag
    ping: Duration,
    sync_count: AtomicUsize,
    /// (address of other peer, document) pairs where sync should fail
    blocked: std::sync::Mutex<HashSet<(usize, SedimentreeId)>>,

    subd: SubdBackend,
    peer_id: PeerId,
}

fn make_node<S>(storage: S, signer: MemorySigner) -> Subd<S>
where
    S: Send + Sync + Storage<Sendable> + 'static,
    // not sure what this does, but it seems to work?
    <S as Storage<Sendable>>::Error: Send + 'static,
{
    let (sd, _handler, listener, manager) = SubductionBuilder::new()
        .signer(signer)
        .storage(storage, Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, Conn>();
    tokio::spawn(listener);
    tokio::spawn(manager);
    sd
}

/// Connect A and B over a paired in-memory transport, registering each side's
/// authenticated connection.
async fn connect<SA, SB>(a: &Subd<SA>, a_id: PeerId, b: &Subd<SB>, b_id: PeerId)
where
    SA: Send + Sync + Storage<Sendable> + 'static,
    <SA as Storage<Sendable>>::Error: Send + 'static,
    SB: Send + Sync + Storage<Sendable> + 'static,
    <SB as Storage<Sendable>>::Error: Send + 'static,
{
    let (t_a, t_b) = ChannelTransport::pair();
    let conn_a = MessageTransport::new(t_a);
    let conn_b = MessageTransport::new(t_b);

    let auth_a: Authenticated<Conn, Sendable> =
        Authenticated::new_for_test(conn_a, b_id, Direction::Dialed);
    let auth_b: Authenticated<Conn, Sendable> =
        Authenticated::new_for_test(conn_b, a_id, Direction::Accepted);

    a.add_connection(auth_a)
        .await
        .expect("A registers connection");
    b.add_connection(auth_b)
        .await
        .expect("B registers connection");
}

impl SubductionPeer {
    pub async fn new_with_data(
        ping: Duration,
        mode: StorageMode,
        max_search_depth: Option<usize>,
        data: Vec<(SedimentreeId, Automerge)>,
    ) -> Arc<Self> {
        let inner_storage = MemoryStorage::new();
        put_in_storage(&inner_storage, data).await;
        let signer = MemorySigner::generate();
        let syncer = Arc::new(SubdSyncer {
            peer: Default::default(),
        });

        let cache = Arc::new(SubdCache {
            subd: Default::default(),
        });
        let (this, subd) = match mode {
            StorageMode::Gated => {
                let gated_storage = GatedStorage::new(
                    Arc::new(inner_storage.clone()),
                    Arc::new(TestIdentifier {}),
                    cache.clone(),
                    syncer.clone(),
                    Arc::new(TestResolver { max_search_depth }),
                    Arc::new(MemoryMinimizedTreeStore::new()),
                );

                let storage = StorageBackend::Gated(gated_storage.clone());
                let subd = make_node(gated_storage, signer.clone());
                let subd_backend = SubdBackend::Gated(subd.clone());

                let this = Arc::new(Self {
                    storage: storage.clone(),
                    ping,
                    cache: cache.clone(),
                    peers: Default::default(),
                    sync_count: Default::default(),
                    blocked: Default::default(),
                    subd: subd_backend.clone(),
                    peer_id: PeerId::from(signer.verifying_key()),
                });
                (this, subd_backend)
            }
            StorageMode::NotGated => {
                let storage = StorageBackend::NotGated(inner_storage.clone());
                let subd = make_node(inner_storage.clone(), signer.clone());
                let subd_backend = SubdBackend::NotGated(subd.clone());

                let this = Arc::new(Self {
                    storage: storage.clone(),
                    ping,
                    cache: cache.clone(),
                    peers: Default::default(),
                    sync_count: Default::default(),
                    blocked: Default::default(),
                    subd: subd_backend.clone(),
                    peer_id: PeerId::from(signer.verifying_key()),
                });
                (this, subd_backend)
            }
        };
        syncer.peer.set(this.clone()).expect("didn't work");
        cache.subd.set(subd).expect("didn't work");
        this
    }

    pub async fn new(
        ping: Duration,
        mode: StorageMode,
        max_search_depth: Option<usize>,
    ) -> Arc<Self> {
        Self::new_with_data(ping, mode, max_search_depth, Default::default()).await
    }

    async fn sync_from(&self, other: Arc<Self>, id: SedimentreeId) -> RemoteHeads {
        if self.link_blocked(&other, id) {
            return RemoteHeads::default();
        }
        self.sync_count.fetch_add(1, Ordering::Relaxed);
        match &self.subd {
            SubdBackend::NotGated(s) => {
                let res = s
                    .sync_with_peer(&other.peer_id, id, false, CallTimeout::Default)
                    .await
                    .unwrap();
                res.1.remote_heads
            }

            SubdBackend::Gated(s) => {
                let res = s
                    .sync_with_peer(&other.peer_id, id, false, CallTimeout::Default)
                    .await
                    .unwrap();
                res.1.remote_heads
            }
        }
    }
    fn link_blocked(&self, other: &Self, id: SedimentreeId) -> bool {
        let mine = self
            .blocked
            .lock()
            .unwrap()
            .contains(&(other as *const Self as usize, id));
        let theirs = other
            .blocked
            .lock()
            .unwrap()
            .contains(&(self as *const Self as usize, id));
        mine || theirs
    }
}

#[async_trait]
impl Peer for SubductionPeer {
    async fn connect(peer_a: Arc<Self>, peer_b: Arc<Self>) {
        let mut peers_a = peer_a.peers.lock().await;
        let mut peers_b = peer_b.peers.lock().await;
        match (&peer_a.subd, &peer_b.subd) {
            (SubdBackend::NotGated(a), SubdBackend::NotGated(b)) => {
                connect(a, peer_a.peer_id, b, peer_b.peer_id).await;
            }
            (SubdBackend::NotGated(a), SubdBackend::Gated(b)) => {
                connect(a, peer_a.peer_id, b, peer_b.peer_id).await;
            }
            (SubdBackend::Gated(a), SubdBackend::NotGated(b)) => {
                connect(a, peer_a.peer_id, b, peer_b.peer_id).await;
            }
            (SubdBackend::Gated(a), SubdBackend::Gated(b)) => {
                connect(a, peer_a.peer_id, b, peer_b.peer_id).await;
            }
        }
        peers_a.insert(peer_b.peer_id, peer_b.clone());
        peers_b.insert(peer_a.peer_id, peer_a.clone());
    }
    async fn disconnect(peer_a: Arc<Self>, peer_b: Arc<Self>) {
        let mut peers_a = peer_a.peers.lock().await;
        let mut peers_b = peer_b.peers.lock().await;
        // I think this works both ways...
        match &peer_a.subd {
            SubdBackend::NotGated(a) => a.disconnect_from_peer(&peer_b.peer_id).await,
            SubdBackend::Gated(a) => a.disconnect_from_peer(&peer_b.peer_id).await,
        };
        peers_a.remove(&peer_b.peer_id);
        peers_b.remove(&peer_a.peer_id);
    }

    async fn request_sync(&self, id: SedimentreeId) {
        match &self.storage {
            // For peers with gated storage, all syncs must happen by request.
            StorageBackend::Gated(s) => {
                s.sync(id).await.unwrap();
            }
            // For regular storage, we can sync directly
            StorageBackend::NotGated(_s) => {
                let peers = self.peers.lock().await;
                for (_, peer) in peers.iter() {
                    self.sync_from(peer.clone(), id).await;
                }
            }
        };
    }

    fn block_doc_with(&self, other: &Arc<Self>, id: SedimentreeId) {
        self.blocked
            .lock()
            .unwrap()
            .insert((Arc::as_ptr(other) as usize, id));
    }
    fn sync_count(&self) -> usize {
        self.sync_count.load(Ordering::Relaxed)
    }
    async fn has_heads(&self, doc: &DocumentRef) -> bool {
        self.cache.has_heads(doc.id().0, doc.heads()).await.unwrap()
    }
    async fn track_insert(&self, doc: &DocumentRef) {
        match &self.storage {
            StorageBackend::Gated(s) => s.track_insert(doc).await,
            StorageBackend::NotGated(_) => {}
        };
    }
    async fn store_doc(&self, doc: Automerge, id: SedimentreeId) {
        let res = ingest_automerge(&doc, id);
        match &self.subd {
            SubdBackend::NotGated(s) => {
                s.store_sedimentree(id, res.sedimentree, res.blobs)
                    .await
                    .unwrap();
            }
            SubdBackend::Gated(s) => {
                s.store_sedimentree(id, res.sedimentree, res.blobs)
                    .await
                    .unwrap();
            }
        }
    }
}
