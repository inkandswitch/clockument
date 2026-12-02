use std::{collections::HashSet, sync::Arc};

use async_trait::async_trait;
use automerge::{Automerge, transaction::Transaction};
use autosurgeon::{Hydrate, Reconcile};
use clockument::{
    dependency::{DependencyResolver, MaterializationCache},
    document_ref::DocumentRef,
    gated_storage::{ClockumentIdentification, ClockumentIdentifier, DocumentSyncer, GatedStorage},
    heads::Heads,
};
use sedimentree_core::{blob::Blob, id::SedimentreeId};
use subduction_core::{
    minimized_tree_store::memory::MemoryMinimizedTreeStore, storage::memory::MemoryStorage,
};

#[derive(Hydrate, Reconcile)]
pub struct DocumentData {
    pub deps: Vec<DocumentRef>,
    pub data: u32,
    pub is_clockument: bool,
}

#[derive(Debug)]
pub struct TestIdentifier {}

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

pub fn apply_blobs(blobs: Vec<Blob>, doc: &mut Automerge) {
    let mut blobs = blobs;
    // Sort blobs by size as heuristic for speed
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

#[derive(Debug)]
pub struct TestResolver {
    pub max_search_depth: Option<usize>,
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

pub enum StorageMode {
    Gated,
    NotGated,
}

#[derive(Debug)]
pub enum StorageBackend<Syncer: DocumentSyncer, Cache: MaterializationCache> {
    Gated(
        GatedStorage<
            MemoryStorage,
            TestIdentifier,
            Cache,
            Syncer,
            TestResolver,
            MemoryMinimizedTreeStore,
        >,
    ),
    NotGated(MemoryStorage),
}

impl<Syncer: DocumentSyncer, Cache: MaterializationCache> Clone for StorageBackend<Syncer, Cache> {
    fn clone(&self) -> Self {
        match self {
            Self::Gated(s) => Self::Gated(s.clone()),
            Self::NotGated(s) => Self::NotGated(s.clone()),
        }
    }
}

#[async_trait]
pub trait Peer {
    async fn connect(peer_a: Arc<Self>, peer_b: Arc<Self>);
    async fn disconnect(peer_a: Arc<Self>, peer_b: Arc<Self>);
    async fn request_sync(&self, id: SedimentreeId);
    fn block_doc_with(&self, other: &Arc<Self>, id: SedimentreeId);
    fn sync_count(&self) -> usize;
    async fn has_heads(&self, doc: &DocumentRef) -> bool;
    async fn track_insert(&self, doc: &DocumentRef);
    async fn store_doc(&self, doc: Automerge, id: SedimentreeId);
}
