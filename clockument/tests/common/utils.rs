use std::{collections::BTreeSet, sync::Arc, time::Duration};

use automerge::Automerge;
use clockument::document_ref::{DocumentId, DocumentRef};
use future_form::Sendable;
use rand::Rng;
use rstest::fixture;
use sedimentree_core::{
    blob::{Blob, verified::VerifiedBlobMeta},
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::id::CommitId,
};
use subduction_core::storage::{memory::MemoryStorage, traits::Storage};
use subduction_crypto::{signer::memory::MemorySigner, verified_meta::VerifiedMeta};
use thiserror::Error;

use crate::common::fixture::{DocumentData, Peer, StorageMode};

pub fn generate_sedimentree_id() -> SedimentreeId {
    let mut id = [0u8; 32];
    rand::rng().fill_bytes(id.as_mut_slice());
    let id = SedimentreeId::from_bytes(id);
    id
}

#[fixture]
pub fn tracing() {
    use tracing_subscriber::EnvFilter;
    use tracing_subscriber::fmt::format::FmtSpan;

    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_span_events(FmtSpan::CLOSE)
        .with_env_filter(EnvFilter::new(format!(
            "debug,automerge=off,subduction_core=off"
        )))
        .try_init();
}

/// The test is run with a variety of different setups.
#[derive(Copy, Clone)]
pub enum NetworkSetup {
    /// There is only a single local user (no network).
    Local,
    /// There is one user connected to a brainless sync server.
    Server,
    /// There are two peers connected to each other, each having gated storage.
    TwoPeers,
    /// There are three peers all interconnected, each having gated storage.
    ThreePeers,
}

pub enum ClockumentConfig {
    RootOnly,
    ShallowNested {
        dependencies: usize,
    },
    DeeplyNested {
        levels: usize,
        branching_factor: usize,
    },
}

pub fn make_doc(is_clockument: bool, dependencies: Vec<DocumentRef>) -> Automerge {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let _ = autosurgeon::reconcile(
        &mut tx,
        DocumentData {
            data: 0,
            deps: dependencies,
            is_clockument,
        },
    );
    let _ = tx.commit();
    doc
}

pub async fn setup_clockument(
    config: ClockumentConfig,
) -> (SedimentreeId, Vec<(SedimentreeId, Automerge)>) {
    let mut docs = Vec::new();
    let root = match config {
        ClockumentConfig::RootOnly => {
            let doc = make_doc(true, Vec::new());
            let id = generate_sedimentree_id();
            docs.push((id, doc));
            id
        }
        ClockumentConfig::ShallowNested { dependencies } => {
            let mut deps = Vec::new();
            for _ in 0..dependencies {
                let doc = make_doc(false, Vec::new());
                let id = generate_sedimentree_id();
                deps.push(DocumentRef::new(DocumentId(id), doc.get_heads().into()));
                docs.push((id, doc))
            }

            let doc = make_doc(true, deps);
            let id = generate_sedimentree_id();
            docs.push((id, doc));
            id
        }
        ClockumentConfig::DeeplyNested {
            levels,
            branching_factor,
        } => {
            fn populate_node(
                level: usize,
                levels: usize,
                branching_factor: usize,
                docs: &mut Vec<(SedimentreeId, Automerge)>,
            ) -> DocumentRef {
                let mut deps = Vec::new();
                if level < levels {
                    for _ in 0..branching_factor {
                        deps.push(populate_node(level + 1, levels, branching_factor, docs));
                    }
                }
                let doc = make_doc(level == 0, deps);
                let id = generate_sedimentree_id();
                let ref_ = DocumentRef::new(DocumentId(id), doc.get_heads().into());
                docs.push((id, doc));
                ref_
            }

            populate_node(0, levels, branching_factor, &mut docs).id().0
        }
    };

    (root, docs)
}

#[cfg(feature = "subduction-peer")]
pub type TestingPeer = crate::common::subduction_peer::SubductionPeer;

#[cfg(not(feature = "subduction-peer"))]
pub type TestingPeer = crate::common::basic_peer::BasicPeer;

pub type PeerSet = Vec<Arc<TestingPeer>>;

pub async fn setup_peers(setup: NetworkSetup, max_search_depth: Option<usize>) -> PeerSet {
    match setup {
        NetworkSetup::Local => {
            vec![TestingPeer::new(Duration::ZERO, StorageMode::Gated, max_search_depth).await]
        }
        NetworkSetup::Server => vec![
            TestingPeer::new(Duration::ZERO, StorageMode::Gated, max_search_depth).await,
            TestingPeer::new(
                Duration::from_millis(20),
                StorageMode::NotGated,
                max_search_depth,
            )
            .await,
        ],
        NetworkSetup::TwoPeers => vec![
            TestingPeer::new(Duration::ZERO, StorageMode::Gated, max_search_depth).await,
            TestingPeer::new(
                Duration::from_millis(20),
                StorageMode::Gated,
                max_search_depth,
            )
            .await,
        ],
        NetworkSetup::ThreePeers => vec![
            TestingPeer::new(Duration::ZERO, StorageMode::Gated, max_search_depth).await,
            TestingPeer::new(
                Duration::from_millis(20),
                StorageMode::Gated,
                max_search_depth,
            )
            .await,
            TestingPeer::new(
                Duration::from_millis(20),
                StorageMode::Gated,
                max_search_depth,
            )
            .await,
        ],
    }
}

pub async fn all_have_all(peers: &PeerSet, refs: &Vec<DocumentRef>) {
    for r in refs {
        for _p in peers {
            assert!(all_have(peers, r).await, "peer should have the document");
        }
    }
}

pub async fn all_have(peers: &PeerSet, doc_ref: &DocumentRef) -> bool {
    for p in peers {
        if !p.has_heads(doc_ref).await {
            return false;
        }
    }
    true
}

pub async fn none_have(targets: &PeerSet, doc_ref: &DocumentRef) -> bool {
    for t in targets {
        if t.has_heads(doc_ref).await {
            return false;
        }
    }
    true
}

pub fn ref_of(doc: &Automerge, id: SedimentreeId) -> DocumentRef {
    DocumentRef::new(DocumentId(id), doc.get_heads().into())
}

#[derive(Error, Debug)]
pub enum TestError {
    #[error("workers did not reach quiessence in the time provided")]
    DidNotQuiesce,
}

pub async fn quiessence_reached(peers: &PeerSet, timeout: u64) -> Result<(), TestError> {
    const POLL_TIME: u64 = 200;

    let mut time = timeout;
    loop {
        let ops_before: Vec<usize> = peers.iter().map(|t| t.sync_count()).collect();
        tokio::time::sleep(Duration::from_millis(POLL_TIME)).await;
        time = time.saturating_sub(POLL_TIME);
        let ops_after: Vec<usize> = peers.iter().map(|t| t.sync_count()).collect();
        if ops_before == ops_after {
            return Ok(());
        }
        if time == 0 {
            return Err(TestError::DidNotQuiesce);
        }
    }
}

pub async fn seal_fragments(doc: Automerge, id: SedimentreeId) -> Vec<VerifiedMeta<Fragment>> {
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

pub async fn put_in_storage(storage: &MemoryStorage, docs: Vec<(SedimentreeId, Automerge)>) {
    for (id, doc) in docs {
        let verified = seal_fragments(doc, id).await;
        Storage::<Sendable>::save_batch(storage, id, Vec::new(), verified)
            .await
            .unwrap();
    }
}
