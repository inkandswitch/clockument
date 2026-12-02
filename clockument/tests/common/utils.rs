use std::{sync::Arc, time::Duration};

use automerge::Automerge;
use clockument::document_ref::DocumentRef;
use rand::Rng;
use rstest::fixture;
use sedimentree_core::id::SedimentreeId;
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
    use tracing_subscriber::fmt::format::FmtSpan;

    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_span_events(FmtSpan::CLOSE)
        .with_max_level(::tracing::Level::INFO)
        .try_init();
}

/// The test is run with a variety of different setups.
pub enum NetworkSetup {
    DiskOnly,
    DiskAndServer,
    DiskAndTwoPeers,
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
                deps.push(DocumentRef::new(id, doc.get_heads().into()));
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
                let ref_ = DocumentRef::new(id, doc.get_heads().into());
                docs.push((id, doc));
                ref_
            }

            populate_node(0, levels, branching_factor, &mut docs).id()
        }
    };

    (root, docs)
}

pub type PeerSet = Vec<Arc<Peer>>;

pub fn make_target_set(setup: NetworkSetup) -> PeerSet {
    match setup {
        NetworkSetup::DiskOnly => vec![Peer::new(Duration::ZERO, StorageMode::Gated)],
        NetworkSetup::DiskAndServer => vec![
            Peer::new(Duration::ZERO, StorageMode::Gated),
            Peer::new(Duration::from_millis(20), StorageMode::NotGated),
        ],
        NetworkSetup::DiskAndTwoPeers => vec![
            Peer::new(Duration::ZERO, StorageMode::Gated),
            Peer::new(Duration::from_millis(20), StorageMode::Gated),
            Peer::new(Duration::from_millis(20), StorageMode::Gated),
        ],
    }
}

// formerly check_synced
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
    DocumentRef::new(id, doc.get_heads().into())
}

#[derive(Error, Debug)]
pub enum TestError {
    #[error("workers did not reach quiessence in the time provided")]
    DidNotQuiesce,
}

pub async fn quiessence_reached(peers: &PeerSet) -> Result<(), TestError> {
    const POLL_TIME: u64 = 200;
    const TIMEOUT: u64 = 20000;

    let mut time = TIMEOUT;
    loop {
        let ops_before: Vec<usize> = peers.iter().map(|t| t.sync_count()).collect();
        tokio::time::sleep(Duration::from_millis(POLL_TIME)).await;
        time -= POLL_TIME;
        let ops_after: Vec<usize> = peers.iter().map(|t| t.sync_count()).collect();
        if ops_before == ops_after {
            return Ok(());
        }
        if time <= 0 {
            return Err(TestError::DidNotQuiesce);
        }
    }
}
