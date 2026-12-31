use std::{collections::HashMap, error::Error, sync::Arc};

use crate::common::fixture::Peer;
use crate::common::utils::TestingPeer;
use automerge::Automerge;
use clockument::{dependency::MaterializationCache, document_ref::DocumentRef, heads::Heads};
use rstest::rstest;
use sedimentree_core::id::SedimentreeId;

use crate::common::{
    fixture::DocumentData,
    utils::{
        ClockumentConfig, NetworkSetup, PeerSet, all_have, all_have_all, generate_sedimentree_id,
        make_doc, none_have, setup_clockument, setup_peers, tracing,
    },
};

use crate::common::utils::{quiessence_reached, ref_of};

mod common;

type Docs = Vec<(SedimentreeId, Automerge)>;
type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

/// Connect every peer to every other peer.
// TODO: probably do this with the network set, that way we can match on e.g. peers A <-> B <-> C without A <-> C.
async fn connect_all(peers: &PeerSet) {
    for i in 0..peers.len() {
        for j in (i + 1)..peers.len() {
            TestingPeer::connect(peers[i].clone(), peers[j].clone()).await;
        }
    }
}

fn root_of(docs: &Docs, root: SedimentreeId) -> Automerge {
    docs.iter()
        .find(|(id, _)| *id == root)
        .map(|(_, doc)| doc.clone())
        .expect("root should be in the docs")
}

async fn insert_dependencies(peer: &TestingPeer, root: SedimentreeId, docs: &Docs) {
    for (id, doc) in docs {
        if *id != root {
            peer.store_doc(doc.clone(), *id).await;
        }
    }
}

async fn insert_all(peer: &TestingPeer, docs: &Docs) {
    for (id, doc) in docs {
        peer.store_doc(doc.clone(), *id).await;
    }
}

async fn check_synced(peers: &PeerSet, docs: &Docs) {
    let refs: Vec<DocumentRef> = docs.iter().map(|(id, doc)| ref_of(doc, *id)).collect();
    all_have_all(peers, &refs).await;
}

async fn get_doc(
    peer: &TestingPeer,
    id: SedimentreeId,
) -> Result<Arc<Automerge>, Box<dyn Error + Send + Sync>> {
    Ok(peer
        .cache
        .materialize_document(id)
        .await?
        .expect("can't get"))
}

// get heads of all docs
async fn head_snapshot(peers: &PeerSet, docs: &Docs) -> HashMap<(usize, SedimentreeId), Heads> {
    let mut out = HashMap::new();
    for (i, peer) in peers.iter().enumerate() {
        for (id, _) in docs {
            let doc = get_doc(peer, *id).await.expect("get failed");
            out.insert((i, *id), Heads::from(doc.get_heads()));
        }
    }
    out
}

fn bump(doc: &Automerge) -> Automerge {
    // fork so differing actor
    let mut doc = doc.fork();
    let mut tx = doc.transaction();
    let mut data: DocumentData = autosurgeon::hydrate(&tx).expect("hydrate failure");
    data.data += 1;
    autosurgeon::reconcile(&mut tx, data).expect("reconcile failure");
    tx.commit();
    doc
}

// make new version of doc with additional dependency added
// todo: should we commit to same tx?
fn add_dependency(doc: &Automerge, dep: DocumentRef) -> Automerge {
    let mut doc = doc.fork();
    let mut tx = doc.transaction();
    let mut data: DocumentData = autosurgeon::hydrate(&tx).expect("hydrate failure");
    data.deps.push(dep);
    autosurgeon::reconcile(&mut tx, data).expect("reconcile failure");
    tx.commit();
    doc
}

fn replace_dependency(doc: &Automerge, dep: DocumentRef) -> Automerge {
    let mut doc = doc.fork();
    let mut tx = doc.transaction();
    let mut data: DocumentData = autosurgeon::hydrate(&tx).expect("hydrate failure");
    for d in data.deps.iter_mut() {
        if d.id() == dep.id() {
            *d = dep.clone();
        }
    }
    autosurgeon::reconcile(&mut tx, data).expect("reconcile failure");
    tx.commit();
    doc
}

// Start with a simple test -- we just want to make sure that a no-dependency clockument is passed through and synced, always.
#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::RootOnly, NetworkSetup::Local)]
#[case(ClockumentConfig::RootOnly, NetworkSetup::Server)]
#[case(ClockumentConfig::RootOnly, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::RootOnly, NetworkSetup::ThreePeers)]
async fn root_without_dependencies_persists_immediately(
    _tracing: (),
    #[case] config: ClockumentConfig,
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let set = setup_peers(network_setup, None).await;
    connect_all(&set).await;
    let (root, docs) = setup_clockument(config).await;

    set[0].store_doc(root_of(&docs, root), root).await;
    quiessence_reached(&set, 20000).await?;

    check_synced(&set, &docs).await;

    Ok(())
}

// OK, now -- what if we insert some local data with not-found deps, but we don't claim it locally with track_insert?
// This should drop the pending insertion, because gated storage assumes it's incoming from remote. It should NOT upload
// to peers.
// Although this is technically incorrect usage of store_, (since we must track), it models a faulty peer that tries to insert
// some data and then runs away.
#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::Local)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::Server)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::ThreePeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::Local)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::Server)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::ThreePeers)]
async fn unclaimed_root_with_missing_dependencies_is_dropped(
    _tracing: (),
    #[case] config: ClockumentConfig,
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let set = setup_peers(network_setup, None).await;
    connect_all(&set).await;
    let (root, docs) = setup_clockument(config).await;
    let root_doc = root_of(&docs, root);
    let root_ref = ref_of(&root_doc, root);

    assert!(
        none_have(&set, &root_ref).await,
        "the root clockument should NOT be persisted"
    );

    // insert the root before any dependencies.
    // Because we have not claimed the insert locally with track_insert, there is no claim on the data.
    // This means, the insertion should be dropped immediately for other peers!
    // (this is a user-space bug -- users shouldn't be doing this.)

    // TODO: It's much more realistic to model these without store_doc, and actually have a faulty peer doing a torn sync...
    set[0].store_doc(root_doc.clone(), root).await;
    quiessence_reached(&set, 20000).await?;
    assert!(
        none_have(&set, &root_ref).await,
        "the root clockument should NOT be persisted"
    );

    // the dependencies arriving later doesn't resurrect the dropped insertion
    insert_dependencies(&set[0], root, &docs).await;
    quiessence_reached(&set, 20000).await?;
    assert!(
        none_have(&set, &root_ref).await,
        "a dropped root must not persist when its dependencies later arrive"
    );

    // *now* it works since we've satisifed the deps, even though we still haven't claimed it.
    set[0].store_doc(root_doc, root).await;
    quiessence_reached(&set, 20000).await?;

    check_synced(&set, &docs).await;

    Ok(())
}

// Here, we do properly locally claim the document, with the missing dependencies.
// It should assume those dependencies are *permanently broken* and upload them anyways.
// This is why users must always store dependencies locally and THEN store the root clockument.
#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::Local)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::Server)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::ThreePeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::Local)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::Server)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::ThreePeers)]
async fn locally_claimed_root_with_missing_dependencies_is_synced(
    _tracing: (),
    #[case] config: ClockumentConfig,
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let set = setup_peers(network_setup, None).await;
    connect_all(&set).await;
    let (root, docs) = setup_clockument(config).await;
    let root_doc = root_of(&docs, root);
    let root_ref = ref_of(&root_doc, root);

    assert!(
        none_have(&set, &root_ref).await,
        "the root clockument should NOT be persisted"
    );

    set[0].track_insert(&root_ref).await;
    set[0].store_doc(root_doc.clone(), root).await;
    quiessence_reached(&set, 20000).await?;

    assert!(
        set[0].has_heads(&root_ref).await,
        "the root clockument should be locally available"
    );

    quiessence_reached(&set, 20000).await?;

    // Everyone should have it now
    assert!(
        all_have(&set, &root_ref).await,
        "the root clockument should be synced"
    );

    Ok(())
}

// Simple test to ensure that a root inserts correctly once its dependencies have been met, whether we track or ont
#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::Local)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::Server)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::ThreePeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::Local)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::Server)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::ThreePeers)]
async fn dependencies_first_then_root_persists(
    _tracing: (),
    #[case] config: ClockumentConfig,
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let set = setup_peers(network_setup, None).await;
    connect_all(&set).await;
    let (root, docs) = setup_clockument(config).await;
    let root_doc = root_of(&docs, root);
    let root_ref = ref_of(&root_doc, root);

    insert_dependencies(&set[0], root, &docs).await;
    quiessence_reached(&set, 20000).await?;
    assert!(
        none_have(&set, &root_ref).await,
        "the root was never inserted, so it must not appear"
    );

    // We should have greedily synced all except the root
    check_synced(
        &set,
        &docs
            .iter()
            .filter(|p| p.0 != root_ref.id().0)
            .cloned()
            .collect(),
    )
    .await;

    set[0].store_doc(root_doc, root).await;
    quiessence_reached(&set, 20000).await?;

    check_synced(&set, &docs).await;

    Ok(())
}

// Make sure non-clockuments always sync
#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(NetworkSetup::Local)]
#[case(NetworkSetup::Server)]
#[case(NetworkSetup::TwoPeers)]
#[case(NetworkSetup::ThreePeers)]
async fn standalone_document_persists_without_root(
    _tracing: (),
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let set = setup_peers(network_setup, None).await;
    connect_all(&set).await;
    let (root, docs) = setup_clockument(ClockumentConfig::ShallowNested { dependencies: 5 }).await;

    let id = generate_sedimentree_id();
    let doc = make_doc(false, Vec::new());
    let doc_ref = ref_of(&doc, id);
    set[0].store_doc(doc, id).await;

    quiessence_reached(&set, 20000).await?;

    assert!(
        all_have(&set, &doc_ref).await,
        "standalone doc should reach every target"
    );
    let root_ref = ref_of(&root_of(&docs, root), root);
    assert!(
        none_have(&set, &root_ref).await,
        "the root was never inserted, so it must not appear"
    );
    Ok(())
}

// Make sure non-clockuments always sync, even if they have deps
#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(NetworkSetup::Local)]
#[case(NetworkSetup::Server)]
async fn non_clockument_persists_without_its_dependencies(
    _tracing: (),
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let set = setup_peers(network_setup, None).await;
    connect_all(&set).await;

    // A plain document that references something that doesn't exist anywhere.
    let missing = make_doc(false, Vec::new());
    let missing_ref = ref_of(&missing, generate_sedimentree_id());
    let id = generate_sedimentree_id();
    let doc = make_doc(false, vec![missing_ref.clone()]);
    let doc_ref = ref_of(&doc, id);

    set[0].store_doc(doc, id).await;
    quiessence_reached(&set, 20000).await?;

    assert!(
        all_have(&set, &doc_ref).await,
        "only clockuments are gated on their dependencies"
    );
    assert!(none_have(&set, &missing_ref).await);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
async fn root_waits_for_dependency_at_sufficient_heads(_tracing: ()) -> TestResult {
    let set = setup_peers(NetworkSetup::Local, None).await;
    let dep_id = generate_sedimentree_id();
    let dep_doc_1 = make_doc(false, Vec::new());
    let dep_doc_2 = bump(&dep_doc_1);
    let dep_1 = ref_of(&dep_doc_1, dep_id);
    let dep_2 = ref_of(&dep_doc_2, dep_id);

    let root_id = generate_sedimentree_id();
    let root_doc = make_doc(true, vec![dep_2.clone()]);
    let root = ref_of(&root_doc, root_id);

    // target knows about dep_1, but not the updated dep_2
    // intentionally not claiming it here, so gated storage thinks it's data incoming from a remote
    set[0].store_doc(dep_doc_1, dep_id).await;
    set[0].store_doc(root_doc.clone(), root_id).await;
    quiessence_reached(&set, 20000).await?;

    assert!(set[0].has_heads(&dep_1).await);
    assert!(!set[0].has_heads(&dep_2).await);
    assert!(
        !set[0].has_heads(&root).await,
        "root persisted even though the dependency heads were too new"
    );

    // now we insert the updated heads and try the root again
    set[0].store_doc(dep_doc_2, dep_id).await;
    set[0].store_doc(root_doc, root_id).await;
    quiessence_reached(&set, 20000).await?;

    assert!(set[0].has_heads(&dep_2).await);
    assert!(set[0].has_heads(&root).await, "root didn't persist");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
async fn root_accepts_dependency_at_ancestor_heads(_tracing: ()) -> TestResult {
    let set = setup_peers(NetworkSetup::Local, None).await;
    let dep_id = generate_sedimentree_id();
    let dep_doc_old = make_doc(false, Vec::new());
    let dep_doc_new = bump(&dep_doc_old);
    assert_ne!(dep_doc_old.get_heads(), dep_doc_new.get_heads());
    let dep_old = ref_of(&dep_doc_old, dep_id);

    // The root pins the OLD heads
    let root_id = generate_sedimentree_id();
    let root_doc = make_doc(true, vec![dep_old.clone()]);
    let root = ref_of(&root_doc, root_id);

    // The target only knows the newer version of the dependency
    set[0].store_doc(dep_doc_new, dep_id).await;
    set[0].store_doc(root_doc, root_id).await;
    quiessence_reached(&set, 20000).await?;

    assert!(set[0].has_heads(&dep_old).await);
    assert!(
        set[0].has_heads(&root).await,
        "root pinned to ancestor heads should persist against a newer dependency"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
async fn multiple_root_versions_resolve_independently(_tracing: ()) -> TestResult {
    let set = setup_peers(NetworkSetup::Local, None).await;
    let dep_a_id = generate_sedimentree_id();
    let dep_b_id = generate_sedimentree_id();
    let dep_a_doc = make_doc(false, Vec::new());
    let dep_b_doc = make_doc(false, Vec::new());
    let dep_a = ref_of(&dep_a_doc, dep_a_id);
    let dep_b = ref_of(&dep_b_doc, dep_b_id);

    // v1 depends on A. v2 (a descendant of v1) depends on A and B.
    let root_id = generate_sedimentree_id();
    let root_doc_1 = make_doc(true, vec![dep_a.clone()]);
    let root_doc_2 = add_dependency(&root_doc_1, dep_b.clone());
    let root_ref_1 = ref_of(&root_doc_1, root_id);
    let root_ref_2 = ref_of(&root_doc_2, root_id);

    // newer version first; neither dependency exists yet
    set[0].store_doc(root_doc_2.clone(), root_id).await;
    quiessence_reached(&set, 20000).await?;
    assert!(!set[0].has_heads(&root_ref_1).await);
    assert!(!set[0].has_heads(&root_ref_2).await);

    // Only A is available, so only v1 can persist
    set[0].store_doc(dep_a_doc, dep_a_id).await;
    set[0].store_doc(root_doc_2.clone(), root_id).await;
    set[0].store_doc(root_doc_1, root_id).await;
    quiessence_reached(&set, 20000).await?;
    assert!(set[0].has_heads(&root_ref_1).await, "v1 only needed dep A");
    assert!(
        !set[0].has_heads(&root_ref_2).await,
        "v2 still needs dep B and must not persist"
    );

    // Now B is available as well
    set[0].store_doc(dep_b_doc, dep_b_id).await;
    set[0].store_doc(root_doc_2, root_id).await;
    quiessence_reached(&set, 20000).await?;
    assert!(set[0].has_heads(&root_ref_2).await, "v2 should now persist");
    assert!(set[0].has_heads(&root_ref_1).await);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(NetworkSetup::Local)]
#[case(NetworkSetup::Server)]
async fn shared_dependency_blocks_root_until_present(
    _tracing: (),
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let set = setup_peers(network_setup, None).await;
    connect_all(&set).await;

    let shared_id = generate_sedimentree_id();
    let left_id = generate_sedimentree_id();
    let right_id = generate_sedimentree_id();
    let root_id = generate_sedimentree_id();

    let shared_doc = make_doc(false, Vec::new());
    let shared = ref_of(&shared_doc, shared_id);
    let left_doc = make_doc(false, vec![shared.clone()]);
    let right_doc = make_doc(false, vec![shared.clone()]);
    let root_doc = make_doc(
        true,
        vec![ref_of(&left_doc, left_id), ref_of(&right_doc, right_id)],
    );
    let root = ref_of(&root_doc, root_id);

    let docs: Docs = vec![
        (shared_id, shared_doc),
        (left_id, left_doc.clone()),
        (right_id, right_doc.clone()),
        (root_id, root_doc.clone()),
    ];

    set[0].store_doc(left_doc, left_id).await;
    set[0].store_doc(right_doc, right_id).await;
    set[0].store_doc(root_doc.clone(), root_id).await;
    quiessence_reached(&set, 20000).await?;
    assert!(
        none_have(&set, &root).await,
        "root must wait for the shared dependency"
    );

    set[0].store_doc(docs[0].1.clone(), shared_id).await;
    set[0].store_doc(root_doc, root_id).await;
    quiessence_reached(&set, 20000).await?;

    check_synced(&set, &docs).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::RootOnly, NetworkSetup::Server)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::Server)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::ThreePeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::ThreePeers)]
async fn reinserting_same_data_is_idempotent(
    _tracing: (),
    #[case] config: ClockumentConfig,
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let set = setup_peers(network_setup, None).await;
    connect_all(&set).await;
    let (_root, docs) = setup_clockument(config).await;

    insert_all(&set[0], &docs).await;
    quiessence_reached(&set, 20000).await?;
    check_synced(&set, &docs).await;
    let before = head_snapshot(&set, &docs).await;

    for _ in 0..2 {
        insert_all(&set[0], &docs).await;
    }
    quiessence_reached(&set, 20000).await?;

    check_synced(&set, &docs).await;
    assert_eq!(
        before,
        head_snapshot(&set, &docs).await,
        "re-inserting identical data changed heads"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(NetworkSetup::Local)]
#[case(NetworkSetup::Server)]
async fn concurrent_root_versions_diverge_then_merge(
    _tracing: (),
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let set = setup_peers(network_setup, None).await;
    connect_all(&set).await;
    let (root, docs) = setup_clockument(ClockumentConfig::RootOnly).await;

    let base = root_of(&docs, root);
    set[0].store_doc(base.clone(), root).await;
    quiessence_reached(&set, 20000).await?;

    // Two divergent descendants of the same base, inserted at the same time.
    let branch_1 = bump(&base);
    let branch_2 = bump(&base);
    assert_ne!(branch_1.get_heads(), branch_2.get_heads());
    tokio::join!(
        set[0].store_doc(branch_1.clone(), root),
        set[0].store_doc(branch_2.clone(), root),
    );

    quiessence_reached(&set, 20000).await?;

    for target in &set {
        let doc = get_doc(target, root).await?;
        assert_eq!(
            doc.get_heads().len(),
            2,
            "both concurrent branches should be present as heads"
        );
        for branch in [&branch_1, &branch_2] {
            let r = ref_of(branch, root);
            assert!(target.has_heads(&r).await, "a branch was lost in the merge");
        }
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::RootOnly, NetworkSetup::Server)]
#[case(ClockumentConfig::RootOnly, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::RootOnly, NetworkSetup::ThreePeers)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::Server)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::ThreePeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::Server)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::ThreePeers)]
async fn newly_connected_peer_catches_up(
    _tracing: (),
    #[case] config: ClockumentConfig,
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let (root, docs) = setup_clockument(config).await;

    let mut set = setup_peers(network_setup, None).await;
    let new_peer = set.pop().unwrap();
    connect_all(&set).await;

    // Populate the existing peers first.
    insert_all(&set[0], &docs).await;
    quiessence_reached(&set, 20000).await?;
    check_synced(&set, &docs).await;
    for (id, doc) in &docs {
        assert!(!new_peer.has_heads(&ref_of(doc, *id)).await);
    }

    for peer in &set {
        TestingPeer::connect(peer.clone(), new_peer.clone()).await;
    }
    set.push(new_peer.clone());

    // weird test specific conditional
    if matches!(network_setup, NetworkSetup::Server) {
        // if this is a dumb server, we'd better explicitly request a sync now that the connection has been established
        set[0].request_sync(root).await;
    } else {
        // requesting the root should do all of it, if the new peer is gated
        new_peer.request_sync(root).await;
    }

    // TODO: last one takes forever for some reason, debug this
    quiessence_reached(&set, 40000).await?;

    check_synced(&set, &docs).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::RootOnly, NetworkSetup::Server)]
#[case(ClockumentConfig::RootOnly, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::RootOnly, NetworkSetup::ThreePeers)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::Server)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, NetworkSetup::ThreePeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::Server)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::TwoPeers)]
#[case(ClockumentConfig::DeeplyNested { levels: 5, branching_factor: 2 }, NetworkSetup::ThreePeers)]
async fn reconnected_peer_catches_up(
    _tracing: (),
    #[case] config: ClockumentConfig,
    #[case] network_setup: NetworkSetup,
) -> TestResult {
    let (root, docs) = setup_clockument(config).await;

    let mut set = setup_peers(network_setup, None).await;
    connect_all(&set).await;

    insert_all(&set[0], &docs).await;
    quiessence_reached(&set, 20000).await?;
    check_synced(&set, &docs).await;

    // Disconnect
    let recon_peer = set.pop().unwrap();
    for peer in &set {
        TestingPeer::disconnect(peer.clone(), recon_peer.clone()).await;
    }

    // Touch some data
    let root_doc = root_of(&docs, root);
    let new_dep = make_doc(false, Default::default());
    let new_dep_ref = ref_of(&new_dep, generate_sedimentree_id());
    let root_doc = add_dependency(&root_doc, new_dep_ref.clone());
    let root_ref = ref_of(&root_doc, root);
    set[0].store_doc(new_dep, new_dep_ref.id().0).await;
    set[0].track_insert(&root_ref).await;
    set[0].store_doc(root_doc, root).await;

    quiessence_reached(&set, 20000).await?;

    assert!(
        all_have(&set, &root_ref).await,
        "someone didn't have the new rootstuffs"
    );

    // Reconnect
    for peer in &set {
        TestingPeer::connect(peer.clone(), recon_peer.clone()).await;
    }
    set.push(recon_peer.clone());

    quiessence_reached(&set, 20000).await?;

    assert!(
        !recon_peer.has_heads(&root_ref).await,
        "reconnecting peer had heads it shouldn't"
    );

    // weird test specific conditional
    if matches!(network_setup, NetworkSetup::Server) {
        // if this is a dumb server, we'd better explicitly request a sync now that the connection has been established
        set[0].request_sync(root).await;
    } else {
        // requesting the root should do all of it, if the new peer is gated
        recon_peer.request_sync(root).await;
    }

    // TODO: last one takes forever for some reason, debug this
    quiessence_reached(&set, 40000).await?;

    assert!(
        recon_peer.has_heads(&new_dep_ref).await,
        "reconnecting peer didn't get the dep"
    );
    assert!(
        recon_peer.has_heads(&root_ref).await,
        "reconnecting peer didn't get the root"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, true)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 }, false)]
#[case(ClockumentConfig::DeeplyNested { levels: 4, branching_factor: 2 }, true)]
#[case(ClockumentConfig::DeeplyNested { levels: 4, branching_factor: 2 }, false)]
async fn healthy_server_data_is_adopted(
    _tracing: (),
    #[case] config: ClockumentConfig,
    #[case] root_first: bool,
) -> TestResult {
    let set = setup_peers(NetworkSetup::Server, None).await;
    connect_all(&set).await;
    let (root, mut docs) = setup_clockument(config).await;
    let root_ref = ref_of(&root_of(&docs, root), root);

    // The server isn't gated, so we can seed it directly, in any order
    insert_all(&set[1], &docs).await;

    // Let the local peer find out about the data, in either order
    docs.sort_by_key(|(id, _)| (*id == root) != root_first);
    for doc in &docs {
        set[0].request_sync(doc.0).await;
        quiessence_reached(&set, 20000).await?;
        // if the root was first, it means we synced all the deps when we read the root (hopefullys)
        if !root_first && doc.0 != root {
            assert!(
                !set[0].has_heads(&root_ref).await,
                "the root shouldn't insert until all deps are synced"
            );
        }
    }

    quiessence_reached(&set, 20000).await?;

    check_synced(&set, &docs).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 })]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 })]
#[case(ClockumentConfig::DeeplyNested { levels: 4, branching_factor: 2 })]
#[case(ClockumentConfig::DeeplyNested { levels: 4, branching_factor: 2 })]
async fn bad_server_data_is_adopted(_tracing: (), #[case] config: ClockumentConfig) -> TestResult {
    let set = setup_peers(NetworkSetup::Server, None).await;
    connect_all(&set).await;
    let (root, docs) = setup_clockument(config).await;
    let root_doc = root_of(&docs, root);
    let root_ref = ref_of(&root_doc, root);

    // Store only the root to make a buggy server
    set[1].store_doc(root_doc, root).await;

    // Sync the root
    set[0].request_sync(root).await;

    // The deps 404'd, but since they were claimed by the server, we assume that the server's been kinda cooked.
    // Ingest anyways so the user can repair how they wish.
    quiessence_reached(&set, 20000).await?;

    assert!(
        set[0].has_heads(&root_ref).await,
        "gated storage didn't let the bad data through"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
async fn disconnected_peer_receives_no_further_writes(_tracing: ()) -> TestResult {
    let set = setup_peers(NetworkSetup::Server, None).await;
    connect_all(&set).await;
    let (_root, docs) = setup_clockument(ClockumentConfig::ShallowNested { dependencies: 5 }).await;

    TestingPeer::disconnect(set[0].clone(), set[1].clone()).await;

    insert_all(&set[0], &docs).await;
    quiessence_reached(&set, 20000).await?;

    check_synced(&vec![set[0].clone()], &docs).await;
    for (id, doc) in &docs {
        assert!(
            !set[1].has_heads(&ref_of(doc, *id)).await,
            "disconnected peer was still written to"
        );
    }
    Ok(())
}

// Two clockuments share a dependency. Neither may persist until the dependency is there, and once it is,
// a root that is *also* missing something else must not be dragged in (or hold back) the healthy one.
#[tokio::test(flavor = "multi_thread")]
#[rstest]
async fn failing_root_does_not_affect_other_root_sharing_a_dependency(_tracing: ()) -> TestResult {
    let set = setup_peers(NetworkSetup::Local, None).await;

    let shared_doc = make_doc(false, Vec::new());
    let shared_id = generate_sedimentree_id();
    let shared = ref_of(&shared_doc, shared_id);
    let never_stored = ref_of(&make_doc(false, Vec::new()), generate_sedimentree_id());

    let healthy_doc = make_doc(true, vec![shared.clone()]);
    let healthy_id = generate_sedimentree_id();
    let healthy = ref_of(&healthy_doc, healthy_id);
    let broken_doc = make_doc(true, vec![shared.clone(), never_stored]);
    let broken_id = generate_sedimentree_id();
    let broken = ref_of(&broken_doc, broken_id);

    set[0].store_doc(healthy_doc.clone(), healthy_id).await;
    set[0].store_doc(broken_doc.clone(), broken_id).await;
    quiessence_reached(&set, 20000).await?;
    assert!(none_have(&set, &healthy).await);
    assert!(none_have(&set, &broken).await);

    set[0].store_doc(shared_doc, shared_id).await;
    set[0].store_doc(healthy_doc, healthy_id).await;
    set[0].store_doc(broken_doc, broken_id).await;
    quiessence_reached(&set, 20000).await?;

    assert!(
        set[0].has_heads(&healthy).await,
        "healthy root should persist once the shared dependency exists"
    );
    assert!(
        !set[0].has_heads(&broken).await,
        "root with another missing dependency must not persist"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
async fn updated_root_waits_for_new_dependency_heads(_tracing: ()) -> TestResult {
    let set = setup_peers(NetworkSetup::Local, None).await;

    let dep_id = generate_sedimentree_id();
    let dep_doc_1 = make_doc(false, Vec::new());
    let dep_doc_2 = bump(&dep_doc_1);
    let dep_1 = ref_of(&dep_doc_1, dep_id);
    let dep_2 = ref_of(&dep_doc_2, dep_id);

    // v1 pins dep@1; v2 (a descendant of v1) pins dep@2.
    let root_id = generate_sedimentree_id();
    let root_doc_1 = make_doc(true, vec![dep_1.clone()]);
    let root_doc_2 = replace_dependency(&root_doc_1, dep_2.clone());
    let root_1 = ref_of(&root_doc_1, root_id);
    let root_2 = ref_of(&root_doc_2, root_id);

    // v1 persists normally: its dependency is present.
    set[0].store_doc(dep_doc_1, dep_id).await;
    set[0].store_doc(root_doc_1, root_id).await;
    quiessence_reached(&set, 20000).await?;
    assert!(set[0].has_heads(&root_1).await, "v1 should have persisted");

    // v2 arrives (unclaimed, like data from a peer) but dep@2 is nowhere to be found.
    set[0].store_doc(root_doc_2.clone(), root_id).await;
    quiessence_reached(&set, 20000).await?;
    assert!(!set[0].has_heads(&dep_2).await);
    assert!(
        !set[0].has_heads(&root_2).await,
        "BUG: v2 persisted although the dependency heads it pins (dep@2) do not exist; \
         get_dependencies replaced them with the previous version's heads"
    );

    // Once the dependency arrives, v2 may go through.
    set[0].store_doc(dep_doc_2, dep_id).await;
    set[0].store_doc(root_doc_2, root_id).await;
    quiessence_reached(&set, 20000).await?;
    assert!(set[0].has_heads(&root_2).await);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(None, 1, false)]
#[case(None, 3, false)]
#[case(Some(1), 2, false)]
#[case(Some(0), 2, true)]
#[case(Some(1), 3, true)]
async fn max_search_depth_limits_inspection(
    _tracing: (),
    #[case] max_depth: Option<usize>,
    #[case] chain_len: usize,
    #[case] root_should_persist: bool,
) -> TestResult {
    let set = setup_peers(NetworkSetup::Local, max_depth).await;

    let mut next = ref_of(&make_doc(false, Vec::new()), generate_sedimentree_id());
    for _ in 0..(chain_len - 1) {
        let doc = make_doc(false, vec![next.clone()]);
        let id = generate_sedimentree_id();
        next = ref_of(&doc, id);
        set[0].store_doc(doc, id).await;
    }

    let root_id = generate_sedimentree_id();
    let root_doc = make_doc(true, vec![next]);
    let root = ref_of(&root_doc, root_id);
    set[0].store_doc(root_doc, root_id).await;
    quiessence_reached(&set, 20000).await?;

    assert_eq!(
        set[0].has_heads(&root).await,
        root_should_persist,
        "max_search_depth={max_depth:?}, chain_len={chain_len}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
async fn dependency_sync_failure_withholds_root_from_that_peer_only(_tracing: ()) -> TestResult {
    let set = setup_peers(NetworkSetup::ThreePeers, None).await;
    connect_all(&set).await;
    let (root, docs) = setup_clockument(ClockumentConfig::ShallowNested { dependencies: 1 }).await;
    let dep_id = docs[0].0;
    let dep_ref = ref_of(&docs[0].1, dep_id);
    let root_ref = ref_of(&root_of(&docs, root), root);

    // Peer 1 can't be reached for the dependency, from either of the other peers.
    set[0].block_doc_with(&set[1], dep_id);
    set[2].block_doc_with(&set[1], dep_id);

    insert_dependencies(&set[0], root, &docs).await;
    quiessence_reached(&set, 20000).await?;

    set[0].track_insert(&root_ref).await;
    set[0].store_doc(root_of(&docs, root), root).await;
    quiessence_reached(&set, 20000).await?;

    assert!(
        set[0].has_heads(&root_ref).await,
        "origin lost its own root"
    );
    assert!(set[2].has_heads(&dep_ref).await);
    assert!(
        set[2].has_heads(&root_ref).await,
        "the healthy peer should still have received the root"
    );
    assert!(!set[1].has_heads(&dep_ref).await);
    assert!(
        !set[1].has_heads(&root_ref).await,
        "the root must not reach a peer that could not receive its dependency"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
async fn root_is_not_uploaded_to_peer_that_failed_any_dependency(_tracing: ()) -> TestResult {
    let set = setup_peers(NetworkSetup::Server, None).await;
    connect_all(&set).await;
    let (root, docs) = setup_clockument(ClockumentConfig::ShallowNested { dependencies: 2 }).await;
    let blocked_id = docs[0].0;
    let blocked_ref = ref_of(&docs[0].1, blocked_id);
    let ok_ref = ref_of(&docs[1].1, docs[1].0);
    let root_ref = ref_of(&root_of(&docs, root), root);

    set[0].block_doc_with(&set[1], blocked_id);

    insert_dependencies(&set[0], root, &docs).await;
    quiessence_reached(&set, 20000).await?;
    assert!(
        set[1].has_heads(&ok_ref).await,
        "unblocked dep should reach the server"
    );
    assert!(
        !set[1].has_heads(&blocked_ref).await,
        "blocked dep must not reach the server"
    );

    set[0].track_insert(&root_ref).await;
    set[0].store_doc(root_of(&docs, root), root).await;
    quiessence_reached(&set, 20000).await?;

    assert!(set[0].has_heads(&root_ref).await);
    assert!(
        !set[1].has_heads(&root_ref).await,
        "root was uploaded to a peer that failed to sync one of its dependencies"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[rstest]
#[case(ClockumentConfig::RootOnly)]
#[case(ClockumentConfig::ShallowNested { dependencies: 5 })]
#[case(ClockumentConfig::DeeplyNested { levels: 3, branching_factor: 2 })]
async fn preexisting_storage_can_be_synced_after_boot(
    _tracing: (),
    #[case] config: ClockumentConfig,
) -> TestResult {
    use std::time::Duration;

    use crate::common::fixture::StorageMode;

    let (root, docs) = setup_clockument(config).await;
    let set = vec![
        TestingPeer::new_with_data(Duration::ZERO, StorageMode::Gated, None, docs.clone()).await,
        TestingPeer::new(Duration::from_millis(20), StorageMode::Gated, None).await,
    ];

    connect_all(&set).await;
    quiessence_reached(&set, 20000).await?;

    // Visible locally, but GatedStorage never saw an insert, so nothing was shared.
    check_synced(&vec![set[0].clone()], &docs).await;
    for (id, doc) in &docs {
        use crate::common::fixture::Peer;

        assert!(!set[1].has_heads(&ref_of(doc, *id)).await);
    }

    set[0].request_sync(root).await;
    quiessence_reached(&set, 40000).await?;

    check_synced(&set, &docs).await;
    Ok(())
}

// TODO: Test size limit
