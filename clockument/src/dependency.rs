use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use crate::{
    dependency::ReconcileError::DidNotMaterialize,
    document_ref::{DocumentId, DocumentRef},
    gated_storage::DocumentSyncer,
};
use async_trait::async_trait;
use automerge::{PatchLog, transaction::Transaction};
use sedimentree_core::id::SedimentreeId;
use std::fmt::Debug;
use subduction_core::peer::id::PeerId;
use thiserror::Error;
use tokio::task::JoinSet;

/// Provides utilities to manage dependencies, given a transaction.
#[async_trait]
pub trait DependencyResolver: Send + Sync + Debug + 'static {
    /// Get an array of shallowly-nested dependencies from the [Transaction].
    /// Users should implement this based on their own schema, which may vary.
    /// Sub-documents may include more dependencies, so this method must handle arbitrary sizes.
    /// There are two options for a contract: Users can either provide all dependencies at the transaction heads,
    /// or they can provide all dpeendencies at the transaction heads AND all previous heads.
    /// The former upholds the clockument contract for any monotonically-advancing dependencies,
    /// i.e. the latest heads are guaranteed to be valid, but not for reverts, i.e. previous heads are not
    /// guaranteed to be valid.
    /// The latter supports arbitrary reversion of dependencies (all document heads) are guaranteed to be valid.
    fn get_dependencies(&self, tx: &Transaction) -> HashSet<DocumentRef>;

    fn max_search_depth(&self) -> Option<usize>;
}

/// Allows access to the materialization cache, provided by the user (not Subduction).
/// The naive approach is simply a pass-through to Sedimentree storage, rematerializing the document
/// from sedimentrees every time. However, this is expensive, so a cache should be maintained instead.
/// This cache should be kept up-to-date with Sedimentree storage: it should never be ahead of Sedimentree storage,
/// so all new data must be inserted into Sedimentree storage directly. Then, on every materialization request,
/// the cache can re-check to see if it must update from storage.
#[async_trait]
pub trait MaterializationCache: Send + Sync + Debug + 'static {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Access the current stored version of the Automerge document, passing through the cache from Sedimentree storage.
    async fn materialize_document(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<Arc<Automerge>>, Self::Error>;

    /// Whether the underlying Sedimentree storage has a document with the provided heads.
    /// Because heads can be buried beneath strata, the document must be materialized for this check.
    async fn has_heads(&self, id: SedimentreeId, heads: &Heads) -> Result<bool, Self::Error>;

    /// The uncompressed, post-materialization size of a document.
    async fn size(&self, id: SedimentreeId) -> Result<usize, Self::Error>;
}

use automerge::Automerge;

use crate::heads::Heads;

/// A set of [Claimant]s for a particular clockument heads.
#[derive(Clone, Default, Debug)]
pub struct Claims(pub HashSet<Claimant>);

/// A claimant for a clockument says "I claim that I have the clockument at least at heads XYZ."
/// A dependency is claimed when a data source thinks they should have it,
/// i.e. has a clockument with heads that require it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Claimant {
    /// We claim it ourselves -- we have the clockument at the desired state in our local storage, and
    /// therefore we *should* have the dependencies.
    Local,
    /// A peer claims it -- they have the clockument in their local storage, and therefore *should*
    /// have the dependencies.
    Remote(PeerId),
}

pub enum DependencyResolution {
    /// We resolved the dependency and now have it available in our local store.
    Resolved,
    /// Nobody has the dependency, and the data was coming from a peer who claimed they should have it
    /// (i.e. had a clockument with heads referencing the dependency). But, when asked, they did not have the dependency.
    /// This means that the dependency is genuinely missing in the network, and the clockument should be persisted
    /// anyways.
    NotFound,
    /// The dependency did not exist, and no healthy peer claimed to have it.
    /// This means that we should NOT persist the document anyways.
    Unclaimed,
}

pub struct DependencySet {
    pub dependencies: HashMap<DocumentRef, Result<DependencyResolution, ReconcileError>>,
    /// A set of peers who successfully synced with us for every dependency, even if it wasn't found.
    /// If None, no dependencies were actually required.
    pub successful_peers: Option<HashSet<PeerId>>,
}

/// For each dependency SedimentreeId, maps a head to its heads_before and heads_after.
#[derive(Default)]
struct DependencyMap(HashMap<SedimentreeId, (Heads, Heads)>);

/// Resolve a tree of dependencies in parallel.
/// This will ensure that all versions of the dependency tree are in sync (SedimentreeStorage, all peers).
pub async fn reconcile_dependencies<
    Syncer: DocumentSyncer,
    Cache: MaterializationCache,
    Resolver: DependencyResolver,
>(
    syncer: Arc<Syncer>,
    resolver: Arc<Resolver>,
    cache: Arc<Cache>,
    doc: Arc<Automerge>,
    heads_before: Heads,
    heads_after: Heads,
    claims: Claims,
) -> DependencySet {
    let mut resolved_items = HashMap::new();
    let mut successful_peers: Option<HashSet<PeerId>> = None;

    let mut pending = JoinSet::new();

    // Visited set, so we don't create trees that are diamond-shaped.
    // TODO: This might get a little weird if a deep path resolves quickly, and gives up due to depth, but a shallow
    // path resolves slowly and still needs depth inspection. Some dependencies might be missed in that case.
    // But that never happens with Backstitch, so I'm ignoring it for now...
    // Until I fix that, ship clockument with a constraint: No diamond-shaped graphs of differing tree depths.
    let mut visited = HashSet::new();

    // First, we need to get the dependencies on the materialized root.
    let deps = get_dependencies(resolver.clone(), doc, heads_before, heads_after).await;

    for (id, (heads_before, heads_after)) in deps.0 {
        let dep_ref = DocumentRef::new(DocumentId(id), heads_after.clone());
        if visited.contains(&dep_ref) {
            continue;
        }
        visited.insert(dep_ref.clone());
        let syncer = syncer.clone();
        let resolver = resolver.clone();
        let materializer = cache.clone();
        let claims = claims.clone();
        pending.spawn(async move {
            (
                dep_ref.clone(),
                0,
                reconcile_dependency(
                    syncer,
                    resolver,
                    materializer,
                    0,
                    id,
                    heads_before,
                    heads_after,
                    claims,
                )
                .await,
            )
        });
    }

    // Resolve each, as they become ready.
    // TODO: we want to semaphore this at all?
    while let Some(res) = pending.join_next().await {
        let (document_ref, depth, resolution) = res.expect("dependency resolution task panicked");

        let result = match resolution {
            Ok(res) => {
                let (res, success) = res;

                // track the succeeded peers
                if let Some(s) = &mut successful_peers {
                    successful_peers = Some(s.intersection(&success).cloned().collect());
                } else {
                    successful_peers = Some(success);
                }

                Ok(match res {
                    Reconciliation::Resolved { dependencies } => {
                        for (id, (heads_before, heads_after)) in dependencies.0 {
                            let dep_ref = DocumentRef::new(DocumentId(id), heads_after.clone());
                            if visited.contains(&dep_ref) {
                                continue;
                            }
                            visited.insert(dep_ref.clone());
                            let syncer = syncer.clone();
                            let resolver = resolver.clone();
                            let materializer = cache.clone();
                            let claims = claims.clone();
                            pending.spawn(async move {
                                (
                                    dep_ref.clone(),
                                    depth + 1,
                                    reconcile_dependency(
                                        syncer,
                                        resolver,
                                        materializer,
                                        depth + 1,
                                        id,
                                        heads_before,
                                        heads_after,
                                        claims,
                                    )
                                    .await,
                                )
                            });
                        }
                        DependencyResolution::Resolved
                    }
                    Reconciliation::NotFound => DependencyResolution::NotFound,
                    Reconciliation::Unclaimed => DependencyResolution::Unclaimed,
                })
            }
            Err(e) => Err(e),
        };
        resolved_items.insert(document_ref, result);
    }
    DependencySet {
        dependencies: resolved_items,
        successful_peers,
    }
}

#[derive(Error, Debug, Clone)]
pub enum ReconcileError {
    // todo: consider using generics instead of dyn
    #[error("materialization cache error: {0}")]
    Materialization(Arc<dyn std::error::Error + Send + Sync>),
    #[error("materialization cache claimed it didn't have a document to materialize")]
    DidNotMaterialize,
}

enum Reconciliation {
    /// We resolved the dependency and now have it available in our local store.
    Resolved { dependencies: DependencyMap },
    /// Nobody has the dependency, and the data was coming from a peer who claimed they should have it
    /// (i.e. had a clockument with heads referencing the dependency). But, when asked, they did not have the dependency.
    /// This means that the dependency is genuinely missing in the network, and the clockument should be persisted
    /// anyways.
    NotFound,

    /// The dependency did not exist, and no healthy peer claimed to have it.
    /// This means that we should NOT persist the document anyways.
    Unclaimed,
}

async fn reconcile_dependency<
    Syncer: DocumentSyncer,
    Cache: MaterializationCache,
    Resolver: DependencyResolver,
>(
    syncer: Arc<Syncer>,
    resolver: Arc<Resolver>,
    cache: Arc<Cache>,
    depth: usize,
    id: SedimentreeId,
    // The heads of the already-stored dependency (empty if there was none, and this is new)
    heads_before: Heads,
    // The heads of the new dependency version
    heads_after: Heads,
    // The remote claims to the new heads. Only relevant if heads_before != heads_after
    claims: Claims,
) -> Result<(Reconciliation, HashSet<PeerId>), ReconcileError> {
    // Our goal is to make sure everyone has the dependency.
    let mut peers_remaining: Vec<PeerId> = syncer.peers().await.into_iter().collect();
    let mut missing_peers = HashSet::new();
    let mut errored_peers = HashSet::new();
    let mut successful_peers = HashSet::new();

    // Start by checking if we already have it locally
    let mut found = cache
        .has_heads(id, &heads_after)
        .await
        .map_err(|e| ReconcileError::Materialization(Arc::new(e)))?;

    // If we don't have it locally, iterate through peers until we do find it
    // TODO: prioritize by claimed peers
    // TODO: parallelize
    if !found {
        while let Some(peer) = peers_remaining.pop() {
            // TODO: can we check the RemoteHeads here to check the result?
            let result = syncer.sync(peer, id).await;
            match result {
                // The sync succeeded
                Ok(_) => {
                    found = cache
                        .has_heads(id, &heads_after)
                        .await
                        .map_err(|e| ReconcileError::Materialization(Arc::new(e)))?;
                    if found {
                        successful_peers.insert(peer);
                        break;
                    } else {
                        missing_peers.insert(peer);
                    }
                }

                Err(_e) => {
                    // TODO: track/log the error
                    errored_peers.insert(peer);
                }
            }
        }
    }

    // If we didn't find it at all, then something's wrong.
    // We check the claims to decide which error mode to use.
    if !found {
        // Early exit -- if we had a *local* claim to this data, and didn't find it locally, the doc
        // is definitely super broken!
        // (If the heads before and after are the same, we definitely had a local claim.)
        if claims.0.contains(&Claimant::Local) || heads_before == heads_after {
            // These peers didn't error: they successfully said that they didn't have the dependency.
            return Ok((Reconciliation::NotFound, missing_peers));
        }

        let approved_claimants: HashSet<Claimant> =
            missing_peers.iter().map(|c| Claimant::Remote(*c)).collect();

        // If there are any approved claimants that actually had a claim to the data, it's genuinely
        // NotFound.
        if !approved_claimants.intersection(&claims.0).next().is_none() {
            return Ok((Reconciliation::NotFound, missing_peers));
        }

        // Fallback: If nobody who claimed the data actually gave us evidence that it's missing,
        // treat the dependency as unclaimed. This will evict the incoming clockument heads from the cache.
        return Ok((Reconciliation::Unclaimed, missing_peers));
    }

    // Now that we know we have it locally, iterate through any peer who was missing,
    // or who we haven't checked yet.
    if found {
        let remaining_peers: HashSet<_> = peers_remaining
            .iter()
            .chain(missing_peers.iter())
            .cloned()
            .collect();
        for peer in remaining_peers {
            match syncer.sync(peer, id).await {
                Ok(_) => {
                    // TODO: I'm assuming that any success is a successful upsync.
                    // Can we check the RemoteHeads here to check the result?
                    missing_peers.remove(&peer);
                    successful_peers.insert(peer);
                }
                Err(_) => {
                    errored_peers.insert(peer);
                }
            }
        }
    }

    // If we're beyond a certain level, avoid materializing the document; pretend it has zero dependencies
    if resolver.max_search_depth().is_some_and(|d| d <= depth) {
        return Ok((
            Reconciliation::Resolved {
                dependencies: Default::default(),
            },
            successful_peers,
        ));
    }

    // Now that we surely have the dependency, materialize it for sub-dependencies.

    // TODO: We should cache dependencies for refs so we don't do this again and again for unchanging docs
    let Some(doc) = cache
        .materialize_document(id)
        .await
        .map_err(|e| ReconcileError::Materialization(Arc::new(e)))?
    else {
        return Err(DidNotMaterialize);
    };

    // Ensure that the heads exist.
    // TODO: We don't currently check for shared ancestry, because I think it's probably slow...
    // but to be fully correct here we'd ensure user-supplied heads were never conflicting (i.e. one is a ancestor of another.)
    if heads_after
        .iter()
        .any(|h| doc.get_change_meta_by_hash(h).is_none())
    {
        return Err(DidNotMaterialize);
    }

    let dependencies = get_dependencies(resolver, doc, heads_before, heads_after).await;

    return Ok((Reconciliation::Resolved { dependencies }, successful_peers));
}

async fn get_dependencies<Resolver: DependencyResolver>(
    resolver: Arc<Resolver>,
    doc: Arc<Automerge>,
    heads_before: Heads,
    heads_after: Heads,
) -> DependencyMap {
    let mut depmap = DependencyMap(Default::default());

    // TODO: Remove this clone  !! ! !! ! ! Way overslow; we just need to read data.
    // Figure out a better API for materialization...
    // Ideally, Automerge would have a read-only transaction API.
    let mut doc = (*doc).clone();

    {
        let patchlog = PatchLog::inactive();
        let tx_after = doc
            .transaction_at(patchlog, heads_after.iter().as_slice())
            .expect("patch log is fine");
        let dependencies = resolver.get_dependencies(&tx_after);

        for dep in dependencies {
            // If the heads_before and heads_after on our parent are the same, so are ours.
            if heads_before == heads_after {
                depmap
                    .0
                    .insert(dep.id().0, (dep.heads().clone(), dep.heads().clone()));
            }
            // Otherwise, start by assuming we just added the dependency. We'll check the parent's heads_before later if needed.
            else {
                depmap
                    .0
                    .insert(dep.id().0, (Default::default(), dep.heads().clone()));
            }
        }
    }

    // if the root heads_before and heads_after are not the same, we might have differing deps!
    // so, we'd better check the deps before.
    if heads_before != heads_after && heads_before.len() > 0 {
        let patchlog = PatchLog::inactive();
        let tx_before = doc
            .transaction_at(patchlog, heads_before.iter().as_slice())
            .expect("patch log is fine");
        let dependencies_before = resolver.get_dependencies(&tx_before);

        for dep in dependencies_before {
            let entry = depmap
                .0
                .entry(dep.id().0)
                .or_insert((Heads::default(), Heads::default()));
            entry.0 = dep.heads().clone();
        }
    }
    depmap
}
