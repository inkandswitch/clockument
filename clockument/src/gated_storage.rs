use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::Arc,
};

use async_trait::async_trait;
use automerge::{Automerge, AutomergeError, transaction::Transaction};
use future_form::{FutureForm, Sendable};
use futures::future::BoxFuture;
use sedimentree_core::{
    blob::Blob,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::Sedimentree,
};
use subduction_core::{
    minimized_tree_store::MinimizedTreeStore, peer::id::PeerId, storage::traits::Storage,
};
use subduction_crypto::verified_meta::VerifiedMeta;
use thiserror::Error;

use crate::{
    dependency::{
        Claimant, Claims, DependencyResolution, DependencyResolver, MaterializationCache,
        reconcile_dependencies,
    },
    document_ref::DocumentRef,
    heads::Heads,
};

/// The result of a clockument identification.
/// NOTE: Clockuments must have *always been* clockuments *from birth* -- and vice versa for non-clockuments.
/// If we need documents that MAY become clockuments, we need a "NotYet" categorization,
/// but that is too complicated for now. Just assume that we can always guarantee to properly identify clockuments.
pub enum ClockumentIdentification {
    /// We have confirmed explicitly that this IS a clockument and always will be.
    Yes,
    /// We have confirmed that this is NOT a clockument and never will be.
    No,
}

pub trait ClockumentIdentifier: Send + Sync + 'static {
    fn size_limit(&self) -> usize;
    fn identify(&self, tx: &Transaction<'_>) -> ClockumentIdentification;
}

#[async_trait]
pub trait DocumentSyncer: Send + Sync + 'static {
    type Error: std::error::Error + Send + Sync + 'static;
    /// Sync the document. This should be basically [Subduction::sync].
    /// This should only return once we're sure that our local Sedimentree storage state has been replicated
    /// with the peer.
    /// Note that this is only able to be greedily called on dependencies, NOT clockuments. For clockuments,
    /// we call sync() on all the dependencies before we call sync() on the root, while both uploading and
    /// inserting into storage.
    async fn sync(
        &self,
        peer: PeerId,
        document: SedimentreeId,
    ) -> Result<Vec<CommitId>, Self::Error>;

    async fn peers(&self) -> HashSet<PeerId>;
}

// For now, we've disabled most of these, and only keeping the ones with "actual" data. That way we ensure
// things like empty documents don't try and propagate their way through the network.
enum Command {
    // SaveSedimentreeId,
    // DeleteSedimentreeId,
    SaveLooseCommit(VerifiedMeta<LooseCommit>),
    // DeleteLooseCommit(CommitId),
    // DeleteLooseCommits,
    SaveFragment(VerifiedMeta<Fragment>),
    // DeleteFragment(CommitId),
    // DeleteFragments,
    SaveBatch(Vec<VerifiedMeta<LooseCommit>>, Vec<VerifiedMeta<Fragment>>),
}

#[derive(Default)]
struct CommandBuffer {
    commands: Vec<Command>,
}

impl CommandBuffer {
    fn size(&self) -> usize {
        let mut size = 0usize;
        for command in &self.commands {
            match command {
                // Command::SaveSedimentreeId => {}
                // Command::DeleteSedimentreeId => {}
                Command::SaveLooseCommit(commit) => {
                    size += commit.blob().meta().size_bytes() as usize;
                }
                // Command::DeleteLooseCommit(_) => {}
                // Command::DeleteLooseCommits => {}
                Command::SaveFragment(fragment) => {
                    size += fragment.blob().meta().size_bytes() as usize
                }
                // Command::DeleteFragment(_) => {}
                // Command::DeleteFragments => {}
                Command::SaveBatch(commits, fragments) => {
                    for commit in commits {
                        size += commit.blob().meta().size_bytes() as usize;
                    }
                    for frag in fragments {
                        size += frag.blob().meta().size_bytes() as usize;
                    }
                }
            }
        }
        size as usize
    }

    fn blobs(&self) -> Vec<Blob> {
        let mut blobs = Vec::new();
        for command in &self.commands {
            match command {
                // Command::SaveSedimentreeId => {}
                // Command::DeleteSedimentreeId => {}
                Command::SaveLooseCommit(commit) => blobs.push(commit.blob().clone()),
                // Command::DeleteLooseCommit(_) => {}
                // Command::DeleteLooseCommits => {}
                Command::SaveFragment(fragment) => blobs.push(fragment.blob().clone()),
                // Command::DeleteFragment(_) => {}
                // Command::DeleteFragments => {}
                Command::SaveBatch(commits, fragments) => {
                    for commit in commits {
                        blobs.push(commit.blob().clone());
                    }
                    for frag in fragments {
                        blobs.push(frag.blob().clone());
                    }
                }
            };
        }
        blobs
    }
}

/// The main entry point to the Clockument API.
/// [GatedStorage] prevents Subduction from storing clockuments before they are ready during syncs,
/// and prevents syncing Clockuments before their dependencies have synced.
///
/// There are two places where a sync can be triggered:
/// - User calls one of the [Subduction::store_*] methods to insert a clockument into Sedimentree storage. When this happens,
///   it may be some time before the clockument data is actually persisted to disk, because it must go through a full
///   dependency sync first. (TODO: We can prevent this by forcing local claims through storage, I think.)
///   
///   Before this happens, two things MUST be done by the user:
///   + Call [Subduction::store_*] on ALL linked dependencies, no matter how deeply nested. All dependencies MUST be stored
///     before their root clockument.
///   + Call [GatedStorage::track_insert] on the new clockument ref.
///   + Only then users can call [Subduction::store_*] on the clockument!
///
/// - User calls [GatedStorage::sync] to sync a clockument and its dependency tree with ALL peers.
///   This should be done when a new peer joins (and needs to be caught up with the local state), or when new heads
///   are identified on a peer, or when booting up for the first time.
///
///   If there's new clockument data incoming from a peer, it will be caught in the cache when sync() is called.
///
///   Users must NEVER call [Subduction::sync] methods on a clockument manually. They should ONLY use [GatedStorage::sync].
///   The reason is twofold: dependencies may not be uploaded to the peer yet, even though local data is inserted.
///   Similarly, we won't be able to recover from errors correctly.
///
#[derive(Debug)]
pub struct GatedStorage<
    InnerStorage: Storage<Sendable>,
    Identifier: ClockumentIdentifier,
    Cache: MaterializationCache,
    Syncer: DocumentSyncer,
    Resolver: DependencyResolver,
    MinimizedStore: MinimizedTreeStore<future_form::Sendable> + Send + Sync + 'static,
> {
    inner: GatedStorageInner<InnerStorage, Identifier, Cache, Syncer, Resolver, MinimizedStore>,
}

impl<
    InnerStorage: Storage<Sendable>,
    Identifier: ClockumentIdentifier,
    Cache: MaterializationCache,
    Syncer: DocumentSyncer,
    Resolver: DependencyResolver,
    MinimizedStore: MinimizedTreeStore<Sendable> + Send + Sync + 'static,
> Clone for GatedStorage<InnerStorage, Identifier, Cache, Syncer, Resolver, MinimizedStore>
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<
    InnerStorage: Storage<Sendable>,
    Identifier: ClockumentIdentifier,
    Cache: MaterializationCache,
    Syncer: DocumentSyncer,
    Resolver: DependencyResolver,
    MinimizedStore: MinimizedTreeStore<future_form::Sendable> + Send + Sync + 'static,
> GatedStorage<InnerStorage, Identifier, Cache, Syncer, Resolver, MinimizedStore>
{
    // TODO: very very important. How do we want to handle existing claims when we construct this?
    // We probably ask the user to call track_insert and then sync on locally found clockuments? Maybe we can do that ourselves?
    pub fn new(
        inner_storage: Arc<InnerStorage>,
        clockument_identifier: Arc<Identifier>,
        cache: Arc<Cache>,
        syncer: Arc<Syncer>,
        dependency_resolver: Arc<Resolver>,
        minimized_store: Arc<MinimizedStore>,
    ) -> Self {
        Self {
            inner: GatedStorageInner {
                inner_storage,
                is_clockument_cache: Default::default(),
                clockument_identifier,
                cache,
                dependency_resolver,
                syncer,
                minimized_store,
                sedimentree_locks: Default::default(),
                claims: Default::default(),
            },
        }
    }
}

// TODO: do we actually want to arc these? I don't think so, we probably arc inner instead
#[derive(Debug)]
struct GatedStorageInner<
    InnerStorage: Storage<Sendable>,
    Identifier: ClockumentIdentifier,
    Cache: MaterializationCache,
    Syncer: DocumentSyncer,
    Resolver: DependencyResolver,
    MinimizedStore: MinimizedTreeStore<future_form::Sendable> + Send + Sync + 'static,
> {
    inner_storage: Arc<InnerStorage>,
    is_clockument_cache: Arc<std::sync::Mutex<HashMap<SedimentreeId, bool>>>,
    clockument_identifier: Arc<Identifier>,
    cache: Arc<Cache>,
    dependency_resolver: Arc<Resolver>,
    syncer: Arc<Syncer>,
    minimized_store: Arc<MinimizedStore>,

    // Limits concurrency for simultaneous writes on docs.
    // This makes sure that we're accurately tracking our heads_before/heads_after.
    sedimentree_locks: Arc<std::sync::Mutex<HashMap<SedimentreeId, Arc<tokio::sync::Mutex<()>>>>>,

    // Identifies which peers have claimed to have which heads. Monotonically increasing.
    // Allows us to check claims against actual presence: a pending insertion is only discarded if
    // no peers claim to have all the heads of that insertion, and the insertion is not local.
    // Because heads are unique across documents, we just map the CommitId and don't bother storing
    // the SedimentreeId.
    claims: Arc<tokio::sync::Mutex<HashMap<CommitId, Claims>>>,
}
impl<
    InnerStorage: Storage<Sendable>,
    Identifier: ClockumentIdentifier,
    Cache: MaterializationCache,
    Syncer: DocumentSyncer,
    Resolver: DependencyResolver,
    MinimizedStore: MinimizedTreeStore<future_form::Sendable> + Send + Sync + 'static,
> Clone for GatedStorageInner<InnerStorage, Identifier, Cache, Syncer, Resolver, MinimizedStore>
{
    fn clone(&self) -> Self {
        Self {
            inner_storage: Arc::clone(&self.inner_storage),
            is_clockument_cache: Arc::clone(&self.is_clockument_cache),
            clockument_identifier: Arc::clone(&self.clockument_identifier),
            cache: Arc::clone(&self.cache),
            dependency_resolver: Arc::clone(&self.dependency_resolver),
            syncer: Arc::clone(&self.syncer),
            minimized_store: Arc::clone(&self.minimized_store),
            sedimentree_locks: Arc::clone(&self.sedimentree_locks),
            claims: Arc::clone(&self.claims),
        }
    }
}

#[derive(Error, Debug)]
pub enum GatedStorageError<
    InnerStorageError,
    // Identifier: ClockumentIdentifier,
    MaterializerError,
    // Syncer: DocumentSyncer,
    // Resolver: DependencyResolver,
> {
    #[error(transparent)]
    Materialization(MaterializerError),
    #[error(transparent)]
    Storage(InnerStorageError),
    #[error(transparent)]
    Automerge(AutomergeError),
}

impl<
    InnerStorage: Storage<Sendable> + Sync + Send,
    Identifier: ClockumentIdentifier,
    Cache: MaterializationCache,
    Syncer: DocumentSyncer,
    Resolver: DependencyResolver,
    MinimizedStore: MinimizedTreeStore<future_form::Sendable> + Send + Sync + 'static,
> GatedStorageInner<InnerStorage, Identifier, Cache, Syncer, Resolver, MinimizedStore>
{
    async fn lock_sedimentree(&self, id: SedimentreeId) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut outer = self
                .sedimentree_locks
                .lock()
                .expect("someone else panicked");

            outer.entry(id).or_default().clone()
        };

        lock.lock_owned().await
    }

    // TODO: Very very important. Explicitly lock clockuments while this is happening...
    async fn apply_commands(
        &self,
        id: SedimentreeId,
        command_buffer: CommandBuffer,
    ) -> Result<(), GatedStorageError<InnerStorage::Error, Cache::Error>> {
        // Replay commands
        // TODO: Do we fail fast or do every op and return a vec of errors?
        // Do we put failed commands back in the cache??

        let mut commits = Vec::new();
        let mut fragments = Vec::new();

        for command in command_buffer.commands {
            match command {
                // Command::SaveSedimentreeId => self
                //     .inner_storage
                //     .save_sedimentree_id(id)
                //     .await
                //     .map_err(|e| GatedStorageError::Storage(e))?,
                // Command::DeleteSedimentreeId => self
                //     .inner_storage
                //     .delete_sedimentree_id(id)
                //     .await
                //     .map_err(|e| GatedStorageError::Storage(e))?,
                Command::SaveLooseCommit(verified) => {
                    self.inner_storage
                        .save_loose_commit(id, verified.clone())
                        .await
                        .map_err(|e| GatedStorageError::Storage(e))?;
                    commits.push(verified);
                }
                // Command::DeleteLooseCommit(commit_id) => {
                //     self.inner_storage
                //         .delete_loose_commit(id, commit_id)
                //         .await
                //         .map_err(|e| GatedStorageError::Storage(e))?;
                // }
                // Command::DeleteLooseCommits => self
                //     .inner_storage
                //     .delete_loose_commits(id)
                //     .await
                //     .map_err(|e| GatedStorageError::Storage(e))?,
                Command::SaveFragment(verified) => {
                    self.inner_storage
                        .save_fragment(id, verified.clone())
                        .await
                        .map_err(|e| GatedStorageError::Storage(e))?;
                    fragments.push(verified);
                }
                // Command::DeleteFragment(commit_id) => self
                //     .inner_storage
                //     .delete_fragment(id, commit_id)
                //     .await
                //     .map_err(|e| GatedStorageError::Storage(e))?,
                // Command::DeleteFragments => self
                //     .inner_storage
                //     .delete_fragments(id)
                //     .await
                //     .map_err(|e| GatedStorageError::Storage(e))?,
                Command::SaveBatch(cmts, frags) => {
                    self.inner_storage
                        .save_batch(id, cmts.clone(), frags.clone())
                        .await
                        .map_err(|e| GatedStorageError::Storage(e))?;
                    fragments.extend(frags);
                    commits.extend(cmts);
                }
            }
        }

        // This seems unnecessary actually
        // TODO: Remove the type parameter referencing the MST
        // match self
        //     .minimized_store
        //     .merge(
        //         id,
        //         Sedimentree::new(
        //             fragments
        //                 .into_iter()
        //                 .map(|f| f.into_full_parts().1)
        //                 .collect(),
        //             commits.into_iter().map(|f| f.into_full_parts().1).collect(),
        //         ),
        //     )
        //     .await
        // {
        //     Ok(()) => {}
        //     // TODO: Do we need to propagate this?
        //     Err(e) => tracing::error!("Minimized tree error: {e}"),
        // }

        Ok(())
    }

    /// Get the materialized version of the document, with some extra transiently cached data applied.
    /// Returns the heads before the application of the buffer.
    async fn materialize_and_apply_buffer(
        &self,
        id: SedimentreeId,
        command_buffer: &CommandBuffer,
    ) -> Result<(Automerge, Heads), GatedStorageError<InnerStorage::Error, Cache::Error>> {
        let existing_doc = self
            .cache
            .materialize_document(id)
            .await
            .expect("Some sort of materialization error. TODO: handle this properly")
            .unwrap_or_default();

        let heads_before = Heads::from(existing_doc.get_heads());

        // Expensive clone so we can apply transient data
        // TODO: It may be wise to check for data *without* appending the frags.
        let mut existing_doc = (*existing_doc).clone();
        // TODO: very very important; the data could change between the size check, apply, and here
        // Apply the transient data
        Self::apply_blobs(command_buffer.blobs(), &mut existing_doc)?;
        Ok((existing_doc, heads_before))
    }

    // TODO: this is unecessary but save the code for tests
    // async fn materialize_from_sedimentree_storage_and_apply_buffer(
    //     &self,
    //     id: SedimentreeId,
    //     command_buffer: &CommandBuffer,
    // ) -> Result<(Automerge, Heads), GatedStorageError<InnerStorage::Error, Cache::Error>> {
    //     let mut blobs = Vec::new();

    //     for verified in self
    //         .inner_storage
    //         .load_loose_commits(id)
    //         .await
    //         .map_err(|e| GatedStorageError::Storage(e))?
    //     {
    //         blobs.push(verified.blob().clone());
    //     }

    //     for verified in self
    //         .inner_storage
    //         .load_fragments(id)
    //         .await
    //         .map_err(|e| GatedStorageError::Storage(e))?
    //     {
    //         blobs.push(verified.blob().clone());
    //     }

    //     let mut doc = Automerge::new();

    //     // Apply the existing data
    //     Self::apply_blobs(blobs, &mut doc)?;

    //     let heads_before = doc.get_heads().into();

    //     // TODO: very very important; the data could change between the size check, apply, and here
    //     // Apply the transient data
    //     Self::apply_blobs(command_buffer.blobs(), &mut doc)?;
    //     Ok((doc, heads_before))
    // }

    pub fn apply_blobs(
        blobs: Vec<Blob>,
        doc: &mut Automerge,
    ) -> Result<(), GatedStorageError<InnerStorage::Error, Cache::Error>> {
        let mut blobs = blobs;
        // Sort the blob by size, because it's a rough heuristic; older chunks are often bigger
        // This makes it faster (oldest to newest)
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
            .map_err(|e| GatedStorageError::Automerge(e))?;
        Ok(())
    }
}

impl<
    InnerStorage: Storage<Sendable> + Sync + Send + 'static,
    Identifier: ClockumentIdentifier,
    Cache: MaterializationCache,
    Syncer: DocumentSyncer,
    Resolver: DependencyResolver,
    MinimizedStore: MinimizedTreeStore<future_form::Sendable> + Send + Sync + 'static,
> GatedStorage<InnerStorage, Identifier, Cache, Syncer, Resolver, MinimizedStore>
{
    async fn try_op(
        &self,
        id: SedimentreeId,
        command: Command,
    ) -> Result<(), GatedStorageError<InnerStorage::Error, Cache::Error>> {
        // Explicitly lock the document.
        // This ensures that data doesn't change under our feet while we're deciding what to do.
        let _lock = self.inner.lock_sedimentree(id).await;

        let command_buffer = CommandBuffer {
            commands: vec![command],
        };

        // We assume that once a clockument is a clockument, it's always a clockument.
        // That lets us store a cache so we don't have to identify the clockument more than once.
        // TODO: Consider introducing a constraint that a clockument begins as a clockument and can never be upgraded to a clockument.
        // That would allow us to introduce a not-clockument cache as well and remove ClockumentIdentification::NotYet
        let is_clockument = {
            let clocks = self
                .inner
                .is_clockument_cache
                .lock()
                .expect("someone else panicked");
            clocks.get(&id).cloned()
        };

        let is_clockument = match is_clockument {
            Some(c) => Some(c),
            // We don't have a cached version, so do a quick size check.
            // If it's too big, we don't want to bother materializing and checking it.
            None => {
                // Estimate the bytes of data
                let bytes = command_buffer.size()
                    + self
                        .inner
                        .cache
                        .size(id)
                        .await
                        .map_err(|e| GatedStorageError::Materialization(e))?;
                if bytes > self.inner.clockument_identifier.size_limit() {
                    let mut clocks = self
                        .inner
                        .is_clockument_cache
                        .lock()
                        .expect("someone else panicked");
                    clocks.insert(id, false);
                    Some(false)
                } else {
                    None
                }
            }
        };

        let is_clockument = match is_clockument {
            Some(c) => c,
            // Our size check passed, and the cache missed, so do the slow clockument identification.
            // We only ever have to do this once.
            None => {
                let (mut existing_doc, _heads_before) = self
                    .inner
                    .materialize_and_apply_buffer(id, &command_buffer)
                    .await?;

                // Use the user-provided ClockumentIdentifier to make a decision
                let res = existing_doc
                    .transact(|tx| {
                        Ok::<ClockumentIdentification, Infallible>(
                            self.inner.clockument_identifier.identify(tx),
                        )
                    })
                    .expect("somehow identification transaction failed; this shouldn't happen");
                let res = res.result;
                match res {
                    ClockumentIdentification::Yes => {
                        let mut clocks = self
                            .inner
                            .is_clockument_cache
                            .lock()
                            .expect("someone else panicked");
                        clocks.insert(id, true);
                        true
                    }
                    ClockumentIdentification::No => {
                        let mut clocks = self
                            .inner
                            .is_clockument_cache
                            .lock()
                            .expect("someone else panicked");
                        clocks.insert(id, false);
                        false
                    }
                }
            }
        };

        // We're allowed to immediately apply the command!
        // TODO: very important, this might race with above. Need to implement a locking mechanism
        if !is_clockument {
            self.inner.apply_commands(id, command_buffer).await?;

            // This ensures a greedy sync ASAP to all peers.
            // We spawn it off so that local dep insertions aren't blocked by syncing.
            // Lots of these might get spawned off even if it's not required -- that's kind of annoying but I think OK.
            // TODO: Implement some sort of cache mode to Syncer -- here, we only care about syncing *up*,
            for peer in self.inner.syncer.peers().await {
                let syncer = self.inner.syncer.clone();
                tokio::task::spawn(async move {
                    let _ = syncer.sync(peer, id).await;
                });
            }
        } else {
            // This IS a clockument so we have to consider holding it in our cache
            let (doc, heads_before) = self
                .inner
                .materialize_and_apply_buffer(id, &command_buffer)
                .await?;

            // If our heads didn't change, we don't have to do anything, actually. Just apply the buffer.
            if heads_before == Heads::from(doc.get_heads()) {
                self.inner.apply_commands(id, command_buffer).await?;
                return Ok(());
            }

            // Ok, so our heads did change. We have to enqueue a sync.
            // This must necessarily be fire-and-forget; additionally, we don't hold the document lock within the spawned task.
            self.enqueue_flush(id, heads_before, Arc::new(doc), command_buffer)
                .await;
        }
        Ok(())
    }

    async fn enqueue_flush(
        &self,
        id: SedimentreeId,
        heads_before: Heads,
        doc: Arc<Automerge>,
        commands: CommandBuffer,
    ) {
        let inner = self.inner.clone();

        let heads_after = Heads::from(doc.get_heads());

        tokio::task::spawn(async move {
            // TODO: we MUST figure out how to lock the clockument's cache here so that nobody can insert additional content

            let claims = {
                let claims = inner.claims.lock().await;

                // The claim logic here is complicated, so pay attention.

                // Let's say locally we have A->B, and a peer has A->C.
                // The old heads are [B], the new heads are [B, C].
                // We say: "If heads ABC exists locally already, we assume we have deps(ABC) locally as well, and sync regardless."
                // Now, after a sync([B, C]), we might have a dependency X that is missing! Oh no!
                // That dependency X could have been dropped from our own hard drive by accident.
                //      In that case, we're supposed to sync regardless.
                // Alternatively, the dependency X could have been dropped from the remote (a genuine 404).
                //      In that case, we're still supposed to sync.
                // Lastly, take a torn sync. The server disappears and X has failed to resolve.
                //      In that case, we're supposed to evict!

                // If we have a local claim (our hard drive says: "we're supposed to have X locally") but the remote sync falls over, we must persist.
                // If they have a remote claim (the server says: "we're supposed to have X locally") but the remote sync falls over, we must evict.

                // But how do we tell the difference between the two situations?
                // Well, it's easy: B is a head that we already have inserted locally, so it contains the locally-claimed dependencies.
                // On the other hand: C is a head that we are newly inserting, so it contains the remotely-claimed dependencies.
                // Dependencies shared by B and C are claimed by both.
                // So, we need to check deps(B), and deps(C), then for each dependency, assign it a claim of local if it's in the first set,
                // remote if it's in the second set, or both if it's in both.
                // This can be done in only 2 checks: locally claim (heads_before) and remotely claim (heads_after), then union the sets.
                // In practice, this is done in dependency.rs; we just feed it our heads.

                // What this WON'T do is claim heads from two different sources -- but that's fine, since we're never inserting
                // heads from two peers at once (TODO: right? is that actually true? ask Brooke if sync_with_all_peers merges the result before
                // insertion... if so that's a problem for multi-remote usecases, since one remote may claim one head and the other might claim the other
                // head, on the same insertion.)

                let mut found_claims: Option<Claims> = None;
                for head in &heads_after {
                    let head = CommitId::new(head.0);
                    if let Some(claim) = claims.get(&head) {
                        if let Some(found_claims) = &mut found_claims {
                            // intersect the set
                            found_claims.0.retain(|c| claim.0.contains(c));
                        } else {
                            found_claims = Some(claim.clone());
                        }
                    } else {
                        // here, we found a head that wasn't claimed at all!!
                        found_claims = Some(Claims::default());
                        break;
                    }
                }

                let mut claims = found_claims.unwrap_or_default();
                // If the heads before and after were the same, we still want to sync, but
                // the data must already be fully available locally.
                if heads_before == heads_after {
                    claims.0.insert(Claimant::Local);
                }
                claims
            };

            // 2pc-ish: Prepare phase
            let deps = reconcile_dependencies(
                inner.syncer.clone(),
                inner.dependency_resolver.clone(),
                inner.cache.clone(),
                doc,
                heads_before,
                Heads::from(heads_after.clone()),
                claims,
            )
            .await;

            for (_dep, result) in deps.dependencies {
                match result {
                    Ok(val) => match val {
                        DependencyResolution::Resolved => {}
                        // This is OK; it just means the dep was legitimately not found anywhere (it's gone missing)
                        // and that someone already has the clockument.
                        DependencyResolution::NotFound => {}
                        // No successful peer has claimed to have the clockument at the heads. This usually means the peer who
                        // gave us the clockument with the dep has gone bad and can no longer sync their deps down, so cancel!
                        DependencyResolution::Unclaimed => {
                            tracing::error!(
                                "Unclaimed dependency failed to resolve; canceling insert!"
                            );

                            // TODO: p2p usecases with Subduction are currently broken because dependencies
                            // inserted from a remote sync call (someone *else* syncs into *us*) cannot be
                            // claimed.

                            // To fix this, we'd need to rethink a lot of what we're doing, in partcular
                            // probably make a new fancy protocol or something. But this works for
                            // client/server cases.
                            return;
                        }
                    },
                    Err(e) => {
                        // There was a fatal error reconciling the dependency (not just a sync error, something worse.)
                        // Don't do the insert and log an error.
                        // TODO: do we want to propagate this to the user somehow?
                        tracing::error!("Error reconciling dependency; canceling insert! {e}");
                        return;
                    }
                }
            }

            // This flushes the current cached clockument to the inner storage, finally, now that we've ensured
            // the deps are all synced.
            // This clockument might already exist in that same state on inner storage! That's fine.
            // This will also put any excess data from the inner storage into the Automerge store. This ensures
            // that whenever we write data to the inner storage, we also write the data to the local AM storage.
            // The reverse is not true; users need to explicitly insert into Automerge storage first, then Subduction, for new data.

            // 2pc-ish: Commit phase

            // Pretty sure we're OK to only lock during the apply...
            // None of the previous code in this method materializes the root clockument, since it's
            // passed into the method.
            let _lock = inner.lock_sedimentree(id).await;
            match inner.apply_commands(id, commands).await {
                Ok(()) => (),
                // TODO: What do we actually want to do in case of error?
                Err(e) => {
                    tracing::error!("Error while trying to apply commands {e}");
                    return;
                }
            }
            drop(_lock);

            // After we apply the commands, we have a local claim to the heads.
            // We keep this lock held until we're done syncing the root clockument.
            // This is important because we must have the correct claims after the insert; if during syncing,
            // we end up getting new data, we might process that data without having inserted the claims yet!!!
            // TODO: Make this a per-document lock so that we don't have to keep things locked for many syncing docs?
            let mut claims = inner.claims.lock().await;
            {
                for head in heads_after {
                    let head = CommitId::new(head.0);
                    let claims = claims.entry(head).or_default();
                    claims.0.insert(Claimant::Local);
                }
            }

            // Now that we've ensured the clockument exists on sedimentree storage, we are safe to call sync.
            // If we receive new data from the peer, it will be caught in the transient cache, and the process
            // will begin anew.
            // If a peer errored out during the dependency search, we can't sync, here.
            // TODO: do we want to queue new syncs on errored peers? I think no.
            // WARNING: I'm making a big assumption here: We're the only one who will ever call sync on a clockument!

            // WARNING: Another important assumption: `sync` will only ever call a SINGLE storage operation!!!!!!!!! If that becomes
            // untrue, this breaks, and we have to find another way of tracking commands/heads per peer.

            // if successful peers is None, it means there actually weren't dependencies and we can greedily sync this anyways.
            for peer in deps.successful_peers.unwrap_or(inner.syncer.peers().await) {
                // Since we've received a sync message back, the peer has claimed that any newly inserted data
                // exists at a certain heads. So, we add them to the claims for later use.
                // If new data is here, it'll get stuck in a pending clockument insertion so it's not claimed locally yet.
                let claimed_heads = inner.syncer.sync(peer, id).await;
                if let Ok(heads) = claimed_heads {
                    for head in heads {
                        let claims = claims.entry(head).or_default();
                        claims.0.insert(Claimant::Remote(peer));
                    }
                }
            }
        });
    }

    /// Explicitly sync the specified clockument with all peers.
    /// This should be called:
    /// - When we think some peer(s) might have some changes for us.
    ///   In this event, we'll do a full sync of all dependencies of our current data,
    ///   and then in this process, new data from the peer might get inserted into our SedimentreeStorage.
    ///   Then, we'll do a second sync of all dependencies for that new data.
    /// - When we're first connecting to a peer and need to catch them up on our state.
    ///   Same story.
    ///
    /// It should NOT be called:
    /// - When we have local data to insert.
    ///   Instead, call track_insert, and then insert directly into Sedimentree storage with Subduction::store_.
    ///   The sync will be done automatically from the insertion.
    ///
    /// It will first sync all of the clockument dependencies with all peers, and then it will sync the clockument itself.
    pub async fn sync(
        &self,
        id: SedimentreeId,
    ) -> Result<(), GatedStorageError<InnerStorage::Error, Cache::Error>> {
        let (doc, heads_before) = self
            .inner
            .materialize_and_apply_buffer(id, &Default::default())
            .await?;

        // Even though our heads didn't change, enqueue a flush anyways. This will sync all current dependencies with everyone,
        // then sync the clockument.
        // If new data is inserted into storage because of a clockument downsync, it'll hit the gated storage again.
        self.enqueue_flush(id, heads_before, Arc::new(doc), Default::default())
            .await;

        Ok(())
    }

    /// When there's new data to track, you MUST call this before calling Subduction.store_fragments and similar methods.
    /// This ensures that when those fragments hit the gated storage correctly, we know to handle them as local inserts
    /// instead of remote syncs.
    /// This is only necessary for clockuments.
    pub async fn track_insert(&self, ref_: &DocumentRef) {
        let mut claims = self.inner.claims.lock().await;
        for head in ref_.heads() {
            let entry = claims.entry(CommitId::new(head.0)).or_default();
            entry.0.insert(Claimant::Local);
        }

        // Callers should now Subduction.store_fragments.... etc
    }
}

impl<InnerStorage, Identifier, Materializer, Syncer, Resolver, MinimizedStore> Storage<Sendable>
    for GatedStorage<InnerStorage, Identifier, Materializer, Syncer, Resolver, MinimizedStore>
where
    // I have NO idea how to use FutureForm correctly here
    InnerStorage: Storage<Sendable> + Send + Sync + 'static,
    Identifier: ClockumentIdentifier,
    Materializer: MaterializationCache,
    Syncer: DocumentSyncer,
    Resolver: DependencyResolver,
    MinimizedStore: MinimizedTreeStore<Sendable> + Send + Sync + 'static,
{
    type Error = GatedStorageError<InnerStorage::Error, Materializer::Error>;

    // TODO: do we bother trying to stick these in the cache?
    fn save_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .save_sedimentree_id(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    // TODO: do we bother trying tos tick these in the cache?
    fn delete_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .delete_sedimentree_id(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn load_all_sedimentree_ids(
        &self,
    ) -> BoxFuture<'_, Result<HashSet<SedimentreeId>, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .load_all_sedimentree_ids()
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn contains_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<bool, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .contains_sedimentree_id(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn save_loose_commit(
        &self,
        sedimentree_id: SedimentreeId,
        verified: VerifiedMeta<LooseCommit>,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Sendable::from_future(async move {
            self.try_op(sedimentree_id, Command::SaveLooseCommit(verified))
                .await
        })
    }

    fn list_commit_ids(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<HashSet<CommitId>, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .list_commit_ids(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn load_loose_commits(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Vec<VerifiedMeta<LooseCommit>>, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .load_loose_commits(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn load_loose_commit_metas(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Vec<LooseCommit>, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .load_loose_commit_metas(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn load_loose_commit(
        &self,
        sedimentree_id: SedimentreeId,
        commit_id: CommitId,
    ) -> BoxFuture<'_, Result<Option<VerifiedMeta<LooseCommit>>, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .load_loose_commit(sedimentree_id, commit_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn delete_loose_commit(
        &self,
        sedimentree_id: SedimentreeId,
        commit_id: CommitId,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        // TODO: This might be incorrect, depending on how subduction implements deletion...
        // ... since the commit might be stuck in the cache, it might not be available yet!
        // And we can't wait for a flush, because it might never be in the cache, and we don't know
        // what heads to add it to, because it shouldn't change our latest heads.
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .delete_loose_commit(sedimentree_id, commit_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn delete_loose_commits(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        // TODO: This might be incorrect, depending on how subduction implements deletion...
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .delete_loose_commits(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn save_fragment(
        &self,
        sedimentree_id: SedimentreeId,
        verified: VerifiedMeta<Fragment>,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Sendable::from_future(async move {
            self.try_op(sedimentree_id, Command::SaveFragment(verified))
                .await
        })
    }

    fn load_fragment(
        &self,
        sedimentree_id: SedimentreeId,
        fragment_head: CommitId,
    ) -> BoxFuture<'_, Result<Option<VerifiedMeta<Fragment>>, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .load_fragment(sedimentree_id, fragment_head)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn list_fragment_ids(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<HashSet<CommitId>, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .list_fragment_ids(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn load_fragments(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Vec<VerifiedMeta<Fragment>>, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .load_fragments(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn load_fragment_metas(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Vec<Fragment>, Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .load_fragment_metas(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn delete_fragment(
        &self,
        sedimentree_id: SedimentreeId,
        fragment_head: CommitId,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .delete_fragment(sedimentree_id, fragment_head)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn delete_fragments(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Sendable::from_future(async move {
            self.inner
                .inner_storage
                .delete_fragments(sedimentree_id)
                .await
                .map_err(|e| GatedStorageError::Storage(e))
        })
    }

    fn save_batch(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> BoxFuture<'_, Result<usize, Self::Error>> {
        let len = commits.len() + fragments.len();
        Sendable::from_future(async move {
            if len == 0 {
                return Ok(len);
            }
            self.try_op(sedimentree_id, Command::SaveBatch(commits, fragments))
                .await?;
            Ok(len)
        })
    }
}
