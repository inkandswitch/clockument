use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use automerge::{Automerge, ChangeHash};
use futures::{Stream, StreamExt};
use indextree::Arena;
use sedimentree_core::id::SedimentreeId;
use tokio::{
    select,
    sync::{Mutex, mpsc},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use crate::{
    coordinator::{
        Clockument, ClockumentError, Insertion, InsertionFailure, PersistenceId, PutResult,
    },
    document_ref::DocumentRef,
    heads::Heads,
    persistence::{NegligenceDecision, PersistenceError, PersistenceTarget},
};

// TODO: eventually we'll need rebroadcast data probably (like which clockument to broadcast deps of)
#[derive(Debug)]
pub struct Rebroadcast;

#[derive(Debug)]
struct PendingInsertion {
    insertion: Insertion,
    dependencies: DependencyTree,
}

#[derive(Debug, Clone)]
pub struct PersistenceWorker {
    clockument: Clockument,
    id: PersistenceId,

    pub token: CancellationToken,
    pub target: Arc<dyn PersistenceTarget>,

    /// Channel for insertions this worker needs to process
    insert_tx: mpsc::UnboundedSender<Insertion>,

    /// Channel for when new data is available, i.e. when we put stuff
    put_tx: mpsc::UnboundedSender<PutResult>,
    put_failure_tx: mpsc::UnboundedSender<InsertionFailure>,

    /// Channel for rebroadcast requests
    rebroadcast_tx: mpsc::UnboundedSender<Rebroadcast>,

    pending_insertions: Arc<Mutex<Vec<PendingInsertion>>>,
}

impl PersistenceWorker {
    pub fn new(
        id: PersistenceId,
        clockument: Clockument,
        target: Arc<dyn PersistenceTarget>,
        put_tx: mpsc::UnboundedSender<PutResult>,
        put_failure_tx: mpsc::UnboundedSender<InsertionFailure>,
    ) -> Arc<Self> {
        let (insert_tx, insert_rx) = mpsc::unbounded_channel();
        let (rebroadcast_tx, rebroadcast_rx) = mpsc::unbounded_channel();

        let this = Self {
            clockument,
            id,
            token: CancellationToken::new(),
            target,
            insert_tx,
            put_tx,
            pending_insertions: Default::default(),
            rebroadcast_tx,
            put_failure_tx,
        };

        // subscribe the heads stream now, so rebroadcast always runs after we've already subscribed to this.
        // this ensures if new_heads are missed, they're always rebroadcasted.

        {
            let this = this.clone();
            let tgt = this.target.clone();
            let heads_stream = tgt.new_heads();
            tokio::task::spawn(async move {
                select! {
                    _ = this.token.cancelled() => {}
                    _ = this.notifier_driver(rebroadcast_rx, heads_stream) => {}
                };
            });
        }
        {
            let this = this.clone();
            tokio::task::spawn(async move {
                select! {
                    _ = this.token.cancelled() => {}
                    _ = this.inserter_driver(insert_rx) => {}
                };
            });
        }
        Arc::new(this)
    }

    pub fn insert(&self, data: Insertion) {
        let _ = self.insert_tx.send(data);
    }

    pub fn rebroadcast(&self, data: Rebroadcast) {
        let _ = self.rebroadcast_tx.send(data);
    }

    async fn notify_rebroadcast(&self) -> Result<(), ClockumentError> {
        // Grab our version of the clockument. If it doesn't exist, we can't rebroadcast it to anyone.
        let heads: Heads = match self.target.get(self.clockument.id).await {
            Ok(doc) => doc.get_heads().into(),
            Err(e) => match e {
                // this is ok!
                PersistenceError::NotFound(_) => return Ok(()),
                PersistenceError::Other(error) => return Err(ClockumentError::Persist(error)),
            },
        };

        // Explicitly poison any not-found elements -- if we've already got a clockument, we'd better have the
        // dependencies!
        let tree = self.initialize_dependencies(heads.clone(), None);
        let tree = self.resolve_dependencies(tree, true).await;

        if tree.iter().any(|d| d.get().poisoned) {
            // TODO: We may want to pause here, and figure out a way to receive other info
            // from other targets. They may have the DocumentRef that is unresolved.
            // Currently, the negligence propagates always. If the target DOES have the dependency,
            // it's removed from the negligence array for future propagations, so eventually targets *should*
            // get informed...
            match self.clockument.dependencies.negligence(self.clockument.id) {
                NegligenceDecision::Propagate => {}
                NegligenceDecision::DoNotPropagate => return Ok(()),
            }
        }

        // Notify everyone of the dependencies that we do have
        for node in &tree {
            let data = node.get();
            if !data.resolved {
                continue;
            }
            let _ = self.put_tx.send(PutResult {
                doc_ref: data.document_ref.clone(),
                source: self.id,
                dependencies: Default::default(),
            });
        }

        // Notify everyone of our clockument at the current heads
        let _ = self.put_tx.send(PutResult {
            doc_ref: DocumentRef::new(self.clockument.id, heads),
            source: self.id,
            dependencies: tree,
        });
        Ok(())
    }

    /// Driver for notifying the parent about puts
    async fn notifier_driver(
        &self,
        mut rebroadcast_rx: mpsc::UnboundedReceiver<Rebroadcast>,
        mut heads_stream: std::pin::Pin<Box<dyn Stream<Item = DocumentRef> + Send>>,
    ) {
        loop {
            select! {
                res = heads_stream.next() => match res {
                    Some(heads) => self.notify_put(&heads).await,
                    None => break,
                },
                res = rebroadcast_rx.recv() => {
                    let _ = match res {
                        Some(_) => (),
                        None => break,
                    };

                    match self.notify_rebroadcast().await {
                        Ok(()) => {},
                        Err(e) => tracing::error!("Error requesting rebroadcast: {e:?}"),
                    }
                }
            }
        }
    }

    async fn notify_put(&self, doc_ref: &DocumentRef) {
        let dependencies = if self.clockument.id == doc_ref.id() {
            let tree = self.initialize_dependencies(doc_ref.heads().clone(), None);

            // Explicitly poison any not-found elements -- if we've put a clockument, we'd better have the
            // dependencies!
            let tree = self.resolve_dependencies(tree, true).await;

            if tree.iter().any(|d| d.get().poisoned) {
                match self.clockument.dependencies.negligence(self.clockument.id) {
                    NegligenceDecision::Propagate => {}
                    NegligenceDecision::DoNotPropagate => return,
                }
            }
            tree
        } else {
            DependencyTree::new()
        };

        let _ = self.put_tx.send(PutResult {
            doc_ref: doc_ref.clone(),
            source: self.id,
            dependencies,
        });

        // Since we persisted a potential dependency, check to see if it resolves anything else.
        self.try_resolve_pending(doc_ref.id()).await;
    }

    /// Driver for handling new insertions coming in from other sources
    async fn inserter_driver(&self, mut insert_rx: mpsc::UnboundedReceiver<Insertion>) {
        loop {
            let insertion = match insert_rx.recv().await {
                Some(r) => r,
                None => break,
            };
            // we may want to semaphore this?
            let this = self.clone();
            let tok = self.token.clone();
            tokio::task::spawn(async move {
                select! {
                    _ = tok.cancelled() => {}
                    _ = this.try_insert(insertion) => {}
                }
            });
        }
    }

    // TODO: See if we can spawn off a task to do this method -- this could be v slow!
    async fn try_insert(&self, mut insertion: Insertion) {
        if insertion.id == self.clockument.id {
            let tree = self.initialize_dependencies(
                insertion.doc.get_heads().into(),
                Some(&mut insertion.doc),
            );

            // We MUST lock this here. At any point, we might get a new_heads notification that resolves a dependency.
            // As such, we need to lock our pending insertions array at the same time we're checking for the dependency.
            // That way, we never miss a try_resolve_pending.
            let mut pendings = self.pending_insertions.lock().await;

            // Don't poison 404s here -- we're just still waiting on missing deps.
            // This still could get poisoned if our target fails.
            let tree = self.resolve_dependencies(tree, false).await;

            // Propagate the poison from the original insertion
            let tree = Self::propagate_poison(tree, &insertion.original_dependencies);

            if self.try_put_tree(&tree).await {
                self.do_put(insertion).await;
                return;
            }

            // If the dependencies are not resolved, we gotta wait on them first.
            // Push it to our pending array.
            // When others are inserted, we'll re-check and try again.
            pendings.push(PendingInsertion {
                insertion,
                dependencies: tree,
            });
        } else {
            self.do_put(insertion).await;
        }
    }

    async fn try_put_tree(&self, tree: &DependencyTree) -> bool {
        // don't do anything until the whole tree is either poisoned or resolved
        if !tree
            .iter()
            .all(|item| item.get().poisoned || item.get().resolved)
        {
            return false;
        }

        // If we resolved any poisoned deps, announce them to everyone!
        for node in tree {
            let data = node.get();
            if !data.poisoned || !data.resolved {
                continue;
            }
            let _ = self.put_tx.send(PutResult {
                doc_ref: data.document_ref.clone(),
                source: self.id,
                dependencies: Default::default(),
            });
        }
        true
    }

    async fn do_put(&self, insertion: Insertion) {
        let heads = insertion.doc.get_heads();
        match self.target.put(insertion.id, insertion.doc).await {
            Ok(()) => {}
            Err(e) => {
                let _ = self.put_failure_tx.send(InsertionFailure {
                    id: insertion.id,
                    heads: Heads::from(heads),
                    error: e,
                });
            }
        }
    }

    /// Called when we've inserted a new potential dependency and should check
    /// to see if any pending clockument writes can go through.
    async fn try_resolve_pending(&self, _persisted_id: SedimentreeId) {
        // TODO: This is awkward; this could take some time if persist() or retain_pending_deps()
        // takes some time. This mutex locks up the put threading, which sucks.
        let mut pendings = self.pending_insertions.lock().await;

        let mut i = 0;
        while i < pendings.len() {
            let pending = &mut pendings[i];

            // TODO: Scope this by persisted_id
            pending.dependencies = self
                .resolve_dependencies(std::mem::take(&mut pending.dependencies), false)
                .await;

            if self.try_put_tree(&pending.dependencies).await {
                let pending = pendings.remove(i);
                self.do_put(pending.insertion).await;
                continue;
            }

            // If we still have more deps, and it's been canceled, give up actually.
            if pending.insertion.token.is_cancelled() {
                let _ = pendings.remove(i);
                continue;
            }

            i += 1;
        }
    }
}
