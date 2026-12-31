use autosurgeon::{
    Hydrate, Reconcile,
    hydrate::Unexpected,
    hydrate_key,
    reconcile::{LoadKey, MapReconciler, NoKey},
};
use sedimentree_core::id::{BadSedimentreeId, SedimentreeId};
use serde::{Deserialize, Serialize};
use std::{fmt::Display, str::FromStr};

use crate::heads::Heads;

// newtype this just to implement hydrate/reconcile
#[derive(Clone, Debug, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DocumentId(pub SedimentreeId);

impl FromStr for DocumentId {
    type Err = BadSedimentreeId;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(SedimentreeId::from_str(s)?))
    }
}

impl std::fmt::Display for DocumentId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl Hydrate for DocumentId {
    fn hydrate_bytes(bytes: &[u8]) -> Result<Self, autosurgeon::HydrateError> {
        Ok(DocumentId(SedimentreeId::from_bytes(
            bytes.try_into().map_err(|_| {
                autosurgeon::HydrateError::Unexpected(Unexpected::Other {
                    expected: "a 32-byte sequence".to_string(),
                    found: "something else".to_string(),
                })
            })?,
        )))
    }
}

impl Reconcile for DocumentId {
    type Key<'a> = NoKey;

    fn reconcile<R: autosurgeon::Reconciler>(&self, mut reconciler: R) -> Result<(), R::Error> {
        reconciler.bytes(self.0.as_bytes())?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Hydrate, Serialize, Deserialize)]
pub struct DocumentRef {
    id: DocumentId,
    heads: Heads,
}

impl DocumentRef {
    pub fn new(id: DocumentId, heads: Heads) -> Self {
        Self { id, heads }
    }

    pub fn id(&self) -> DocumentId {
        DocumentId(self.id.0)
    }

    pub fn heads(&self) -> &Heads {
        &self.heads
    }
}

impl Display for DocumentRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&format!("{}@{}", self.id.0, self.heads))
    }
}

// Need to manually implement Reconcile because we want to keep DocumentId wrapper private
impl Reconcile for DocumentRef {
    type Key<'a> = SedimentreeId;

    fn reconcile<R: autosurgeon::Reconciler>(&self, mut reconciler: R) -> Result<(), R::Error> {
        let mut m = reconciler.map()?;
        m.put("id", &self.id)?;
        m.put("heads", &self.heads)?;

        Ok(())
    }

    fn hydrate_key<'a, D: autosurgeon::ReadDoc>(
        doc: &D,
        obj: &automerge::ObjId,
        prop: autosurgeon::Prop<'_>,
    ) -> Result<LoadKey<Self::Key<'a>>, autosurgeon::ReconcileError> {
        let key: LoadKey<DocumentId> = hydrate_key(doc, obj, prop, "id".into())?;
        Ok(key.map(|k| k.0))
    }

    fn key(&self) -> LoadKey<Self::Key<'_>> {
        LoadKey::Found(self.id.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use automerge::{Automerge, ChangeHash};
    use std::collections::HashSet;

    #[derive(Hydrate, Reconcile)]
    struct List {
        refs: Vec<DocumentRef>,
    }

    // bad version
    #[derive(Reconcile)]
    struct RawRef {
        id: autosurgeon::bytes::ByteVec,
        heads: Heads,
    }

    fn sid(n: u8) -> DocumentId {
        DocumentId(SedimentreeId::from_bytes([n; 32]))
    }

    fn heads(ns: &[u8]) -> Heads {
        Heads::from(ns.iter().map(|n| ChangeHash([*n; 32])).collect::<Vec<_>>())
    }

    fn r(id: u8, hs: &[u8]) -> DocumentRef {
        DocumentRef::new(sid(id), heads(hs))
    }

    fn list_doc(refs: Vec<DocumentRef>) -> Automerge {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        autosurgeon::reconcile(&mut tx, List { refs }).unwrap();
        tx.commit();
        doc
    }

    fn read_list(doc: &Automerge) -> Vec<DocumentRef> {
        autosurgeon::hydrate::<_, List>(doc).unwrap().refs
    }

    fn update_list(initial: Vec<DocumentRef>, next: Vec<DocumentRef>) -> Automerge {
        let mut doc = list_doc(initial);
        let mut tx = doc.transaction();
        autosurgeon::reconcile(&mut tx, List { refs: next }).unwrap();
        tx.commit();
        doc
    }

    #[test]
    fn accessors_return_constructor_arguments() {
        let d = r(1, &[5, 6]);
        assert_eq!(d.id(), sid(1));
        assert_eq!(d.heads(), &heads(&[5, 6]));
    }

    #[test]
    fn display_is_id_at_heads() {
        let d = r(1, &[5, 6]);
        assert_eq!(d.to_string(), format!("{}@{}", sid(1), heads(&[5, 6])));
    }

    #[test]
    fn equality_and_hash_use_id_and_heads() {
        assert_eq!(r(1, &[5, 6]), r(1, &[6, 5]));
        assert_ne!(r(1, &[5]), r(2, &[5]));
        assert_ne!(r(1, &[5]), r(1, &[6]));

        let set: HashSet<_> = [r(1, &[5]), r(1, &[5]), r(1, &[6]), r(2, &[5])]
            .into_iter()
            .collect();
        assert_eq!(set.len(), 3);
    }

    #[test]
    fn roundtrips_standalone() {
        let original = r(3, &[1, 2, 3]);
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        autosurgeon::reconcile(&mut tx, &original).unwrap();
        tx.commit();
        let back: DocumentRef = autosurgeon::hydrate(&doc).unwrap();
        assert_eq!(back, original);
    }

    #[test]
    fn roundtrips_in_a_list() {
        let refs = vec![r(1, &[1]), r(2, &[2, 3]), r(3, &[])];
        assert_eq!(read_list(&list_doc(refs.clone())), refs);
    }

    #[test]
    fn roundtrips_empty_list() {
        assert_eq!(read_list(&list_doc(Vec::new())), Vec::new());
    }

    #[test]
    fn updating_a_refs_heads_keeps_its_identity() {
        let before = vec![r(1, &[1]), r(2, &[2])];
        let after = vec![r(1, &[1]), r(2, &[9, 10])];
        assert_eq!(read_list(&update_list(before, after.clone())), after);
    }

    #[test]
    fn list_edits_add_remove_and_reorder() {
        let cases = [
            (vec![r(1, &[1])], vec![r(1, &[1]), r(2, &[2])]), // add
            (vec![r(1, &[1]), r(2, &[2])], vec![r(2, &[2])]), // remove first
            (vec![r(1, &[1]), r(2, &[2])], vec![r(2, &[2]), r(1, &[1])]), // reorder
            (vec![r(1, &[1])], vec![r(2, &[2])]),             // replace
            (vec![r(1, &[1]), r(2, &[2])], Vec::new()),       // clear
        ];
        for (before, after) in cases {
            assert_eq!(read_list(&update_list(before, after.clone())), after);
        }
    }

    #[test]
    fn key_is_the_document_id() {
        let d = r(4, &[1]);
        assert!(matches!(d.key(), LoadKey::Found(k) if k == sid(4).0));
    }

    #[test]
    fn hydrate_rejects_wrong_length_id() {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        autosurgeon::reconcile(
            &mut tx,
            RawRef {
                id: autosurgeon::bytes::ByteVec::from(vec![1u8, 2, 3]),
                heads: heads(&[1]),
            },
        )
        .unwrap();
        tx.commit();
        assert!(autosurgeon::hydrate::<_, DocumentRef>(&doc).is_err());
    }

    #[test]
    fn hydrate_accepts_32_byte_id() {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        autosurgeon::reconcile(
            &mut tx,
            RawRef {
                id: autosurgeon::bytes::ByteVec::from(vec![7u8; 32]),
                heads: heads(&[1]),
            },
        )
        .unwrap();
        tx.commit();
        let d: DocumentRef = autosurgeon::hydrate(&doc).unwrap();
        assert_eq!(d.id(), sid(7));
    }

    #[test]
    fn concurrent_head_updates_to_different_refs_both_survive() {
        let base = list_doc(vec![r(1, &[1]), r(2, &[2])]);
        let mut a = base.fork();
        let mut b = base.fork();
        {
            let mut tx = a.transaction();
            autosurgeon::reconcile(
                &mut tx,
                List {
                    refs: vec![r(1, &[10]), r(2, &[2])],
                },
            )
            .unwrap();
            tx.commit();
        }
        {
            let mut tx = b.transaction();
            autosurgeon::reconcile(
                &mut tx,
                List {
                    refs: vec![r(1, &[1]), r(2, &[20])],
                },
            )
            .unwrap();
            tx.commit();
        }
        a.merge(&mut b).unwrap();
        let merged = read_list(&a);
        assert_eq!(
            merged.len(),
            2,
            "identity keys should prevent duplicated entries"
        );
        assert!(
            merged
                .iter()
                .any(|d| d.id() == sid(1) && d.heads() == &heads(&[10]))
        );
        assert!(
            merged
                .iter()
                .any(|d| d.id() == sid(2) && d.heads() == &heads(&[20]))
        );
    }
}
