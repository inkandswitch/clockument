use std::fmt::Display;

use automerge::ChangeHash;
use autosurgeon::Reconciler;
use autosurgeon::reconcile::SeqReconciler;
use autosurgeon::{Hydrate, HydrateError, ReadDoc, Reconcile, hydrate_prop};
use sedimentree_core::loose_commit::id::CommitId;
use serde::{Deserialize, Serialize};

// todo: should this be nonempty?
#[derive(Debug, Clone, Hash, Default, Serialize, Deserialize)]
pub struct Heads(Vec<ChangeHash>);

impl Display for Heads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&format!(
            "[{}]",
            self.0
                .iter()
                .map(|x| x.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ))
    }
}

impl Hydrate for Heads {
    fn hydrate_seq<D: ReadDoc>(
        doc: &D,
        obj: &automerge::ObjId,
    ) -> Result<Self, autosurgeon::HydrateError> {
        let mut heads = Vec::with_capacity(doc.length(obj));

        for idx in 0..doc.length(obj) {
            let bytes: autosurgeon::bytes::ByteVec = hydrate_prop(doc, obj, idx)?;

            let head = ChangeHash::try_from(bytes.as_slice()).map_err(|e| {
                HydrateError::unexpected(
                    "a valid ChangeHash",
                    format!("a ChangeHash which failed to parse due to {}", e),
                )
            })?;

            heads.push(head);
        }

        Ok(Heads::from(heads))
    }
}

impl Reconcile for Heads {
    type Key<'a> = autosurgeon::reconcile::NoKey;

    fn reconcile<R: Reconciler>(&self, mut reconciler: R) -> Result<(), R::Error> {
        let mut seq = reconciler.seq()?;
        let desired = &self.0;

        // Heads are always sorted and deduplicated, so a positional diff is canonical.
        // Only touch positions whose contents actually differ.
        let existing_len = seq.len()?;
        let common = existing_len.min(desired.len());
        for idx in 0..common {
            let want: &[u8] = desired[idx].as_ref();
            let same = match seq.get(idx)? {
                Some(automerge::Value::Scalar(s)) => {
                    matches!(&*s, automerge::ScalarValue::Bytes(have) if have.as_slice() == want)
                }
                _ => false,
            };
            if !same {
                seq.set(idx, autosurgeon::bytes::ByteVec::from(want.to_vec()))?;
            }
        }

        // Drop surplus trailing elements (from the end so indices stay valid).
        for idx in (common..existing_len).rev() {
            seq.delete(idx)?;
        }

        // Append any missing elements.
        for (idx, head) in desired.iter().enumerate().skip(common) {
            seq.insert(
                idx,
                autosurgeon::bytes::ByteVec::from(head.as_ref().to_vec()),
            )?;
        }

        Ok(())
    }
}

impl PartialEq for Heads {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for Heads {}

impl<'a> IntoIterator for &'a Heads {
    type Item = &'a ChangeHash;
    type IntoIter = std::slice::Iter<'a, ChangeHash>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl IntoIterator for Heads {
    type Item = ChangeHash;
    type IntoIter = std::vec::IntoIter<ChangeHash>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl Heads {
    pub fn iter(&self) -> std::slice::Iter<'_, ChangeHash> {
        self.0.iter()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn contains(&self, other: &Heads) -> bool {
        other.0.iter().all(|x| self.0.contains(x))
    }

    /// Advance the current heads by removing all of old_heads and then adding all of new_heads.
    /// This is can be used to simplify the Heads array when we have a new set of heads available
    /// that we *know* supercedes some old heads (for example before and after a commit).
    pub fn advance(&mut self, old_heads: &Heads, new_heads: &Heads) {
        let mut updated: Vec<ChangeHash> = self
            .0
            .iter()
            .filter(|head| !old_heads.0.contains(head))
            .cloned()
            .collect();

        updated.extend(new_heads.0.iter().cloned());

        *self = Heads::from(updated);
    }
}

impl From<Heads> for Vec<ChangeHash> {
    fn from(heads: Heads) -> Self {
        heads.0
    }
}

impl From<Vec<ChangeHash>> for Heads {
    fn from(mut value: Vec<ChangeHash>) -> Self {
        value.sort();
        value.dedup();
        Self(value)
    }
}

impl From<ChangeHash> for Heads {
    fn from(value: ChangeHash) -> Self {
        Self(vec![value])
    }
}

impl From<Vec<CommitId>> for Heads {
    fn from(mut value: Vec<CommitId>) -> Self {
        value.sort();
        value.dedup();
        Self(
            value
                .into_iter()
                .map(|b| ChangeHash(*b.as_bytes()))
                .collect(),
        )
    }
}

impl AsRef<[ChangeHash]> for Heads {
    fn as_ref(&self) -> &[ChangeHash] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use automerge::Automerge;

    #[derive(Hydrate, Reconcile)]
    struct Holder {
        heads: Heads,
    }

    // Same shape as Holder, but with raw byte items so we can write malformed data.
    #[derive(Reconcile)]
    struct RawHolder {
        heads: Vec<autosurgeon::bytes::ByteVec>,
    }

    fn holder_doc(heads: Heads) -> Automerge {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        autosurgeon::reconcile(&mut tx, Holder { heads }).expect("reconcile failure");
        tx.commit();
        doc
    }

    fn sample_heads() -> Heads {
        Heads::from(vec![ChangeHash([1u8; 32]), ChangeHash([2u8; 32])])
    }

    fn h(n: u8) -> ChangeHash {
        ChangeHash([n; 32])
    }

    fn heads(ns: &[u8]) -> Heads {
        Heads::from(ns.iter().map(|n| h(*n)).collect::<Vec<_>>())
    }

    fn doc_with(heads: Heads) -> Automerge {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        autosurgeon::reconcile(&mut tx, Holder { heads }).unwrap();
        tx.commit();
        doc
    }

    fn read(doc: &Automerge) -> Heads {
        autosurgeon::hydrate::<_, Holder>(doc).unwrap().heads
    }

    /// Reconcile `next` over a doc that currently holds `initial`; returns (doc before, doc after).
    fn update(initial: Heads, next: Heads) -> (Automerge, Automerge) {
        let before = doc_with(initial);
        let mut after = before.fork();
        let mut tx = after.transaction();
        autosurgeon::reconcile(&mut tx, Holder { heads: next }).unwrap();
        tx.commit();
        (before, after)
    }

    #[test]
    fn from_vec_sorts_and_dedups() {
        let a = Heads::from(vec![h(3), h(1), h(2), h(1), h(3)]);
        assert_eq!(a.len(), 3);
        assert_eq!(Vec::<ChangeHash>::from(a), vec![h(1), h(2), h(3)]);
    }

    #[test]
    fn equality_ignores_input_order() {
        assert_eq!(heads(&[1, 2, 3]), heads(&[3, 1, 2]));
        assert_ne!(heads(&[1, 2]), heads(&[1, 2, 3]));
    }

    #[test]
    fn from_commit_ids_matches_from_change_hashes() {
        let ids = vec![
            CommitId::new([2u8; 32]),
            CommitId::new([1u8; 32]),
            CommitId::new([2u8; 32]),
        ];
        assert_eq!(Heads::from(ids), heads(&[1, 2]));
    }

    #[test]
    fn default_is_empty() {
        let d = Heads::default();
        assert_eq!(d.len(), 0);
        assert_eq!(d.iter().count(), 0);
        assert_eq!(d, Heads::from(Vec::<ChangeHash>::new()));
    }

    #[test]
    fn contains_is_subset_check() {
        let big = heads(&[1, 2, 3]);
        assert!(big.contains(&heads(&[1, 3])));
        assert!(big.contains(&big));
        assert!(
            big.contains(&Heads::default()),
            "empty is a subset of anything"
        );
        assert!(!big.contains(&heads(&[1, 4])));
        assert!(!heads(&[1]).contains(&big));
    }

    #[test]
    fn display_lists_heads_in_brackets() {
        assert_eq!(Heads::default().to_string(), "[]");
        let s = heads(&[1, 2]).to_string();
        assert!(s.starts_with('[') && s.ends_with(']'));
        assert_eq!(s, format!("[{}, {}]", h(1), h(2)));
    }

    #[test]
    fn iteration_by_ref_and_by_value_agree() {
        let hs = heads(&[2, 1]);
        let by_ref: Vec<_> = (&hs).into_iter().cloned().collect();
        let by_iter: Vec<_> = hs.iter().cloned().collect();
        let by_val: Vec<_> = hs.clone().into_iter().collect();
        assert_eq!(by_ref, vec![h(1), h(2)]);
        assert_eq!(by_ref, by_iter);
        assert_eq!(by_ref, by_val);
    }

    #[test]
    fn roundtrips_through_autosurgeon() {
        for hs in [Heads::default(), heads(&[1]), heads(&[1, 2, 3])] {
            assert_eq!(read(&doc_with(hs.clone())), hs);
        }
    }

    #[test]
    fn hydrate_rejects_wrong_length_bytes() {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        autosurgeon::reconcile(
            &mut tx,
            RawHolder {
                heads: vec![autosurgeon::bytes::ByteVec::from(vec![1u8, 2, 3])],
            },
        )
        .unwrap();
        tx.commit();
        assert!(autosurgeon::hydrate::<_, Holder>(&doc).is_err());
    }

    #[test]
    fn reconcile_unchanged_creates_no_change() {
        let (before, after) = update(heads(&[1, 2]), heads(&[1, 2]));
        assert_eq!(before.get_heads(), after.get_heads());
    }

    #[test]
    fn reconcile_unchanged_empty_creates_no_change() {
        let (before, after) = update(Heads::default(), Heads::default());
        assert_eq!(before.get_heads(), after.get_heads());
    }

    #[test]
    fn reconcile_handles_growth_shrinkage_and_replacement() {
        let cases = [
            (heads(&[1]), heads(&[1, 2, 3])),       // grow
            (heads(&[1, 2, 3]), heads(&[2])),       // shrink
            (heads(&[1, 2, 3]), heads(&[4, 5, 6])), // replace all
            (heads(&[1, 2, 3]), heads(&[1, 9, 3])), // replace middle
            (heads(&[1, 2]), Heads::default()),     // clear
            (Heads::default(), heads(&[7, 8])),     // populate
        ];
        for (initial, next) in cases {
            let (_, after) = update(initial.clone(), next.clone());
            assert_eq!(read(&after), next, "{initial} -> {next}");
        }
    }

    #[test]
    fn reconcile_changed_heads_creates_a_change() {
        let (before, after) = update(heads(&[1]), heads(&[1, 2]));
        assert_ne!(before.get_heads(), after.get_heads());
    }

    #[test]
    fn concurrent_identical_updates_merge_to_the_same_heads() {
        let base = doc_with(heads(&[1]));
        let mut a = base.fork();
        let mut b = base.fork();
        for d in [&mut a, &mut b] {
            let mut tx = d.transaction();
            autosurgeon::reconcile(
                &mut tx,
                Holder {
                    heads: heads(&[1, 2]),
                },
            )
            .unwrap();
            tx.commit();
        }
        a.merge(&mut b).unwrap();
        // Heads::from dedups on hydrate, so duplicated list items from the merge must not leak out.
        assert_eq!(read(&a), heads(&[1, 2]));
    }

    #[test]
    fn reconciling_unchanged_heads_creates_no_change() {
        let doc = holder_doc(sample_heads());
        let mut forked = doc.fork();
        let mut tx = forked.transaction();
        let holder: Holder = autosurgeon::hydrate(&tx).expect("hydrate failure");
        autosurgeon::reconcile(&mut tx, holder).expect("reconcile failure");
        tx.commit();

        assert_eq!(
            doc.get_heads(),
            forked.get_heads(),
            "reconciling identical Heads produced a new change"
        );
    }
}
