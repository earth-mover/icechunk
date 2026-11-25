//! Grouping the sources of a batch merge so no two members of a group changed
//! overlapping paths.

use std::{collections::BTreeSet, ops::Bound};

use crate::format::Path;

/// The changed paths of a group's members.
#[derive(Debug, Default)]
pub(super) struct PathSet(BTreeSet<String>);

impl PathSet {
    /// Whether a path of `paths` equals, is above or is below a path of the set.
    pub(super) fn overlaps(&self, paths: &[Path]) -> bool {
        paths.iter().any(|p| {
            p.ancestors().any(|a| self.0.contains(a.as_str())) || self.has_below(p)
        })
    }

    pub(super) fn extend(&mut self, paths: &[Path]) {
        self.0.extend(paths.iter().map(|p| p.as_str().to_string()));
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn clear(&mut self) {
        self.0.clear();
    }

    /// Every descendant of `p` sorts in `[p + "/", p + "0")`, `'0'` following `'/'`.
    fn has_below(&self, p: &Path) -> bool {
        let p = p.as_str();
        if p == "/" {
            return !self.0.is_empty();
        }
        let (lo, hi) = (format!("{p}/"), format!("{p}0"));
        self.0
            .range::<str, _>((Bound::Included(lo.as_str()), Bound::Excluded(hi.as_str())))
            .next()
            .is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(paths: &[&str]) -> PathSet {
        let mut s = PathSet::default();
        s.extend(&paths.iter().map(|p| Path::try_from(*p).unwrap()).collect::<Vec<_>>());
        s
    }

    fn hit(s: &PathSet, p: &str) -> bool {
        s.overlaps(&[Path::try_from(p).unwrap()])
    }

    #[test]
    fn siblings_do_not_overlap() {
        let s = set(&["/tcga/a", "/tcga/ab", "/x/y/z"]);
        assert!(!hit(&s, "/tcga/b"));
        assert!(!hit(&s, "/tcga/a0"));
        assert!(!hit(&s, "/x/y/w"));
    }

    #[test]
    fn equal_above_and_below_overlap() {
        let s = set(&["/tcga/a", "/x/y/z"]);
        assert!(hit(&s, "/tcga/a"));
        assert!(hit(&s, "/tcga"));
        assert!(hit(&s, "/tcga/a/image/0"));
        assert!(hit(&s, "/x"));
    }

    #[test]
    fn the_root_overlaps_everything() {
        assert!(hit(&set(&["/a"]), "/"));
        assert!(hit(&set(&["/"]), "/a/b"));
        assert!(!hit(&PathSet::default(), "/"));
    }

    #[test]
    fn any_path_of_the_slice_overlaps() {
        let s = set(&["/a/b"]);
        assert!(!s.overlaps(&[]));
        assert!(
            s.overlaps(&[Path::try_from("/c").unwrap(), Path::try_from("/a").unwrap()])
        );
    }

    #[test]
    fn len_and_clear() {
        let mut s = set(&["/a", "/a", "/a/b"]);
        assert_eq!(s.len(), 2);
        s.clear();
        assert_eq!(s.len(), 0);
        assert!(!hit(&s, "/a"));
    }
}
