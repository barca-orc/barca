//! Ordinal access to a Cartesian domain without retaining its expanded keys.
//!
//! Dimensions are sorted by name, as partition expansion orders them; the last varies
//! fastest. Only dimension descriptors, strides and one current entry per axis live here. Keys and value digests are
//! read from each source's bounded index when a decision window needs them.

use crate::source_index::{Entry, SourceIndex};
use barca_model::{BarcaError, PartitionKey};
use std::sync::{Arc, Mutex};

mod selection;

pub struct SourceDomain {
    dimensions: Vec<(String, Arc<SourceIndex>)>,
    strides: Vec<usize>,
    len: usize,
    physical_len: usize,
    selection: Option<Arc<selection::Selection>>,
    current: Mutex<Vec<Option<(usize, Entry)>>>,
}

fn invalid(why: &str) -> BarcaError {
    BarcaError::Other(format!("prediction source domain: {why}"))
}

impl SourceDomain {
    pub fn new(mut dimensions: Vec<(String, Arc<SourceIndex>)>) -> Result<Self, BarcaError> {
        dimensions.sort_by(|a, b| a.0.cmp(&b.0));
        if dimensions.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(invalid("a dimension is repeated"));
        }
        let mut strides = vec![0; dimensions.len()];
        let mut len = usize::from(!dimensions.iter().any(|(_, source)| source.is_empty()));
        if len != 0 {
            for (at, (_, source)) in dimensions.iter().enumerate().rev() {
                strides[at] = len;
                len = len
                    .checked_mul(source.len())
                    .ok_or_else(|| invalid("key count overflow"))?;
            }
        }
        let current = Mutex::new(vec![None; dimensions.len()]);
        Ok(Self {
            current,
            dimensions,
            strides,
            len,
            physical_len: len,
            selection: None,
        })
    }

    /// Filter coordinates on private disk; only one coordinate is constructed at a time.
    pub fn select(&self, mut keep: impl FnMut(&PartitionKey) -> bool) -> Result<Self, BarcaError> {
        self.select_result(|key| Ok(keep(key)))
    }

    /// Filter using fallible policy evidence. A failed lookup aborts the view instead of
    /// silently removing a key. The predicate visits only this view's selected coordinates.
    pub fn select_result(
        &self,
        mut keep: impl FnMut(&PartitionKey) -> Result<bool, BarcaError>,
    ) -> Result<Self, BarcaError> {
        let selected = selection::Selection::build((0..self.len).filter_map(|at| {
            match self.key(at).and_then(|key| keep(&key)) {
                Ok(true) => Some(self.ordinal(at)),
                Ok(false) => None,
                Err(error) => Some(Err(error)),
            }
        }))?;
        Ok(Self {
            dimensions: self.dimensions.clone(),
            strides: self.strides.clone(),
            len: selected.len,
            physical_len: self.physical_len,
            selection: Some(Arc::new(selected)),
            current: Mutex::new(vec![None; self.dimensions.len()]),
        })
    }

    /// An empty selection need not enumerate a product whose axes already prove no match.
    pub fn select_none(&self) -> Result<Self, BarcaError> {
        Ok(Self {
            dimensions: self.dimensions.clone(),
            strides: self.strides.clone(),
            len: 0,
            physical_len: self.physical_len,
            selection: Some(Arc::new(selection::Selection::build(std::iter::empty())?)),
            current: Mutex::new(vec![None; self.dimensions.len()]),
        })
    }

    fn ordinal(&self, at: usize) -> Result<usize, BarcaError> {
        match &self.selection {
            Some(selected) => selected.at(at),
            None => Ok(at),
        }
    }

    /// Map a chunk of the unfiltered envelope into selected ordinal space.
    pub fn projected_range(
        &self,
        range: std::ops::Range<usize>,
    ) -> Result<std::ops::Range<usize>, BarcaError> {
        if range.end > self.physical_len || range.start > range.end {
            return Err(invalid("range outside domain"));
        }
        match &self.selection {
            Some(selected) => Ok(selected.before(range.start)?..selected.before(range.end)?),
            None => Ok(range),
        }
    }

    /// Map the physical span of a logical range in `parent` into this view. When this
    /// view filters `parent`, this preserves its chunk boundaries without holding a map
    /// for every key. Both views must refer to the same underlying Cartesian envelope.
    pub fn projected_from(
        &self,
        parent: &Self,
        range: std::ops::Range<usize>,
    ) -> Result<std::ops::Range<usize>, BarcaError> {
        if self.physical_len != parent.physical_len
            || self.strides != parent.strides
            || self.dimensions.len() != parent.dimensions.len()
            || !self.dimensions.iter().zip(&parent.dimensions).all(
                |((dimension, source), (other, other_source))| {
                    dimension == other && Arc::ptr_eq(source, other_source)
                },
            )
        {
            return Err(invalid("range views have different source envelopes"));
        }
        if range.start > range.end || range.end > parent.len {
            return Err(invalid("range outside parent view"));
        }
        let boundary = |at| {
            if at == parent.len {
                Ok(parent.physical_len)
            } else {
                parent.ordinal(at)
            }
        };
        self.projected_range(boundary(range.start)?..boundary(range.end)?)
    }

    pub fn envelope_len(&self) -> usize {
        self.physical_len
    }

    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn entry(&self, dimension: usize, position: usize) -> Result<Entry, BarcaError> {
        if position >= self.len {
            return Err(invalid("position outside domain"));
        }
        let (Some((_, source)), Some(stride)) =
            (self.dimensions.get(dimension), self.strides.get(dimension))
        else {
            return Err(invalid("dimension outside domain"));
        };
        let ordinal = self.ordinal(position)? / stride % source.len();
        let mut current = self
            .current
            .lock()
            .map_err(|_| invalid("entry cache lock poisoned"))?;
        if let Some((at, entry)) = &current[dimension]
            && *at == ordinal
        {
            return Ok(entry.clone());
        }
        let shared_later = self.dimensions[dimension + 1..]
            .iter()
            .any(|(_, later)| Arc::ptr_eq(source, later));
        let entry = if shared_later {
            source.point_entry(ordinal)?
        } else {
            source.entry(ordinal)?
        };
        current[dimension] = Some((ordinal, entry.clone()));
        Ok(entry)
    }

    pub fn key(&self, position: usize) -> Result<PartitionKey, BarcaError> {
        if position >= self.len {
            return Err(invalid("position outside domain"));
        }
        self.dimensions
            .iter()
            .enumerate()
            .map(|(at, (name, _))| Ok((name.clone(), self.entry(at, position)?.key)))
            .collect::<Result<_, BarcaError>>()
    }

    /// Equal positions mean equal keys only when names and source snapshots are shared.
    pub fn same_as(&self, other: &Self) -> bool {
        (match (&self.selection, &other.selection) {
            (None, None) => true,
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }) && self.dimensions.len() == other.dimensions.len()
            && self.dimensions.iter().zip(&other.dimensions).all(
                |((name, source), (other_name, other_source))| {
                    name == other_name && Arc::ptr_eq(source, other_source)
                },
            )
    }

    pub fn dimensions(&self) -> impl Iterator<Item = (&str, &Arc<SourceIndex>)> {
        self.dimensions
            .iter()
            .map(|(name, source)| (name.as_str(), source))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(keys: &[&str]) -> Arc<SourceIndex> {
        Arc::new(
            SourceIndex::read(serde_json::to_vec(keys).unwrap().as_slice())
                .unwrap()
                .unwrap(),
        )
    }

    #[test]
    fn a_million_keys_need_only_dimension_metadata_and_current_entries() {
        let keys = (0..1000).map(|i| format!("key-{i}")).collect::<Vec<_>>();
        let source = Arc::new(
            SourceIndex::read(serde_json::to_vec(&keys).unwrap().as_slice())
                .unwrap()
                .unwrap(),
        );
        let domain =
            SourceDomain::new(vec![("z".into(), source.clone()), ("a".into(), source)]).unwrap();
        assert_eq!(domain.len(), 1_000_000);
        assert_eq!(domain.dimensions.len(), 2);
        assert_eq!(domain.current.lock().unwrap().len(), 2);
        assert_eq!(domain.strides, [1000, 1]);
        for position in [0, 999_999, 1000, 999, 500_123] {
            let key = domain.key(position).unwrap();
            assert_eq!(key.get("a"), Some(&format!("key-{}", position / 1000)));
            assert_eq!(key.get("z"), Some(&format!("key-{}", position % 1000)));
        }
        assert!(domain.key(domain.len()).is_err());
        assert!(domain.entry(2, 0).is_err());
    }

    #[test]
    fn sparse_coordinates_preserve_order_and_original_chunk_boundaries() {
        let domain = SourceDomain::new(vec![
            ("a".into(), source(&["z", "a", "m"])),
            ("b".into(), source(&["2", "1", "0"])),
        ])
        .unwrap();
        let selected = domain
            .select(|key| {
                (key["a"] == "z" && key["b"] == "1") || (key["a"] == "m" && key["b"] == "2")
            })
            .unwrap();
        assert_eq!(selected.len(), 2);
        assert_eq!(selected.envelope_len(), 9);
        assert_eq!(selected.key(0).unwrap().suffix(), "a=z,b=1");
        assert_eq!(selected.key(1).unwrap().suffix(), "a=m,b=2");
        assert_eq!(selected.projected_range(0..3).unwrap(), 0..1);
        assert_eq!(selected.projected_range(3..6).unwrap(), 1..1);
        assert_eq!(selected.projected_range(6..9).unwrap(), 1..2);
        assert!(!selected.same_as(&domain));
        assert!(selected.same_as(&selected));
        assert!(selected.key(2).is_err());
        assert!(selected.projected_range(0..10).is_err());
        let empty = domain.select(|_| false).unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.projected_range(0..9).unwrap(), 0..0);
        let duplicate = SourceDomain::new(vec![("a".into(), source(&["z", "a", "z"]))])
            .unwrap()
            .select(|key| key["a"] == "z")
            .unwrap();
        // A list's repeated key is one key at its first position (#1342).
        assert_eq!(duplicate.len(), 1);
        assert_eq!(duplicate.envelope_len(), 2);
        assert_eq!(duplicate.key(0).unwrap().suffix(), "a=z");
        assert_eq!(duplicate.projected_range(0..1).unwrap(), 0..1);
        assert_eq!(duplicate.projected_range(1..2).unwrap(), 1..1);
    }

    #[test]
    fn selected_ordinals_cross_index_pages_without_losing_physical_positions() {
        let source =
            Arc::new(SourceIndex::from_keys((0..10_000).map(|at| at.to_string())).unwrap());
        let domain = SourceDomain::new(vec![("k".into(), source)]).unwrap();
        let selected = domain
            .select(|key| key["k"].parse::<usize>().unwrap() % 2 == 0)
            .unwrap();
        assert_eq!(selected.len(), 5000);
        assert_eq!(selected.key(4096).unwrap()["k"], "8192");
        assert_eq!(selected.key(4999).unwrap()["k"], "9998");
        assert_eq!(selected.projected_range(4095..8193).unwrap(), 2048..4097);
        let empty = domain.select_none().unwrap();
        assert_eq!(empty.envelope_len(), 10_000);
        assert_eq!(empty.projected_range(0..10_000).unwrap(), 0..0);
    }

    #[test]
    fn repeated_filtering_preserves_parent_chunks_and_propagates_policy_errors() {
        let domain = SourceDomain::new(vec![(
            "k".into(),
            Arc::new(SourceIndex::from_keys((0..10_000).map(|at| at.to_string())).unwrap()),
        )])
        .unwrap();
        let selected = domain
            .select(|key| key["k"].parse::<usize>().unwrap() % 3 == 0)
            .unwrap();
        let pruned = selected
            .select_result(|key| Ok(key["k"].parse::<usize>().unwrap() % 2 != 0))
            .unwrap();
        assert_eq!(selected.len(), 3334);
        assert_eq!(pruned.len(), 1667);
        assert_eq!(pruned.key(0).unwrap()["k"], "3");
        assert_eq!(pruned.key(1666).unwrap()["k"], "9999");
        assert_eq!(pruned.projected_from(&selected, 0..4).unwrap(), 0..2);
        assert_eq!(
            pruned.projected_from(&selected, 1365..2731).unwrap(),
            682..1365
        );
        assert_eq!(
            pruned.projected_from(&selected, 3333..3334).unwrap(),
            1666..1667
        );
        assert_eq!(
            pruned.projected_from(&selected, 3334..3334).unwrap(),
            1667..1667
        );
        assert!(pruned.projected_from(&selected, 3334..3335).is_err());
        assert!(
            pruned
                .projected_from(&selected, std::ops::Range { start: 4, end: 3 })
                .is_err()
        );
        let unrelated = SourceDomain::new(vec![("k".into(), source(&["a"]))]).unwrap();
        assert!(pruned.projected_from(&unrelated, 0..1).is_err());
        let empty = selected.select_none().unwrap();
        assert_eq!(
            empty.projected_from(&selected, 0..selected.len()).unwrap(),
            0..0
        );
        let mut visits = 0;
        let error = selected
            .select_result(|_| {
                visits += 1;
                if visits == 5 {
                    Err(BarcaError::Other("policy unavailable".into()))
                } else {
                    Ok(true)
                }
            })
            .err()
            .expect("a failed policy read cannot produce a partial domain");
        assert_eq!(visits, 5);
        assert!(error.to_string().contains("policy unavailable"));
        assert_eq!(selected.len(), 3334);
    }

    #[test]
    fn empty_sources_and_shared_snapshots_preserve_domain_identity() {
        let a = source(&["z", "a"]);
        let b = source(&["m", "n"]);
        let domain =
            SourceDomain::new(vec![("a".into(), a.clone()), ("b".into(), b.clone())]).unwrap();
        let same = SourceDomain::new(vec![("b".into(), b), ("a".into(), a.clone())]).unwrap();
        assert!(domain.same_as(&same));
        let other = SourceDomain::new(vec![
            ("a".into(), a.clone()),
            ("b".into(), source(&["m", "n"])),
        ])
        .unwrap();
        assert!(!domain.same_as(&other));
        let empty =
            SourceDomain::new(vec![("a".into(), a.clone()), ("b".into(), source(&[]))]).unwrap();
        assert!(empty.is_empty());
        assert!(empty.key(0).is_err());
        assert!(SourceDomain::new(vec![("a".into(), a.clone()), ("a".into(), a)]).is_err());
        let scalar = SourceDomain::new(vec![]).unwrap();
        assert_eq!(scalar.len(), 1);
        assert!(scalar.key(0).unwrap().is_empty());
    }
}
