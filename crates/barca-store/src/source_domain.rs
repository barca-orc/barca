//! Ordinal access to a Cartesian domain without retaining its expanded keys.
//!
//! Dimensions are sorted by name, as partition expansion orders them; the last varies
//! fastest. Only dimension descriptors, strides and one current entry per axis live here. Keys and value digests are
//! read from each source's bounded index when a decision window needs them.

use crate::source_index::{Entry, SourceIndex};
use barca_model::{BarcaError, PartitionKey};
use std::sync::{Arc, Mutex};

pub struct SourceDomain {
    dimensions: Vec<(String, Arc<SourceIndex>)>,
    strides: Vec<usize>,
    len: usize,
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
        })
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
        let ordinal = position / stride % source.len();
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
        self.dimensions.len() == other.dimensions.len()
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
