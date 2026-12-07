//! Merge bounded fan-in cursors and ordinary tokens without copying their whole domains.
use barca_model::BarcaError;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

pub(super) type Cursor = Box<dyn Iterator<Item = Result<String, BarcaError>>>;

pub(super) struct Merged {
    cursors: Vec<Cursor>,
    next: BinaryHeap<Reverse<(String, usize)>>,
    error: Option<BarcaError>,
}

pub(super) fn merge(mut cursors: Vec<Cursor>) -> Result<Merged, BarcaError> {
    let mut next = BinaryHeap::new();
    for (at, cursor) in cursors.iter_mut().enumerate() {
        if let Some(token) = cursor.next().transpose()? {
            next.push(Reverse((token, at)));
        }
    }
    Ok(Merged {
        cursors,
        next,
        error: None,
    })
}

impl Iterator for Merged {
    type Item = Result<String, BarcaError>;
    fn next(&mut self) -> Option<Self::Item> {
        if let Some(error) = self.error.take() {
            self.next.clear();
            self.cursors.clear();
            return Some(Err(error));
        }
        let Reverse((token, at)) = self.next.pop()?;
        match self.cursors[at].next() {
            Some(Ok(next)) => self.next.push(Reverse((next, at))),
            Some(Err(error)) => self.error = Some(error),
            None => {}
        }
        Some(Ok(token))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicates_and_read_errors_are_preserved() {
        let inputs: Vec<Cursor> = vec![
            Box::new(vec![Ok("a".into()), Ok("c".into())].into_iter()),
            Box::new(vec![Ok("a".into()), Ok("b".into())].into_iter()),
        ];
        assert_eq!(
            merge(inputs)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            ["a", "a", "b", "c"]
        );
        let input: Cursor = Box::new(
            vec![
                Ok("a".into()),
                Err(BarcaError::Other("scratch unavailable".into())),
            ]
            .into_iter(),
        );
        let error = barca_model::hash::run_hash_sorted(
            "definition",
            None,
            merge(vec![input]).unwrap(),
            None,
            None,
        )
        .unwrap_err();
        assert!(error.to_string().contains("scratch unavailable"));
    }
}
