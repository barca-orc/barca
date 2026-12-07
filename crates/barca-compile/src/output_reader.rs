use barca_model::step_result::OutputRef;
use std::collections::HashMap;

/// Completed outputs read by a phase. Collected outputs use the worker protocol's
/// stable order: safe artifact name, then exact display ID as the tie breaker.
pub trait OutputReader {
    type Error;
    fn single(&self, id: &str) -> Result<Option<OutputRef>, Self::Error>;
    fn collected(&self, base: &str) -> Result<Vec<OutputRef>, Self::Error> {
        let mut keyed = Vec::new();
        self.visit_partitions(base, |id, output| {
            keyed.push((barca_model::safe_node_id(id), id.to_owned(), output.clone()));
        })?;
        keyed.sort_unstable_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        Ok(keyed.into_iter().map(|(_, _, output)| output).collect())
    }
    fn visit_partitions(
        &self,
        base: &str,
        visit: impl FnMut(&str, &OutputRef),
    ) -> Result<(), Self::Error>;
}

impl OutputReader for HashMap<String, OutputRef> {
    type Error = std::convert::Infallible;
    fn single(&self, id: &str) -> Result<Option<OutputRef>, Self::Error> {
        Ok(self.get(id).cloned())
    }
    fn visit_partitions(
        &self,
        base: &str,
        mut visit: impl FnMut(&str, &OutputRef),
    ) -> Result<(), Self::Error> {
        let prefix = format!("{base}[");
        for (id, output) in self {
            if id.starts_with(&prefix) {
                visit(id, output);
            }
        }
        Ok(())
    }
    fn collected(&self, base: &str) -> Result<Vec<OutputRef>, Self::Error> {
        let prefix = format!("{base}[");
        // In the order of the keys' directory names, which is the order the paths had
        // when each key had a directory of its own (`{node}_{key}/{run_hash}`). A path
        // is now `{asset}/{hh}/{run_hash}`: sorting by it would hand a `collect()`
        // reader its keys in the order of their run hashes, which changes with the code.
        let mut keyed: Vec<(String, &String, &OutputRef)> = self
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .map(|(k, v)| (barca_model::safe_node_id(k), k, v))
            .collect();
        keyed.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
        Ok(keyed.into_iter().map(|(_, _, v)| v.clone()).collect())
    }
}
