//! Run-local storage for completed partition outputs once their readers have finished.

use super::*;

/// Batch output references with no remaining execution reader across
/// scheduler fragments so even a sequence of single-key completions can release memory.
#[derive(Default)]
pub(super) struct SpilledOutputs {
    pending: Vec<(String, String, OutputRef)>,
    scratch: Option<barca_store::run_outputs::RunOutputs>,
    bases: std::collections::HashSet<String>,
}

impl SpilledOutputs {
    pub(super) fn push(
        &mut self,
        base: &str,
        id: String,
        output: OutputRef,
    ) -> Result<(), BarcaError> {
        self.pending.push((base.to_owned(), id, output));
        if self.pending.len() < 64 {
            return Ok(());
        }
        self.flush()
    }

    pub(super) fn flush(&mut self) -> Result<(), BarcaError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let scratch = match &mut self.scratch {
            Some(scratch) => scratch,
            slot => slot.insert(barca_store::run_outputs::RunOutputs::new()?),
        };
        scratch.record(
            self.pending
                .iter()
                .map(|(base, id, output)| (base.as_str(), id.as_str(), output)),
        )?;
        for (base, _, _) in self.pending.drain(..) {
            self.bases.insert(base);
        }
        Ok(())
    }

    fn restore_pending(&mut self, outputs: &mut HashMap<String, OutputRef>) {
        // Prefer the latest value if a step completed again after an earlier spill.
        for (_, id, output) in self.pending.drain(..).rev() {
            outputs.entry(id).or_insert(output);
        }
    }

    /// The local ledger touches returned paths. It writes completed rows only when
    /// the recorder missed them, so other spilled references can stay on disk.
    pub(super) fn ledger_paths(
        &mut self,
        results: &mut RunResults,
        returned: Option<&std::collections::HashSet<String>>,
        recent: &std::collections::HashSet<String>,
    ) -> Result<Vec<String>, BarcaError> {
        self.restore_pending(&mut results.outputs);
        let mut paths = Vec::new();
        if let Some(scratch) = &self.scratch {
            for base in &self.bases {
                let touched = returned.is_some_and(|nodes| nodes.contains(base));
                if !touched && results.unrecorded.is_empty() {
                    continue;
                }
                scratch.visit(base, |id, output| {
                    if !results.outputs.contains_key(id) {
                        if results.unrecorded.contains(id) {
                            results.outputs.insert(id.to_owned(), output);
                        } else if touched && !recent.contains(&output.path) {
                            paths.push(output.path);
                        }
                    }
                    Ok(())
                })?;
            }
        }
        Ok(paths)
    }

    pub(super) fn restore(
        &mut self,
        outputs: &mut HashMap<String, OutputRef>,
    ) -> Result<(), BarcaError> {
        self.restore_pending(outputs);
        if let Some(scratch) = self.scratch.take() {
            for base in self.bases.drain() {
                scratch.visit(&base, |id, output| {
                    outputs.entry(id.to_owned()).or_insert(output);
                    Ok(())
                })?;
            }
        }
        Ok(())
    }
}

/// Final reports read the current in-memory value first when an ID was computed again.
pub(super) struct ReportOutputs<'a> {
    pub(super) resident: &'a HashMap<String, OutputRef>,
    pub(super) spilled: &'a SpilledOutputs,
}

impl dispatch::OutputReader for ReportOutputs<'_> {
    type Error = BarcaError;
    fn single(&self, id: &str) -> Result<Option<OutputRef>, BarcaError> {
        if let Some(output) = self.resident.get(id) {
            return Ok(Some(output.clone()));
        }
        match &self.spilled.scratch {
            Some(scratch) => scratch.get(id),
            None => Ok(None),
        }
    }
    fn visit_partitions(
        &self,
        base: &str,
        mut visit: impl FnMut(&str, &OutputRef),
    ) -> Result<(), BarcaError> {
        let Ok(()) = self.resident.visit_partitions(base, &mut visit);
        if self.spilled.bases.contains(base)
            && let Some(scratch) = &self.spilled.scratch
        {
            scratch.visit(base, |id, output| {
                if !self.resident.contains_key(id) {
                    visit(id, &output);
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}

impl SpilledOutputs {
    pub(super) fn protect_paths(
        &self,
        resident: &HashMap<String, OutputRef>,
        paths: &mut Vec<String>,
    ) -> Result<(), BarcaError> {
        if let Some(scratch) = &self.scratch {
            for base in &self.bases {
                scratch.visit(base, |id, output| {
                    if !resident.contains_key(id) {
                        paths.push(output.path);
                    }
                    Ok(())
                })?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leaf_results_restore_the_latest_completion_across_spill_boundaries() {
        let base = "p.py:leaf";
        let id = |key| format!("{base}[k={key}]");
        let output = |path: String| OutputRef {
            path,
            format: "json".into(),
            size_bytes: 1,
            elapsed_seconds: None,
            content_hash: Some("digest".into()),
        };
        let mut spilled = SpilledOutputs::default();
        for key in 0..128 {
            spilled
                .push(base, id(key), output(key.to_string()))
                .unwrap();
        }
        assert!(spilled.pending.is_empty());
        for path in ["retry1", "retry2"] {
            spilled.push(base, id(5), output(path.into())).unwrap();
        }
        let mut results = RunResults::default();
        results.outputs.insert(id(7), output("latest".into()));
        results.unrecorded.insert(id(6));
        let paths = spilled
            .ledger_paths(
                &mut results,
                Some(&[base.to_owned()].into()),
                &["0".to_owned()].into(),
            )
            .unwrap();
        assert_eq!(paths.len(), 124);
        assert_eq!(results.outputs.len(), 3);
        assert_eq!(results.outputs[&id(6)].path, "6");
        let reader = ReportOutputs {
            resident: &results.outputs,
            spilled: &spilled,
        };
        let keyed = dispatch::OutputReader::collected(&reader, base).unwrap();
        assert_eq!(keyed.len(), 128);
        assert!(keyed.iter().any(|output| output.path == "retry2"));
        assert!(!keyed.iter().any(|output| output.path == "5"));
        let mut completed = results.outputs;
        spilled.restore(&mut completed).unwrap();
        assert_eq!(completed.len(), 128);
        assert_eq!(completed[&id(5)].path, "retry2");
        assert_eq!(completed[&id(7)].path, "latest");
        assert_eq!(completed[&id(127)].content_hash.as_deref(), Some("digest"));
        assert!(spilled.scratch.is_none());
    }
}
