//! The Python runtime's content: the payload of an [`Invocation`] whose runtime is `python`.
//!
//! The graph, the planner and the scheduler carry an invocation and read nothing in it
//! (#1205, stage 2). This module is the one place that knows the Python payload's shape. It is
//! written by the Python frontend (`barca-python`, [`PythonFunction::into_invocation`]) and
//! spread into the step frame a Python worker receives (`barca-engine`'s `runtime::python::frame`), whose
//! field names it shares so that the frame needs no translation.
//!
//! It is in `barca-model` only because both of those crates are above it and neither names
//! the other. It belongs to the Python runtime's crate when there is one (stage 6). Until then
//! its callers outside `barca-python` are the engine's Python runtime
//! (`barca_engine::runtime::python`: [`frame_fields`], [`branch`]) and one place a generic
//! crate still reads Python content, the readers below ([`source_file`], [`return_type`]).
//! A caller is handed `None` for a step of any other runtime, so each decides what it does
//! without one.

use std::collections::HashMap;

use serde_json::{Value, json};

use crate::ir::Invocation;
use crate::model::ValueType;

/// The runtime name of a step that is a Python function.
pub const RUNTIME: &str = "python";

/// A step that is a Python function: where it is and how its tabular values are handed over.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PythonFunction {
    /// Source file (project-relative path), imported by the worker.
    pub source_file: String,
    /// The function's name.
    pub function_name: String,
    /// Parameter types from the function's annotations (param to frame loader).
    pub param_types: HashMap<String, ValueType>,
    /// Return type from the function's return annotation (frame writer and loader).
    pub return_type: Option<ValueType>,
}

impl PythonFunction {
    /// The invocation of this function. Every key is always present, as in the worker's frame.
    pub fn into_invocation(self) -> Invocation {
        let param_types: serde_json::Map<String, Value> = self
            .param_types
            .into_iter()
            .map(|(param, t)| (param, Value::from(t.as_str())))
            .collect();
        Invocation::new(
            RUNTIME,
            json!({
                "source_file": self.source_file,
                "function_name": self.function_name,
                "param_types": param_types,
                "return_type": self.return_type.map(ValueType::as_str),
            }),
        )
    }
}

/// The invocation of `function_name` in `source_file`, with no frame types.
pub fn function(source_file: &str, function_name: &str) -> Invocation {
    PythonFunction {
        source_file: source_file.to_string(),
        function_name: function_name.to_string(),
        ..PythonFunction::default()
    }
    .into_invocation()
}

/// The invocation of a `parallel()` branch, which a worker names as `<file>:<function>`.
pub fn branch(fn_ref: &str) -> Invocation {
    match fn_ref.rsplit_once(':') {
        Some((source_file, function_name)) => function(source_file, function_name),
        None => function("", fn_ref),
    }
}

fn text<'a>(invoke: &'a Invocation, key: &str) -> Option<&'a str> {
    (invoke.runtime == RUNTIME)
        .then(|| invoke.content.get(key)?.as_str())
        .flatten()
}

/// The file a Python step's function is in: the module an expression of its declaration
/// (`batch=by(...)`) is evaluated in, and what the sinks helper imports. `None` for a step of
/// another runtime.
pub fn source_file(invoke: &Invocation) -> Option<&str> {
    text(invoke, "source_file")
}

/// The frame library a Python step's return annotation names, as the worker's frame spells it.
pub fn return_type(invoke: &Invocation) -> Option<&str> {
    text(invoke, "return_type")
}

/// The fields of a Python step's content, to be written into the worker's step frame beside
/// what the scheduler adds. Empty for a step of another runtime.
pub fn frame_fields(invoke: &Invocation) -> impl Iterator<Item = (&String, &Value)> {
    (invoke.runtime == RUNTIME)
        .then(|| invoke.content.as_object())
        .flatten()
        .into_iter()
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_function_is_written_with_every_key_of_the_worker_frame() {
        let invoke = PythonFunction {
            source_file: "pipeline.py".to_string(),
            function_name: "orders".to_string(),
            param_types: HashMap::from([("raw".to_string(), ValueType::PolarsLazy)]),
            return_type: Some(ValueType::Pandas),
        }
        .into_invocation();
        assert_eq!(invoke.runtime, "python");
        assert_eq!(
            invoke.content,
            json!({
                "source_file": "pipeline.py", "function_name": "orders",
                "param_types": {"raw": "polars_lazy"}, "return_type": "pandas",
            })
        );
        assert_eq!(source_file(&invoke), Some("pipeline.py"));
        assert_eq!(return_type(&invoke), Some("pandas"));
        // A function with no annotations still has both keys: the frame always did.
        assert_eq!(
            function("p.py", "f").content,
            json!({"source_file": "p.py", "function_name": "f", "param_types": {}, "return_type": null})
        );
    }

    #[test]
    fn a_branch_is_named_by_file_and_function() {
        assert_eq!(branch("sub/p.py:work"), function("sub/p.py", "work"));
        assert_eq!(branch("work"), function("", "work"));
    }

    #[test]
    fn another_runtimes_content_is_not_read() {
        let invoke = Invocation::new("fake", json!({"source_file": "x", "return_type": "y"}));
        assert_eq!(source_file(&invoke), None);
        assert_eq!(return_type(&invoke), None);
        assert_eq!(frame_fields(&invoke).count(), 0);
    }
}
