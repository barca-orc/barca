//! Republishing the sinks of cache hits (#662).
//!
//! A step served from cache does not run, so its `@sink`s are not written by a worker. Each
//! sink records its publication hash (`barca_db::sink_publications`). A cache hit whose
//! hash differs (code A -> B -> A or a new encoding) is republished from the cached artifact by
//! `python -m barca._sinks republish`, without running the step. One that matches writes
//! nothing. A sink that cannot be republished is owed, as one that is not published when its
//! step runs is (#1006): the step keeps its result, and the next run tries again.

use super::{RunSession, Work, note};
use barca_db::sink_publications::{Publication, Verdict};
use barca_decide::recover;
use barca_model::BarcaError;
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, serde::Deserialize)]
struct Answer {
    items: Vec<ItemAnswer>,
}

#[derive(Debug, serde::Deserialize)]
struct ItemAnswer {
    node_id: String,
    sinks: Vec<SinkAnswer>,
}

#[derive(Debug, serde::Deserialize)]
struct SinkAnswer {
    path: String,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    warning: Option<String>,
}

/// Republish the stale sinks of the cached outputs `ids`.
pub(super) async fn republish_sinks<'p>(
    session: &mut RunSession<'_, '_>,
    mut ids: Vec<String>,
    queue: &mut VecDeque<Work<'p>>,
) -> Result<(), BarcaError> {
    // One may have been computed again since this was queued: running wrote its sinks.
    ids.retain(|id| session.state.cached_node_ids.contains(id));
    if ids.is_empty() {
        return Ok(());
    }
    let dag = &session.prepared.dag;
    let mut wanted: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    for id in &ids {
        let base = recover::base_of(id);
        if let Some(node) = dag.get_node(base) {
            let pairs = wanted.entry(base.to_string()).or_default();
            pairs.extend(node.decl.sinks.iter().map(|s| (id.clone(), s.path.clone())));
        }
    }
    let published =
        barca_db::sink_publications::published(&session.request.cfg.db_path, &wanted).await?;
    let host = barca_model::process::local_host();
    let run_hashes = session.state.decide_state.run_hashes();
    let mut stale: Vec<(String, Vec<barca_model::model::SinkDecl>)> = Vec::new();
    for id in &ids {
        let (Some(run_hash), Some(node)) = (run_hashes.get(id), dag.get_node(recover::base_of(id)))
        else {
            continue;
        };
        let mut sinks = Vec::new();
        for sink in &node.decl.sinks {
            match published.verdict(&host, id, &sink.path, &sink.publication_hash(run_hash)) {
                Verdict::Current => {}
                Verdict::Adopt | Verdict::Stale => sinks.push(sink.clone()),
            }
        }
        if !sinks.is_empty() {
            stale.push((id.clone(), sinks));
        }
    }
    if stale.is_empty() {
        return Ok(());
    }

    // The cached artifacts are read: fetched from the store when this machine lacks them, and
    // computed again (which writes the sinks) when they are nowhere.
    let paths: Vec<String> = stale
        .iter()
        .filter_map(|(id, _)| session.state.results.outputs.get(id))
        .map(|o| o.path.clone())
        .collect();
    let lost = recover::lost(
        &mut session.store,
        &paths,
        &paths,
        session.pb.as_ref(),
        &session.state.results.outputs,
        &session.state.cached_node_ids,
        &mut session.state.cached_steps,
    )
    .await;
    match lost {
        Ok(lost) if lost.is_empty() => {}
        Ok(lost) => {
            queue.push_front(Work::Republish(
                stale.into_iter().map(|(id, _)| id).collect(),
            ));
            queue.push_front(Work::Recompute(
                session.state.cached_steps.first_layer(&lost),
            ));
            return Ok(());
        }
        Err(e) => {
            session.state.transfer_error = Some(e);
            return Ok(());
        }
    }
    session.state.read_paths.extend(paths);

    let mut native = Vec::new();
    if session.request.cfg.sinks.is_declared() {
        for (id, sinks) in &mut stale {
            let Some(node) = dag.get_node(recover::base_of(id)) else {
                continue;
            };
            if node.invoke.runtime != barca_engine::runtime::duckdb::RUNTIME {
                continue;
            }
            let Some(output) = session.state.results.outputs.get(id) else {
                continue;
            };
            let mut answers = Vec::new();
            for sink in sinks
                .iter()
                .filter(|s| super::publisher::local_file(&s.path))
            {
                let dest = barca_engine::runtime::duckdb::destination(&sink.path, id);
                let src = output.path.clone();
                let dataset = sink.is_dataset().then(|| (sink.clone(), id.clone()));
                let error = tokio::task::spawn_blocking(move || {
                    if let Some((decl, step)) = dataset {
                        return barca_engine::runtime::duckdb::dataset::publish(
                            std::path::Path::new(&src),
                            &decl,
                            &step,
                        );
                    }
                    super::publisher::publish_local(
                        std::path::Path::new(&src),
                        std::path::Path::new(&dest),
                    )
                })
                .await
                .map_err(|e| BarcaError::Other(e.to_string()))?
                .err()
                .map(|e| e.to_string());
                answers.push(SinkAnswer {
                    path: sink.path.clone(),
                    error,
                    warning: None,
                });
            }
            sinks.retain(|s| !super::publisher::local_file(&s.path));
            if !answers.is_empty() {
                native.push(ItemAnswer {
                    node_id: id.clone(),
                    sinks: answers,
                });
            }
        }
        stale.retain(|(_, s)| !s.is_empty());
    }
    let items: Vec<serde_json::Value> = stale
        .iter()
        .filter_map(|(id, sinks)| {
            let output = session.state.results.outputs.get(id)?;
            let node = dag.get_node(recover::base_of(id))?;
            let partition: BTreeMap<String, String> =
                barca_model::StepId::parse(id).partition.to_map();
            Some(serde_json::json!({
                "node_id": id,
                "path": output.path,
                "format": output.format,
                // The sinks helper is Python and rewrites a Python step's output: the frame
                // library and the file are read from the step's content.
                "frame_type": barca_model::python_content::return_type(&node.invoke),
                "source_file": barca_model::python_content::source_file(&node.invoke),
                "partition": partition,
                "sinks": sinks,
            }))
        })
        .collect();
    let mut cmd = barca_proc::helper_proc::python_module(
        session.request.python,
        "barca._sinks",
        session.request.cfg.storage_options_json.as_deref(),
    );
    // The run's sinks mode (`barca_model::sinks_mode`): the helper refuses a path outside it.
    match session.request.cfg.sinks.as_setting() {
        Some(setting) => cmd.env(barca_model::sinks_mode::ENV_VAR, setting),
        None => cmd.env_remove(barca_model::sinks_mode::ENV_VAR),
    };
    cmd.arg("republish").kill_on_drop(true);
    let answer = if items.is_empty() {
        Ok(Answer { items: vec![] })
    } else {
        barca_proc::helper_proc::run_json::<Answer>(
            cmd,
            &serde_json::json!({ "items": items }),
            None,
        )
        .await
    };
    if session.started.cancel.is_cancelled() {
        return Ok(());
    }
    let answers: Vec<ItemAnswer> = match answer {
        Ok(answer) => answer.items,
        Err(e) => {
            let why = match e {
                barca_proc::helper_proc::JsonFailed::Spawn(e)
                | barca_proc::helper_proc::JsonFailed::Io(e) => e.to_string(),
                barca_proc::helper_proc::JsonFailed::TimedOut(limit) => {
                    format!("it did not finish within {}s", limit.as_secs())
                }
                barca_proc::helper_proc::JsonFailed::Exited(stderr) => {
                    barca_proc::helper_proc::helper_cause(&stderr)
                }
                barca_proc::helper_proc::JsonFailed::Invalid(e) => e.to_string(),
            };
            stale
                .iter()
                .map(|(id, sinks)| ItemAnswer {
                    node_id: id.clone(),
                    sinks: sinks
                        .iter()
                        .map(|s| SinkAnswer {
                            path: s.path.clone(),
                            error: Some(format!("the sink helper failed: {why}")),
                            warning: None,
                        })
                        .collect(),
                })
                .collect()
        }
    };

    // (sink, node) -> how many of the node's steps it was republished for.
    let mut done: BTreeMap<(String, String), usize> = BTreeMap::new();
    for item in answers.into_iter().chain(native) {
        let Some(run_hash) = session
            .state
            .decide_state
            .run_hashes()
            .get(&item.node_id)
            .cloned()
        else {
            continue;
        };
        let mut errors = Vec::new();
        for sink in item.sinks {
            if let Some(warning) = &sink.warning {
                note(&session.pb, &format!("[barca] warning: {warning}"));
            }
            match sink.error {
                Some(error) => errors.push((sink.path, error)),
                None => {
                    *done
                        .entry((
                            sink.path.clone(),
                            recover::base_of(&item.node_id).to_string(),
                        ))
                        .or_default() += 1;
                    session.state.results.publications.push(Publication {
                        node_id: item.node_id.clone(),
                        run_hash: session
                            .prepared
                            .dag
                            .get_node(recover::base_of(&item.node_id))
                            .and_then(|n| n.decl.sinks.iter().find(|s| s.path == sink.path))
                            .map(|s| s.publication_hash(&run_hash))
                            .unwrap_or_else(|| barca_db::sink_publications::OWED.to_string()),
                        sink: sink.path,
                    });
                }
            }
        }
        if !errors.is_empty() {
            owe_republish(session, &item.node_id, errors);
        }
    }
    for ((sink, base), count) in done {
        let name = barca_compile::targets::short_name(&base);
        let what = if session
            .prepared
            .dag
            .get_node(&base)
            .is_some_and(|n| !n.decl.partitions.is_empty())
        {
            format!(
                "{count} cached {} of {name}",
                if count == 1 { "key" } else { "keys" }
            )
        } else {
            format!("the cached result of {name}")
        };
        note(
            &session.pb,
            &format!("[barca] sink {sink}: republished {what}"),
        );
    }
    Ok(())
}

/// A cache hit whose sink could not be republished keeps its result: the sink is owed, as a
/// sink that is not published when its step runs is (#1006), and the next run tries again.
fn owe_republish(session: &mut RunSession<'_, '_>, id: &str, sinks: Vec<(String, String)>) {
    for (sink, error) in sinks {
        session.state.results.publications.push(Publication {
            node_id: id.to_string(),
            sink: sink.clone(),
            run_hash: barca_db::sink_publications::OWED.to_string(),
        });
        session
            .state
            .results
            .owed_sinks
            .push((id.to_string(), sink, error));
    }
}
