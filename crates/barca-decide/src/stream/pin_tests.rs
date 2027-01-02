//! Chosen pin references survive windows independently of ordinary ledger answers.
use super::*;
use barca_store::ledger::*;
type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

struct Missing;
impl LedgerTransport for Missing {
    fn url(&self) -> &str {
        "http://missing"
    }
    fn health(&self) -> BoxFuture<'_, Result<ServerHealth, LedgerError>> {
        panic!("not used")
    }
    fn refresh<'a>(
        &'a self,
        _: &'a RefreshRequest,
    ) -> BoxFuture<'a, Result<RefreshAccepted, LedgerError>> {
        panic!("not used")
    }
    fn post_run<'a>(
        &'a self,
        _: &'a LedgerPost,
    ) -> BoxFuture<'a, Result<PostAccepted, LedgerError>> {
        panic!("not used")
    }
    fn lookup<'a>(
        &'a self,
        _: &'a LookupRequest,
    ) -> BoxFuture<'a, Result<LookupResponse, LedgerError>> {
        Box::pin(async {
            Ok(LookupResponse {
                graph_digest: None,
                results: Vec::new(),
                identities: None,
            })
        })
    }
}

#[tokio::test]
async fn a_released_pin_keeps_its_first_reference_even_when_the_ledger_answers_missing() {
    let directory = tempfile::tempdir().unwrap();
    let mut cfg = barca_model::config::resolve_in(None, directory.path()).unwrap();
    cfg.db_path = directory.path().join("metadata.db").display().to_string();
    cfg.remote_off = false;
    cfg.ledger = Some(Ledger::new(Missing).for_prediction().attach());
    barca_db::db::init_db(&cfg.db_path).await.unwrap();
    let path = directory.path().join("chosen.json");
    std::fs::write(&path, "1").unwrap();
    let chosen = OutputRef {
        path: path.display().to_string(),
        format: "json".into(),
        size_bytes: 1,
        elapsed_seconds: None,
        content_hash: Some("chosen-digest".into()),
    };
    let id = "p.py:part[k=a]";
    let hash = "b".repeat(64);
    barca_db::db::persist_outputs(
        &cfg.db_path,
        &HashMap::from([(id.to_owned(), chosen.clone())]),
        &HashMap::from([(id.to_owned(), hash.clone())]),
    )
    .await
    .unwrap();
    barca_db::db::set_pin(
        &cfg.db_path,
        &barca_db::db::AssetPin {
            node_id: id.into(),
            run_hash: hash.clone(),
            pinned_at: "when".into(),
            pinned_by: None,
            reason: None,
            run_id: None,
            upload: None,
        },
    )
    .await
    .unwrap();
    let cache = CacheReader::for_config(&cfg).await.unwrap();
    // The legacy persist helper omits output_hash; exercise the modern row too.
    cache
        .conn()
        .execute(
            "UPDATE materializations SET output_hash = ?1 WHERE node_id = ?2",
            ["chosen-digest", id],
        )
        .await
        .unwrap();
    let pins = Arc::new(
        barca_store::pins::Snapshot::read(cache.conn())
            .await
            .unwrap(),
    );
    let dag = barca_python::link::build(&barca_python::parse::extract_nodes("from barca import asset, partitions\n@asset(partitions={'k': partitions(['a'])})\ndef part(k): return k\n", "p.py").unwrap()).unwrap();
    let plan = barca_compile::planner::plan_from_dag_ranges(
        &dag,
        &barca_compile::planner::ResourceConfig {
            pool_size: 1,
            concurrency_groups: HashMap::new(),
        },
    );
    let step = &plan.phases[0].streams[0].steps[0];
    let mut streamed = Streamed::new(
        super::plan(&dag, &plan).unwrap(),
        1,
        Arc::new(AtomicBool::new(false)),
    );
    streamed
        .expand(&dag, step, &HashMap::new())
        .unwrap()
        .unwrap();
    let step = streamed
        .node("p.py:part")
        .unwrap()
        .window_step(0..1)
        .unwrap();
    let mut state = DecideState::default();
    state.use_pin_snapshot(pins.clone());
    let (step, _) = crate::cache::decide_step(
        &dag,
        &crate::cache::CachePolicy::CacheAware,
        Some(&cache),
        &mut state,
        &step,
    )
    .await
    .unwrap();
    assert_eq!(state.pinned[id].run_hash, hash);
    streamed
        .release(&mut state, "p.py:part", 0..1, &step)
        .unwrap();
    assert!(state.pinned.is_empty());
    // Later metadata must not substitute a different reference after this window leaves.
    cache.conn().execute("UPDATE materializations SET artifact_path = 'later.json', output_hash = 'later-digest' WHERE node_id = ?1", [id]).await.unwrap();
    assert_eq!(
        streamed
            .cached(Some(&cache), "p.py:part", &[0], &pins)
            .await
            .unwrap(),
        vec![(0, chosen)]
    );
    std::fs::remove_file(&path).unwrap();
    let error = recompute(
        &mut streamed,
        Needs {
            all_of: vec!["p.py:part".into()],
            ..Default::default()
        },
        &mut CachedSteps::default(),
        &mut HashMap::new(),
        None,
        Some(&cache),
        &mut [],
        &mut ExplainSummary::default(),
        &state.pinned,
        &pins,
        &HashMap::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, BarcaError::Usage(_)));
    assert_eq!(
        error.to_string(),
        BarcaError::Usage(crate::pin::pin_lost(id)).to_string()
    );
}
