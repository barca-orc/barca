use super::*;
use std::fs;

/// A project on disk. `root` is canonical, as `build_dag_blocking` passes it.
struct Project {
    _tmp: tempfile::TempDir,
    root: PathBuf,
}

const HELPER: &str = "def compute():\n    return 1\n\n\ndef unused():\n    return 0\n";
const USES_HELPERS: &str = "from helpers import compute\n\n\ndef step():\n    return compute()\n";

impl Project {
    /// `files` are (path relative to the root, source).
    fn new(files: &[(&str, &str)]) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        fs::create_dir(&root).unwrap();
        let project = Project {
            root: root.canonicalize().unwrap(),
            _tmp: tmp,
        };
        for (rel, source) in files {
            project.write(rel, source);
        }
        project
    }

    fn write(&self, rel: &str, source: &str) {
        let path = self.root.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, source).unwrap();
    }

    /// Edit `compute` (which the step uses) in the helper at `rel`.
    fn edit_compute(&self, rel: &str) {
        self.write(rel, &HELPER.replace("return 1", "return 22"));
    }

    /// One plan over `pipelines`: the cone hash of `step` in each, and the files read.
    fn plan(&self, pipelines: &[&str]) -> (Vec<String>, Vec<String>) {
        let sources: Vec<(PathBuf, Rc<str>)> = pipelines
            .iter()
            .map(|rel| {
                let path = self.root.join(rel);
                let source: Rc<str> = fs::read_to_string(&path).unwrap().into();
                (path, source)
            })
            .collect();
        let mut cones = ProjectCones::new(
            &self.root,
            sources.iter().map(|(p, s)| (p.as_path(), s.clone())),
        );
        let hashes = (0..sources.len())
            .map(|index| cones.pipeline(index).hash("step"))
            .collect();
        let mut read: Vec<String> = cones
            .files_read()
            .iter()
            .map(|p| {
                let rel = p.strip_prefix(&self.root).unwrap_or(p);
                rel.to_string_lossy().replace('\\', "/")
            })
            .collect();
        read.sort();
        (hashes, read)
    }

    fn hash(&self, pipeline: &str) -> String {
        self.plan(&[pipeline]).0.remove(0)
    }
}

/// What [`ProjectCones::validate_imports`] records for each of `pipelines`: the broken
/// module, its importer and the position, or `None`.
fn broken(project: &Project, pipelines: &[&str]) -> Vec<Option<(String, String, String)>> {
    let sources: Vec<(PathBuf, Rc<str>)> = pipelines
        .iter()
        .map(|rel| {
            let path = project.root.join(rel);
            (path.clone(), fs::read_to_string(&path).unwrap().into())
        })
        .collect();
    let mut cones = ProjectCones::new(
        &project.root,
        sources.iter().map(|(p, s)| (p.as_path(), s.clone())),
    );
    let nodes = vec![Vec::new(); sources.len()];
    cones.validate_imports(&nodes);
    (0..sources.len())
        .map(|index| {
            cones
                .broken_import(index)
                .map(|b| (b.file.clone(), b.imported_by.clone(), b.problem.to_string()))
        })
        .collect()
}

#[test]
fn a_helper_that_does_not_parse_is_recorded_for_the_files_that_import_it() {
    let project = Project::new(&[
        (
            "helpers.py",
            "def compute()
    return 1
",
        ),
        ("uses.py", USES_HELPERS),
        (
            "other.py",
            "import json


def step():
    return json.dumps(1)
",
        ),
        ("pkg/__init__.py", ""),
        (
            "pkg/deep.py",
            "from helpers import compute
",
        ),
        (
            "indirect.py",
            "def step():
    from pkg.deep import compute
    return compute()
",
        ),
    ]);
    let found = broken(&project, &["uses.py", "other.py", "indirect.py"]);
    let position = "line 1, column 14: Expected `:`, found newline".to_string();
    assert_eq!(
        found[0],
        Some(("helpers.py".into(), "uses.py".into(), position.clone()))
    );
    assert_eq!(
        found[1], None,
        "a file that does not import it is not affected"
    );
    // Through another project module, from an import inside a function.
    assert_eq!(
        found[2],
        Some(("helpers.py".into(), "pkg/deep.py".into(), position))
    );
}

#[test]
fn the_excerpt_points_at_the_column() {
    let source = "x = 1
def normalize(rows)
    return rows
";
    let error = ruff_python_parser::parse_module(source).unwrap_err();
    let problem = crate::syntax_problem::SyntaxProblem::of(source, &error);
    assert_eq!((problem.line, problem.column), (2, 20));
    assert_eq!(
        problem.excerpt(),
        "    def normalize(rows)\n                       ^"
    );
}

/// Editing `loaded` (the file Python imports) changes the hash; editing `shadowed` (a
/// same-named file Python does not import) leaves it alone.
fn assert_tracks(project: &Project, pipeline: &str, loaded: &str, shadowed: Option<&str>) {
    let before = project.hash(pipeline);
    assert!(
        !before.is_empty(),
        "{loaded} is not in the cone of {pipeline}"
    );
    if let Some(shadowed) = shadowed {
        project.edit_compute(shadowed);
        assert_eq!(
            before,
            project.hash(pipeline),
            "{shadowed} is not what {pipeline} imports, but editing it changed the hash"
        );
    }
    project.edit_compute(loaded);
    assert_ne!(
        before,
        project.hash(pipeline),
        "{loaded} is what {pipeline} imports, but editing it did not change the hash"
    );
}

// ─── Layouts: the import path mirrors the worker's ───────────────────────────

#[test]
fn layout_of_a_file_in_the_root_is_the_root_alone() {
    let p = Project::new(&[("p.py", "")]);
    let layout = PipelineLayout::of(&p.root.join("p.py"), &p.root);
    assert_eq!(layout.path, vec![p.root.clone()]);
    assert!(!layout.module.contains('.'));
}

#[test]
fn layout_of_a_file_in_a_plain_subdirectory_is_its_directory_then_the_root() {
    let p = Project::new(&[("pipelines/p.py", "")]);
    let layout = PipelineLayout::of(&p.root.join("pipelines/p.py"), &p.root);
    assert_eq!(layout.path, vec![p.root.join("pipelines"), p.root.clone()]);
    assert_eq!(layout.module, "pipelines.p");
}

#[test]
fn layout_of_a_file_in_a_package_is_its_dotted_name_and_the_root_alone() {
    let p = Project::new(&[
        ("pkg/__init__.py", ""),
        ("pkg/sub/__init__.py", ""),
        ("pkg/sub/p.py", ""),
        ("pkg/loose/p.py", ""),
        ("loose/pkg/__init__.py", ""),
        ("loose/pkg/p.py", ""),
    ]);
    let of = |rel: &str| PipelineLayout::of(&p.root.join(rel), &p.root);
    assert_eq!(
        of("pkg/sub/p.py"),
        PipelineLayout {
            module: "pkg.sub.p".into(),
            is_package: false,
            path: vec![p.root.clone()],
        }
    );
    // Package initializers share the ordinary package identity, including
    // the package directly under the root.
    assert_eq!(of("pkg/sub/__init__.py").module, "pkg.sub");
    assert!(of("pkg/sub/__init__.py").is_package);
    assert_eq!(of("pkg/__init__.py").path, vec![p.root.clone()]);
    // Every directory from the root down must be a package.
    assert_eq!(
        of("pkg/loose/p.py").path,
        vec![p.root.join("pkg/loose"), p.root.clone()]
    );
    assert_eq!(
        of("loose/pkg/p.py").path,
        vec![p.root.join("loose/pkg"), p.root.clone()]
    );
}

#[test]
fn layout_of_a_file_outside_the_root_is_its_directory_then_the_root() {
    let p = Project::new(&[("p.py", "")]);
    let outside = p.root.parent().unwrap().join("elsewhere");
    fs::create_dir(&outside).unwrap();
    let layout = PipelineLayout::of(&outside.join("p.py"), &p.root);
    assert_eq!(layout.path, vec![outside, p.root.clone()]);
}

// ─── Resolution per layout: the loaded file is tracked, the shadowed one is not ──

#[test]
fn flat_directory_imports_the_module_beside_the_pipeline() {
    let p = Project::new(&[("p.py", USES_HELPERS), ("helpers.py", HELPER)]);
    assert_tracks(&p, "p.py", "helpers.py", None);
}

#[test]
fn subdirectory_pipeline_imports_a_root_module() {
    let p = Project::new(&[
        ("pipelines/p.py", USES_HELPERS),
        ("helpers.py", HELPER),
        ("other/helpers.py", HELPER),
    ]);
    assert_tracks(&p, "pipelines/p.py", "helpers.py", Some("other/helpers.py"));
}

#[test]
fn subdirectory_pipeline_imports_a_root_package_by_dotted_name() {
    let p = Project::new(&[
        (
            "pipelines/p.py",
            "from shared.utils import compute\n\n\ndef step():\n    return compute()\n",
        ),
        ("shared/__init__.py", ""),
        ("shared/utils.py", HELPER),
    ]);
    assert_tracks(&p, "pipelines/p.py", "shared/utils.py", None);
}

#[test]
fn a_module_in_the_pipeline_directory_shadows_the_root_module() {
    let p = Project::new(&[
        ("pipelines/p.py", USES_HELPERS),
        ("pipelines/helpers.py", HELPER),
        ("helpers.py", HELPER),
    ]);
    assert_tracks(
        &p,
        "pipelines/p.py",
        "pipelines/helpers.py",
        Some("helpers.py"),
    );
}

#[test]
fn package_pipeline_imports_a_bare_name_from_the_root_not_from_its_own_directory() {
    // `pkg/p.py` runs as `pkg.p` with only the root on the import path: `import helpers`
    // is `<root>/helpers.py`, and `pkg/helpers.py` is `pkg.helpers`.
    let p = Project::new(&[
        ("pkg/__init__.py", ""),
        ("pkg/p.py", USES_HELPERS),
        ("pkg/helpers.py", HELPER),
        ("helpers.py", HELPER),
    ]);
    assert_tracks(&p, "pkg/p.py", "helpers.py", Some("pkg/helpers.py"));
}

#[test]
fn package_pipeline_imports_a_sibling_by_relative_and_by_dotted_name() {
    for import in [
        "from .helpers import compute",
        "from pkg.helpers import compute",
    ] {
        let p = Project::new(&[
            ("pkg/__init__.py", ""),
            (
                "pkg/p.py",
                &format!("{import}\n\n\ndef step():\n    return compute()\n"),
            ),
            ("pkg/helpers.py", HELPER),
            ("helpers.py", HELPER),
        ]);
        assert_tracks(&p, "pkg/p.py", "pkg/helpers.py", Some("helpers.py"));
    }
}

#[test]
fn a_package_wins_over_a_module_of_the_same_name_in_one_directory() {
    let p = Project::new(&[
        ("p.py", USES_HELPERS),
        ("helpers/__init__.py", HELPER),
        ("helpers.py", HELPER),
    ]);
    assert_tracks(&p, "p.py", "helpers/__init__.py", Some("helpers.py"));
}

#[test]
fn a_module_wins_over_a_directory_without_init_earlier_on_the_path() {
    // `pipelines/helpers/` has no `__init__.py`: it is a namespace package only if no path
    // entry has a real `helpers`, and the root has one.
    let p = Project::new(&[
        ("pipelines/p.py", USES_HELPERS),
        ("pipelines/helpers/compute.py", HELPER),
        ("helpers.py", HELPER),
    ]);
    assert_tracks(
        &p,
        "pipelines/p.py",
        "helpers.py",
        Some("pipelines/helpers/compute.py"),
    );
}

#[test]
fn a_directory_without_init_is_a_namespace_package() {
    let p = Project::new(&[
        (
            "p.py",
            "from lib.utils import compute\n\n\ndef step():\n    return compute()\n",
        ),
        ("lib/utils.py", HELPER),
    ]);
    assert_tracks(&p, "p.py", "lib/utils.py", None);
}

#[test]
fn a_module_outside_the_root_is_not_followed() {
    // `<root>/../shared.py` is importable only through a `sys.path` entry the user adds.
    let p = Project::new(&[(
        "pipelines/p.py",
        "from shared import compute\n\n\ndef step():\n    return compute()\n",
    )]);
    let outside = p.root.parent().unwrap().join("shared.py");
    fs::write(&outside, HELPER).unwrap();
    let (before, read) = p.plan(&["pipelines/p.py"]);
    fs::write(&outside, HELPER.replace("return 1", "return 22")).unwrap();
    assert_eq!(before, p.plan(&["pipelines/p.py"]).0);
    assert!(read.is_empty(), "read {read:?}");
}

#[test]
fn same_named_helpers_in_two_pipeline_directories_are_hashed_separately() {
    let p = Project::new(&[
        ("east/p.py", USES_HELPERS),
        ("east/helpers.py", HELPER),
        ("west/p.py", USES_HELPERS),
        ("west/helpers.py", HELPER),
    ]);
    let before = p.plan(&["east/p.py", "west/p.py"]).0;
    p.edit_compute("west/helpers.py");
    let after = p.plan(&["east/p.py", "west/p.py"]).0;
    assert_eq!(
        before[0], after[0],
        "east/p.py does not import west/helpers.py"
    );
    assert_ne!(before[1], after[1]);
}

#[test]
fn off_path_pipeline_files_do_not_hide_namespace_packages() {
    // An off-path pipeline stem cannot replace the normal namespace package.
    // Editing that off-path file must not change this unrelated cone.
    let p = Project::new(&[
        (
            "a/p.py",
            "from shared import compute\n\n\ndef step():\n    return compute()\n",
        ),
        ("b/shared.py", HELPER),
        ("shared/notes.py", HELPER),
    ]);
    let plan = ["a/p.py", "b/shared.py"];
    let before = p.plan(&plan).0[0].clone();
    p.edit_compute("shared/notes.py");
    assert_eq!(before, p.plan(&plan).0[0]);
    p.edit_compute("b/shared.py");
    assert_eq!(before, p.plan(&plan).0[0]);
}

#[test]
fn a_directory_without_init_is_still_a_namespace_package_beside_other_pipelines() {
    // The by-stem fallback must not hide submodules of a namespace package when no
    // pipeline file has its name.
    let p = Project::new(&[
        (
            "a/p.py",
            "from lib.utils import compute\n\n\ndef step():\n    return compute()\n",
        ),
        ("b/other.py", HELPER),
        ("lib/utils.py", HELPER),
    ]);
    let plan = ["a/p.py", "b/other.py"];
    let before = p.plan(&plan).0[0].clone();
    p.edit_compute("lib/utils.py");
    assert_ne!(before, p.plan(&plan).0[0]);
}

#[test]
fn a_module_beside_the_pipeline_wins_over_a_directory_without_init_beside_it() {
    let p = Project::new(&[
        ("pipelines/p.py", USES_HELPERS),
        ("pipelines/helpers.py", HELPER),
        ("pipelines/helpers/compute.py", HELPER),
        ("helpers/compute.py", HELPER),
    ]);
    assert_tracks(
        &p,
        "pipelines/p.py",
        "pipelines/helpers.py",
        Some("pipelines/helpers/compute.py"),
    );
}

#[test]
fn a_helper_is_parsed_once_per_plan_across_import_paths() {
    let p = Project::new(&[
        ("a/p.py", USES_HELPERS),
        ("b/p.py", USES_HELPERS),
        ("helpers.py", HELPER),
    ]);
    let sources: Vec<(PathBuf, Rc<str>)> = ["a/p.py", "b/p.py"]
        .iter()
        .map(|rel| (p.root.join(rel), Rc::from(USES_HELPERS)))
        .collect();
    let mut cones = ProjectCones::new(
        &p.root,
        sources.iter().map(|(p, s)| (p.as_path(), s.clone())),
    );
    let first = cones.pipeline(0).modules.module("helpers").unwrap();
    let second = cones.pipeline(1).modules.module("helpers").unwrap();
    assert!(
        Rc::ptr_eq(&first, &second),
        "two import paths parsed helpers.py separately"
    );
}

#[test]
fn off_path_pipeline_stems_do_not_change_the_cone() {
    // Merely including another pipeline never makes its directory importable.
    let p = Project::new(&[("a/p.py", USES_HELPERS), ("b/helpers.py", HELPER)]);
    let before = p.plan(&["a/p.py", "b/helpers.py"]).0[0].clone();
    p.edit_compute("b/helpers.py");
    assert_eq!(before, p.plan(&["a/p.py", "b/helpers.py"]).0[0]);
    // Not in the plan: nothing makes `b/` importable.
    assert_eq!(
        p.hash("a/p.py"),
        Project::new(&[("a/p.py", USES_HELPERS)]).hash("a/p.py")
    );
}

// ─── A top-level name that is also another pipeline file's stem ──────────────

/// Ordinary import resolution is independent of unrelated pipeline stems:
/// edits track only sources on this context's own Python import path.
#[test]
fn a_name_shared_with_another_pipeline_file_follows_what_the_worker_can_load() {
    const MODULE: &str = "def name():\n    return 1\n";
    // (form, reads `shared.sub` rather than an attribute of `shared`, pipeline source)
    let forms: [(&str, bool, &str); 5] = [
        (
            "import N",
            false,
            "import shared\n\n\ndef step():\n    return shared.name()\n",
        ),
        (
            "from N import attr",
            false,
            "from shared import name\n\n\ndef step():\n    return name()\n",
        ),
        (
            "import N.sub",
            true,
            "import shared.sub\n\n\ndef step():\n    return shared.sub.name()\n",
        ),
        (
            "from N import sub",
            true,
            "from shared import sub\n\n\ndef step():\n    return sub.name()\n",
        ),
        (
            "from N.sub import name",
            true,
            "from shared.sub import name\n\n\ndef step():\n    return name()\n",
        ),
    ];
    // What `shared` is in the root, which is on every pipeline's import path.
    let kinds: [(&str, &[&str]); 3] = [
        ("regular package", &["shared/__init__.py", "shared/sub.py"]),
        ("directory without init", &["shared/sub.py"]),
        ("nothing", &[]),
    ];
    let mut cells = 0;
    for pipeline in ["p.py", "a/p.py", "pkg/p.py"] {
        for (kind, kind_files) in kinds {
            for with_stem in [false, true] {
                for (form, sub_form, source) in forms {
                    let mut files: Vec<(String, &str)> =
                        kind_files.iter().map(|f| (f.to_string(), MODULE)).collect();
                    files.push((pipeline.to_string(), source));
                    if pipeline == "pkg/p.py" {
                        files.push(("pkg/__init__.py".to_string(), ""));
                    }
                    let mut plan = vec![pipeline];
                    if with_stem {
                        files.push(("b/shared.py".to_string(), MODULE));
                        plan.push("b/shared.py");
                    }
                    let borrowed: Vec<(&str, &str)> =
                        files.iter().map(|(f, s)| (f.as_str(), *s)).collect();
                    let project = Project::new(&borrowed);

                    let expected: Vec<&str> = match (kind, sub_form) {
                        ("regular package", true) => vec!["shared/sub.py"],
                        ("regular package", false) => vec!["shared/__init__.py"],
                        ("directory without init", true) => vec!["shared/sub.py"],
                        _ => vec![],
                    };

                    let (before, read) = project.plan(&plan);
                    let candidates = ["shared/__init__.py", "shared/sub.py", "b/shared.py"];
                    for file in candidates {
                        if !files.iter().any(|(f, _)| f == file) {
                            continue;
                        }
                        project.write(file, &MODULE.replace("return 1", "return 22"));
                        let changed = project.plan(&plan).0[0] != before[0];
                        project.write(file, MODULE);
                        assert_eq!(
                            changed,
                            expected.contains(&file),
                            "{pipeline}, `shared` is {kind}, b/shared.py: {with_stem}, \
                                 `{form}`: editing {file}"
                        );
                    }
                    assert!(
                        read.iter().all(|f| candidates.contains(&f.as_str())),
                        "{pipeline}, {kind}, {form}: read {read:?}"
                    );
                    cells += 1;
                }
            }
        }
    }
    assert_eq!(cells, 3 * 3 * 2 * 5);
}

#[test]
fn a_name_in_the_pipeline_directory_follows_the_same_table() {
    const MODULE: &str = "def name():\n    return 1\n";
    let attr = "from shared import name\n\n\ndef step():\n    return name()\n";
    let sub = "from shared.sub import name\n\n\ndef step():\n    return name()\n";
    let edited = MODULE.replace("return 1", "return 22");
    let changes = |project: &Project, plan: &[&str], file: &str| {
        let before = project.plan(plan).0[0].clone();
        project.write(file, &edited);
        let changed = project.plan(plan).0[0] != before;
        project.write(file, MODULE);
        changed
    };

    // A module beside a subdirectory pipeline shadows a root directory without init, and
    // makes `shared.sub` unimportable. A package pipeline does not see its own directory.
    for (pipeline, own, source, expected) in [
        ("a/p.py", "a/shared.py", attr, &["a/shared.py"][..]),
        ("a/p.py", "a/shared.py", sub, &[][..]),
        ("pkg/p.py", "pkg/shared.py", attr, &[][..]),
        ("pkg/p.py", "pkg/shared.py", sub, &["shared/sub.py"][..]),
    ] {
        let project = Project::new(&[
            (pipeline, source),
            ("pkg/__init__.py", ""),
            (own, MODULE),
            ("shared/sub.py", MODULE),
        ]);
        for file in [own, "shared/sub.py"] {
            let tracked = expected.contains(&file);
            assert_eq!(
                changes(&project, &[pipeline], file),
                tracked,
                "{pipeline} {file}"
            );
        }
    }

    // A directory without init beside the pipeline, and `b/shared.py`.
    for (pipeline, source, expected) in [
        ("a/p.py", attr, &[][..]),
        ("a/p.py", sub, &["a/shared/sub.py"][..]),
        ("pkg/p.py", attr, &[][..]),
        ("pkg/p.py", sub, &[][..]),
    ] {
        let own_sub = pipeline.replace("p.py", "shared/sub.py");
        let project = Project::new(&[
            (pipeline, source),
            ("pkg/__init__.py", ""),
            (&own_sub, MODULE),
            ("b/shared.py", MODULE),
        ]);
        let plan = [pipeline, "b/shared.py"];
        for file in [own_sub.as_str(), "b/shared.py"] {
            let tracked = expected.contains(&file);
            assert_eq!(changes(&project, &plan, file), tracked, "{pipeline} {file}");
        }
    }
}

#[test]
fn ordinary_import_hashes_are_relative_to_the_root() {
    // The hash must not depend on where the project is checked out.
    let files = [
        (
            "a/p.py",
            "from shared import name\n\n\ndef step():\n    return name()\n",
        ),
        ("shared.py", "def name():\n    return 1\n"),
        ("b/shared.py", "def name():\n    return 2\n"),
    ];
    let plan = ["a/p.py", "b/shared.py"];
    let first = Project::new(&files).plan(&plan).0;
    let second = Project::new(&files).plan(&plan).0;
    assert_eq!(first[0], second[0]);
}

// ─── Cost: only what is imported is read, once ───────────────────────────────

#[test]
fn only_imported_project_files_are_read() {
    let p = Project::new(&[
        (
            "pipelines/p.py",
            "import json\nimport numpy as np\nfrom helpers import compute\n\n\ndef step():\n    return json.dumps(np.array(compute()))\n",
        ),
        ("helpers.py", HELPER),
        ("unrelated.py", HELPER),
        ("pipelines/unrelated.py", HELPER),
        ("pipelines/deep/er/unrelated.py", HELPER),
        // Installed packages inside the project, in a virtualenv with or without a dot.
        (
            "venv/lib/python3.12/site-packages/numpy/__init__.py",
            "def array(x):\n    return x\n",
        ),
        (
            ".venv/lib/python3.12/site-packages/numpy/__init__.py",
            "def array(x):\n    return x\n",
        ),
        ("node_modules/pkg/setup.py", HELPER),
    ]);
    let (_, read) = p.plan(&["pipelines/p.py"]);
    assert_eq!(read, ["helpers.py"]);
}

#[test]
fn installed_packages_and_the_standard_library_do_not_change_the_hash() {
    let pipeline = "import json\nimport numpy as np\nfrom requests import get as fetch\n\n\ndef step():\n    return json.dumps(np.array(fetch(json)))\n";
    let p = Project::new(&[
        ("p.py", pipeline),
        (
            "venv/lib/python3.12/site-packages/numpy/__init__.py",
            "def array(x):\n    return x\n",
        ),
        (
            "venv/lib/python3.12/site-packages/requests.py",
            "def get(x):\n    return x\n",
        ),
    ]);
    let (before, read) = p.plan(&["p.py"]);
    p.write(
        "venv/lib/python3.12/site-packages/numpy/__init__.py",
        "def array(x):\n    return 2\n",
    );
    p.write(
        "venv/lib/python3.12/site-packages/requests.py",
        "def get(x):\n    return 2\n",
    );
    assert_eq!(before, p.plan(&["p.py"]).0);
    assert!(read.is_empty(), "read {read:?}");
}

#[test]
fn a_helper_is_read_once_per_plan_however_many_pipelines_import_it() {
    let p = Project::new(&[
        ("a/p.py", USES_HELPERS),
        ("a/q.py", USES_HELPERS),
        ("b/p.py", USES_HELPERS),
        ("pkg/__init__.py", ""),
        ("pkg/p.py", USES_HELPERS),
        ("helpers.py", HELPER),
    ]);
    let (hashes, read) = p.plan(&["a/p.py", "a/q.py", "b/p.py", "pkg/p.py"]);
    assert!(hashes.iter().all(|h| !h.is_empty() && *h == hashes[0]));
    assert_eq!(read, ["helpers.py"]);
}

#[test]
fn a_pipeline_file_imported_by_another_is_not_read_again() {
    let p = Project::new(&[("p.py", USES_HELPERS), ("helpers.py", HELPER)]);
    let (hashes, read) = p.plan(&["p.py", "helpers.py"]);
    assert!(!hashes[0].is_empty());
    assert!(read.is_empty(), "read {read:?}");
}

/// The submodules of a star-imported package are a directory listing and a lookup per barca
/// name: read once for the files that share an import path, not once per importing file.
#[test]
fn a_star_imported_package_is_read_once_for_the_files_that_share_an_import_path() {
    const STAR: &str =
        "from shared import *\nfrom barca import asset\n\n@asset\ndef step():\n    return 1\n";
    let p = Project::new(&[
        ("a.py", STAR),
        ("b.py", STAR),
        ("c.py", STAR),
        ("shared/__init__.py", "LIMIT = 3\n"),
        ("shared/task.py", "X = 1\n"),
    ]);
    let sources: Vec<(PathBuf, Rc<str>)> = ["a.py", "b.py", "c.py"]
        .iter()
        .map(|rel| (p.root.join(rel), Rc::from(STAR)))
        .collect();
    let mut cones = ProjectCones::new(
        &p.root,
        sources.iter().map(|(p, s)| (p.as_path(), s.clone())),
    );
    let parsed = ruff_python_parser::parse_module(STAR).unwrap();
    let import = parsed.syntax().body[0].as_import_from_stmt().unwrap();
    let mut read = Vec::new();
    for index in 0..sources.len() {
        let pipeline = cones.pipeline(index);
        read.push(pipeline.star_exports(import).unwrap());
        assert_eq!(
            pipeline.star_exports_read(),
            1,
            "file {index} read it again"
        );
    }
    // Each file gets the same answer, the submodule included.
    assert!(read[0].maybe.iter().any(|(name, _)| name == "task"));
    assert_eq!(read[0], read[1]);
    assert_eq!(read[0], read[2]);
    // The paths looked up are among those the graph was read from, so a server notices
    // `shared/asset.py` appearing.
    let probed = cones.paths_probed();
    let root = p.root.canonicalize().unwrap();
    let looked_for = root.join("shared/asset.py");
    assert!(
        probed.iter().any(|(path, _)| *path == looked_for),
        "{probed:?}"
    );
}

// ─── One walk per module (#1346) ─────────────────────────────────────────────

/// What validating the imports of `pipelines` returns and records, by the walk named:
/// the errors, each file's broken import, the paths looked at, and (for the walk that
/// [`ProjectCones::validate_imports`] picks) how many modules it read the imports of, `None`
/// when it walked file by file.
type Validated = (
    Vec<(PathBuf, String)>,
    Vec<Option<BrokenImport>>,
    Vec<PathBuf>,
);

fn validated(project: &Project, pipelines: &[&str], by_file: bool) -> (Validated, Option<usize>) {
    let sources: Vec<(PathBuf, Rc<str>)> = pipelines
        .iter()
        .map(|rel| {
            let path = project.root.join(rel);
            (path.clone(), fs::read_to_string(&path).unwrap().into())
        })
        .collect();
    let mut cones = ProjectCones::new(
        &project.root,
        sources.iter().map(|(p, s)| (p.as_path(), s.clone())),
    );
    let nodes = vec![Vec::new(); sources.len()];
    let errors = if by_file {
        cones.validate_imports_by_file(&nodes)
    } else {
        cones.validate_imports(&nodes)
    };
    let broken = (0..sources.len())
        .map(|index| cones.broken_import(index).cloned())
        .collect();
    let mut probed: Vec<PathBuf> = cones.paths_probed().into_iter().map(|(p, _)| p).collect();
    probed.sort();
    probed.dedup();
    let walked = (!by_file && !cones.walked_by_file.get()).then(|| cones.modules_walked.get());
    ((errors.into_iter().collect(), broken, probed), walked)
}

/// The walk [`ProjectCones::validate_imports`] picks answers as the walk by file does;
/// returns how many modules it read the imports of (`None`: it walked by file).
fn assert_same_as_by_file(project: &Project, pipelines: &[&str]) -> Option<usize> {
    let (picked, walked) = validated(project, pipelines, false);
    let (by_file, _) = validated(project, pipelines, true);
    assert_eq!(picked, by_file, "pipelines {pipelines:?}");
    walked
}

/// `files` pipeline files, each importing a name from the one before it.
fn chain(files: usize) -> (Project, Vec<String>) {
    let project = Project::new(&[("stage_0.py", "def step_0():\n    return 0\n")]);
    for i in 1..files {
        let p = i - 1;
        project.write(
            &format!("stage_{i}.py"),
            &format!("from stage_{p} import step_{p}\n\n\ndef step_{i}():\n    return step_{p}\n"),
        );
    }
    let names = (0..files).map(|i| format!("stage_{i}.py")).collect();
    (project, names)
}

#[test]
fn a_chain_of_files_is_walked_once_per_module() {
    // Each file is walked as the pipeline file it is, and every one but the last as the
    // module the next one imports: twice the files, not their square (#1346).
    for files in [10, 40, 160] {
        let (project, names) = chain(files);
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_eq!(
            assert_same_as_by_file(&project, &names),
            Some(2 * files - 1),
            "{files} files"
        );
    }
}

#[test]
fn a_chain_ending_in_a_module_that_does_not_parse_is_walked_once_per_module() {
    let (project, names) = chain(30);
    project.write(
        "stage_0.py",
        "from helpers import compute\n\n\ndef step_0():\n    return compute()\n",
    );
    project.write("helpers.py", "def compute()\n    return 1\n");
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    // The helper is looked at once per importer, which names it: `stage_0.py` as the pipeline
    // file and as the module `stage_1.py` imports.
    assert_eq!(assert_same_as_by_file(&project, &names), Some(2 * 30 + 1));
    let found = broken(&project, &names);
    for (index, found) in found.iter().enumerate() {
        let (file, importer, _) = found.as_ref().expect("every file reaches the helper");
        assert_eq!(
            (file.as_str(), importer.as_str()),
            ("helpers.py", "stage_0.py"),
            "file {index}"
        );
    }
}

#[test]
fn the_first_module_that_does_not_parse_is_the_one_the_walk_by_file_meets() {
    const BAD: &str = "def compute()\n    return 1\n";
    // Two broken modules behind a diamond: which one a file reports depends on the order of
    // its imports, and on which of its imports reaches one.
    let project = Project::new(&[
        ("bad_a.py", BAD),
        ("bad_z.py", BAD),
        ("left.py", "import bad_a\nimport fine\n"),
        ("right.py", "import bad_z\nimport left\n"),
        ("fine.py", "X = 1\n"),
        ("top.py", "import left\nimport right\nimport fine\n"),
        ("other.py", "import right\nimport fine\n"),
        ("clean.py", "import fine\n"),
        ("sub/inner.py", "import right\nimport top\n"),
        ("pkg/__init__.py", "from . import deep\n"),
        ("pkg/deep.py", "def f():\n    import left\n"),
        ("uses_pkg.py", "import pkg.deep\n"),
    ]);
    let all = [
        "top.py",
        "other.py",
        "clean.py",
        "sub/inner.py",
        "uses_pkg.py",
        "left.py",
        "right.py",
    ];
    assert!(assert_same_as_by_file(&project, &all).is_some());
    let mut reversed = all;
    reversed.reverse();
    assert!(assert_same_as_by_file(&project, &reversed).is_some());
    assert!(assert_same_as_by_file(&project, &["sub/inner.py", "top.py"]).is_some());
}

#[test]
fn an_import_cycle_is_walked_once_per_module_while_every_module_parses() {
    let project = Project::new(&[
        ("a.py", "import b\n"),
        ("b.py", "import c\n"),
        ("c.py", "def f():\n    import a\n"),
        ("d.py", "import a\nimport helpers\n"),
        ("helpers.py", HELPER),
    ]);
    let all = ["a.py", "b.py", "c.py", "d.py"];
    assert!(assert_same_as_by_file(&project, &all).is_some());
    // A module that does not parse, with a cycle: which one a file meets first depends on
    // where its walk entered the cycle, so each file is walked.
    project.write("helpers.py", "def compute()\n    return 1\n");
    project.write("c.py", "import helpers\n\n\ndef f():\n    import a\n");
    assert_eq!(assert_same_as_by_file(&project, &all), None);
    let found = broken(&project, &all);
    assert!(found.iter().all(Option::is_some), "{found:?}");
}

#[test]
fn conflicting_imports_are_reported_by_the_walk_by_file() {
    // `helpers` is one file from `east/` and another from `west/`.
    let project = Project::new(&[
        ("east/p.py", USES_HELPERS),
        ("east/helpers.py", HELPER),
        ("west/p.py", USES_HELPERS),
        ("west/helpers.py", HELPER),
    ]);
    let pipelines = ["east/p.py", "west/p.py"];
    assert_eq!(assert_same_as_by_file(&project, &pipelines), None);
    let ((errors, _, _), _) = validated(&project, &pipelines, false);
    assert_eq!(errors.len(), 2, "{errors:?}");
    // One file under two names.
    let project = Project::new(&[
        ("pkg/__init__.py", ""),
        ("pkg/helpers.py", HELPER),
        ("pkg/p.py", "import pkg.helpers\n"),
        ("loose/q.py", "import helpers\n"),
        ("loose/helpers.py", HELPER),
        ("r.py", "import loose.helpers\n"),
    ]);
    let pipelines = ["pkg/p.py", "loose/q.py", "r.py"];
    assert_eq!(assert_same_as_by_file(&project, &pipelines), None);
    let ((errors, _, _), _) = validated(&project, &pipelines, false);
    assert!(!errors.is_empty());
}

#[test]
fn generated_projects_validate_as_the_walk_by_file_does() {
    // Small projects with every shape of import between their modules: chains, diamonds,
    // cycles, two import paths, modules that do not parse. A fixed sequence, not a seed from
    // the clock.
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = |below: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % below
    };
    let (mut once, mut by_file) = (0, 0);
    for case in 0..150 {
        const MODULES: usize = 7;
        // Modules 0..5 in the root, 5..7 in `sub/` (their own directory first on the path).
        let name = |i: usize| format!("m{i}");
        let rel = |i: usize| {
            if i < 5 {
                format!("m{i}.py")
            } else {
                format!("sub/m{i}.py")
            }
        };
        let acyclic = case % 3 != 0;
        let mut files = Vec::new();
        for i in 0..MODULES {
            let mut source = String::new();
            for j in 0..MODULES {
                if j == i || (acyclic && j <= i) || next(100) >= 35 {
                    continue;
                }
                match next(3) {
                    0 => source.push_str(&format!("import {}\n", name(j))),
                    1 => source.push_str(&format!("from {} import X\n", name(j))),
                    _ => source.push_str(&format!("def f{j}():\n    import {}\n", name(j))),
                }
            }
            source.push_str("X = 1\n");
            if next(100) < 12 {
                source.push_str("def broken(:\n");
            }
            files.push((rel(i), source));
        }
        let files: Vec<(&str, &str)> = files
            .iter()
            .map(|(rel, source)| (rel.as_str(), source.as_str()))
            .collect();
        let project = Project::new(&files);
        let mut pipelines: Vec<String> = (0..MODULES).filter(|_| next(100) < 60).map(rel).collect();
        if pipelines.is_empty() {
            pipelines.push(rel(0));
        }
        if next(2) == 0 {
            pipelines.reverse();
        }
        let pipelines: Vec<&str> = pipelines.iter().map(String::as_str).collect();
        match assert_same_as_by_file(&project, &pipelines) {
            Some(_) => once += 1,
            None => by_file += 1,
        }
    }
    // Both walks are exercised.
    assert!(
        once >= 40 && by_file >= 10,
        "once {once}, by file {by_file}"
    );
}

/// The shared walk is not taken when a package shadows a pipeline file's own name: by file,
/// `a.py` importing `b` importing `a` reaches `a.py` itself, not the package `a/`.
#[test]
fn a_package_shadowing_a_pipeline_files_own_name_is_walked_by_file() {
    let project = Project::new(&[
        ("a.py", "import b\n"),
        ("b.py", "import a\n"),
        ("a/__init__.py", "import bad\n"),
        ("bad.py", "def f(:\n"),
        ("c.py", "import b\n"),
    ]);
    assert_eq!(assert_same_as_by_file(&project, &["a.py"]), None);
    assert_eq!(assert_same_as_by_file(&project, &["c.py", "a.py"]), None);
    assert!(assert_same_as_by_file(&project, &["c.py"]).is_some());
}

// ─── One pipeline file per directory (#1376) ─────────────────────────────────

/// `files` pipeline files, one per directory `job_<i>/pipeline.py`, each importing a name
/// from the one in the directory before it; every directory a package, or none.
fn chain_of_directories(files: usize, packages: bool) -> (Project, Vec<String>) {
    let project = Project::new(&[("job_0/pipeline.py", "def step_0():\n    return 0\n")]);
    for i in 1..files {
        let p = i - 1;
        project.write(
            &format!("job_{i}/pipeline.py"),
            &format!(
                "from job_{p}.pipeline import step_{p}\n\n\ndef step_{i}():\n    return step_{p}\n"
            ),
        );
    }
    if packages {
        for i in 0..files {
            project.write(&format!("job_{i}/__init__.py"), "");
        }
    }
    let names = (0..files).map(|i| format!("job_{i}/pipeline.py")).collect();
    (project, names)
}

/// [`validated`] by the walk [`ProjectCones::validate_imports`] picks, asking the file
/// system for every path as a load did before it listed a directory.
fn validated_asking_each_path(project: &Project, pipelines: &[&str]) -> Validated {
    ASK_EACH_PATH.with(|each| each.set(true));
    let (validated, _) = validated(project, pipelines, false);
    ASK_EACH_PATH.with(|each| each.set(false));
    validated
}

/// What a load of `pipelines` costs: the modules whose imports the shared walk read, the
/// modules parsed for their imports, and the questions to the file system.
fn work(project: &Project, pipelines: &[&str]) -> (usize, usize, usize) {
    let sources: Vec<(PathBuf, Rc<str>)> = pipelines
        .iter()
        .map(|rel| {
            let path = project.root.join(rel);
            (path.clone(), fs::read_to_string(&path).unwrap().into())
        })
        .collect();
    let mut cones = ProjectCones::new(
        &project.root,
        sources.iter().map(|(p, s)| (p.as_path(), s.clone())),
    );
    let parsed = crate::cone::IMPORTS_READ.with(std::cell::Cell::get);
    let errors = cones.validate_imports(&vec![Vec::new(); sources.len()]);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(!cones.walked_by_file.get());
    (
        cones.modules_walked.get(),
        crate::cone::IMPORTS_READ.with(std::cell::Cell::get) - parsed,
        cones.files.asked.get(),
    )
}

#[test]
fn a_chain_of_package_directories_is_walked_once_per_module() {
    // Every file inside a package searches the root alone, whichever directory it is in:
    // one walk for all of them, as for the files of one directory.
    for files in [10, 40, 160] {
        let (project, names) = chain_of_directories(files, true);
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_eq!(
            assert_same_as_by_file(&project, &names),
            Some(2 * files - 1),
            "{files} files"
        );
        let (_, parsed, asked) = work(&project, &names);
        assert_eq!(parsed, 2 * files - 1, "{files} files");
        assert!(asked <= 8 * files, "{files} files: asked {asked} times");
    }
}

#[test]
fn a_chain_of_plain_directories_reads_and_asks_once_per_module() {
    // Each directory is its own import path, searched before the root, so the walk from a
    // file comes to every module before it: the square of the files. What it does there
    // does not grow so: a module is parsed once, its file resolved once, and a directory
    // is listed once instead of being asked for each module of the chain.
    for files in [10, 40, 160] {
        let (project, names) = chain_of_directories(files, false);
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_same_as_by_file(&project, &names);
        let (walked, parsed, asked) = work(&project, &names);
        assert_eq!(walked, files * (files + 1) / 2, "{files} files");
        assert_eq!(parsed, 2 * files - 1, "{files} files");
        assert!(asked <= 8 * files, "{files} files: asked {asked} times");
    }
}

#[test]
fn a_listing_answers_as_asking_for_each_path_does() {
    let chain = |packages| {
        let (project, names) = chain_of_directories(12, packages);
        (project, names)
    };
    let check = |project: &Project, pipelines: &[&str]| {
        let (listed, _) = validated(project, pipelines, false);
        assert_eq!(
            listed,
            validated_asking_each_path(project, pipelines),
            "pipelines {pipelines:?}"
        );
        listed
    };
    for packages in [false, true] {
        let (project, names) = chain(packages);
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let (errors, _, probed) = check(&project, &names);
        assert!(errors.is_empty(), "{errors:?}");
        // Where a module of the chain was looked for in the directory of a file after it.
        let looked_for = project.root.join("job_7/job_2/__init__.py");
        assert_eq!(probed.contains(&looked_for), !packages);
    }
    // What a pipeline directory holds decides what a name is there: a module, a package, a
    // directory without `__init__.py`, an entry spelled in another case, a name that is not
    // ASCII (the listing does not answer for that directory).
    let project = Project::new(&[
        ("helpers.py", HELPER),
        ("shared/__init__.py", ""),
        ("shared/tools.py", HELPER),
        (
            "plain/p.py",
            "import helpers\nimport shared.tools\nimport other\n",
        ),
        ("shadow/p.py", "import helpers\nimport shared.tools\n"),
        ("shadow/helpers.py", HELPER),
        ("portion/p.py", "import shared.tools\nimport helpers\n"),
        ("portion/shared/extra.py", "X = 1\n"),
        ("cased/p.py", "import helpers\nimport shared.tools\n"),
        ("cased/Helpers.py", HELPER),
        ("cased/SHARED/__init__.py", ""),
        (
            "accent/p.py",
            "import helpers\nimport shared.tools\nimport kit\n",
        ),
        ("accent/donn\u{e9}es.txt", ""),
        // KELVIN SIGN: `kit.py` to a file system that folds case fully.
        ("accent/\u{212a}it.py", HELPER),
        ("kit.py", HELPER),
        ("other.py", "import helpers\n"),
    ]);
    for pipelines in [
        &["plain/p.py"][..],
        &["shadow/p.py"],
        &["portion/p.py"],
        &["cased/p.py"],
        &["accent/p.py"],
        &[
            "plain/p.py",
            "portion/p.py",
            "cased/p.py",
            "accent/p.py",
            "other.py",
        ],
        &["shadow/p.py", "plain/p.py"],
    ] {
        check(&project, pipelines);
    }
}

#[test]
fn files_in_packages_share_a_walk_and_answer_as_the_walk_by_file_does() {
    const BAD: &str = "def compute()\n    return 1\n";
    let project = Project::new(&[
        ("east/__init__.py", ""),
        ("east/p.py", "from west.q import f\nimport helpers\n"),
        ("west/__init__.py", ""),
        (
            "west/q.py",
            "from west import deep\nimport bad\n\n\ndef f():\n    return 1\n",
        ),
        ("west/deep/__init__.py", "from . import leaf\n"),
        ("west/deep/leaf.py", "import helpers\n"),
        (
            "west/deep/r.py",
            "from east.p import f\nfrom .leaf import X\n",
        ),
        ("top.py", "import east.p\nimport west.deep.r\n"),
        ("helpers.py", HELPER),
        ("bad.py", BAD),
    ]);
    let all = ["east/p.py", "west/q.py", "west/deep/r.py", "top.py"];
    // `west/q.py` as a pipeline file and as the module the others import, and so on: fewer
    // walks than a walk per directory makes.
    let walked = assert_same_as_by_file(&project, &all).expect("one walk");
    let per_directory: usize = all
        .iter()
        .map(|file| assert_same_as_by_file(&project, &[file]).expect("one walk"))
        .sum();
    assert!(walked < per_directory, "{walked} of {per_directory}");
    let mut reversed = all;
    reversed.reverse();
    assert!(assert_same_as_by_file(&project, &reversed).is_some());
    let found = broken(&project, &all);
    assert!(found.iter().all(Option::is_some), "{found:?}");
    // A module and a package of one name, both pipeline files: two files walked under one
    // name on one import path, so each is walked by file.
    let project = Project::new(&[
        ("a.py", "import b\n"),
        ("a/__init__.py", "import b\n"),
        ("b.py", "X = 1\n"),
    ]);
    assert_eq!(
        assert_same_as_by_file(&project, &["a.py", "a/__init__.py"]),
        None
    );
    assert!(assert_same_as_by_file(&project, &["a/__init__.py"]).is_some());
}

/// Whether a file's star imports reach a module that mentions barca: through the modules
/// the file's own import path finds, any number of star imports deep, and never through a
/// module that is not a project file (#1374).
#[test]
fn star_imports_reach_a_module_through_other_star_imports() {
    let project = Project::new(&[
        ("common.py", "from barca import asset\n"),
        ("middle.py", "from common import *\n"),
        ("plain.py", "VALUE = 1\n"),
        ("jobs/common.py", "VALUE = 2\n"),
        ("pkg/__init__.py", ""),
        ("pkg/shared.py", "import barca\n"),
        ("loop_a.py", "from loop_b import *\n"),
        ("loop_b.py", "from loop_a import *\n"),
    ]);
    let reach = |rel: &str, source: &str| {
        let files = [(project.root.join(rel), Rc::from(source))];
        star_imports_reach(&project.root, &files, |source| source.contains("barca"))[0]
    };
    assert!(reach("a.py", "from common import *\n"));
    assert!(reach("a.py", "from middle import *\n"));
    assert!(reach("a.py", "if X:\n    from middle import *\n"));
    assert!(reach("pkg/a.py", "from .shared import *\n"));
    assert!(reach("pkg/a.py", "from pkg.shared import *\n"));
    assert!(!reach("a.py", "from plain import *\n"));
    assert!(!reach(
        "a.py",
        "from os.path import *\nfrom nowhere import *\n"
    ));
    assert!(!reach("a.py", "from common import asset\nimport middle\n"));
    assert!(!reach("loop_a.py", "from loop_b import *\n"));
    assert!(!reach("a.py", "from plain import *\ndef f(:\n"));
    // A sibling shadows the root's module of that name, as in the worker, for the modules
    // the file reaches too.
    assert!(!reach("jobs/a.py", "from common import *\n"));
    assert!(!reach("jobs/a.py", "from middle import *\n"));
    assert!(reach("jobs/a.py", "from pkg.shared import *\n"));
}

/// A walk reads and scans each module once for the files that share an import path, however
/// many of them reach it and however the star imports are written; a module that is wanted is
/// not looked past, and a circle ends.
#[test]
fn star_imports_reach_scans_a_module_once() {
    let mut files: Vec<(String, String)> = vec![
        ("barca_names.py".into(), "from barca import asset\n".into()),
        ("past.py".into(), "VALUE = 1\n".into()),
        (
            "m0.py".into(),
            "from barca_names import *\nfrom past import *\n".into(),
        ),
        (
            "loop_a.py".into(),
            "from loop_b import *\nfrom m3 import *\n".into(),
        ),
        ("loop_b.py".into(), "from loop_a import *\n".into()),
        ("dead_a.py".into(), "from dead_b import *\n".into()),
        (
            "dead_b.py".into(),
            "from dead_a import *\nfrom os import *\n".into(),
        ),
    ];
    for n in 1..=3 {
        files.push((format!("m{n}.py"), format!("from m{} import *\n", n - 1)));
    }
    let on_disk: Vec<(&str, &str)> = files
        .iter()
        .map(|(f, s)| (f.as_str(), s.as_str()))
        .collect();
    let project = Project::new(&on_disk);
    let walked: Vec<(PathBuf, Rc<str>)> = [
        "from m3 import *\n",
        "from m3 import *\nfrom m1 import *\n",
        "import os; from m2 import *\n",
        "from loop_b import *\n",
        "from loop_a import *\n",
        "from dead_a import *\n",
        "from dead_b import *\n",
    ]
    .iter()
    .enumerate()
    .map(|(n, source)| {
        (
            project.root.join(format!("walked_{n}.py")),
            Rc::from(*source),
        )
    })
    .collect();
    let mut cones = ProjectCones::new(
        &project.root,
        walked
            .iter()
            .map(|(path, source)| (path.as_path(), source.clone())),
    );
    let wanted = |source: &str| source.contains("barca import");
    let reach: Vec<bool> = (0..walked.len())
        .map(|index| {
            let pipeline = cones.pipeline(index);
            let stars = pipeline.module.star_import_lines();
            stars
                .iter()
                .any(|star| pipeline.modules.star_reach(star, &wanted))
        })
        .collect();
    assert_eq!(reach, [true, true, true, true, true, false, false]);
    // m3, m2, m1, m0, barca_names, past (m0 is not wanted and both of its star imports are
    // followed), loop_b, loop_a, dead_a, dead_b: ten modules, each once. `os` is not one.
    assert_eq!(cones.pipeline(0).modules.star_reach_scanned.get(), 10);
    assert_eq!(
        star_imports_reach(&project.root, &walked, wanted),
        [true, true, true, true, true, false, false]
    );
}

/// A file a directory listing lacked and a later question found (it appeared in between):
/// of the two states the first is the one a load keeps, and it says the file was not there,
/// so the next comparison sees a change and the project is loaded again.
#[test]
fn a_path_a_listing_lacked_and_a_question_found_is_recorded_as_not_there() {
    const ONE: &str = "from barca import asset\n\n@asset\ndef step():\n    return 1\n";
    let p = Project::new(&[("a.py", ONE), ("d/helpers.py", "X = 1\n")]);
    let cones = ProjectCones::new(&p.root, [(p.root.join("a.py").as_path(), Rc::from(ONE))]);
    let path = p.root.join("d/helpers.py");
    let there = barca_model::file_state::FileState::of(&path);
    assert!(there.is_some());
    cones.files.absent.borrow_mut().push(path.clone());
    cones.files.seen.borrow_mut().insert(path.clone(), there);
    let states: Vec<bool> = cones
        .paths_probed()
        .into_iter()
        .filter(|(probed, _)| *probed == path)
        .map(|(_, state)| state.is_some())
        .collect();
    assert_eq!(states, [false, true]);
}
