//! Which project file a Python module name refers to, for the dependency cone
//! ([`crate::cone`]).
//!
//! The answer has to be the file the worker's `import` loads, or the hash would track a file
//! Python never runs. So this mirrors `python/barca/_worker.py::load_module` and
//! `python/barca/_source_import.py`:
//!
//! - A pipeline file **inside a package** (every directory from the project root down to it has
//!   an `__init__.py`) is imported by its dotted name with only the **root** on the import
//!   path: `import helpers` is `<root>/helpers.py`, a sibling is `from .helpers import f` or
//!   `from pkg.helpers import f`.
//! - Other pipeline files use ordinary root/namespace module identities when possible,
//!   with **their own directory, then the root** on the import path. A sibling shadows a
//!   root module. Previous tasks' directories never remain implicit import paths.
//! - Actual conflicting project imports are refused before execution. Qualified names
//!   identify their source; ordinary installed/stdlib imports stay external.
//!
//! Within one path entry Python's own order applies: a package (`name/__init__.py`) before a
//! module (`name.py`), and a directory without `__init__.py` is a namespace package only when
//! no entry has a regular package or module of that name.
//!
//! Nothing is walked. A name is resolved the first time the cone asks for it, by probing the
//! few paths it could be; a file is read at most once per plan ([`SourceFiles`]), and a module
//! nobody imports is never opened. The one directory listed is a pipeline file's own, where it
//! is searched before the root: once, in place of a probe for each name ([`ImportPath::passes`]). The directories searched are the path entries above and the
//! packages under them, so the standard library, installed packages (wherever the virtualenv
//! sits) and anything outside those entries are never read.

use crate::cone::{self, Module, ModuleSource};
use barca_model::file_state::FileState;
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::rc::Rc;

/// The source of every project file read while planning, by path: each is read once, however
/// many pipelines import it.
#[derive(Default)]
struct SourceFiles {
    sources: RefCell<HashMap<PathBuf, Option<Rc<str>>>>,
    /// The state of each file read from disk, taken just before it was read; `None` where
    /// there was no regular file.
    seen: RefCell<HashMap<PathBuf, Option<FileState>>>,
    /// Modules by file and import name, so a helper that several import paths reach under the
    /// same name is parsed once per plan.
    modules: RefCell<HashMap<(PathBuf, String), Rc<Module>>>,
    /// Paths looked for through a listing of their directory and not there
    /// ([`SourceFiles::missing`]). Kept apart from `seen`, and so not keyed: a chain with a
    /// pipeline file per directory has one per pair of directories (#1376).
    absent: RefCell<Vec<PathBuf>>,
    /// Each module file with its symlinks resolved ([`SourceFiles::canonical`]).
    canonical: RefCell<HashMap<PathBuf, PathBuf>>,
    /// The entries of each directory listed ([`SourceFiles::listing`]).
    listings: RefCell<HashMap<PathBuf, Option<Rc<Listing>>>>,
    /// Files actually read from disk, in order.
    #[cfg(test)]
    read: RefCell<Vec<PathBuf>>,
    /// How many paths the file system was asked about: a file's state, a read, a
    /// directory, a `realpath`, a listing.
    #[cfg(test)]
    asked: std::cell::Cell<usize>,
}

#[cfg(test)]
thread_local! {
    /// Take no directory listing on this thread: every path is asked for, as before #1376.
    static ASK_EACH_PATH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The names in one directory, lower-cased, when every one of them is ASCII.
type Listing = std::collections::HashSet<String>;

/// Whether the directory listed is known to have no entry `name`. `false` is "ask the file
/// system", never "it is there": the listing answers for an ASCII name only, and compares
/// without case.
fn lacks(listing: &Listing, name: &str) -> bool {
    name.bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
        && !listing.contains(&name.to_ascii_lowercase())
}

impl SourceFiles {
    /// Record a file that is already in memory (a pipeline file), so importing it does not read
    /// it again.
    fn insert(&self, path: PathBuf, source: Rc<str>) {
        self.sources.borrow_mut().insert(path, Some(source));
    }

    /// The file's text; `None` when it does not exist or is not readable UTF-8.
    fn get(&self, path: &Path) -> Option<Rc<str>> {
        if let Some(known) = self.sources.borrow().get(path) {
            return known.clone();
        }
        self.ask();
        // Before the read: a write between the two shows as another state afterwards.
        self.seen
            .borrow_mut()
            .insert(path.to_path_buf(), FileState::of(path));
        let source: Option<Rc<str>> = std::fs::read_to_string(path).ok().map(Rc::from);
        #[cfg(test)]
        if source.is_some() {
            self.read.borrow_mut().push(path.to_path_buf());
        }
        self.sources
            .borrow_mut()
            .insert(path.to_path_buf(), source.clone());
        source
    }

    /// The module in the file at `path`, imported as `name`; `None` when there is no such file.
    fn module(&self, path: PathBuf, name: &str, is_package: bool) -> Option<Rc<Module>> {
        let source = self.get(&path)?;
        let module = self
            .modules
            .borrow_mut()
            .entry((path, name.to_string()))
            .or_insert_with(|| Rc::new(Module::new(name, source, is_package)))
            .clone();
        Some(module)
    }

    /// Count one question to the file system.
    fn ask(&self) {
        #[cfg(test)]
        self.asked.set(self.asked.get() + 1);
    }

    /// `file` with its symlinks resolved, asked once per file: the import check comes to a
    /// module once per import path that reaches it.
    fn canonical(&self, file: PathBuf) -> PathBuf {
        if let Some(known) = self.canonical.borrow().get(&file) {
            return known.clone();
        }
        self.ask();
        let canonical = file.canonicalize().unwrap_or_else(|_| file.clone());
        self.canonical.borrow_mut().insert(file, canonical.clone());
        canonical
    }

    /// The entries of `dir`, read once, for [`lacks`]: one listing instead of a question
    /// per name. With a pipeline file per directory, every directory is asked for every
    /// module the chain before it imports (#1376).
    ///
    /// `None` is "ask the file system". A file system may match a name to an entry spelled
    /// otherwise (letter case, Unicode normalization), so a listing answers only for a
    /// directory whose every entry is ASCII; any other, or one that cannot be listed, is
    /// asked path by path as before.
    fn listing(&self, dir: &Path) -> Option<Rc<Listing>> {
        #[cfg(test)]
        if ASK_EACH_PATH.with(std::cell::Cell::get) {
            return None;
        }
        if let Some(known) = self.listings.borrow().get(dir) {
            return known.clone();
        }
        self.ask();
        let listing = std::fs::read_dir(dir).ok().and_then(|entries| {
            entries
                .map(|entry| {
                    let name = entry.ok()?.file_name().into_string().ok()?;
                    name.is_ascii().then(|| name.to_ascii_lowercase())
                })
                .collect::<Option<Listing>>()
                .map(Rc::new)
        });
        self.listings
            .borrow_mut()
            .insert(dir.to_path_buf(), listing.clone());
        listing
    }

    /// Record that `path` was looked at and no file was there, as [`SourceFiles::get`]
    /// records one it asked for and did not find, for a path a listing of its directory
    /// answers for ([`lacks`]).
    fn missing(&self, path: PathBuf) {
        self.absent.borrow_mut().push(path);
    }
}

/// How the worker imports one pipeline file.
#[derive(Debug, PartialEq)]
pub(crate) struct PipelineLayout {
    /// The name the file is imported under: `pipelines.reconcile` inside a package, otherwise
    /// a name with no package (the file is loaded by path).
    pub module: String,
    /// The file is a package's `__init__.py`.
    pub is_package: bool,
    /// The directories its absolute imports are searched in, in order.
    pub path: Vec<PathBuf>,
}

impl PipelineLayout {
    #[cfg(test)]
    /// `file` and `root` (the project root, the worker's working directory) must both be
    /// canonical.
    pub fn of(file: &Path, root: &Path) -> Self {
        let dir = file.parent().unwrap_or(root);
        Self::in_dir(file, root, package_of(dir, root).as_deref())
    }

    /// As [`PipelineLayout::of`], given what [`package_of`] says about the file's directory.
    /// Fully packaged files search the root; namespace/loose files keep sibling-first
    /// imports while sharing their ordinary root-relative module identity.
    fn in_dir(file: &Path, root: &Path, dir_package: Option<&str>) -> Self {
        let stem = file.file_stem().unwrap_or_default().to_string_lossy();
        let is_init = stem == "__init__";
        let module = match dir_package {
            Some(package) if !is_init => Some(format!("{package}.{stem}")),
            Some(package) => Some(package.to_string()),
            _ => None,
        };
        if let Some(module) = module {
            return PipelineLayout {
                module,
                is_package: is_init,
                path: vec![root.to_path_buf()],
            };
        }
        let dir = file.parent().unwrap_or(root).to_path_buf();
        PipelineLayout {
            module: if file.strip_prefix(root).is_ok() {
                qualified_path(file, root)
            } else {
                stem.replace('.', "_")
            },
            is_package: is_init,
            path: if dir == root {
                vec![dir]
            } else {
                vec![dir, root.to_path_buf()]
            },
        }
    }
}

/// The dotted package name of `dir` when it is a package under the root: every directory from
/// the root down to it has an `__init__.py`. `None` for the root itself, a directory outside
/// it, or one at or below a directory without `__init__.py`.
fn package_of(dir: &Path, root: &Path) -> Option<String> {
    let relative = dir.strip_prefix(root).ok()?;
    let mut parts: Vec<String> = Vec::new();
    let mut current = root.to_path_buf();
    for component in relative.components() {
        current.push(component);
        if !current.join("__init__.py").is_file() {
            return None;
        }
        parts.push(component.as_os_str().to_string_lossy().into_owned());
    }
    (!parts.is_empty()).then(|| parts.join("."))
}

/// A pipeline file of the plan. Stems are used only to diagnose explicit node inputs
/// that would otherwise rely on an off-path fallback.
struct PipelineFile {
    /// Canonical, like everything this module compares paths with.
    path: PathBuf,
    dir: PathBuf,
    stem: String,
    source: Rc<str>,
}

/// What a dotted name is, on one import path.
#[derive(Clone)]
enum Found {
    /// A module, and for a package the directory its submodules are searched in.
    Module(Rc<Module>, Option<PathBuf>, PathBuf),
    /// A namespace package: directories without `__init__.py`, one per path entry.
    Namespace(Vec<PathBuf>),
    Missing,
}

/// The modules importable from the pipeline files that share one import path: the files of
/// one directory outside a package, and every file inside a package, whose path is the root
/// alone whichever directory it is in.
struct ImportPath {
    path: Vec<PathBuf>,
    /// The same path without its first directory, when it has more than one: what a name
    /// the first directory has nothing for is on this path ([`ImportPath::passes`]).
    rest: Option<Rc<ImportPath>>,
    /// Whether the first directory has nothing for each top-level name asked for.
    passed: RefCell<HashMap<String, bool>>,
    /// The entries of the first directory ([`SourceFiles::listing`]), asked for once.
    first: std::cell::OnceCell<Option<Rc<Listing>>>,
    /// The project root, for labels that do not depend on where the project lives.
    root: PathBuf,
    /// The plan's pipeline files by stem, each list ordered by directory.
    by_stem: Rc<HashMap<String, Vec<Rc<PipelineFile>>>>,
    files: Rc<SourceFiles>,
    found: RefCell<HashMap<String, Found>>,
    /// What a star import of each module binds ([`ImportPath::star_exports`]), read once for
    /// the files that share this path: a package's submodules are a directory listing and a
    /// lookup per barca name.
    star_exports: RefCell<HashMap<String, Option<crate::decorator_args::StarExports>>>,
    /// How many of those were read rather than answered from the map.
    #[cfg(test)]
    star_exports_read: std::cell::Cell<usize>,
    /// Whether a star import of each module reaches a module a walk wants
    /// ([`ImportPath::star_reach`]), answered once for the files that share this path.
    star_reach: RefCell<HashMap<String, bool>>,
    /// How many modules were scanned for those answers.
    #[cfg(test)]
    star_reach_scanned: std::cell::Cell<usize>,
}

impl ImportPath {
    /// What `name` is on the import path, by Python's rules; never a pipeline file reached by
    /// its stem (see [`ImportPath::module`]). Used for `name` itself and as the parent of
    /// `name.sub`.
    fn find(&self, name: &str) -> Found {
        if let Some(rest) = &self.rest
            && self.passes(name.split('.').next().unwrap_or(name))
        {
            return rest.find(name);
        }
        if let Some(found) = self.found.borrow().get(name) {
            return found.clone();
        }
        let found = match name.rsplit_once('.') {
            None => self.search(name, name, &self.path),
            Some((parent, leaf)) => match self.find(parent) {
                Found::Module(_, Some(dir), _) => self.search(name, leaf, &[dir]),
                Found::Namespace(dirs) => self.search(name, leaf, &dirs),
                _ => Found::Missing,
            },
        };
        self.found
            .borrow_mut()
            .insert(name.to_string(), found.clone());
        found
    }

    /// Whether the first directory of the path is known to have no package, module or
    /// namespace portion for the top-level name `top`, so that the name, and every name
    /// under it, is what the rest of the path makes it: one answer for the directories that
    /// share the rest (#1376). The two paths a search of the directory would have looked at
    /// are recorded as it would have recorded them.
    fn passes(&self, top: &str) -> bool {
        if let Some(known) = self.passed.borrow().get(top) {
            return *known;
        }
        let dir = &self.path[0];
        let module = format!("{top}.py");
        let listing = self.first.get_or_init(|| self.files.listing(dir));
        let passes = !top.is_empty()
            && listing
                .as_ref()
                .is_some_and(|listing| lacks(listing, top) && lacks(listing, &module));
        if passes {
            self.files.missing(dir.join(top).join("__init__.py"));
            self.files.missing(dir.join(module));
        }
        self.passed.borrow_mut().insert(top.to_string(), passes);
        passes
    }

    /// Python's path search for `leaf` (the last segment of `name`) in `dirs`.
    fn search(&self, name: &str, leaf: &str, dirs: &[PathBuf]) -> Found {
        if leaf.is_empty() {
            return Found::Missing;
        }
        let mut portions = Vec::new();
        for dir in dirs {
            let package_dir = dir.join(leaf);
            let init = package_dir.join("__init__.py");
            if let Some(module) = self.files.module(init.clone(), name, true) {
                return Found::Module(module, Some(package_dir), init);
            }
            let file = dir.join(format!("{leaf}.py"));
            if let Some(module) = self.files.module(file.clone(), name, false) {
                return Found::Module(module, None, file);
            }
            self.files.ask();
            if package_dir.is_dir() {
                portions.push(package_dir);
            }
        }
        if portions.is_empty() {
            Found::Missing
        } else {
            Found::Namespace(portions)
        }
    }

    /// What a star import of the module `name` binds, read once however many files of this
    /// path star-import it. The paths looked up stay in the source cache, so the files this
    /// graph was read from include them whichever file asked first.
    fn star_exports(&self, name: &str) -> Option<crate::decorator_args::StarExports> {
        if let Some(read) = self.star_exports.borrow().get(name) {
            return read.clone();
        }
        #[cfg(test)]
        self.star_exports_read.set(self.star_exports_read.get() + 1);
        let read = self.read_star_exports(name);
        self.star_exports
            .borrow_mut()
            .insert(name.to_string(), read.clone());
        read
    }

    fn read_star_exports(&self, name: &str) -> Option<crate::decorator_args::StarExports> {
        use crate::decorator_args::MayBind;
        let Found::Module(module, package_dir, path) = self.find(name) else {
            return None;
        };
        let label = |path: &Path| {
            let relative = path.strip_prefix(&self.root).unwrap_or(path);
            relative.to_string_lossy().replace('\\', "/")
        };
        let Some(mut exports) = module.star_exports() else {
            // A module that does not parse: the error names the syntax error. One that
            // parses and is not read: the error names what in it and the line.
            let syntax_error = module.syntax_error().map(ToString::to_string);
            let refused = match syntax_error {
                Some(_) => None,
                None => crate::decorator_args::star_refusal(&module.source),
            };
            if syntax_error.is_none() && refused.is_none() {
                return None;
            }
            return Some(crate::decorator_args::StarExports {
                file: label(&path),
                syntax_error,
                refused,
                ..Default::default()
            });
        };
        exports.file = label(&path);
        // A package's submodules are names of the package once they are imported, by this
        // file or any other, before or after the package's own statements ran: Python binds
        // `pkg.task` to the module `pkg/task.py`. Which of the two a star import finds is
        // not in the source, unless the package binds the name to something of its own
        // either way. The names barca exports (a decorator, a helper) are looked up through the
        // source cache, so that such a submodule appearing later is a change of the files
        // this graph was read from; any other name (an alias of one of them in the importing
        // file) is taken from the directory as it is now.
        if let Some(dir) = package_dir {
            let usual: Vec<&str> = crate::decorator_args::exported_names()
                .chain(["barca"])
                .collect();
            let mut submodules: Vec<(String, PathBuf)> = Vec::new();
            for &candidate in &usual {
                match self.find(&format!("{name}.{candidate}")) {
                    Found::Module(_, _, path) => submodules.push((candidate.to_string(), path)),
                    Found::Namespace(_) => {
                        submodules.push((candidate.to_string(), dir.join(candidate)))
                    }
                    Found::Missing => {}
                }
            }
            let mut listed: Vec<(String, PathBuf)> = std::fs::read_dir(&dir)
                .into_iter()
                .flatten()
                .flatten()
                .filter_map(|entry| {
                    let path = entry.path();
                    let submodule = match path.extension() {
                        Some(extension) => extension == "py",
                        None => path.is_dir(),
                    };
                    let stem = path.file_stem()?.to_str()?.to_string();
                    (submodule
                        && !stem.starts_with('_')
                        && !usual.contains(&stem.as_str())
                        && stem.chars().all(|c| c.is_alphanumeric() || c == '_')
                        && !stem.starts_with(|c: char| c.is_numeric()))
                    .then_some((stem, path))
                })
                .collect();
            listed.sort();
            submodules.extend(listed);
            for (candidate, submodule) in submodules {
                let bound_here = exports.barca.iter().any(|(n, _)| *n == candidate);
                if exports.names.contains(&candidate)
                    || exports.maybe.iter().any(|(n, _)| *n == candidate)
                    || (exports.literal_all && !bound_here)
                {
                    continue;
                }
                exports.barca.retain(|(n, _)| *n != candidate);
                exports
                    .maybe
                    .push((candidate, MayBind::Submodule(label(&submodule))));
            }
        }
        Some(exports)
    }

    /// Whether the module `name`, or a project module it reaches through what reads as a
    /// star import in it and in the modules after it, has a source `wanted` accepts
    /// ([`star_imports_reach`]). Everything looked at for one answer is answered for: a
    /// module of this path is read and scanned once, however many files and chains come to
    /// it, and modules that star-import each other in a circle end. A module that is wanted
    /// is not looked past.
    fn star_reach(&self, name: &str, wanted: &impl Fn(&str) -> bool) -> bool {
        if let Some(known) = self.star_reach.borrow().get(name) {
            return *known;
        }
        // The modules not answered for yet that `name` leads to, each with the ones found
        // to star-import it, and the ones that reach a wanted module at once.
        let mut names = vec![name.to_string()];
        let mut index: HashMap<String, usize> = HashMap::from([(name.to_string(), 0)]);
        let mut importers: Vec<Vec<usize>> = vec![Vec::new()];
        let mut reaching: Vec<usize> = Vec::new();
        let mut next = 0;
        while next < names.len() {
            let at = next;
            next += 1;
            let Some(module) = self.module(&names[at]) else {
                continue;
            };
            #[cfg(test)]
            self.star_reach_scanned
                .set(self.star_reach_scanned.get() + 1);
            if wanted(&module.source) {
                reaching.push(at);
                continue;
            }
            for star in module.star_import_lines() {
                if let Some(known) = self.star_reach.borrow().get(&star) {
                    if *known {
                        reaching.push(at);
                    }
                    continue;
                }
                let child = match index.get(&star) {
                    Some(child) => *child,
                    None => {
                        index.insert(star.clone(), names.len());
                        names.push(star);
                        importers.push(Vec::new());
                        names.len() - 1
                    }
                };
                importers[child].push(at);
            }
        }
        let mut reaches = vec![false; names.len()];
        while let Some(at) = reaching.pop() {
            if !std::mem::replace(&mut reaches[at], true) {
                reaching.extend(importers[at].iter().copied());
            }
        }
        let answer = reaches[0];
        self.star_reach
            .borrow_mut()
            .extend(names.into_iter().zip(reaches));
        answer
    }

    /// Pipeline files in directories other than `dir` whose stem is the top-level name
    /// `name`.
    fn pipelines_named<'a>(
        &'a self,
        name: &str,
        dir: &'a Path,
    ) -> impl Iterator<Item = &'a Rc<PipelineFile>> {
        let named = self.by_stem.get(name).map_or(&[][..], Vec::as_slice);
        named.iter().filter(move |p| p.dir != dir)
    }
}

/// Resolve only the ordinary Python import path. Another pipeline's directory
/// never becomes an implicit source merely because that worker ran it earlier.
impl ModuleSource for ImportPath {
    fn module(&self, name: &str) -> Option<Rc<Module>> {
        match self.find(name) {
            Found::Module(module, _, _) => Some(module),
            Found::Namespace(_) | Found::Missing => None,
        }
    }

    fn file_label(&self, name: &str) -> Option<String> {
        let Found::Module(_, _, path) = self.find(name) else {
            return None;
        };
        let relative = path.strip_prefix(&self.root).ok()?;
        Some(relative.to_string_lossy().replace('\\', "/"))
    }
}

// ─── Cones of a plan ─────────────────────────────────────────────────────────

/// Computes the dependency cones of one plan's pipeline files. Everything read or parsed for
/// one step is kept for the next.
pub(crate) struct ProjectCones {
    root: PathBuf,
    files: Rc<SourceFiles>,
    /// The plan's pipeline files, in the order given.
    pipelines: Vec<Rc<PipelineFile>>,
    /// The same files by stem, each list ordered by directory, then as given.
    by_stem: Rc<HashMap<String, Vec<Rc<PipelineFile>>>>,
    /// [`package_of`] each pipeline directory, asked once.
    packages: HashMap<PathBuf, Option<String>>,
    /// Pipeline files whose imports are searched in the same directories share an import
    /// path, and with it every helper module already resolved. Two `helpers.py` beside
    /// pipeline files in different plain directories never do.
    import_paths: HashMap<Vec<PathBuf>, Rc<ImportPath>>,
    /// For each pipeline file (canonical path), the first project module it imports, directly
    /// or through other project modules, that does not parse ([`ProjectCones::validate_imports`]).
    broken: std::collections::BTreeMap<PathBuf, BrokenImport>,
    /// How many modules [`ProjectCones::validate_imports_once`] read the imports of.
    #[cfg(test)]
    modules_walked: std::cell::Cell<usize>,
    /// [`ProjectCones::validate_imports`] walked file by file.
    #[cfg(test)]
    walked_by_file: std::cell::Cell<bool>,
}

/// A project module a pipeline file imports that does not parse (#550). The worker's import of
/// the pipeline file would fail, so no step of that file can run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BrokenImport {
    /// The module's file, relative to the project root when it is under it.
    pub file: String,
    /// The file whose `import` reaches it: the pipeline file or another project module.
    pub imported_by: String,
    pub problem: crate::syntax_problem::SyntaxProblem,
}

impl ProjectCones {
    /// `root` is the project root: the working directory of barca and of its workers.
    /// `pipeline_files` are the plan's files with their text, already read.
    pub fn new<'f>(
        root: &Path,
        pipeline_files: impl IntoIterator<Item = (&'f Path, Rc<str>)>,
    ) -> Self {
        let root = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
        let files = SourceFiles::default();
        // One `realpath` per directory rather than per file.
        let mut canonical_dirs: HashMap<PathBuf, PathBuf> = HashMap::new();
        let mut pipelines = Vec::new();
        for (path, source) in pipeline_files {
            let path = canonical_file(path, &mut canonical_dirs);
            files.insert(path.clone(), source.clone());
            pipelines.push(Rc::new(PipelineFile {
                dir: path.parent().unwrap_or(&root).to_path_buf(),
                stem: path
                    .file_stem()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned(),
                path,
                source,
            }));
        }
        let mut by_directory = pipelines.clone();
        by_directory.sort_by(|a, b| a.dir.cmp(&b.dir));
        let mut by_stem: HashMap<String, Vec<Rc<PipelineFile>>> = HashMap::new();
        for file in by_directory {
            by_stem.entry(file.stem.clone()).or_default().push(file);
        }
        ProjectCones {
            root,
            files: Rc::new(files),
            pipelines,
            by_stem: Rc::new(by_stem),
            packages: HashMap::new(),
            import_paths: HashMap::new(),
            broken: std::collections::BTreeMap::new(),
            #[cfg(test)]
            modules_walked: std::cell::Cell::new(0),
            #[cfg(test)]
            walked_by_file: std::cell::Cell::new(false),
        }
    }

    /// The `index`th pipeline file given to [`ProjectCones::new`], ready to hash the cones of
    /// its functions.
    pub fn pipeline(&mut self, index: usize) -> PipelineCones<'_> {
        let file = self.pipelines[index].clone();
        let package = self
            .packages
            .entry(file.dir.clone())
            .or_insert_with(|| package_of(&file.dir, &self.root));
        let layout = PipelineLayout::in_dir(&file.path, &self.root, package.as_deref());
        self.import_path(&layout.path);
        let modules = &*self.import_paths[&layout.path];
        PipelineCones {
            module: Module::new(layout.module, file.source.clone(), layout.is_package),
            dir: file.dir.clone(),
            modules,
        }
    }

    /// The modules importable through `path`, made once per path.
    fn import_path(&mut self, path: &[PathBuf]) -> Rc<ImportPath> {
        if let Some(known) = self.import_paths.get(path) {
            return known.clone();
        }
        let rest = (path.len() > 1).then(|| self.import_path(&path[1..]));
        let modules = Rc::new(ImportPath {
            path: path.to_vec(),
            rest,
            passed: RefCell::new(HashMap::new()),
            first: std::cell::OnceCell::new(),
            root: self.root.clone(),
            by_stem: self.by_stem.clone(),
            files: self.files.clone(),
            found: RefCell::new(HashMap::new()),
            star_exports: RefCell::new(HashMap::new()),
            #[cfg(test)]
            star_exports_read: std::cell::Cell::new(0),
            star_reach: RefCell::new(HashMap::new()),
            #[cfg(test)]
            star_reach_scanned: std::cell::Cell::new(0),
        });
        self.import_paths.insert(path.to_vec(), modules.clone());
        modules
    }

    /// Refuse source selections that a shared Python process cannot make
    /// consistently. External modules remain external: off-path stems alone
    /// provide no evidence that an ordinary installed/stdlib import is invalid.
    ///
    /// Each module is walked once for the files that share an import path
    /// ([`ProjectCones::validate_imports_once`]), so the work grows with the number of
    /// modules, not with files times the modules each one reaches (#1346). A project that walk
    /// cannot answer for is walked file by file ([`ProjectCones::validate_imports_by_file`]).
    pub(crate) fn validate_imports(
        &mut self,
        nodes: &[Vec<crate::extracted::ExtractedNode>],
    ) -> std::collections::BTreeMap<PathBuf, String> {
        match self.validate_imports_once(nodes) {
            Some(errors) => errors,
            None => {
                #[cfg(test)]
                self.walked_by_file.set(true);
                self.validate_imports_by_file(nodes)
            }
        }
    }

    /// [`ProjectCones::validate_imports`] for a project with no conflicting import: what
    /// [`ProjectCones::validate_imports_by_file`] returns and records for it, each module's
    /// imports resolved once per import path instead of once per file that reaches it.
    ///
    /// The files of one import path resolve every name alike, so the walk from a module finds
    /// the same imports whichever file it started from. What differs per file is only which
    /// module that does not parse its walk meets first, and that is the first one below the
    /// file's first import that reaches any: kept per module, read for each file.
    ///
    /// `None` when the answer may depend on the file the walk starts from, before anything is
    /// looked up that the walk by file would not look up:
    /// - a name bound to two files, or a file imported under two names: the errors name the
    ///   files in the order the walk by file met them;
    /// - a module that does not parse in a project with an import cycle: which one a file
    ///   meets first then depends on where its walk entered the cycle;
    /// - a module imported under a pipeline file's own name from another file: the walk from
    ///   that pipeline file skips it.
    fn validate_imports_once(
        &mut self,
        nodes: &[Vec<crate::extracted::ExtractedNode>],
    ) -> Option<std::collections::BTreeMap<PathBuf, String>> {
        let root = self.root.clone();
        let label = |file: &Path| {
            file.strip_prefix(&root)
                .unwrap_or(file)
                .to_string_lossy()
                .replace('\\', "/")
        };
        // The one file each name is bound to (`None`: no project module), and the one name
        // each file is imported under. A pipeline file starts with its own.
        let mut bindings: HashMap<String, Option<PathBuf>> = HashMap::new();
        let mut identities: HashMap<PathBuf, String> = self
            .pipelines
            .iter()
            .map(|file| (file.path.clone(), qualified_path(&file.path, &self.root)))
            .collect();
        // Per import path: the pipeline files on it by the name each is walked under. Two of
        // them under one name (`a.py` and `a/__init__.py`): which one a module importing that
        // name means depends on the file the walk starts from.
        type PathKey = Vec<PathBuf>;
        let mut own_names: HashMap<PathKey, HashMap<String, PathBuf>> = HashMap::new();
        for index in 0..self.pipelines.len() {
            let file = self.pipelines[index].path.clone();
            let pipeline = self.pipeline(index);
            let named = own_names.entry(pipeline.modules.path.clone()).or_default();
            if let Some(other) = named.insert(pipeline.module.name.clone(), file.clone())
                && other != file
            {
                return None;
            }
        }
        // Per import path: for each module walked, the first module below it that does not
        // parse; the modules being walked.
        #[derive(Default)]
        struct Walked {
            below: HashMap<String, Option<Rc<BrokenImport>>>,
            open: std::collections::HashSet<String>,
        }
        struct Frame {
            /// `None` for the pipeline file the walk starts from.
            name: Option<String>,
            file: PathBuf,
            /// The project modules it imports, in the order the walk by file reaches them.
            imports: Vec<(Rc<Module>, PathBuf)>,
            next: usize,
            first: Option<Rc<BrokenImport>>,
        }
        let mut walked: HashMap<PathKey, Walked> = HashMap::new();
        let (mut any_broken, mut any_cycle) = (false, false);
        let files = self.files.clone();
        let mut errors = std::collections::BTreeMap::new();
        let mut broken = std::collections::BTreeMap::new();
        #[cfg(test)]
        let mut modules_walked = 0;
        for (index, source_nodes) in nodes.iter().enumerate() {
            let source = self.pipelines[index].path.clone();
            let pipeline = self.pipeline(index);
            let key = pipeline.modules.path.clone();
            let own_names = &own_names[&key];
            let walked = walked.entry(key).or_default();
            // A module's imports, each resolved and checked against every import seen so far.
            let mut imports_of = |module: &Module| -> Option<Vec<(Rc<Module>, PathBuf)>> {
                #[cfg(test)]
                {
                    modules_walked += 1;
                }
                let mut imports = Vec::new();
                for name in module.import_modules() {
                    let selected = match pipeline.modules.find(name) {
                        Found::Module(module, _, file) => {
                            let file = files.canonical(file);
                            if identities
                                .entry(file.clone())
                                .or_insert_with(|| name.clone())
                                != name
                                || own_names.get(name).is_some_and(|own| *own != file)
                            {
                                return None;
                            }
                            imports.push((module, file.clone()));
                            Some(file)
                        }
                        _ => None,
                    };
                    match bindings.get(name) {
                        Some(bound) if *bound != selected => return None,
                        Some(_) => {}
                        None => {
                            bindings.insert(name.clone(), selected);
                        }
                    }
                }
                // The walk by file takes the last import first.
                imports.reverse();
                Some(imports)
            };
            let mut stack = vec![Frame {
                name: None,
                file: source.clone(),
                imports: imports_of(&pipeline.module)?,
                next: 0,
                first: None,
            }];
            let first = loop {
                let frame = stack.last_mut().expect("the pipeline file's frame");
                let Some((module, file)) = frame.imports.get(frame.next).cloned() else {
                    let done = stack.pop().expect("the frame just looked at");
                    let Some(name) = done.name else {
                        break done.first;
                    };
                    walked.open.remove(&name);
                    walked.below.insert(name, done.first.clone());
                    let importer = stack.last_mut().expect("a module has an importer");
                    if importer.first.is_none() {
                        importer.first = done.first;
                    }
                    continue;
                };
                frame.next += 1;
                let first = if let Some(below) = walked.below.get(&module.name) {
                    below.clone()
                } else if walked.open.contains(&module.name) {
                    // A module that imports itself (`from . import x` in a package's
                    // `__init__.py`) is skipped by either walk: not a cycle to enter.
                    any_cycle |= frame.name.as_deref() != Some(module.name.as_str());
                    None
                } else {
                    let imports = imports_of(&module)?;
                    match module.syntax_error() {
                        // Nothing is below it, and who imports it differs per importer.
                        Some(problem) => {
                            any_broken = true;
                            Some(Rc::new(BrokenImport {
                                file: label(&file),
                                imported_by: label(&frame.file),
                                problem: problem.clone(),
                            }))
                        }
                        None => {
                            walked.open.insert(module.name.clone());
                            stack.push(Frame {
                                name: Some(module.name.clone()),
                                file,
                                imports,
                                next: 0,
                                first: None,
                            });
                            continue;
                        }
                    }
                };
                if frame.first.is_none() {
                    frame.first = first;
                }
            };
            if any_broken && any_cycle {
                return None;
            }
            if let Some(first) = first {
                broken.insert(source.clone(), (*first).clone());
            }
            if let Some(error) =
                off_path_input(pipeline.modules, &pipeline.dir, &source, source_nodes)
            {
                errors.insert(source, error);
            }
        }
        #[cfg(test)]
        self.modules_walked.set(modules_walked);
        self.broken = broken;
        Some(errors)
    }

    /// [`ProjectCones::validate_imports`], walking from each pipeline file every module it
    /// reaches: the reference for what is refused and in which words, and the walk used when
    /// imports conflict.
    fn validate_imports_by_file(
        &mut self,
        nodes: &[Vec<crate::extracted::ExtractedNode>],
    ) -> std::collections::BTreeMap<PathBuf, String> {
        let mut errors = std::collections::BTreeMap::new();
        let mut broken = std::collections::BTreeMap::new();
        type ImportSites =
            std::collections::BTreeMap<Option<PathBuf>, std::collections::BTreeSet<PathBuf>>;
        let mut bindings: std::collections::BTreeMap<String, ImportSites> =
            std::collections::BTreeMap::new();
        type IdentitySites =
            std::collections::BTreeMap<String, std::collections::BTreeSet<PathBuf>>;
        let mut identities: std::collections::HashMap<PathBuf, IdentitySites> = self
            .pipelines
            .iter()
            .map(|file| {
                (
                    file.path.clone(),
                    std::collections::BTreeMap::from([(
                        qualified_path(&file.path, &self.root),
                        std::collections::BTreeSet::new(),
                    )]),
                )
            })
            .collect();
        for (index, source_nodes) in nodes.iter().enumerate() {
            let source = self.pipelines[index].path.clone();
            let pipeline = self.pipeline(index);
            let root = pipeline.modules.root.clone();
            let label = |file: &Path| {
                file.strip_prefix(&root)
                    .unwrap_or(file)
                    .to_string_lossy()
                    .replace('\\', "/")
            };
            // (module, its file, the file that imports it); the pipeline file has no importer.
            let mut pending = vec![(Rc::new(pipeline.module), source.clone(), None::<PathBuf>)];
            let mut visited = std::collections::HashSet::new();
            while let Some((module, module_file, importer)) = pending.pop() {
                if !visited.insert(module.name.clone()) {
                    continue;
                }
                let imports = module.import_modules().clone();
                if let Some(importer) = importer
                    && let Some(problem) = module.syntax_error()
                    && !broken.contains_key(&source)
                {
                    broken.insert(
                        source.clone(),
                        BrokenImport {
                            file: label(&module_file),
                            imported_by: label(&importer),
                            problem: problem.clone(),
                        },
                    );
                }
                for name in imports {
                    let (selected, imported) = match pipeline.modules.find(&name) {
                        Found::Module(module, _, file) => {
                            let file = pipeline.modules.files.canonical(file);
                            for (prior, prior_sources) in
                                identities.get(&file).into_iter().flatten()
                            {
                                if *prior != name {
                                    let error = format!(
                                        "project source '{}' has conflicting import identities '{prior}' and '{name}' from '{}'; use the explicit qualified import `from {} import <name>` so setup and pickle identity do not depend on worker history",
                                        file.display(),
                                        source.display(),
                                        qualified_path(&file, &pipeline.modules.root),
                                    );
                                    errors
                                        .entry(source.clone())
                                        .or_insert_with(|| error.clone());
                                    for prior_source in prior_sources {
                                        errors
                                            .entry(prior_source.clone())
                                            .or_insert_with(|| error.clone());
                                    }
                                }
                            }
                            identities
                                .entry(file.clone())
                                .or_default()
                                .entry(name.clone())
                                .or_default()
                                .insert(source.clone());
                            (Some(file.clone()), Some((module, file)))
                        }
                        _ => (None, None),
                    };
                    for (prior, prior_sources) in bindings.get(&name).into_iter().flatten() {
                        if *prior != selected {
                            let describe = |file: &Option<PathBuf>| {
                                file.as_ref()
                                    .map(|p| p.display().to_string())
                                    .unwrap_or_else(|| "external or unavailable module".into())
                            };
                            let project = selected
                                .as_ref()
                                .or(prior.as_ref())
                                .expect("different bindings include a project source");
                            let error = format!(
                                "project import '{name}' resolves to '{}' from '{}' and '{}' from '{}'; use explicit qualified imports for the project source (for example `from {} import <name>`) instead of sharing a history-dependent module name",
                                describe(prior),
                                prior_sources
                                    .first()
                                    .expect("an import binding has a source")
                                    .display(),
                                describe(&selected),
                                source.display(),
                                qualified_path(project, &pipeline.modules.root),
                            );
                            if prior.is_some() {
                                for prior_source in prior_sources {
                                    errors
                                        .entry(prior_source.clone())
                                        .or_insert_with(|| error.clone());
                                }
                            }
                            if selected.is_some() {
                                errors.entry(source.clone()).or_insert(error);
                            }
                        }
                    }
                    bindings
                        .entry(name)
                        .or_default()
                        .entry(selected)
                        .or_default()
                        .insert(source.clone());
                    if let Some((imported, file)) = imported {
                        pending.push((imported, file, Some(module_file.clone())));
                    }
                }
            }
            if let Some(error) =
                off_path_input(pipeline.modules, &pipeline.dir, &source, source_nodes)
            {
                errors.entry(source.clone()).or_insert(error);
            }
        }
        self.broken = broken;
        errors
    }

    /// The project module that does not parse that the `index`th pipeline file imports, if
    /// any. Known after [`ProjectCones::validate_imports`].
    pub(crate) fn broken_import(&self, index: usize) -> Option<&BrokenImport> {
        self.broken.get(&self.pipelines[index].path)
    }

    /// The files read from disk so far (pipeline files are given, not read).
    #[cfg(test)]
    fn files_read(&self) -> Vec<PathBuf> {
        self.files.read.borrow().clone()
    }

    /// Every path read from disk or looked for while loading, each with its state just
    /// before: `None` where there was no regular file. In no order, and a path can be here
    /// twice: asked for and looked for in a listing, which agree unless the directory
    /// changed in between. The paths a listing lacked come first, so of the two the one kept
    /// (the first) says the file was not there: a module resolved elsewhere because it was
    /// missing here is then seen to have changed, and the project is loaded again. The
    /// pipeline files are given, not read, and are not here.
    pub(crate) fn paths_probed(&self) -> Vec<(PathBuf, Option<FileState>)> {
        let seen = self.files.seen.borrow();
        let absent = self.files.absent.borrow();
        let mut paths = Vec::with_capacity(seen.len() + absent.len());
        paths.extend(absent.iter().map(|path| (path.clone(), None)));
        paths.extend(
            seen.iter()
                .map(|(path, state)| (path.clone(), state.clone())),
        );
        paths
    }
}

/// The error for the first input (or `partitions_from` source) of `nodes` whose import names
/// no module on the file's import path while a pipeline file in another directory has that
/// stem. Every such reference is looked up, the first or not.
fn off_path_input(
    modules: &ImportPath,
    dir: &Path,
    source: &Path,
    nodes: &[crate::extracted::ExtractedNode],
) -> Option<String> {
    let mut error = None;
    for node in nodes {
        for reference in node.inputs.iter().map(|input| &input.upstream).chain(
            node.partitions.values().filter_map(|p| match p {
                barca_model::model::PartitionSpec::DerivedFrom { source_ref } => Some(source_ref),
                _ => None,
            }),
        ) {
            if let barca_model::model::NodeRef::Imported { module, name } = reference
                && matches!(modules.find(module), Found::Missing | Found::Namespace(_))
                && let Some(file) = modules.pipelines_named(module, dir).next()
                && error.is_none()
            {
                error = Some(format!(
                    "input '{name}' in '{}' imports off-path project source '{}' as '{module}'; use an explicit qualified import: `from {} import {name}`",
                    source.display(),
                    file.path.display(),
                    qualified_path(&file.path, &modules.root),
                ));
            }
        }
    }
    error
}

fn qualified_path(file: &Path, root: &Path) -> String {
    let relative = file.strip_prefix(root).unwrap_or(file).with_extension("");
    let mut parts = relative
        .iter()
        .map(|part| part.to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    if parts.last().is_some_and(|part| part == "__init__") {
        parts.pop();
    }
    parts.join(".")
}

/// `path` with symlinks resolved, as the worker resolves it before importing.
fn canonical_file(path: &Path, canonical_dirs: &mut HashMap<PathBuf, PathBuf>) -> PathBuf {
    let is_symlink = path.symlink_metadata().is_ok_and(|m| m.is_symlink());
    let (Some(name), false) = (path.file_name(), is_symlink) else {
        return path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    };
    let dir = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    canonical_dirs
        .entry(dir.to_path_buf())
        .or_insert_with(|| dir.canonicalize().unwrap_or_else(|_| dir.to_path_buf()))
        .join(name)
}

/// For each of `files` (a project file with its text), whether what reads as a star import in
/// it reaches a project module whose source `wanted` accepts: the module it star-imports, or
/// one that module star-imports in turn, however far. Modules are found on the import path
/// the worker would use for the file, as a load finds them, and nothing is imported, run or
/// parsed: the star imports are the ones a scan of the text finds
/// ([`crate::cone::written_star_imports`]), a superset of the file's own, so a file is never
/// left out for a star import the scan and the parser read differently. A module that is not
/// a project file (installed, missing) ends the chain.
///
/// A walk asks this for a file that does not mention barca ([`crate::discover`]): `from
/// common import *` gives it barca's names when `common` has them (#1374). A project can have
/// hundreds of such files (settings modules), so each module is read, scanned and answered
/// for once for the files that share an import path ([`ImportPath::star_reach`]).
pub(crate) fn star_imports_reach(
    root: &Path,
    files: &[(PathBuf, Rc<str>)],
    wanted: impl Fn(&str) -> bool,
) -> Vec<bool> {
    let mut cones = ProjectCones::new(
        root,
        files
            .iter()
            .map(|(path, source)| (path.as_path(), source.clone())),
    );
    (0..files.len())
        .map(|index| {
            let pipeline = cones.pipeline(index);
            let stars = pipeline.module.star_import_lines();
            stars
                .iter()
                .any(|star| pipeline.modules.star_reach(star, &wanted))
        })
        .collect()
}

/// One pipeline file and the modules it can import.
pub(crate) struct PipelineCones<'a> {
    module: Module,
    /// The file's directory.
    dir: PathBuf,
    modules: &'a ImportPath,
}

impl PipelineCones<'_> {
    /// What a star import of a project module binds, through the worker's import path and
    /// shared source cache. `None` for a module that is not a project file or cannot be read.
    pub(crate) fn star_exports(
        &self,
        import: &ruff_python_ast::StmtImportFrom,
    ) -> Option<crate::decorator_args::StarExports> {
        self.modules
            .star_exports(&self.module.star_import_module(import)?)
    }

    /// How many star-imported modules were read for the files sharing this file's import
    /// path, rather than answered from what an earlier file's star import read.
    #[cfg(test)]
    fn star_exports_read(&self) -> usize {
        self.modules.star_exports_read.get()
    }

    #[cfg(test)]
    /// The cone hash of a top-level function of the file ([`cone::cone_hash`]).
    pub fn hash(&self, function_name: &str) -> String {
        cone::cone_hash(&self.module, function_name, self.modules)
    }

    /// [`Self::hash_and_parts`], and the environment variables the definitions of the cone
    /// read ([`crate::env_reads`]). `scanned` keeps each source's reads across the steps of a
    /// load, so a helper reached by many steps is parsed once.
    pub(crate) fn hash_parts_and_env_reads(
        &self,
        function_name: &str,
        scanned: &mut HashMap<Rc<str>, Rc<BTreeSet<String>>>,
    ) -> (String, Vec<(String, String)>, BTreeSet<String>) {
        let (hash, parts, sources) =
            cone::cone_hash_parts_and_sources(&self.module, function_name, self.modules);
        let mut reads = BTreeSet::new();
        for source in sources {
            let found = scanned
                .entry(source.clone())
                .or_insert_with(|| Rc::new(crate::env_reads::in_source(&source)));
            reads.extend(found.iter().cloned());
        }
        (hash, parts, reads)
    }
}

#[cfg(test)]
mod tests;
