---
pagefind: false
title: Cutting a Release
description: How a barca release is cut, what the release workflow builds and publishes, and where release notes are.
---

Merging to `main` publishes nothing. A release is published when a `v*` tag is pushed. This
page describes the steps as they were done for 0.17.0, 0.17.1 and 0.18.0.

## Version numbers

Barca is pre-1.0 and stays on `0.x.y`.

- **Minor** (`0.x.0`): a new area of functionality, new public surface, or a breaking change.
- **Patch** (`0.x.y`): fixes, performance work and refactors within what exists.

The version is written in several files that must agree. `scripts/check-version-sync.sh`
compares the three crate manifests, `pyproject.toml` and `python/barca/__init__.py`, and runs as
a pre-commit hook.

## Cutting a release

1. Branch `release/v<major>.<minor>.<patch>` off `main`. The `release/` prefix keeps the branch
   name from colliding with the tag.
2. Commit only the version bump. For 0.18.0 that was nine files:

   ```
   Cargo.lock
   README.md
   crates/barca-cli/Cargo.toml
   crates/barca-service/Cargo.toml
   crates/barca-server/Cargo.toml
   pyproject.toml
   python/barca/__init__.py
   site/src/content/docs/reference/server-api.md
   uv.lock
   ```

   `README.md` and `server-api.md` are there because they quote the version in example output.
3. Rename `## Pending` in `CHANGELOG.md` to `## <x.y.z> (<date>)` in the same commit. Open a
   pull request into `main` titled `release: v<x.y.z>`.
4. When CI passes, squash-merge and delete the branch.
5. Create an annotated tag `v<x.y.z>` on the merge commit and push it:

   ```bash
   git tag -a v0.18.0 -m "v0.18.0" <merge-commit>
   git push origin v0.18.0
   ```

   Pushing the tag publishes to PyPI. It cannot be undone: a version number on PyPI cannot be
   reused.

## What the release workflow does

`.github/examples/release.yml` runs on a `v*` tag:

1. **Restores or builds the web UI** in each build job: `ui/dist` comes from the cache CI's
   `build` job fills, keyed on a hash of `ui/` (`.github/workflows/ci-cache.yml` saves it on each push to `main`, and a tag's run reads `main`'s caches), or from
   `pnpm --dir ui install` and `build` on a miss. The UI's own tests ran in CI's full tier on
   the release pull request.
2. **Builds wheels** with maturin for two targets: Linux x86_64 (manylinux) and macOS arm64.
   Each wheel contains the `barca` binary and the Python package.
3. **Packages a standalone binary** for the same two targets as `barca-linux-x86_64.tar.gz` and
   `barca-macos-arm64.tar.gz`, after checking that the binary contains the web UI.
4. **Builds an sdist** (`barca-<version>.tar.gz`), which carries the built UI so a source build
   needs no Node.
5. **Creates the GitHub Release** with those five files. The body is the version's
   `## <version> (<date>)` section of `CHANGELOG.md`
   (`python3 scripts/changelog-section.py <version> --install`), followed by an install line. A
   `release-notes` job extracts it alongside the builds, and the GitHub release and the PyPI
   upload both wait on it, so a version with no section publishes nothing. A tag containing
   `rc`, `alpha`, `beta` or `dev` is marked as a pre-release.
6. **Publishes the wheels and the sdist to PyPI.** A `wait-pypi` job then polls PyPI until
   every Linux wheel is listed (the simple index is cached for up to 10 minutes after a
   publish), and four `verify-published-linux` jobs install the published wheel and the
   released binary in compiler-free containers once it is.
7. **Updates the docs site.** barca.sh is not deployed by this workflow: `.github/workflows/site.yml`
   deploys it whenever a commit on main changes `site/` or `CHANGELOG.md`, so the release PR's
   merge publishes the new Release Notes, and every merged docs change is live a few minutes
   after it merges. The same workflow uploads a preview of each pull request that changes the
   site and links it in a PR comment. It needs two repository secrets, `CLOUDFLARE_API_TOKEN`
   (a Cloudflare API token from the "Edit Cloudflare Workers" template) and
   `CLOUDFLARE_ACCOUNT_ID`; with either missing it warns, naming the secret, and deploys
   nothing; the run stays green.

There are no wheels for Windows, Linux arm64 or macOS x86_64. On those platforms `pip` builds
from the sdist, which needs a Rust toolchain.

The workflow also runs on a pull request that changes `release.yml`; it then builds everything,
checks that `CHANGELOG.md` has a section for the version in `pyproject.toml`, and skips the
release and the PyPI upload.

To redeploy the site by hand, run the Site workflow from the Actions tab, or run
`cd site && npm ci && npm run deploy` with the same two variables set, or after
`npx wrangler login`.

## Release notes and the changelog

Release notes are written in `CHANGELOG.md`, one bullet per change under `## Pending`, and the
release workflow publishes each version's section as its
[GitHub release](https://github.com/barca-orc/barca/releases). See
[Changelog](/contributing/changelog/). Commits follow the
[conventional commits](https://www.conventionalcommits.org/) form (`feat:`, `fix:`,
`refactor:`, `polish:`, `doc:`, `test:`, `perf:`, `remove:`).

On barca.sh, [Release Notes](/releases/) renders CHANGELOG.md and opens with a short
**Highlights** section written by hand in `site/src/content/docs/releases.mdx`: when you cut a
release, add two or three sentences for it there, in a user's words (what they can now do, and
anything breaking), and drop the oldest entry so three releases remain.

## Compatibility between releases

Before 1.0 a release may break the command line, with a minor bump and a "Breaking" line in
the release notes. The [CLI contract](/reference/cli-contract/) lists what is stable and what
is experimental, and the policy from 1.0 on.
