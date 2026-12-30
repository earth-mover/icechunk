# How to release new versions

## Update version metadata files

All internal crates are versioned in lockstep with the JS package: bump every workspace crate and `icechunk-js/package.json` to the new version even if a given component had no changes since the last release, and update the matching `version = "..."` pins under `[workspace.dependencies]` in the top-level `Cargo.toml`. The current crates are `icechunk`, `icechunk-python`, `icechunk-types`, `icechunk-format`, `icechunk-storage`, `icechunk-s3`, `icechunk-arrow-object-store`, and `icechunk-macros`.

1. (Optional: Iff changes to core icechunk rust crate) Update `icechunk/Cargo.toml` by incrementing the version.
1. Update `icechunk-python/Cargo.toml` by incrementing the version.
1. Update the remaining workspace crates (`icechunk-types`, `icechunk-format`, `icechunk-storage`, `icechunk-s3`, `icechunk-arrow-object-store`, `icechunk-macros`) to the same version.
1. Update `icechunk-js/package.json` to the same version.
1. Update the version of the dependency on the core Rust Icechunk library in `icechunk-python/Cargo.toml`, ensuring that it is consistent with the latest version of the core icechunk rust crate. Update the other internal crate pins under `[workspace.dependencies]` in the top-level `Cargo.toml` to match.
1. Update the `Cargo.lock` file, by running `cargo check` from the top-level icechunk directory.
1. Document changes in `Changelog.md`. For a V1 support release, also copy the new section to `Changelog.md` on `main`, in release date order. The `stable` and `latest` docs show that one.
1. Commit all changes and make a PR.
1. Once CI passes on the PR merge it.

## (Optional) Issuing a icechunk rust library release

1. (Optional: Iff changes to core icechunk rust crate) Go to the [`publish rust library` github action](https://github.com/earth-mover/icechunk/actions/workflows/publish-rust-library.yml). Click `Run workflow`, select the branch (`main` for a normal release, `support/v1.x` for a V1 support release), and click the green `Run workflow` button to launch.

## Issuing an icechunk python release

1. Wait until any previous workflow completes. A new run cancels the one in progress, so release 2.x and 1.x one after the other.
1. Go to the [`Python CI and library release` github action](https://github.com/earth-mover/icechunk/actions/workflows/python-ci.yaml).
1. Check `Make a PyPI release`.
1. Uncheck `Use git-based version for nightly builds`.
1. Under `Branch to build/release (for manual builds only)` select the branch you want to release (`main` for a normal release, `support/v1.x` for a V1 support release). Where it asks which branch workflow you want to use the workflow from just use the one from `main`.
1. Click the green `Run workflow` button to launch.
1. After the previous point completes, [create a new release in GitHub](https://github.com/earth-mover/icechunk/releases/new). Ask it to create the tag, and generate the release notes. Once you hit release, this step will upload the new version to [PyPI](https://pypi.org/project/icechunk/), and notify the community slack of the new release. For a V1 support release, target `support/v1.x` and uncheck `Set as the latest release`.
1. Ask for the [conda-forge feedstock](https://github.com/conda-forge/icechunk-feedstock) update. The feedstock has no branch for 1.x, so skip this for a V1 support release.

   ```sh
   gh issue create -R conda-forge/icechunk-feedstock --title "@conda-forge-admin, please update version" --body ""
   ```

   An automated PR should appear in a few minutes. Check that it has the new version and build number 0, and merge it once CI passes. The new version will then appear on conda-forge.

## Issuing an icechunk JS release

The package is [`@earthmover/icechunk`](https://www.npmjs.com/package/@earthmover/icechunk) on npm.

1. Wait until any previous workflow completes.
1. Go to the [`JS CI` github action](https://github.com/earth-mover/icechunk/actions/workflows/js-ci.yaml).
1. Click `Run workflow` and select the branch to run the workflow from (you most likely want to use `main`).
1. Click the green `Run workflow` button to launch.
1. The workflow builds the native binaries for macOS, Windows, and Linux plus the browser (wasm-bindgen) build, tests each one, then publishes to npm.

The `publish` job only runs on a manual `workflow_dispatch`. Push and pull request runs build and test but never publish. Every manual run publishes to npm, so do not dispatch this workflow for any other reason.

The npm dist-tag comes from the version in `icechunk-js/package.json`:

| Version in `package.json` | npm dist-tag |
| --------------------------- | -------------- |
| `2.2.2` | `latest` |
| `2.3.0-alpha.0` | `alpha` |
| `2.3.0-rc.1` | `rc` |

## Publishing a security fix

Keep the problem private until the fixed version is released. Public commits, PRs and issues shouldn't describe it before then.

1. Work in a [draft security advisory](https://github.com/earth-mover/icechunk/security/advisories).
1. Fill in the severity, the workaround if there is one, the reporter's credit, and the affected and fixed versions of each affected package: `icechunk` on PyPI, `@earthmover/icechunk` on npm, and the crates on crates.io. If a version line we no longer support is also affected, say so, for example "There is no fixed 0.x release". If the fix is only partial, say what isn't covered.
1. Request a CVE from the advisory page. GitHub reviews the request, so do it before the release.
1. Prepare the fix in the advisory's temporary private fork. CI doesn't run there, so run the tests locally. If 1.x is affected and still [supported](SECURITY.md#which-versions-get-security-fixes), prepare a fix for `support/v1.x` too.
1. Add the fix to `Changelog.md`, with a link to the advisory.
1. Get ready to release: the fix is public as soon as you merge it.
1. Merge from the advisory page. This merges all open PRs of the private fork at once, and only one of them can target `main`. The merge queue and the required checks of `main` block the merge, so let admins bypass them, and undo that right after the merge:

   ```sh
   gh api -X DELETE repos/earth-mover/icechunk/branches/main/protection/enforce_admins
   # merge from the advisory page, then:
   gh api -X POST repos/earth-mover/icechunk/branches/main/protection/enforce_admins
   ```

1. Check that each branch has the fix, and that CI passes on the merge commits. It didn't run before.
1. Release all affected packages, following the sections above. The generated GitHub release notes don't mention the fix, so add it by hand.
1. Publish the advisory as soon as all its fixed versions are available. This deletes the private fork. Dependabot and `npm audit` users get alerts once GitHub has reviewed the advisory.
1. If a Rust crate is affected, open a PR to the [RustSec advisory database](https://github.com/rustsec/advisory-db), which `cargo audit` and `cargo deny` use.

## Understanding the Python CI workflow options

The [`Python CI and library release` workflow](https://github.com/earth-mover/icechunk/actions/workflows/python-ci.yaml) has three inputs that control what gets built and where it goes:

| Input | Purpose |
| ------- | --------- |
| `pypi_release` | If checked, uploads wheels to PyPI |
| `use_git_version` | If checked, generates version from git tags (e.g., `2.0.0-alpha.0-dev123+gabc1234`). If unchecked, uses version from `Cargo.toml` |
| `branch` | Which branch to build (`main` or `support/v1.x`) |

### Where wheels are uploaded

| Trigger | Destination |
| --------- | ------------- |
| Scheduled (cron) | Scientific Python nightly only |
| Manual with `pypi_release: false` | Scientific Python nightly only |
| Manual with `pypi_release: true` | PyPI and Scientific Python nightly |

Note: Any manual `workflow_dispatch` trigger will upload to the Scientific Python nightly server, regardless of other settings.

### Common scenarios

**Standard release to PyPI** (e.g., `2.0.0`):

- `pypi_release`: ✅ checked
- `use_git_version`: ❌ unchecked (uses `Cargo.toml` version)

**Alpha/pre-release to PyPI** (e.g., `2.0.0-alpha.0`):

- Same as standard release - just ensure `Cargo.toml` has the alpha version
- `pypi_release`: ✅ checked
- `use_git_version`: ❌ unchecked

**Dev build to PyPI** (e.g., `2.0.0-alpha.0-dev123+gabc1234`):

- `pypi_release`: ✅ checked
- `use_git_version`: ✅ checked
