# Contributing

The Icechunk project welcomes contributions from anyone. Including:

- Bug reports
- Feature requests
- Documentation PRs
- Bug Fixes
- New Features

For more details on how to contribute please see our contributing guide: <https://icechunk.io/en/latest/reference/contributing/> or the local copy in `icechunk-python/docs/docs/reference/contributing.md`

## The R package (experimental)

The R bindings in `icechunk-r/` are an experimental prototype; see `icechunk-r/README.md` for development. R CI (`.github/workflows/r-ci.yaml`) runs on pull requests only when they change `icechunk-r/`. Changes to the core crates run it on `main`, nightly and on demand. Its failures on `main` or nightly do not block core work: the maintainers of the R package (its owners in `.github/CODEOWNERS`) fix them, in the R package or with a separate pull request.

If you have questions or want to discuss a contribution, join us in the [Earthmover Community Slack](https://join.slack.com/t/earthmover-community/shared_invite/zt-2cwje92ir-xU3CfdG8BI~4CJOJy~sceQ).
