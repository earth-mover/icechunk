# Security Policy

## Reporting a vulnerability

**Please don't report security issues in public.** Use only one of these private channels:

- [Open a private report on GitHub](https://github.com/earth-mover/icechunk/security/advisories/new) (preferred)
- Email <security@icechunk.io>

Please include, as far as you can:

- the Icechunk version, and whether you use the Python, Rust or JavaScript library
- the storage backend, if it matters
- steps or a script to reproduce the problem
- what an attacker could do with it

Remove real credentials and private data from anything you send.

If you aren't sure whether something is a security issue, report it privately anyway.

If you reported on GitHub and haven't heard back, email <security@icechunk.io>.

## Vulnerabilities in other projects

If the problem is in a dependency, such as Zarr, please report it to that project. Tell us privately as well if Icechunk needs to change.

If the problem is in a third-party Icechunk binding or implementation and you can't reach its maintainers, tell us and we'll try to help.

## Which versions get security fixes

We fix security issues in the latest release of each major version we still support. The [version policy](https://icechunk.io/en/stable/reference/version-policy/#support-window) explains how long that is.

Please report problems you find in any version, even one that no longer gets fixes: newer versions may have the same problem.

| Version | Security fixes |
|---------|----------------|
| 2.x | Yes, in a new 2.x release |
| 1.x | Yes, in a new 1.x release, until at least April 8, 2027 |
| 0.x | No |
| Pre-releases and nightly builds | Only in newer builds |

We don't backport fixes to earlier releases of a major version, so please upgrade to the latest one.

## What happens next

1. We look into the report and may contact you with questions.
2. If we confirm the problem, we prepare a fix in private.
3. We release the fix and publish a [security advisory](https://github.com/earth-mover/icechunk/security/advisories). It will credit you with discovery, unless you let us know that you prefer not to be named.

Please keep the issue private until the advisory is published, or until we agree on a disclosure date with you.

We don't offer bounties for security reports.
