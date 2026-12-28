# Nightly Deprecation Check Failed

**Workflow:** {{WORKFLOW}}
**Run:** [{{RUN_ID}}]({{RUN_URL}})
**Date:** {{DATE}}

## Issue

The nightly check updated all dependencies to their newest compatible versions with `cargo update`. Then it ran two checks:

- **Deprecated APIs:** `{{DEPRECATED_OUTCOME}}`. A failure means that icechunk uses an API that a dependency deprecated.
- **AWS `BehaviorVersion`:** `{{BEHAVIOR_VERSION_OUTCOME}}`. A failure means that AWS released a `BehaviorVersion` that is newer than `behavior_version()` in `icechunk-s3`. Read the AWS release notes for the behavior change before you update the version.

## Output

```
{{OUTPUT}}
```

This issue was automatically generated from the nightly deprecation check.
