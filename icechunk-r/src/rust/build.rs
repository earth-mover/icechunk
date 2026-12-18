// Record the resolved icechunk crate version (from the Cargo.lock next to the manifest being
// built) for `icechunk_versions()`. A build against the in-repo crate (local/Cargo.toml, see
// tools/local-core.R) has no `source` in its lock file and is reported as "2.4.2 (local)".
fn main() {
    let dir = std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default();
    let lock_path = std::path::Path::new(&dir).join("Cargo.lock");
    println!("cargo:rerun-if-changed={}", lock_path.display());
    let lock = std::fs::read_to_string(&lock_path).unwrap_or_default();
    let version = lock
        .split("[[package]]")
        .find(|entry| entry.lines().any(|line| line == "name = \"icechunk\""))
        .and_then(|entry| {
            let field = |key: &str| {
                entry.lines().find_map(|line| {
                    line.strip_prefix(key).map(|v| v.trim_matches('"').to_string())
                })
            };
            let version = field("version = ")?;
            Some(match field("source = ") {
                Some(_) => version,
                None => format!("{version} (local)"),
            })
        })
        .unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=ICECHUNK_CRATE_VERSION={version}");
}
