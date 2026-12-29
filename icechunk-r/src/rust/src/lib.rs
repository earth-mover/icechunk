//! R bindings for the Icechunk Rust library.
//!
//! Every exported function is internal to the R package (prefixed `ic_`) and wrapped by the
//! R6 classes in `R/`. Functions never raise R errors themselves: they return either a value
//! or an `icechunk_rust_error` list (see `error.rs`) that the R side turns into a classed
//! condition.

use extendr_api::prelude::*;

mod callbacks;
mod error;
mod handle;
mod repository;
mod runtime;
mod session;
mod storage;
mod store;
#[cfg(feature = "test-hooks")]
mod test_hooks;

/// Version of the icechunk crate this package was built against.
/// @noRd
#[extendr]
fn ic_core_version() -> &'static str {
    env!("ICECHUNK_CRATE_VERSION")
}

// extendr_module! has no per-entry cfg, so the module is declared twice.
#[cfg(not(feature = "test-hooks"))]
extendr_module! {
    mod icechunk;
    use storage;
    use repository;
    use session;
    use store;
    use callbacks;
    use error;
    use runtime;
    fn ic_core_version;
}

#[cfg(feature = "test-hooks")]
extendr_module! {
    mod icechunk;
    use storage;
    use repository;
    use session;
    use store;
    use callbacks;
    use error;
    use runtime;
    use test_hooks;
    fn ic_core_version;
}
