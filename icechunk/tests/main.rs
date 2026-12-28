#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::expect_fun_call
)]

mod common;
mod test_attribution;
mod test_can_read_old_fixtures;
mod test_concurrency;
mod test_config_compliance;
mod test_distributed_writes;
#[cfg(all(feature = "fs", unix))]
mod test_filesystem_storage;
mod test_flaky_connections;
mod test_gc;
mod test_ic3;
mod test_ic3_detached;
mod test_ic3_diff;
mod test_ic3_gc;
mod test_ic3_merge;
mod test_ic3_merge_batch;
mod test_ic3_merge_batch_random;
mod test_ic3_merge_histories;
mod test_ic3_merge_indexes;
mod test_ic3_merge_model;
mod test_ic3_merge_moves;
mod test_ic3_moves;
mod test_ic3_rebase;
mod test_key_layout;
mod test_requester_pays;
#[cfg(feature = "shuttle")]
mod test_shuttle;
mod test_stats;
mod test_storage;
mod test_upgrade;
mod test_upgrade_histories;
mod test_virtual_refs;

/// `block_in_place` panics on a current-thread runtime, so this fails if
/// `tokio_test` drops its arguments.
#[icechunk_macros::tokio_test(flavor = "multi_thread")]
async fn tokio_test_passes_its_arguments_to_tokio() {
    tokio::task::block_in_place(|| {});
}
