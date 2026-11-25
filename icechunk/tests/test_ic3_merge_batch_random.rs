//! Random batches: `merge_batch` against the one-at-a-time merge.

use icechunk::{
    Repository,
    format::{Path, SnapshotId},
    ic3::merge::{
        batch::{BatchOutcome, MergeBatchOptions, SkipConflicting},
        resolver::Cause,
    },
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

use crate::{
    test_ic3::{add_array, chunk_bytes, group_meta, path, write_chunk},
    test_ic3_merge::{TestResult, commit, state},
    test_ic3_merge_histories::{
        Rng, Steps, history_config, random_tree_commit, seeds, tree_start,
    },
};

const BATCH_HISTORIES: u64 = 40;

/// A commit on a new branch at `b0`: random edits of the shared paths, or new nodes
/// under a group of its own. The branch stays at `b0` when the edits change nothing.
async fn random_source(
    repo: &Repository,
    b0: &SnapshotId,
    n: usize,
    rng: &mut Rng,
    counter: &mut usize,
) -> TestResult<(SnapshotId, String)> {
    let name = format!("t{n}");
    repo.create_branch(&name, b0).await?;
    if rng.below(100) < 60 {
        let id = commit(repo, &name, async |s| {
            let g = format!("/g/own{n}");
            s.add_group(path(&g), group_meta(&serde_json::json!({ "n": n }))).await?;
            for a in 0..1 + rng.below(3) {
                let p = format!("{g}/a{a}");
                add_array(s, &p, &[6, 6]).await?;
                for i in 0..rng.below(30) as u32 {
                    *counter += 1;
                    write_chunk(s, &p, &[i / 6, i % 6], chunk_bytes(*counter)).await?;
                }
            }
            Ok(())
        })
        .await?;
        Ok((id, format!("own group {n}")))
    } else {
        // the chunk columns of a lane must fit the arrays' 6 columns
        let lane = n as u64 % 3;
        let ops = random_tree_commit(repo, &name, lane, rng, counter).await?;
        Ok((repo.lookup_branch(&name).await?, ops.join("; ")))
    }
}

fn skipped_of(outcome: &BatchOutcome) -> Vec<(SnapshotId, Vec<(Path, Cause)>)> {
    outcome
        .skipped
        .iter()
        .map(|(id, conflicts)| {
            (id.clone(), conflicts.iter().map(|c| (c.path.clone(), c.cause)).collect())
        })
        .collect()
}

/// Merged and skipped sources.
async fn batch_history(seed: u64) -> TestResult<(usize, usize)> {
    let mut rng = Rng(seed);
    let mut steps = Steps::new("random_batches", seed);
    let mut counter = 0;
    let repo = tree_start(history_config(), &mut counter, true).await?;
    let b0 = repo.lookup_branch("main").await?;
    repo.create_branch("seq", &b0).await?;
    let mut n = 0;
    let (mut merged, mut skipped) = (0, 0);
    for round in 0..3 {
        let mut sources = Vec::new();
        for _ in 0..2 + rng.below(6) {
            let (id, what) = random_source(&repo, &b0, n, &mut rng, &mut counter).await?;
            if id == b0 {
                steps.push(round, format!("source {n}: no change ({what})"));
            } else {
                steps.push(round, format!("source {n}: {what}"));
                sources.push(id);
            }
            n += 1;
        }
        let grouped = repo
            .merge_batch(
                "main",
                &b0,
                &sources,
                &SkipConflicting,
                MergeBatchOptions::default(),
            )
            .await?;
        let one = repo
            .merge_batch_one_at_a_time(
                "seq",
                &b0,
                &sources,
                &SkipConflicting,
                MergeBatchOptions::default(),
            )
            .await?;
        steps.push(
            round,
            format!(
                "merged {} sources, skipped {:?}",
                one.merged.len(),
                skipped_of(&one)
            ),
        );
        assert_eq!(grouped.merged, one.merged, "seed {seed} round {round}");
        assert_eq!(skipped_of(&grouped), skipped_of(&one), "seed {seed} round {round}");
        assert_eq!(
            state(&repo, "main").await?,
            state(&repo, "seq").await?,
            "seed {seed} round {round}"
        );
        merged += one.merged.len();
        skipped += one.skipped.len();
    }
    steps.finish();
    Ok((merged, skipped))
}

#[tokio_test]
async fn random_batches() -> TestResult {
    let (mut merged, mut skipped) = (0, 0);
    for seed in seeds(BATCH_HISTORIES) {
        let (m, s) = batch_history(seed).await?;
        merged += m;
        skipped += s;
    }
    println!("merged {merged}, skipped {skipped}");
    assert!(merged > 0 && skipped > 0, "merged {merged}, skipped {skipped}");
    Ok(())
}
