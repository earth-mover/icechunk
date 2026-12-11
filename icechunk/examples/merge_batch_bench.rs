//! Times `Repository::merge_batch` on an ingest-shaped workload: every batch merges
//! `sources` detached snapshots into `main`, each adding its own group of new arrays
//! of virtual chunk refs. Prints the wall time and the storage traffic of each merge.

use std::{fmt, sync::Arc, time::Instant};

use bytes::Bytes;
use clap::Parser;
use icechunk::{
    Repository, RepositoryConfig, Storage,
    config::Ic3Config,
    format::{
        ChunkIndices, Path, SnapshotId,
        format_constants::SpecVersionBin,
        manifest::{ChunkPayload, VirtualChunkLocation, VirtualChunkRef},
        snapshot::ArrayShape,
    },
    ic3::merge::batch::{AbortOnConflict, MergeBatchOptions},
    new_in_memory_storage,
    storage::{
        S3Credentials, S3Options, S3StaticCredentials, latency::LatencyStorage,
        metering::MeteringStorage, new_s3_storage,
    },
};

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const REF_LENGTH: u64 = 1_000;

#[derive(Parser, Debug)]
#[command(about)]
struct Args {
    /// Detached snapshots merged per batch
    #[arg(default_value_t = 20)]
    sources: u32,

    /// New arrays each source adds
    #[arg(default_value_t = 150)]
    arrays_per_source: u32,

    /// Virtual refs each source sets, spread evenly over its arrays
    #[arg(default_value_t = 2_500_000)]
    refs_per_source: u32,

    /// Batches merged, one after the other
    #[arg(default_value_t = 2)]
    batches: u32,

    /// `memory`, `local:<prefix>` (the `just contup` S3 service) or
    /// `s3://<bucket>/<prefix>` (region and credentials from the environment)
    #[arg(long, default_value = "memory", value_parser = parse_location)]
    storage: Location,

    /// Delay added to every storage request, reads and writes alike
    #[arg(long, default_value_t = 0)]
    latency_ms: u64,
}

#[derive(Debug, Clone)]
enum Location {
    Memory,
    Local { prefix: String },
    S3 { bucket: String, prefix: String },
}

fn parse_location(s: &str) -> Result<Location, String> {
    let non_empty = |prefix: &str| {
        let prefix = prefix.trim_matches('/');
        if prefix.is_empty() {
            Err(format!("{s}: the prefix can't be empty"))
        } else {
            Ok(prefix.to_string())
        }
    };
    if s == "memory" {
        Ok(Location::Memory)
    } else if let Some(prefix) = s.strip_prefix("local:") {
        Ok(Location::Local { prefix: non_empty(prefix)? })
    } else if let Some(rest) = s.strip_prefix("s3://") {
        let (bucket, prefix) = rest
            .split_once('/')
            .ok_or_else(|| format!("{s}: no prefix after the bucket"))?;
        if bucket.is_empty() {
            return Err(format!("{s}: no bucket"));
        }
        Ok(Location::S3 { bucket: bucket.to_string(), prefix: non_empty(prefix)? })
    } else {
        Err(format!("{s}: expected memory, local:<prefix> or s3://<bucket>/<prefix>"))
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Location::Memory => write!(f, "memory"),
            Location::Local { prefix } => write!(f, "local:{prefix}"),
            Location::S3 { bucket, prefix } => write!(f, "s3://{bucket}/{prefix}"),
        }
    }
}

type DynStorage = Arc<dyn Storage + Send + Sync>;

/// The storage at `location`, refusing one that already holds a repository.
async fn storage_at(location: &Location) -> BenchResult<DynStorage> {
    let storage = match location {
        Location::Memory => new_in_memory_storage().await?,
        Location::Local { prefix } => new_s3_storage(
            S3Options::default()
                .with_region("us-east-1")
                .with_endpoint_url("http://localhost:4200")
                .with_allow_http(true)
                .with_force_path_style(true),
            "testbucket".to_string(),
            Some(prefix.clone()),
            Some(S3Credentials::Static(S3StaticCredentials {
                access_key_id: "test1234".to_string(),
                secret_access_key: "test1234".to_string(),
                session_token: None,
                expires_after: None,
            })),
            Vec::new(),
            Vec::new(),
            None,
        )?,
        Location::S3 { bucket, prefix } => new_s3_storage(
            S3Options::default(),
            bucket.clone(),
            Some(prefix.clone()),
            Some(S3Credentials::FromEnv),
            Vec::new(),
            Vec::new(),
            None,
        )?,
    };
    if Repository::exists(Arc::clone(&storage), None).await? {
        return Err(format!("{location} already holds a repository").into());
    }
    Ok(storage)
}

fn path(p: &str) -> BenchResult<Path> {
    Ok(Path::new(p)?)
}

fn group_meta() -> BenchResult<Bytes> {
    Ok(serde_json::to_vec(&serde_json::json!({
        "zarr_format": 3, "node_type": "group", "attributes": {}
    }))?
    .into())
}

fn array_meta(len: u32) -> BenchResult<Bytes> {
    Ok(serde_json::to_vec(&serde_json::json!({
        "zarr_format": 3, "node_type": "array", "shape": [len], "data_type": "int32",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
    }))?
    .into())
}

/// A detached snapshot on `base` adding `/data/{name}` with `arrays` arrays of
/// `refs_per_array` virtual refs each.
async fn source(
    repo: &Repository,
    base: &SnapshotId,
    name: &str,
    arrays: u32,
    refs_per_array: u32,
) -> BenchResult<SnapshotId> {
    let mut session = repo.detached_session(base).await?;
    let group = format!("/data/{name}");
    session.add_group(path(&group)?, group_meta()?).await?;
    for a in 0..arrays {
        let array = path(&format!("{group}/a{a}"))?;
        let shape = ArrayShape::new([(u64::from(refs_per_array), refs_per_array)])
            .ok_or("an array shape")?;
        session
            .add_array(array.clone(), shape, None, array_meta(refs_per_array)?)
            .await?;
        let location =
            VirtualChunkLocation::from_url(&format!("s3://bench/{name}/a{a}"))?;
        for i in 0..refs_per_array {
            let payload = ChunkPayload::Virtual(VirtualChunkRef {
                location: location.clone(),
                offset: u64::from(i) * REF_LENGTH,
                length: REF_LENGTH,
                checksum: None,
            });
            session
                .set_chunk_ref(array.clone(), ChunkIndices(vec![i]), Some(payload))
                .await?;
        }
    }
    Ok(session.write_detached(name, None).await?)
}

#[tokio::main]
async fn main() -> BenchResult {
    let args = Args::parse();
    if args.arrays_per_source == 0 || args.refs_per_source < args.arrays_per_source {
        return Err("every array needs at least one ref".into());
    }
    let refs_per_array = args.refs_per_source / args.arrays_per_source;

    let backend = storage_at(&args.storage).await?;
    let backend: DynStorage = if args.latency_ms > 0 {
        Arc::new(LatencyStorage::new(backend, args.latency_ms, args.latency_ms))
    } else {
        backend
    };
    let storage = Arc::new(MeteringStorage::new(backend));
    let config = RepositoryConfig {
        ic3: Some(Ic3Config::default()),
        ..RepositoryConfig::default()
    };
    let dyn_storage: DynStorage = Arc::clone(&storage) as _;
    println!(
        "storage {}, latency {} ms, sources {}, arrays_per_source {}, \
         refs_per_source {}, batches {}",
        args.storage,
        args.latency_ms,
        args.sources,
        args.arrays_per_source,
        args.refs_per_source,
        args.batches
    );
    let repo = Repository::create(Arc::clone(&dyn_storage))
        .spec_version(SpecVersionBin::V3)
        .config(config.clone())
        .execute()
        .await?;

    let mut setup = repo.writable_session("main").await?;
    setup.add_group(path("/data")?, group_meta()?).await?;
    let b0 = setup.commit("setup").execute().await?;

    for b in 0..args.batches {
        let mut ids = Vec::new();
        for s in 0..args.sources {
            let name = format!("b{b}s{s}");
            ids.push(
                source(&repo, &b0, &name, args.arrays_per_source, refs_per_array).await?,
            );
        }

        // the merger is another process than the writers: nothing in its caches
        let merger = Repository::open(Arc::clone(&dyn_storage))
            .config(config.clone())
            .execute()
            .await?;
        storage.reset();
        let start = Instant::now();
        let outcome = merger
            .merge_batch(
                "main",
                &b0,
                &ids,
                &AbortOnConflict,
                MergeBatchOptions::default(),
            )
            .await?;
        let seconds = start.elapsed().as_secs_f64();
        if outcome.tip.is_none() || outcome.merged != ids {
            return Err(format!("batch {b} did not merge every source").into());
        }

        println!("batch {b}: {seconds:.3} s");
        for (op, stats) in storage.snapshot().per_op {
            println!(
                "  {op:<28} requests {:>8}  read {:>14}  written {:>14}",
                stats.requests, stats.bytes_read, stats.bytes_written
            );
        }
    }
    Ok(())
}
