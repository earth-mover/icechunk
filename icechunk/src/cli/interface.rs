//! CLI command definitions and handlers.

use crate::format::{SnapshotId, snapshot::SnapshotInfo};
use crate::inspect::snapshot_json;
use crate::repository::VersionInfo;
use chrono::Local;
use clap::{Args, Parser, Subcommand};
use dialoguer::{Input, Select};
use futures::stream::StreamExt as _;
use serde_yaml_ng;
use std::collections::HashMap;
use std::fs::{File, create_dir_all};
use std::io::{Write, stdout};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context as _, Result};

use crate::migrations::v2_to_v3::{
    CheckScope, CleanupOptions, CleanupReport, UpgradeOptions, UpgradeOutcome,
    UpgradeReport, cleanup::delete_icechunk_2_files, finish_upgrade, migrate_2_to_3,
};
use crate::repository::RepositoryErrorKind;

use crate::storage::{
    new_azure_blob_storage, new_gcs_storage, new_local_filesystem_storage,
    new_tigris_storage,
};
use crate::{Repository, RepositoryConfig, Storage, new_s3_storage};

use crate::cli::config::{CliConfig, RepositoryAlias, RepositoryDefinition};
use crate::config::{AzureCredentials, GcsCredentials, S3Credentials, S3Options};
use dirs::config_dir;

use super::config::{AzureRepoLocation, RepoLocation};

#[derive(Debug, Parser)]
#[command()]
pub struct IcechunkCLI {
    #[command(subcommand)]
    cmd: Command,
}

impl IcechunkCLI {
    /// Whether the command logs through Icechunk's tracing: the upgrade and the
    /// cleanup, which send their logs to a file while they show a progress display.
    pub fn logs_through_icechunk(&self) -> bool {
        matches!(
            self.cmd,
            Command::Repo(RepoCommand::Upgrade(_) | RepoCommand::DeleteIcechunk2Files(_))
        )
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    #[command(subcommand, about = "Manage configuration")]
    Config(ConfigCommand),
    #[command(subcommand, about = "Manage repositories")]
    Repo(RepoCommand),
    #[command(name = "ancestry", about = "Show ancestry of a branch, tag or snapshot")]
    Ancestry(AncestryArgs),
    #[command(name = "inspect", about = "Show details of a snapshot as JSON")]
    Inspect(InspectArgs),
    #[command(
        name = "diff",
        about = "Show changes from a branch, tag or snapshot to one of its descendants",
        long_about = concat!(
            "Show changes from a branch, tag or snapshot to one of its descendants.\n",
            "`from` must be an ancestor of `to`.\n\n",
            "Each line starts with a status letter:\n",
            "  A  added group or array\n",
            "  D  deleted group or array\n",
            "  M  group or array with updated metadata\n",
            "  U  array with updated chunks\n",
            "  R  moved group or array\n\n",
            "A path can have more than one line, e.g. a new array with chunks\n",
            "shows both `A` and `U`."
        )
    )]
    Diff(DiffArgs),
    #[command(subcommand, about = "Manage branches")]
    Branch(BranchCommand),
    #[command(subcommand, about = "Manage tags")]
    Tag(TagCommand),
}

#[derive(Debug, Subcommand)]
enum RepoCommand {
    #[command(name = "create", about = "Create a repository")]
    Create(CreateCommand),
    #[command(
        name = "upgrade",
        about = "Upgrade an Icechunk 2 repository to Icechunk 3",
        long_about = concat!(
            "Upgrade an Icechunk 2 repository to Icechunk 3.\n\n",
            "The snapshots are converted while the repository stays in use. Then the\n",
            "repository is switched to Icechunk 3, and Icechunk 2.x clients can't open it\n",
            "any more. The command can be interrupted and run again: it converts only what\n",
            "is new. It also finishes an upgrade that stopped during the switch.\n\n",
            "The Icechunk 2 files are kept. Delete them with\n",
            "`icechunk repo delete-icechunk-2-files` when no Icechunk 2 client uses the\n",
            "repository."
        )
    )]
    Upgrade(UpgradeArgs),
    #[command(
        name = "delete-icechunk-2-files",
        about = "Delete the Icechunk 2 files of a repository upgraded to Icechunk 3"
    )]
    DeleteIcechunk2Files(DeleteIcechunk2FilesArgs),
}

#[derive(Debug, Args)]
struct AncestryArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
    #[arg(
        name = "reference",
        default_value = "main",
        help = "Branch, tag, or snapshot id to show ancestry for"
    )]
    reference: String,
    #[arg(short = 'n', default_value_t = 10, help = "Number of snapshots to list")]
    n: usize,
}

#[derive(Debug, Args)]
struct InspectArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
    #[arg(
        name = "reference",
        default_value = "main",
        help = "Branch, tag, or snapshot id to inspect"
    )]
    reference: String,
}

#[derive(Debug, Args)]
struct DiffArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
    #[arg(
        name = "from",
        help = "Branch, tag, or snapshot id to diff from; must be an ancestor of `to`"
    )]
    from: String,
    #[arg(name = "to", help = "Branch, tag, or snapshot id to diff to")]
    to: String,
}

#[derive(Debug, Subcommand)]
enum BranchCommand {
    #[command(name = "list", about = "List branches")]
    List(BranchListArgs),
    #[command(name = "create", about = "Create branch")]
    Create(BranchCreateArgs),
    #[command(name = "delete", about = "Delete branch")]
    Delete(BranchDeleteArgs),
}

#[derive(Debug, Args)]
struct BranchListArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
}

#[derive(Debug, Args)]
struct BranchCreateArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
    #[arg(name = "branch", help = "Name of the branch to create")]
    branch: String,
    #[arg(name = "from", help = "Branch, tag, or snapshot id to create the branch from")]
    from: String,
}

#[derive(Debug, Args)]
struct BranchDeleteArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
    #[arg(name = "branch", help = "Name of the branch to delete")]
    branch: String,
}

#[derive(Debug, Subcommand)]
enum TagCommand {
    #[command(name = "list", about = "List tags")]
    List(TagListArgs),
    #[command(name = "create", about = "Create tag")]
    Create(TagCreateArgs),
    #[command(name = "delete", about = "Delete tag")]
    Delete(TagDeleteArgs),
}

#[derive(Debug, Args)]
struct TagListArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
}

#[derive(Debug, Args)]
struct TagCreateArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
    #[arg(name = "tag", help = "Name of the tag to create")]
    tag: String,
    #[arg(name = "target", help = "Branch, tag, or snapshot id to create the tag for")]
    target: String,
}

#[derive(Debug, Args)]
struct TagDeleteArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
    #[arg(name = "tag", help = "Name of the tag to delete")]
    tag: String,
}

#[derive(Debug, Subcommand)]
enum ConfigCommand {
    #[command(name = "init", about = "Interactively create a new config file.")]
    Init(InitCommand),
    #[command(
        name = "add",
        about = concat!(
            "Interactively add a repository to the config. ",
            "Config is created if it doesn't exist."
        )
    )]
    Add(AddCommand),
    #[command(name = "list", about = "Print the current config.")]
    List,
}

#[derive(Debug, Args)]
struct CreateCommand {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum CheckArg {
    /// Every branch and tag tip
    Tips,
    /// Every snapshot
    All,
    /// No check
    None,
}

impl From<CheckArg> for CheckScope {
    fn from(check: CheckArg) -> Self {
        match check {
            CheckArg::Tips => CheckScope::Tips,
            CheckArg::All => CheckScope::All,
            CheckArg::None => CheckScope::None,
        }
    }
}

#[derive(Debug, Args)]
struct UpgradeArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
    #[arg(long, help = "Report what would be converted and write nothing")]
    dry_run: bool,
    #[arg(
        long,
        help = "Convert the snapshots and stop: the repository stays Icechunk 2"
    )]
    no_switch: bool,
    #[arg(
        long,
        value_enum,
        default_value_t = CheckArg::Tips,
        help = "Converted snapshots to compare with their Icechunk 2 form before the switch"
    )]
    check: CheckArg,
    #[arg(
        long,
        help = "Delete the snapshots an earlier run converted and convert them again. Never while another upgrade of the repository runs"
    )]
    discard_converted: bool,
    #[arg(
        long,
        help = "No other process writes to the repository; needed to switch on storage without conditional writes"
    )]
    no_other_writers: bool,
    #[arg(
        long,
        value_name = "PATH",
        help = "File for the logs of the upgrade, always used when given [default while the progress display is shown: icechunk-upgrade-<time>.log]"
    )]
    log_file: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct DeleteIcechunk2FilesArgs {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
    #[arg(long, help = "Report the objects and bytes per directory and delete nothing")]
    dry_run: bool,
    #[arg(
        long,
        value_name = "PATH",
        help = "File for the logs of the cleanup, always used when given [default while the progress display is shown: icechunk-cleanup-<time>.log]"
    )]
    log_file: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct InitCommand {
    #[arg(
        short = 'f',
        long = "force",
        help = "Overwrite existing config",
        default_value = "false"
    )]
    force: bool,
}

#[derive(Debug, Args)]
struct AddCommand {
    #[arg(name = "alias", help = "Alias of the repository in the config")]
    repo: RepositoryAlias,
}

const CONFIG_DIR: &str = "icechunk";
const CONFIG_NAME: &str = "cli-config.yaml";

fn config_path() -> Result<PathBuf, anyhow::Error> {
    let mut path =
        config_dir().ok_or(anyhow::anyhow!("Config file path cannot be found"))?;
    path.push(CONFIG_DIR);
    path.push(CONFIG_NAME);
    Ok(path)
}

fn load_config() -> Result<CliConfig> {
    let path = config_path()?;
    let file = File::open(path).context("Failed to open config")?;
    let deserialized: CliConfig =
        serde_yaml_ng::from_reader(file).context("Failed to parse config")?;
    Ok(deserialized)
}

fn write_config(config: &CliConfig) -> Result<(), anyhow::Error> {
    let path = config_path()?;
    create_dir_all(path.parent().ok_or(anyhow::anyhow!("No parent directory"))?)
        .context("Failed to create config directory")?;
    let file = File::create(path).context("Failed to create config file")?;
    serde_yaml_ng::to_writer(file, &config).context("Failed to write config to file")?;
    Ok(())
}

async fn get_storage(
    repository_definition: &RepositoryDefinition,
) -> Result<Arc<dyn Storage + Send + Sync>> {
    match repository_definition {
        RepositoryDefinition::LocalFileSystem { path, .. } => {
            let storage = new_local_filesystem_storage(path)
                .await
                .context(format!("Failed to create storage at {path:?}"))?;
            Ok(storage)
        }
        RepositoryDefinition::S3 {
            location, object_store_config, credentials, ..
        } => {
            let storage = new_s3_storage(
                object_store_config.clone(),
                location.bucket.clone(),
                location.prefix.clone(),
                Some(credentials.clone()),
                Vec::new(),
                Vec::new(),
                None, // auto-detect key layout
            )
            .context("Failed to create S3 storage")?;
            Ok(storage)
        }
        RepositoryDefinition::Tigris {
            location,
            object_store_config,
            credentials,
            ..
        } => {
            let storage = new_tigris_storage(
                object_store_config.clone(),
                location.bucket.clone(),
                location.prefix.clone(),
                Some(credentials.clone()),
                false,
                Vec::new(),
                Vec::new(),
                None, // auto-detect key layout
            )
            .context("Failed to create Tigris storage")?;
            Ok(storage)
        }
        RepositoryDefinition::GCS {
            location, object_store_config, credentials, ..
        } => {
            let storage = new_gcs_storage(
                location.bucket.clone(),
                location.prefix.clone(),
                Some(credentials.clone()),
                Some(object_store_config.clone()),
                Vec::new(),
                Vec::new(),
            )
            .context("Failed to create GCS storage")?;
            Ok(storage)
        }
        RepositoryDefinition::Azure {
            location,
            object_store_config,
            credentials,
            ..
        } => {
            let storage = new_azure_blob_storage(
                location.account.clone(),
                location.container.clone(),
                location.prefix.clone(),
                Some(credentials.clone()),
                Some(object_store_config.clone()),
            )
            .await
            .context("Failed to create Azure storage")?;
            Ok(storage)
        }
    }
}

async fn open_repository(
    repo_alias: &RepositoryAlias,
    config: &CliConfig,
) -> Result<Repository> {
    let repo = config
        .repos
        .get(repo_alias)
        .context(format!("Repository {repo_alias:?} not found in config"))?;
    let storage = get_storage(repo).await?;
    let config = repo.get_config().clone();

    let repository = Repository::open(storage)
        .config(config)
        .execute()
        .await
        .context(format!("Failed to open repository {repo_alias:?}"))?;

    Ok(repository)
}

async fn parse_reference(repository: &Repository, reference: &str) -> Result<SnapshotId> {
    if let Ok(snapshot_id) = SnapshotId::try_from(reference) {
        return Ok(snapshot_id);
    }
    if let Ok(snapshot_id) = repository.lookup_branch(reference).await {
        return Ok(snapshot_id);
    }
    if let Ok(snapshot_id) = repository.lookup_tag(reference).await {
        return Ok(snapshot_id);
    }
    Err(anyhow::anyhow!("`{reference}` is not a valid snapshot id, branch, or tag"))
}

async fn repo_create(init_cmd: &CreateCommand, config: &CliConfig) -> Result<()> {
    let repo =
        config.repos.get(&init_cmd.repo).context("Repository not found in config")?;
    let storage = get_storage(repo).await?;

    let config = repo.get_config().clone();

    Repository::create(storage)
        .config(config)
        .execute()
        .await
        .context(format!("Failed to create repository {:?}", init_cmd.repo))?;

    println!("✅ Created repository {:?}", init_cmd.repo);

    Ok(())
}

fn upgrade_options(args: &UpgradeArgs) -> UpgradeOptions {
    let mut options = UpgradeOptions::new(args.dry_run);
    options.switch = !args.no_switch;
    options.check = args.check.into();
    options.discard_converted = args.discard_converted;
    options.no_other_writers = args.no_other_writers;
    options.log_file = args.log_file.clone();
    options
}

/// Upgrades the repository of `alias`. A repository whose switch stopped half way
/// can't be opened: the upgrade is finished from its storage.
async fn repo_upgrade(
    alias: &RepositoryAlias,
    config: &CliConfig,
    options: UpgradeOptions,
    mut writer: impl Write,
) -> Result<UpgradeReport> {
    let definition = config
        .repos
        .get(alias)
        .context(format!("Repository {alias:?} not found in config"))?;
    let storage = get_storage(definition).await?;
    let repo_config = definition.get_config().clone();

    let opened = Repository::open(Arc::clone(&storage))
        .config(repo_config.clone())
        .execute()
        .await;
    let upgraded = match opened {
        Ok(repository) => migrate_2_to_3(repository, options).await,
        Err(err) if matches!(err.kind, RepositoryErrorKind::UpgradeUnfinished) => {
            finish_upgrade(storage, Some(repo_config), options).await
        }
        Err(err) => {
            return Err(err).context(format!("Failed to open repository {alias:?}"));
        }
    };
    // no context: the upgrade's message already says what happened, what state the
    // repository is in and what to do
    let report = upgraded.map_err(anyhow::Error::new)?;

    let RepositoryAlias(name) = alias;
    match report.outcome {
        UpgradeOutcome::DryRun => writeln!(
            writer,
            "Dry run of {name}: {} snapshots to convert, {} already converted, {} stale; {} chunk refs and {} bytes of manifests to read. Nothing was written.",
            report.snapshots_pending,
            report.snapshots_already_converted,
            report.snapshots_stale,
            report.refs_to_read,
            report.manifest_bytes_to_read,
        )?,
        UpgradeOutcome::Converted => writeln!(
            writer,
            "✅ Converted {} snapshots of {name}. It is still an Icechunk 2 repository: run `icechunk repo upgrade {name}` to switch it to Icechunk 3.",
            report.snapshots_converted,
        )?,
        UpgradeOutcome::Switched => writeln!(
            writer,
            "✅ Upgraded {name} to Icechunk 3. The Icechunk 2 files were kept: delete them with `icechunk repo delete-icechunk-2-files {name}` when no Icechunk 2 client uses the repository.",
        )?,
    }
    Ok(report)
}

async fn repo_delete_icechunk_2_files(
    args: &DeleteIcechunk2FilesArgs,
    config: &CliConfig,
    writer: impl Write,
) -> Result<CleanupReport> {
    let repository = open_repository(&args.repo, config).await?;
    let mut options = CleanupOptions::new(args.dry_run);
    options.log_file = args.log_file.clone();
    let report = delete_icechunk_2_files(&repository, options)
        .await
        .map_err(anyhow::Error::new)?;
    let RepositoryAlias(name) = &args.repo;
    write_cleanup_report(&report, name, writer)?;
    Ok(report)
}

/// Fails when deletes failed: the exit status of an incomplete cleanup is not 0.
fn write_cleanup_report(
    report: &CleanupReport,
    name: &str,
    mut writer: impl Write,
) -> Result<()> {
    let verb = if report.dry_run { "Would delete" } else { "Deleted" };
    for directory in &report.directories {
        let failed = if directory.failed > 0 {
            format!(", {} failed", directory.failed)
        } else {
            String::new()
        };
        writeln!(
            writer,
            "{verb} {} objects ({} bytes) in {}{failed}",
            directory.objects, directory.bytes, directory.directory
        )?;
    }
    let failed: u64 = report.directories.iter().map(|d| d.failed).sum();
    if report.dry_run {
        writeln!(writer, "Nothing was deleted.")?;
    } else if failed > 0 {
        anyhow::bail!(
            "{failed} deletes failed. The Icechunk 3 repository is not affected. Run `icechunk repo delete-icechunk-2-files {name}` again to delete the rest."
        );
    } else {
        writeln!(writer, "✅ Deleted the Icechunk 2 files of {name}.")?;
    }
    Ok(())
}

/// The warning for a log file this binary can't write.
fn log_file_warning(log_file: Option<&std::path::Path>) -> Option<String> {
    let path = log_file.filter(|_| cfg!(not(feature = "logs")))?;
    Some(format!(
        "⚠️ No log file is written to {}: this icechunk binary was built without the `logs` feature",
        path.display()
    ))
}

/// What `run_cli` shows for an error: the whole chain, so that the cause of a
/// failed open, which says what to do, reaches the user.
fn displayed_error(e: &anyhow::Error) -> anyhow::Error {
    let mut text = String::new();
    let mut previous = String::new();
    for link in e.chain() {
        let message = link.to_string();
        // the source of an Icechunk error is its kind, whose text it already shows
        if !previous.is_empty() && previous.contains(&message) {
            continue;
        }
        if !text.is_empty() {
            text.push_str(": ");
        }
        text.push_str(&message);
        previous = message;
    }
    anyhow::anyhow!("❌ {text}")
}

async fn list_branches(
    args: &BranchListArgs,
    config: &CliConfig,
    mut writer: impl Write,
) -> Result<()> {
    let repository = open_repository(&args.repo, config).await?;
    let branches = repository.list_branches().await.context("Failed to list branches")?;
    for branch in branches {
        let snapshot = repository.lookup_branch(branch.as_str()).await?;
        writeln!(writer, "{snapshot}  {branch}")?;
    }
    Ok(())
}

async fn create_branch(args: &BranchCreateArgs, config: &CliConfig) -> Result<()> {
    let repository = open_repository(&args.repo, config).await?;
    let from_snapshot = parse_reference(&repository, &args.from).await?;
    repository.create_branch(&args.branch, &from_snapshot).await.context(format!(
        "Failed to create branch {:?} from {:?}",
        args.branch, args.from
    ))?;

    println!(
        "✅ Created branch {:?} from {:?} in repository {:?}",
        args.branch, args.from, args.repo
    );

    Ok(())
}

async fn delete_branch(args: &BranchDeleteArgs, config: &CliConfig) -> Result<()> {
    let repository = open_repository(&args.repo, config).await?;

    repository
        .delete_branch(&args.branch)
        .await
        .context(format!("Failed to delete branch {:?}", args.branch))?;

    println!("✅ Deleted branch {:?} in repository {:?}", args.branch, args.repo);

    Ok(())
}

async fn list_tags(
    args: &TagListArgs,
    config: &CliConfig,
    mut writer: impl Write,
) -> Result<()> {
    let repository = open_repository(&args.repo, config).await?;
    let tags = repository.list_tags().await.context("Failed to list tags")?;
    for tag in tags {
        let snapshot = repository.lookup_tag(tag.as_str()).await?;
        writeln!(writer, "{snapshot}  {tag}")?;
    }
    Ok(())
}

async fn create_tag(args: &TagCreateArgs, config: &CliConfig) -> Result<()> {
    let repository = open_repository(&args.repo, config).await?;
    let target_snapshot = parse_reference(&repository, &args.target).await?;

    repository
        .create_tag(&args.tag, &target_snapshot)
        .await
        .context(format!("Failed to create tag {:?} from {:?}", args.tag, args.target))?;

    println!(
        "✅ Created tag {:?} for {:?} in repository {:?}",
        args.tag, target_snapshot, args.repo
    );

    Ok(())
}

async fn delete_tag(args: &TagDeleteArgs, config: &CliConfig) -> Result<()> {
    let repository = open_repository(&args.repo, config).await?;

    repository
        .delete_tag(&args.tag)
        .await
        .context(format!("Failed to delete tag {:?}", args.tag))?;

    println!("✅ Deleted tag {:?} in repository {:?}", args.tag, args.repo);

    Ok(())
}

fn show_snapshot(
    mut writer: impl Write,
    snapshot: SnapshotInfo,
    with_meta: bool,
) -> Result<()> {
    writeln!(writer, "Snapshot: {}", snapshot.id)?;
    writeln!(
        writer,
        "Date: {}",
        snapshot.flushed_at.with_timezone(&Local).format("%B %d %Y  %H:%M:%S")
    )?;
    if with_meta && !snapshot.metadata.is_empty() {
        writeln!(writer, "Metadata:")?;
        for (key, value) in snapshot.metadata {
            writeln!(writer, "  {key}: {value}")?;
        }
    }
    if !snapshot.message.is_empty() {
        writeln!(writer, "\n  {}", snapshot.message)?;
    }
    Ok(())
}

async fn ancestry(
    args: &AncestryArgs,
    config: &CliConfig,
    mut writer: impl Write,
) -> Result<()> {
    let repository = open_repository(&args.repo, config).await?;
    let snapshot = parse_reference(&repository, &args.reference).await?;
    let mut ancestry = Box::pin(
        repository.ancestry(&VersionInfo::SnapshotId(snapshot)).await?.take(args.n),
    );
    while let Some(snapshot) = ancestry.next().await {
        show_snapshot(&mut writer, snapshot.context("Failed to get snapshot")?, false)?;
        writeln!(writer)?;
    }
    Ok(())
}

async fn inspect(
    args: &InspectArgs,
    config: &CliConfig,
    mut writer: impl Write,
) -> Result<()> {
    let repository = open_repository(&args.repo, config).await?;
    let snapshot = parse_reference(&repository, &args.reference).await?;
    let json = snapshot_json(repository.asset_manager(), &snapshot, false, true)
        .await
        .context(format!("Failed to inspect snapshot {snapshot}"))?;
    writeln!(writer, "{json}")?;
    Ok(())
}

async fn diff(args: &DiffArgs, config: &CliConfig, mut writer: impl Write) -> Result<()> {
    let repository = open_repository(&args.repo, config).await?;
    let from = parse_reference(&repository, &args.from).await?;
    let to = parse_reference(&repository, &args.to).await?;
    let diff = repository
        .diff(&VersionInfo::SnapshotId(from), &VersionInfo::SnapshotId(to))
        .await
        .context(format!("Failed to diff {:?} and {:?}", args.from, args.to))?;

    for path in diff.new_groups.iter().chain(&diff.new_arrays) {
        writeln!(writer, "A  {path}")?;
    }
    for path in diff.deleted_groups.iter().chain(&diff.deleted_arrays) {
        writeln!(writer, "D  {path}")?;
    }
    for path in diff.updated_groups.iter().chain(&diff.updated_arrays) {
        writeln!(writer, "M  {path}")?;
    }
    for (path, chunks) in &diff.updated_chunks {
        let noun = if chunks.len() == 1 { "chunk" } else { "chunks" };
        writeln!(writer, "U  {path}  ({} {noun})", chunks.len())?;
    }
    for moved in &diff.moved_nodes {
        writeln!(writer, "R  {} -> {}", moved.from, moved.to)?;
    }
    Ok(())
}

async fn config_add(add_cmd: &AddCommand, config: &CliConfig) -> Result<CliConfig> {
    if config.repos.contains_key(&add_cmd.repo) {
        return Err(anyhow::anyhow!("Repository {:?} already exists", add_cmd.repo));
    }

    let alias = add_cmd.repo.clone();
    let new_config = add_repo_to_config(&alias, config)?;

    Ok(new_config)
}

async fn config_init(init_cmd: &InitCommand, config: &CliConfig) -> Result<CliConfig> {
    if !config.repos.is_empty() && !init_cmd.force {
        return Err(anyhow::anyhow!(
            "Config already exists and contains repositories. Use --force to overwrite."
        ));
    }

    let alias: String = Input::new()
        .with_prompt("Enter alias")
        .interact()
        .context("Failed to get alias")?;

    let repo = add_repo_to_config(&RepositoryAlias(alias), &CliConfig::default())?;

    Ok(repo)
}

fn add_repo_to_config(
    repo_alias: &RepositoryAlias,
    config: &CliConfig,
) -> Result<CliConfig> {
    let repo_types = vec!["Local", "S3", "Tigris", "GCS", "Azure"];

    let repo_type = Select::new()
        .with_prompt("Select repository type")
        .items(&repo_types)
        .default(0)
        .interact()
        .context("Failed to select repository type")?;

    let repo = match repo_types[repo_type] {
        "Local" => {
            let path: String = Input::new()
                .with_prompt("Enter path")
                .interact()
                .context("Failed to get path")?;
            RepositoryDefinition::LocalFileSystem {
                path: PathBuf::from(path),
                config: RepositoryConfig::default(),
            }
        }
        "S3" => {
            let bucket: String = Input::new()
                .with_prompt("Enter bucket")
                .interact()
                .context("Failed to get bucket")?;
            let prefix: String = Input::new()
                .with_prompt("Enter prefix")
                .interact()
                .context("Failed to get prefix")?;
            let region: String = Input::new()
                .with_prompt("Enter region")
                .interact()
                .context("Failed to get region")?;

            RepositoryDefinition::S3 {
                location: RepoLocation { bucket, prefix: Some(prefix) },
                object_store_config: S3Options::default().with_region(region),
                credentials: S3Credentials::FromEnv,
                config: RepositoryConfig::default(),
            }
        }
        "Tigris" => {
            let bucket: String = Input::new()
                .with_prompt("Enter bucket")
                .interact()
                .context("Failed to get bucket")?;
            let prefix: String = Input::new()
                .with_prompt("Enter prefix")
                .interact()
                .context("Failed to get prefix")?;
            let region: String = Input::new()
                .with_prompt("Enter region")
                .interact()
                .context("Failed to get region")?;
            let endpoint_url: String = Input::new()
                .with_prompt("Enter endpoint URL")
                .interact()
                .context("Failed to get endpoint URL")?;

            RepositoryDefinition::Tigris {
                location: RepoLocation { bucket, prefix: Some(prefix) },
                object_store_config: S3Options::default()
                    .with_region(region)
                    .with_endpoint_url(endpoint_url),
                credentials: S3Credentials::FromEnv,
                config: RepositoryConfig::default(),
            }
        }
        "GCS" => {
            let bucket: String = Input::new()
                .with_prompt("Enter bucket")
                .interact()
                .context("Failed to get bucket")?;
            let prefix: String = Input::new()
                .with_prompt("Enter prefix")
                .interact()
                .context("Failed to get prefix")?;

            RepositoryDefinition::GCS {
                location: RepoLocation { bucket, prefix: Some(prefix) },
                object_store_config: HashMap::new(),
                credentials: GcsCredentials::FromEnv,
                config: RepositoryConfig::default(),
            }
        }
        "Azure" => {
            let account: String = Input::new()
                .with_prompt("Enter account")
                .interact()
                .context("Failed to get account")?;
            let container: String = Input::new()
                .with_prompt("Enter container")
                .interact()
                .context("Failed to get container")?;
            let prefix: String = Input::new()
                .with_prompt("Enter prefix")
                .interact()
                .context("Failed to get prefix")?;

            RepositoryDefinition::Azure {
                location: AzureRepoLocation { account, container, prefix: Some(prefix) },
                object_store_config: HashMap::new(),
                credentials: AzureCredentials::FromEnv,
                config: RepositoryConfig::default(),
            }
        }

        _ => unreachable!(),
    };

    let mut new_config = (*config).clone();
    new_config.repos.insert((*repo_alias).clone(), repo);

    Ok(new_config)
}

async fn config_list(config: &CliConfig, mut writer: impl Write) -> Result<()> {
    let serialized = serde_yaml_ng::to_string(&config)?;
    writeln!(writer, "{serialized}")?;

    Ok(())
}

pub async fn run_cli(args: IcechunkCLI) -> Result<()> {
    run(args.cmd, load_config().unwrap_or_default()).await
}

async fn run(cmd: Command, config: CliConfig) -> Result<()> {
    run_command(cmd, config).await.map_err(|e| displayed_error(&e))
}

/// The `?` of an arm returns from here, so [`run`] shows every error.
async fn run_command(cmd: Command, config: CliConfig) -> Result<()> {
    match cmd {
        Command::Repo(RepoCommand::Create(init_cmd)) => {
            repo_create(&init_cmd, &config).await
        }
        Command::Repo(RepoCommand::Upgrade(upgrade_args)) => {
            if let Some(warning) = log_file_warning(upgrade_args.log_file.as_deref()) {
                eprintln!("{warning}");
            }
            repo_upgrade(
                &upgrade_args.repo,
                &config,
                upgrade_options(&upgrade_args),
                stdout(),
            )
            .await?;
            Ok(())
        }
        Command::Repo(RepoCommand::DeleteIcechunk2Files(cleanup_args)) => {
            if let Some(warning) = log_file_warning(cleanup_args.log_file.as_deref()) {
                eprintln!("{warning}");
            }
            repo_delete_icechunk_2_files(&cleanup_args, &config, stdout()).await?;
            Ok(())
        }
        Command::Ancestry(ancestry_args) => {
            ancestry(&ancestry_args, &config, stdout()).await?;
            Ok(())
        }
        Command::Inspect(inspect_args) => {
            inspect(&inspect_args, &config, stdout()).await?;
            Ok(())
        }
        Command::Diff(diff_args) => {
            diff(&diff_args, &config, stdout()).await?;
            Ok(())
        }
        Command::Branch(BranchCommand::List(list_args)) => {
            list_branches(&list_args, &config, stdout()).await?;
            Ok(())
        }
        Command::Branch(BranchCommand::Create(create_args)) => {
            create_branch(&create_args, &config).await?;
            Ok(())
        }
        Command::Branch(BranchCommand::Delete(delete_args)) => {
            delete_branch(&delete_args, &config).await?;
            Ok(())
        }
        Command::Tag(TagCommand::List(list_args)) => {
            list_tags(&list_args, &config, stdout()).await?;
            Ok(())
        }
        Command::Tag(TagCommand::Create(create_args)) => {
            create_tag(&create_args, &config).await?;
            Ok(())
        }
        Command::Tag(TagCommand::Delete(delete_args)) => {
            delete_tag(&delete_args, &config).await?;
            Ok(())
        }
        Command::Config(ConfigCommand::Init(init_cmd)) => {
            let new_config = config_init(&init_cmd, &config).await?;
            write_config(&new_config)?;
            Ok(())
        }
        Command::Config(ConfigCommand::Add(add_cmd)) => {
            let new_config = config_add(&add_cmd, &config).await?;
            write_config(&new_config)?;
            Ok(())
        }
        Command::Config(ConfigCommand::List) => config_list(&config, stdout()).await,
    }
}

#[cfg(test)]
mod tests {
    use std::fs::read_dir;
    use std::time::Duration;

    use bytes::Bytes;
    use icechunk_macros::tokio_test;

    use super::*;
    use crate::format::{
        ChunkIndices, Path, format_constants::SpecVersionBin, snapshot::ArrayShape,
    };
    use crate::migrations::v2_to_v3::DirectoryReport;

    use regex::Regex;
    use rstest::rstest;
    use rstest_reuse::apply;

    use crate::test_utils::v2_and_v3;

    #[tokio_test]
    async fn test_repo_create() {
        let temp = assert_fs::TempDir::new().unwrap();
        let path = temp.path().to_path_buf();

        let repo_alias = RepositoryAlias("test-repo".to_string());
        let repo = RepositoryDefinition::LocalFileSystem {
            path: path.clone(),
            config: RepositoryConfig::default(),
        };

        let mut repos = HashMap::new();
        repos.insert(repo_alias.clone(), repo);

        let config = CliConfig { repos };

        let init_cmd = CreateCommand { repo: repo_alias.clone() };

        repo_create(&init_cmd, &config).await.unwrap();

        let recent = path.join("recent");
        let snapshots = path.join("snapshots");

        assert!(recent.is_file());
        assert!(snapshots.is_dir());

        let mut snapshots_contents = read_dir(snapshots).unwrap();
        assert!(snapshots_contents.next().is_some());
    }

    #[tokio_test]
    async fn test_config_list() {
        let temp = assert_fs::TempDir::new().unwrap();
        let path = temp.path().to_path_buf();

        let repo_alias = RepositoryAlias("test-repo".to_string());
        let repo = RepositoryDefinition::LocalFileSystem {
            path: path.clone(),
            config: RepositoryConfig::default(),
        };

        let mut repos = HashMap::new();
        repos.insert(repo_alias.clone(), repo);

        let config = CliConfig { repos };

        let mut writer = Vec::new();

        config_list(&config, &mut writer).await.unwrap();

        let output = String::from_utf8(writer).unwrap();

        assert!(output.contains("LocalFileSystem"));
    }

    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn test_ancestry(#[case] spec_version: SpecVersionBin) {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, main_tip) = setup_test_repo(&temp, spec_version).await;

        let args = AncestryArgs {
            repo: repo_alias.clone(),
            reference: main_tip.to_string(),
            n: 10,
        };
        let mut writer = Vec::new();
        ancestry(&args, &config, &mut writer).await.unwrap();
        let output = String::from_utf8(writer).unwrap();
        println!("{output}");

        let re = Regex::new(
            r"Snapshot: [0-9A-Z]{20}
Date: \w+ \d{2} \d+  \d{2}:\d{2}:\d{2}

  Repository initialized
",
        )
        .unwrap();
        assert!(re.is_match(output.as_str()));
    }

    async fn setup_test_repo(
        temp: &assert_fs::TempDir,
        spec_version: SpecVersionBin,
    ) -> (RepositoryAlias, CliConfig, SnapshotId) {
        let path = temp.path().to_path_buf();

        let repo_alias = RepositoryAlias("test-repo".to_string());
        let repo = RepositoryDefinition::LocalFileSystem {
            path,
            config: RepositoryConfig::default(),
        };

        let mut repos = HashMap::new();
        repos.insert(repo_alias.clone(), repo);
        let config = CliConfig { repos };

        // `repo_create` only creates repositories of the default spec version
        let storage = get_storage(&config.repos[&repo_alias]).await.unwrap();
        Repository::create(storage)
            .config(config.repos[&repo_alias].get_config().clone())
            .spec_version(spec_version)
            .execute()
            .await
            .unwrap();

        let repository = open_repository(&repo_alias, &config).await.unwrap();
        let root = repository.lookup_branch("main").await.unwrap();

        (repo_alias, config, root)
    }

    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn test_branch_lifecycle(#[case] spec_version: SpecVersionBin) {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, root) = setup_test_repo(&temp, spec_version).await;

        create_branch(
            &BranchCreateArgs {
                repo: repo_alias.clone(),
                branch: "feature".to_string(),
                from: root.to_string(),
            },
            &config,
        )
        .await
        .unwrap();

        let mut writer = Vec::new();
        list_branches(&BranchListArgs { repo: repo_alias.clone() }, &config, &mut writer)
            .await
            .unwrap();
        let output = String::from_utf8(writer).unwrap();
        assert!(output.contains("feature"));
        assert!(output.contains("main"));

        delete_branch(
            &BranchDeleteArgs { repo: repo_alias.clone(), branch: "feature".to_string() },
            &config,
        )
        .await
        .unwrap();

        let mut writer = Vec::new();
        list_branches(&BranchListArgs { repo: repo_alias.clone() }, &config, &mut writer)
            .await
            .unwrap();
        let output = String::from_utf8(writer).unwrap();
        assert!(!output.contains("feature"));
        assert!(output.contains("main"));
    }

    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn test_tag_lifecycle(#[case] spec_version: SpecVersionBin) {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, root) = setup_test_repo(&temp, spec_version).await;

        create_tag(
            &TagCreateArgs {
                repo: repo_alias.clone(),
                tag: "v1".to_string(),
                target: root.to_string(),
            },
            &config,
        )
        .await
        .unwrap();

        let mut writer = Vec::new();
        list_tags(&TagListArgs { repo: repo_alias.clone() }, &config, &mut writer)
            .await
            .unwrap();
        let output = String::from_utf8(writer).unwrap();
        assert!(output.contains("v1"));

        delete_tag(
            &TagDeleteArgs { repo: repo_alias.clone(), tag: "v1".to_string() },
            &config,
        )
        .await
        .unwrap();

        let mut writer = Vec::new();
        list_tags(&TagListArgs { repo: repo_alias.clone() }, &config, &mut writer)
            .await
            .unwrap();
        let output = String::from_utf8(writer).unwrap();
        assert!(!output.contains("v1"));
    }

    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn test_parse_reference(#[case] spec_version: SpecVersionBin) {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, root) = setup_test_repo(&temp, spec_version).await;
        let repository = open_repository(&repo_alias, &config).await.unwrap();

        create_tag(
            &TagCreateArgs {
                repo: repo_alias.clone(),
                tag: "v1".to_string(),
                target: root.to_string(),
            },
            &config,
        )
        .await
        .unwrap();

        // resolves a raw snapshot id
        assert_eq!(parse_reference(&repository, &root.to_string()).await.unwrap(), root);

        // resolves a branch name
        assert_eq!(parse_reference(&repository, "main").await.unwrap(), root);

        // resolves a tag name
        assert_eq!(parse_reference(&repository, "v1").await.unwrap(), root);

        // errors clearly on something that is none of the above
        let err = parse_reference(&repository, "does-not-exist").await.unwrap_err();
        assert!(err.to_string().contains("does-not-exist"));
    }

    #[tokio_test]
    async fn test_inspect() {
        // Arrange: the IC2 output shape; IC3 snapshots are tested in `inspect::v3`
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, root) = setup_test_repo(&temp, SpecVersionBin::V2).await;
        let args = InspectArgs { repo: repo_alias, reference: "main".to_string() };
        let mut writer = Vec::new();

        // Act
        inspect(&args, &config, &mut writer).await.unwrap();

        // Assert
        let info: crate::inspect::SnapshotInfoInspect =
            serde_json::from_slice(&writer).unwrap();
        assert_eq!(info.id, root.to_string());
        assert_eq!(info.commit_message, "Repository initialized");
    }

    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn test_diff(#[case] spec_version: SpecVersionBin) {
        // Arrange
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, root) = setup_test_repo(&temp, spec_version).await;
        let repository = open_repository(&repo_alias, &config).await.unwrap();
        let mut session = repository.writable_session("main").await.unwrap();
        session
            .add_group(
                Path::root(),
                Bytes::from_static(br#"{"zarr_format":3,"node_type":"group"}"#),
            )
            .await
            .unwrap();
        session
            .add_group(
                "/a".try_into().unwrap(),
                Bytes::from_static(br#"{"zarr_format":3,"node_type":"group"}"#),
            )
            .await
            .unwrap();
        session.commit("add groups").execute().await.unwrap();
        let args =
            DiffArgs { repo: repo_alias, from: root.to_string(), to: "main".to_string() };
        let mut writer = Vec::new();

        // Act
        diff(&args, &config, &mut writer).await.unwrap();

        // Assert
        assert_eq!(String::from_utf8(writer).unwrap(), "A  /\nA  /a\n");
    }

    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn test_diff_updated_array(#[case] spec_version: SpecVersionBin) {
        // Arrange
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, _) = setup_test_repo(&temp, spec_version).await;
        let repository = open_repository(&repo_alias, &config).await.unwrap();
        let path: Path = "/array".try_into().unwrap();
        let shape = ArrayShape::new(vec![(4, 4)]).unwrap();
        let mut session = repository.writable_session("main").await.unwrap();
        session
            .add_group(
                Path::root(),
                Bytes::from_static(br#"{"zarr_format":3,"node_type":"group"}"#),
            )
            .await
            .unwrap();
        session
            .add_array(
                path.clone(),
                shape.clone(),
                None,
                Bytes::from_static(br#"{"zarr_format":3,"node_type":"array"}"#),
            )
            .await
            .unwrap();
        let from = session.commit("add array").execute().await.unwrap();
        let mut session = repository.writable_session("main").await.unwrap();
        session
            .update_array(
                &path,
                shape,
                None,
                Bytes::from_static(
                    br#"{"zarr_format":3,"node_type":"array","attributes":{"new":true}}"#,
                ),
            )
            .await
            .unwrap();
        let coords = ChunkIndices(vec![0]);
        let payload =
            session.get_chunk_writer(&path, &coords).unwrap()(Bytes::from_static(b"x"))
                .await
                .unwrap();
        session.set_chunk_ref(path, coords, Some(payload)).await.unwrap();
        session.commit("update array").execute().await.unwrap();
        let args =
            DiffArgs { repo: repo_alias, from: from.to_string(), to: "main".to_string() };
        let mut writer = Vec::new();

        // Act
        diff(&args, &config, &mut writer).await.unwrap();

        // Assert
        assert_eq!(
            String::from_utf8(writer).unwrap(),
            "M  /array\nU  /array  (1 chunk)\n"
        );
    }

    const GROUP: &[u8] = br#"{"zarr_format":3,"node_type":"group"}"#;
    const ARRAY: &[u8] = br#"{"zarr_format":3,"node_type":"array"}"#;

    /// An Icechunk 2 repository on local filesystem storage, with an array whose
    /// chunk is an object under `chunks/`. Returns the tip of main.
    async fn setup_v2_repo(
        temp: &assert_fs::TempDir,
    ) -> (RepositoryAlias, CliConfig, SnapshotId) {
        let repo_alias = RepositoryAlias("test-repo".to_string());
        let definition = RepositoryDefinition::LocalFileSystem {
            path: temp.path().to_path_buf(),
            config: RepositoryConfig::default(),
        };
        let storage = get_storage(&definition).await.unwrap();
        let repository = Repository::create(storage)
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await
            .unwrap();
        let mut session = repository.writable_session("main").await.unwrap();
        session.add_group(Path::root(), Bytes::from_static(GROUP)).await.unwrap();
        let path: Path = "/array".try_into().unwrap();
        session
            .add_array(
                path.clone(),
                ArrayShape::new(vec![(4, 4)]).unwrap(),
                None,
                Bytes::from_static(ARRAY),
            )
            .await
            .unwrap();
        let coords = ChunkIndices(vec![0]);
        let payload =
            session.get_chunk_writer(&path, &coords).unwrap()(Bytes::from(vec![
                7u8;
                1024
            ]))
            .await
            .unwrap();
        session.set_chunk_ref(path, coords, Some(payload)).await.unwrap();
        let tip = session.commit("add an array").execute().await.unwrap();

        let mut repos = HashMap::new();
        repos.insert(repo_alias.clone(), definition);
        (repo_alias, CliConfig { repos }, tip)
    }

    fn upgrade_args(repo: &RepositoryAlias) -> UpgradeArgs {
        UpgradeArgs {
            repo: repo.clone(),
            dry_run: false,
            no_switch: false,
            check: CheckArg::Tips,
            discard_converted: false,
            no_other_writers: true,
            log_file: None,
        }
    }

    /// Local filesystem storage has no conditional writes: every switch waits.
    fn quick(args: &UpgradeArgs) -> UpgradeOptions {
        let mut options = upgrade_options(args);
        options.settle_wait = Duration::from_millis(10);
        options
    }

    fn files_under(dir: &std::path::Path) -> Vec<PathBuf> {
        let Ok(entries) = read_dir(dir) else { return Vec::new() };
        entries
            .map(|entry| entry.unwrap().path())
            .flat_map(|path| if path.is_dir() { files_under(&path) } else { vec![path] })
            .collect()
    }

    #[test]
    fn test_upgrade_arguments() {
        let cli = IcechunkCLI::try_parse_from([
            "icechunk",
            "repo",
            "upgrade",
            "my-repo",
            "--no-switch",
            "--check",
            "all",
            "--no-other-writers",
            "--log-file",
            "upgrade.log",
        ])
        .unwrap();
        assert!(cli.logs_through_icechunk());
        let Command::Repo(RepoCommand::Upgrade(args)) = cli.cmd else {
            panic!("not an upgrade: {cli:?}")
        };
        let options = upgrade_options(&args);
        assert_eq!(args.repo, RepositoryAlias("my-repo".to_string()));
        assert!(!options.dry_run);
        assert!(!options.switch);
        assert_eq!(options.check, CheckScope::All);
        assert!(!options.discard_converted);
        assert!(options.no_other_writers);
        assert_eq!(options.log_file, Some(PathBuf::from("upgrade.log")));

        let cli = IcechunkCLI::try_parse_from([
            "icechunk",
            "repo",
            "delete-icechunk-2-files",
            "my-repo",
            "--dry-run",
        ])
        .unwrap();
        assert!(cli.logs_through_icechunk());
        let Command::Repo(RepoCommand::DeleteIcechunk2Files(args)) = cli.cmd else {
            panic!("not a cleanup: {cli:?}")
        };
        assert!(args.dry_run);
        assert_eq!(args.log_file, None);

        // other commands log as before the upgrade existed
        let cli = IcechunkCLI::try_parse_from(["icechunk", "config", "list"]).unwrap();
        assert!(!cli.logs_through_icechunk());
    }

    #[tokio_test]
    async fn test_repo_upgrade() {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, tip) = setup_v2_repo(&temp).await;

        let mut writer = Vec::new();
        let args = upgrade_args(&repo_alias);
        let report =
            repo_upgrade(&repo_alias, &config, quick(&args), &mut writer).await.unwrap();

        assert_eq!(report.outcome, UpgradeOutcome::Switched);
        let output = String::from_utf8(writer).unwrap();
        assert!(output.contains("Upgraded test-repo to Icechunk 3"), "{output}");
        assert!(output.contains("icechunk repo delete-icechunk-2-files test-repo"));
        let upgraded = open_repository(&repo_alias, &config).await.unwrap();
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        assert_eq!(upgraded.lookup_branch("main").await.unwrap(), tip);
    }

    #[tokio_test]
    async fn test_repo_upgrade_dry_run_and_no_switch() {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, _) = setup_v2_repo(&temp).await;

        let mut writer = Vec::new();
        let args = UpgradeArgs { dry_run: true, ..upgrade_args(&repo_alias) };
        let report =
            repo_upgrade(&repo_alias, &config, quick(&args), &mut writer).await.unwrap();
        assert_eq!(report.outcome, UpgradeOutcome::DryRun);
        assert!(String::from_utf8(writer).unwrap().contains("Nothing was written"));

        let mut writer = Vec::new();
        let args = UpgradeArgs { no_switch: true, ..upgrade_args(&repo_alias) };
        let report =
            repo_upgrade(&repo_alias, &config, quick(&args), &mut writer).await.unwrap();
        assert_eq!(report.outcome, UpgradeOutcome::Converted);
        assert!(String::from_utf8(writer).unwrap().contains("still an Icechunk 2"));

        let repository = open_repository(&repo_alias, &config).await.unwrap();
        assert_eq!(repository.spec_version(), SpecVersionBin::V2);
    }

    #[tokio_test]
    async fn test_repo_upgrade_needs_no_other_writers() {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, _) = setup_v2_repo(&temp).await;

        let args = UpgradeArgs { no_other_writers: false, ..upgrade_args(&repo_alias) };
        let err = repo_upgrade(&repo_alias, &config, quick(&args), Vec::new())
            .await
            .err()
            .unwrap();

        assert!(err.to_string().contains("without conditional writes"), "{err:#}");
        let repository = open_repository(&repo_alias, &config).await.unwrap();
        assert_eq!(repository.spec_version(), SpecVersionBin::V2);
    }

    fn remove_icechunk_3_roots(temp: &assert_fs::TempDir) {
        std::fs::remove_dir_all(temp.path().join("catalog/roots")).unwrap();
        std::fs::remove_file(temp.path().join("recent")).unwrap();
    }

    #[tokio_test]
    async fn test_repo_upgrade_finishes_a_half_done_switch() {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, tip) = setup_v2_repo(&temp).await;
        let args = upgrade_args(&repo_alias);
        repo_upgrade(&repo_alias, &config, quick(&args), Vec::new()).await.unwrap();

        // the state of a crash after `repo` was replaced and before the first root
        remove_icechunk_3_roots(&temp);
        let err = open_repository(&repo_alias, &config).await.err().unwrap();
        assert!(format!("{err:#}").contains("stopped half way"), "{err:#}");

        let mut writer = Vec::new();
        let report =
            repo_upgrade(&repo_alias, &config, quick(&args), &mut writer).await.unwrap();

        assert_eq!(report.outcome, UpgradeOutcome::Switched);
        let upgraded = open_repository(&repo_alias, &config).await.unwrap();
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        assert_eq!(upgraded.lookup_branch("main").await.unwrap(), tip);
    }

    #[tokio_test]
    async fn test_repo_delete_icechunk_2_files() {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, tip) = setup_v2_repo(&temp).await;
        let args = upgrade_args(&repo_alias);
        repo_upgrade(&repo_alias, &config, quick(&args), Vec::new()).await.unwrap();
        let transactions = temp.path().join("transactions");
        let manifests = temp.path().join("manifests");
        assert!(!files_under(&transactions).is_empty());

        let mut writer = Vec::new();
        let dry = DeleteIcechunk2FilesArgs {
            repo: repo_alias.clone(),
            dry_run: true,
            log_file: None,
        };
        let report =
            repo_delete_icechunk_2_files(&dry, &config, &mut writer).await.unwrap();
        assert!(report.dry_run);
        let output = String::from_utf8(writer).unwrap();
        assert!(output.contains("Would delete"), "{output}");
        assert!(output.contains("Nothing was deleted"), "{output}");
        assert!(!files_under(&transactions).is_empty());

        let mut writer = Vec::new();
        let real = DeleteIcechunk2FilesArgs { dry_run: false, ..dry };
        let report =
            repo_delete_icechunk_2_files(&real, &config, &mut writer).await.unwrap();
        assert!(!report.dry_run);
        assert!(
            String::from_utf8(writer).unwrap().contains("Deleted the Icechunk 2 files")
        );
        assert!(files_under(&transactions).is_empty());
        assert!(files_under(&manifests).is_empty());
        // the chunk stays
        assert!(!files_under(&temp.path().join("chunks")).is_empty());
        let upgraded = open_repository(&repo_alias, &config).await.unwrap();
        assert_eq!(upgraded.lookup_branch("main").await.unwrap(), tip);
    }

    #[test]
    fn test_cleanup_with_failed_deletes_fails() {
        let directory = |directory: &str, objects, failed| DirectoryReport {
            directory: directory.to_string(),
            objects,
            bytes: objects * 100,
            failed,
        };
        let report = CleanupReport {
            dry_run: false,
            directories: vec![
                directory("snapshots/", 3, 0),
                directory("manifests/", 2, 7),
            ],
            elapsed: Duration::from_secs(1),
            log_file: None,
        };

        let mut writer = Vec::new();
        let err = write_cleanup_report(&report, "test-repo", &mut writer).unwrap_err();

        let output = String::from_utf8(writer).unwrap();
        assert!(
            output.contains("Deleted 3 objects (300 bytes) in snapshots/\n"),
            "{output}"
        );
        assert!(output.contains("in manifests/, 7 failed"), "{output}");
        assert!(!output.contains("✅"), "{output}");
        let text = displayed_error(&err).to_string();
        assert!(text.contains("7 deletes failed"), "{text}");
        assert!(
            text.contains("Run `icechunk repo delete-icechunk-2-files test-repo` again"),
            "{text}"
        );
    }

    #[tokio_test]
    async fn test_repo_delete_icechunk_2_files_shows_why_the_open_failed() {
        let temp = assert_fs::TempDir::new().unwrap();
        let (repo_alias, config, _) = setup_v2_repo(&temp).await;
        let args = upgrade_args(&repo_alias);
        repo_upgrade(&repo_alias, &config, quick(&args), Vec::new()).await.unwrap();
        // the state of a crash after `repo` was replaced and before the first root
        remove_icechunk_3_roots(&temp);

        let cli = IcechunkCLI::try_parse_from([
            "icechunk",
            "repo",
            "delete-icechunk-2-files",
            "test-repo",
        ])
        .unwrap();
        let err = run(cli.cmd, config).await.unwrap_err();

        let text = err.to_string();
        assert!(text.starts_with("❌ Failed to open repository"), "{text}");
        assert_eq!(text.matches("stopped half way").count(), 1, "{text}");
        assert!(text.contains("`icechunk repo upgrade`"), "{text}");
    }

    #[test]
    fn test_log_file_warning() {
        let path = std::path::Path::new("upgrade.log");
        assert_eq!(log_file_warning(Some(path)).is_some(), cfg!(not(feature = "logs")));
        assert_eq!(log_file_warning(None), None);
    }

    #[test]
    fn test_log_file_help_names_each_default() {
        use clap::CommandFactory as _;
        let cli = IcechunkCLI::command();
        let repo = cli.find_subcommand("repo").unwrap();
        for (command, default) in [
            ("upgrade", "icechunk-upgrade-<time>.log"),
            ("delete-icechunk-2-files", "icechunk-cleanup-<time>.log"),
        ] {
            let log_file = repo
                .find_subcommand(command)
                .unwrap()
                .get_arguments()
                .find(|arg| arg.get_id() == "log_file")
                .unwrap();
            let help = log_file.get_help().unwrap().to_string();
            assert!(help.contains(default), "{command}: {help}");
            assert!(help.contains("always used when given"), "{command}: {help}");
        }
    }
}
