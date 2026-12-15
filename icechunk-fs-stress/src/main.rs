use std::process::ExitCode;

#[cfg(unix)]
fn main() -> ExitCode {
    cli::main()
}

#[cfg(not(unix))]
fn main() -> ExitCode {
    eprintln!("fs-stress is only supported on Unix platforms");
    ExitCode::FAILURE
}

#[cfg(unix)]
mod cli {
    use std::{
        io::IsTerminal as _,
        path::PathBuf,
        process::ExitCode,
        sync::LazyLock,
        time::{Duration, SystemTime},
    };

    use anyhow::{Context as _, ensure};
    use clap::{Args, Parser, Subcommand, ValueEnum};
    use icechunk_fs_stress::{
        bundle::Bundle,
        config::{
            DEFAULT_READONLY_HOLD, FaultConfig, GcConfig, Mode, PointName,
            ReadOnlyConfig, RunConfig, WorkerId, parse_duration,
        },
        control,
        env_info::{Build, default_tag, host_name},
        layout::{QualifyRoot, RunRoot, is_valid_slot, is_valid_tag},
        next_steps::{next_steps, qualify_init_next, qualify_workers_done},
        progress::host_line,
        qualify::{self, Combined, Overrides, Qualify},
        repo_mode,
        report::{self, Report},
        selftest::{self, SelftestOptions},
        storage_mode,
        supervisor::{
            self, GC_SLOT, LateHost, assumed_ops_per_second_per_worker,
            data_volume_estimate,
        },
        toggler::{self, TOGGLER_SLOT},
        verify,
    };
    use tracing_subscriber::{
        Layer as _,
        filter::{EnvFilter, LevelFilter},
        layer::SubscriberExt as _,
        util::SubscriberInitExt as _,
    };

    static VERSION: LazyLock<String> =
        LazyLock::new(|| format!("({})", Build::current()));

    /// Stress test for icechunk's filesystem storage.
    #[derive(Debug, Parser)]
    #[command(name = "fs-stress", version = VERSION.as_str(), args_override_self = true)]
    struct Cli {
        #[command(subcommand)]
        command: Command,
    }

    #[derive(Debug, Subcommand)]
    enum Command {
        /// Create a run root.
        Init(InitArgs),
        /// Register this host, wait for the go signal, then run workers.
        Workers(WorkersArgs),
        /// Run one worker; spawned by `workers`.
        #[command(hide = true)]
        Worker(WorkerArgs),
        /// Tell every host to stop.
        Stop(StopArgs),
        /// Check a finished run and write its report.
        Verify(VerifyArgs),
        /// Init, run workers on this host and verify, in one command.
        Run(RunArgs),
        /// Run with sabotaged storage steps and expect verify to fail, and with
        /// kills right after a link and expect it to pass.
        Selftest(SelftestArgs),
        /// The fixed qualification of a filesystem: a storage-mode run of
        /// 5m, then a repository-mode run of 10m, verified together.
        Qualify {
            #[command(subcommand)]
            command: QualifyCommand,
        },
        /// Pack a run's results into a .tar.gz file to send us.
        ///
        /// It takes every file under the root apart from the repository's
        /// data. If the run didn't pass, it adds the repository's `recent`, its
        /// `catalog/` with only the newest 64 MiB of roots, and a list of its
        /// files.
        ///
        /// Exit code: 0; 3 on an error.
        Bundle(BundleArgs),
    }

    #[derive(Debug, Subcommand)]
    enum QualifyCommand {
        /// Create the qualification's root and both runs in it.
        Init(QualifyInitArgs),
        /// Run this host's workers in both runs, one after the other.
        ///
        /// The storage-mode run comes first, then the repository-mode run,
        /// even if the first went wrong. The repository-mode run starts once
        /// every host registered for it, or 10m after this host did, with the
        /// hosts registered by then.
        ///
        /// Exit code: 0; 2 if this host was too late for either run; 1 if
        /// either run hit an error.
        Workers(QualifyWorkersArgs),
        /// Check both runs and write the combined summary.
        ///
        /// Exit code: 0 for a pass; 1 if either run failed; else 3 if either
        /// is an error or provisional.
        Verify(VerifyArgs),
        /// Init, run workers on this host and verify, in one command.
        ///
        /// Exit code: as for `qualify verify`.
        Run(QualifyRunArgs),
        /// Tell every host to stop, in both runs.
        Stop(StopArgs),
    }

    impl Command {
        /// Whether an error is a harness or setup error (exit code 3) rather
        /// than a plain failure.
        fn exits_3_on_error(&self) -> bool {
            matches!(
                self,
                Self::Verify(_)
                    | Self::Run(_)
                    | Self::Selftest(_)
                    | Self::Bundle(_)
                    | Self::Qualify {
                        command: QualifyCommand::Verify(_) | QualifyCommand::Run(_)
                    }
            )
        }
    }

    #[derive(Debug, Args)]
    struct InitArgs {
        /// The run root, which must be missing or empty.
        #[arg(long)]
        root: PathBuf,
        /// How many hosts run `workers`; the run starts once they registered.
        #[arg(long)]
        hosts: u32,
        #[command(flatten)]
        config: ConfigArgs,
    }

    /// The run configuration, apart from the host count.
    #[derive(Debug, Args)]
    struct ConfigArgs {
        #[arg(long)]
        mode: ModeArg,
        /// [default: 1m]
        #[arg(long, value_parser = parse_duration)]
        duration: Option<Duration>,
        /// Don't fsync storage writes.
        #[arg(long)]
        no_fsync: bool,
        /// Workers per host unless `workers --workers` says otherwise [default: 8]
        #[arg(long)]
        workers: Option<u32>,
        /// Probability of a kill at each fault point an attempt passes
        /// [default: 0.005]
        #[arg(long)]
        kill_p: Option<f64>,
        /// Probability of a pause at each fault point [default: 0.005]
        #[arg(long)]
        pause_p: Option<f64>,
        /// Length of a pause [default: 2s]
        #[arg(long, value_parser = parse_duration)]
        pause: Option<Duration>,
        /// Where kills and pauses happen [default: Staged,Placed,Confirmed]
        /// [possible values: Staged,Placed,NamesSynced,Confirmed]
        #[arg(long, value_delimiter = ',', value_parser = parse_point)]
        fault_points: Option<Vec<PointName>>,
        /// How often each host SIGKILLs one of its workers, never the status
        /// toggler, or "off" [default: 3s]
        #[arg(long, value_parser = parse_kill_every)]
        external_kill_every: Option<KillEvery>,
        /// Storage mode: padding per payload [default: 1024]
        #[arg(long)]
        payload_bytes: Option<usize>,
        /// Repository mode: chunk size [default: 1024]
        #[arg(long)]
        chunk_bytes: Option<usize>,
        /// Repository mode: run garbage collection during the run.
        #[arg(long)]
        gc: bool,
        /// [default: 5s]
        #[arg(long, value_parser = parse_duration, requires = "gc")]
        gc_every: Option<Duration>,
        /// GC deletes what is older than this; shorter than --duration
        /// [default: 3 × pause + 3m]
        #[arg(long, value_parser = parse_duration, requires = "gc")]
        gc_margin: Option<Duration>,
        /// Repository mode: first retry back-off of a conflicting repository
        /// update [default: 10ms]
        #[arg(long = "initial-backoff", value_parser = parse_millis)]
        initial_backoff_ms: Option<u32>,
        /// Repository mode: longest retry back-off of a conflicting repository
        /// update [default: 100ms]
        #[arg(long = "max-backoff", value_parser = parse_millis)]
        max_backoff_ms: Option<u32>,
        /// Repository mode: how often the status toggler sets the status
        /// `ReadOnly`, holds it, then sets it `Online` [default: off]
        #[arg(long, value_parser = parse_duration)]
        readonly_every: Option<Duration>,
        /// How long the status toggler holds `ReadOnly` [default: 3s]
        #[arg(long, value_parser = parse_duration, requires = "readonly_every")]
        readonly_hold: Option<Duration>,
    }

    #[derive(Debug, Args)]
    struct QualifyInitArgs {
        /// The qualification's root, which must be missing or empty.
        #[arg(long)]
        root: PathBuf,
        /// How many hosts run `qualify workers`.
        #[arg(long)]
        hosts: u32,
        #[command(flatten)]
        config: QualifyConfigArgs,
    }

    #[derive(Debug, Args)]
    struct QualifyRunArgs {
        /// The qualification's root, which must be missing or empty.
        #[arg(long)]
        root: PathBuf,
        #[command(flatten)]
        config: QualifyConfigArgs,
    }

    /// What `qualify` lets the user change, and the hidden changes to its
    /// preset that tests make for short runs.
    #[derive(Debug, Args)]
    struct QualifyConfigArgs {
        /// Workers per host [default: 8]
        #[arg(long)]
        workers: Option<u32>,
        /// Longest retry back-off of a conflicting repository update
        /// [default: 100ms]
        #[arg(long = "max-backoff", value_parser = parse_millis)]
        max_backoff_ms: Option<u32>,
        #[arg(long, hide = true, value_parser = parse_duration)]
        duration: Option<Duration>,
        #[arg(long, hide = true, value_parser = parse_duration)]
        gc_margin: Option<Duration>,
        #[arg(long, hide = true)]
        no_fault_floor: bool,
    }

    #[derive(Debug, Args)]
    struct QualifyWorkersArgs {
        #[arg(long)]
        root: PathBuf,
        /// This host's name in both runs [default: <hostname>-<pid>]
        #[arg(long)]
        tag: Option<String>,
        /// [default: the runs' workers per host]
        #[arg(long)]
        workers: Option<u32>,
        /// For tests: how long to wait for the other hosts in the second run.
        #[arg(long, hide = true, value_parser = parse_duration, default_value = "10m")]
        second_run_go_after: Duration,
    }

    #[derive(Debug, Clone, Copy, ValueEnum)]
    enum ModeArg {
        Storage,
        Repository,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
    enum SelftestMode {
        Storage,
        Repository,
        Both,
    }

    #[derive(Debug, Clone, Copy)]
    struct KillEvery(Option<Duration>);

    #[derive(Debug, Args)]
    struct WorkersArgs {
        #[arg(long)]
        root: PathBuf,
        /// This host's name in the run [default: <hostname>-<pid>]
        #[arg(long)]
        tag: Option<String>,
        /// [default: the run's workers per host]
        #[arg(long)]
        workers: Option<u32>,
        #[command(flatten)]
        progress: ProgressArgs,
    }

    #[derive(Debug, Clone, Copy, Args)]
    struct ProgressArgs {
        /// How often to print a status line to stderr; 0 for never.
        #[arg(long, value_parser = parse_progress_every, default_value = "5s")]
        progress_every: Duration,
    }

    #[derive(Debug, Args)]
    struct VerifyArgs {
        #[arg(long)]
        root: PathBuf,
        /// How long to wait for every host's done/ entry.
        #[arg(long, value_parser = parse_duration, default_value = "10m")]
        done_timeout: Duration,
    }

    #[derive(Debug, Args)]
    struct RunArgs {
        /// The run root, which must be missing or empty.
        #[arg(long)]
        root: PathBuf,
        #[command(flatten)]
        config: ConfigArgs,
        #[command(flatten)]
        progress: ProgressArgs,
    }

    #[derive(Debug, Args)]
    struct SelftestArgs {
        /// Each case runs in a new directory below this one, deleted if the
        /// case was detected and kept otherwise.
        #[arg(long)]
        root_parent: PathBuf,
        /// Duration of each case.
        #[arg(long, value_parser = parse_duration, default_value = "20s")]
        duration: Duration,
        #[arg(long, value_enum, default_value_t = SelftestMode::Both)]
        mode: SelftestMode,
        /// Workers per case.
        #[arg(long, default_value_t = 8)]
        workers: u32,
        #[command(flatten)]
        progress: ProgressArgs,
    }

    #[derive(Debug, Args)]
    struct BundleArgs {
        /// A run root or a qualification's root.
        #[arg(long)]
        root: PathBuf,
        /// The file to write, which must not exist [default:
        /// fs-stress-<pass|fail>-<UTC time>.tar.gz in the current directory]
        #[arg(long)]
        output: Option<PathBuf>,
    }

    #[derive(Debug, Args)]
    struct StopArgs {
        #[arg(long)]
        root: PathBuf,
    }

    #[derive(Debug, Args)]
    struct WorkerArgs {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        tag: String,
        #[arg(long)]
        slot: String,
        #[arg(long)]
        incarnation: u32,
        /// Stop at this wall-clock time, in Unix milliseconds.
        #[arg(long)]
        until_ms: u64,
    }

    /// `workers` exits with this when the run started without it.
    const LATE_EXIT: u8 = 2;

    /// `verify`, `run` and `selftest` exit with this on a harness or setup
    /// error.
    const HARNESS_EXIT: u8 = 3;

    pub(super) fn main() -> ExitCode {
        let cli = Cli::parse();
        match init_tracing().and_then(|()| run(&cli)) {
            Ok(code) => code,
            Err(err) => {
                eprintln!("fs-stress: {err:#}");
                if err.downcast_ref::<LateHost>().is_some() {
                    ExitCode::from(LATE_EXIT)
                } else if cli.command.exits_3_on_error() {
                    ExitCode::from(HARNESS_EXIT)
                } else {
                    ExitCode::FAILURE
                }
            }
        }
    }

    /// Logs to stderr, filtered by `FS_STRESS_LOG` and in color only on a
    /// terminal without `NO_COLOR`, and counts the storage's errors for the
    /// status toggler, whatever the filter.
    fn init_tracing() -> anyhow::Result<()> {
        let filter = EnvFilter::builder()
            .with_default_directive(LevelFilter::WARN.into())
            .with_env_var("FS_STRESS_LOG")
            .from_env()
            .context("invalid FS_STRESS_LOG")?;
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::stderr)
                    .with_ansi(
                        std::io::stderr().is_terminal()
                            && std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty()),
                    )
                    .with_filter(filter),
            )
            .init();
        Ok(())
    }

    fn run(cli: &Cli) -> anyhow::Result<ExitCode> {
        let success = |()| ExitCode::SUCCESS;
        match &cli.command {
            Command::Init(args) => init(args).map(success),
            Command::Workers(args) => workers(args).map(success),
            Command::Worker(args) => worker(args).map(success),
            Command::Stop(args) => {
                control::stop(&RunRoot::new(args.root.clone())).map(success)
            }
            Command::Verify(args) => {
                let root = RunRoot::new(args.root.clone());
                let report =
                    runtime()?.block_on(verify::verify(&root, args.done_timeout))?;
                print_report(&root, &report)
            }
            Command::Run(args) => run_one_host(args),
            Command::Selftest(args) => selftest(args),
            Command::Qualify { command } => run_qualify(command),
            Command::Bundle(args) => bundle(args).map(success),
        }
    }

    fn bundle(args: &BundleArgs) -> anyhow::Result<()> {
        let command_line: Vec<String> =
            std::env::args_os().map(|arg| arg.to_string_lossy().into_owned()).collect();
        let bundled = Bundle::collect(&args.root)?.write(
            args.output.as_deref(),
            &command_line,
            chrono::Utc::now(),
        )?;
        println!("wrote {} ({})", bundled.path.display(), human_bytes(bundled.size));
        if bundled.skipped > 0 {
            println!(
                "{} files were left out or cut short; bundle.json lists them.",
                bundled.skipped
            );
        }
        println!(
            "The file contains this run's host names and mount details. If you'd \
             rather not share them publicly, send it in a direct message to an \
             Icechunk developer on Slack, or ask in an issue for a private way."
        );
        Ok(())
    }

    /// How often `qualify` writes a status line to its progress files.
    const QUALIFY_PROGRESS_EVERY: Duration = Duration::from_secs(5);

    fn run_qualify(command: &QualifyCommand) -> anyhow::Result<ExitCode> {
        match command {
            QualifyCommand::Init(args) => {
                let root = QualifyRoot::new(args.root.clone());
                let qualify = qualify_config(args.hosts, &args.config);
                runtime()?.block_on(qualify::init(&root, &qualify))?;
                let hosts = if qualify.hosts == 1 { "host" } else { "hosts" };
                println!(
                    "Initialized {} for {} {hosts}.\n{}\n{}",
                    root.root().display(),
                    qualify.hosts,
                    qualify_init_next(root.root(), qualify.hosts),
                    qualify.plan()?
                );
                Ok(ExitCode::SUCCESS)
            }
            QualifyCommand::Workers(args) => {
                let root = QualifyRoot::new(args.root.clone());
                let tag = args.tag.clone().unwrap_or_else(default_tag);
                // Several hosts' lines often share one terminal.
                let host = host_name();
                let runs = runtime()?.block_on(qualify::workers(
                    &root,
                    &tag,
                    args.workers,
                    QUALIFY_PROGRESS_EVERY,
                    args.second_run_go_after,
                    Some(&host),
                ))?;
                for (mode, done) in &runs {
                    if let Err(err) = done {
                        let line =
                            format!("fs-stress: {}: {err:#}", qualify::run_label(*mode));
                        eprintln!("{}", host_line(Some(&host), &line));
                    }
                }
                println!(
                    "{}",
                    host_line(Some(&host), &qualify_workers_done(root.root()))
                );
                Ok(ExitCode::from(qualify::workers_exit_code(
                    runs.iter().map(|(_, r)| r),
                )))
            }
            QualifyCommand::Verify(args) => {
                let root = QualifyRoot::new(args.root.clone());
                let combined =
                    runtime()?.block_on(qualify::verify(&root, args.done_timeout))?;
                print_combined(&root, &combined)
            }
            QualifyCommand::Run(args) => {
                let root = QualifyRoot::new(args.root.clone());
                let qualify = qualify_config(1, &args.config);
                eprintln!(
                    "Testing filesystem_storage in {}\n{}\n",
                    root.root().display(),
                    qualify.plan()?
                );
                let combined = runtime()?.block_on(qualify::run(
                    &root,
                    &qualify,
                    QUALIFY_PROGRESS_EVERY,
                ))?;
                print_combined(&root, &combined)
            }
            QualifyCommand::Stop(args) => {
                qualify::stop(&QualifyRoot::new(args.root.clone()))?;
                Ok(ExitCode::SUCCESS)
            }
        }
    }

    fn qualify_config(hosts: u32, args: &QualifyConfigArgs) -> Qualify {
        let overrides = Overrides {
            duration: args.duration,
            gc_margin: args.gc_margin,
            no_fault_floor: args.no_fault_floor,
        };
        Qualify::new(hosts, args.workers, args.max_backoff_ms, overrides)
    }

    /// How long the runs take and how much space they need.
    /// Writes the combined summary and what to do next to `summary.txt` in
    /// the root, then prints the result in short.
    fn print_combined(
        root: &QualifyRoot,
        combined: &Combined,
    ) -> anyhow::Result<ExitCode> {
        qualify::write_summary_file(root, &combined.summary(root.root()))?;
        print!("{}", combined.brief(root.root()));
        Ok(ExitCode::from(combined.outcome().exit_code()))
    }

    /// Writes the summary and what to do next to `summary.txt`, then prints
    /// them. `root` is the run root as the user gave it.
    fn print_report(root: &RunRoot, report: &Report) -> anyhow::Result<ExitCode> {
        let outcome = report.outcome();
        let text = format!("{}\n{}", report.summary(), next_steps(outcome, root.root()));
        report::write_summary(root, &text)?;
        print!("{text}");
        Ok(ExitCode::from(outcome.exit_code()))
    }

    fn run_one_host(args: &RunArgs) -> anyhow::Result<ExitCode> {
        let config = run_config(&args.config, 1)?;
        let root = RunRoot::new(args.root.clone());
        let workers = config.workers_per_host_default;
        let progress_every = args.progress.progress_every;
        eprintln!("{}: {}", root.root().display(), volume_estimate(&config));
        let report =
            runtime()?.block_on(verify::run(&root, &config, workers, progress_every))?;
        print_report(&root, &report)
    }

    fn selftest(args: &SelftestArgs) -> anyhow::Result<ExitCode> {
        let modes = match args.mode {
            SelftestMode::Storage => vec![Mode::Storage],
            SelftestMode::Repository => vec![Mode::Repository],
            SelftestMode::Both => vec![Mode::Storage, Mode::Repository],
        };
        let opts = SelftestOptions {
            duration: args.duration,
            modes,
            workers: args.workers,
            progress_every: args.progress.progress_every,
        };
        let report = runtime()?.block_on(selftest::selftest(&args.root_parent, &opts))?;
        println!("{}", report.summary());
        Ok(ExitCode::from(report.exit_code()))
    }

    fn runtime() -> anyhow::Result<tokio::runtime::Runtime> {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .context("starting the tokio runtime")
    }

    fn init(args: &InitArgs) -> anyhow::Result<()> {
        let config = init_config(args)?;
        let root = RunRoot::new(args.root.clone());
        runtime()?.block_on(supervisor::init(&root, &config))?;
        println!(
            "initialized {} ({} hosts expected); {}",
            root.root().display(),
            config.hosts,
            volume_estimate(&config),
        );
        Ok(())
    }

    fn volume_estimate(config: &RunConfig) -> String {
        format!(
            "estimated data volume: at most {} (assuming {} operations per second \
             per worker)",
            human_bytes(data_volume_estimate(config)),
            assumed_ops_per_second_per_worker(config.mode),
        )
    }

    fn init_config(args: &InitArgs) -> anyhow::Result<RunConfig> {
        run_config(&args.config, args.hosts)
    }

    fn run_config(args: &ConfigArgs, hosts: u32) -> anyhow::Result<RunConfig> {
        let mode = match args.mode {
            ModeArg::Storage => Mode::Storage,
            ModeArg::Repository => Mode::Repository,
        };
        ensure!(!args.gc || mode == Mode::Repository, "--gc needs repository mode");
        let mut config = RunConfig::defaults(mode, hosts);
        let defaults = FaultConfig::default();
        let faults = FaultConfig {
            points: args.fault_points.clone().unwrap_or(defaults.points),
            kill_probability: args.kill_p.unwrap_or(defaults.kill_probability),
            pause_probability: args.pause_p.unwrap_or(defaults.pause_probability),
            pause: args.pause.unwrap_or(defaults.pause),
        };
        config.readonly = args.readonly_every.map(|every| ReadOnlyConfig {
            every,
            hold: args.readonly_hold.unwrap_or(DEFAULT_READONLY_HOLD),
        });
        config.gc = args.gc.then(|| {
            let defaults = GcConfig::run_defaults(faults.pause);
            GcConfig {
                every: args.gc_every.unwrap_or(defaults.every),
                margin: args.gc_margin.unwrap_or(defaults.margin),
            }
        });
        config.faults = faults;
        config.duration = args.duration.unwrap_or(config.duration);
        config.check_gc_margin()?;
        config.fsync = !args.no_fsync;
        config.workers_per_host_default =
            args.workers.unwrap_or(config.workers_per_host_default);
        if let Some(KillEvery(every)) = args.external_kill_every {
            config.external_kill_every = every;
        }
        config.payload_bytes = args.payload_bytes.unwrap_or(config.payload_bytes);
        config.chunk_bytes = args.chunk_bytes.unwrap_or(config.chunk_bytes);
        let retries = &mut config.repo_update_retries;
        retries.initial_backoff_ms =
            args.initial_backoff_ms.unwrap_or(retries.initial_backoff_ms);
        retries.max_backoff_ms = args.max_backoff_ms.unwrap_or(retries.max_backoff_ms);
        Ok(config)
    }

    fn parse_point(s: &str) -> anyhow::Result<PointName> {
        let points = [
            ("Staged", PointName::Staged),
            ("Placed", PointName::Placed),
            ("NamesSynced", PointName::NamesSynced),
            ("Confirmed", PointName::Confirmed),
        ];
        let key = |name: &str| name.replace('_', "").to_ascii_lowercase();
        points
            .iter()
            .find(|(name, _)| key(name) == key(s))
            .map(|&(_, point)| point)
            .with_context(|| {
                let names: Vec<_> = points.iter().map(|(name, _)| *name).collect();
                format!("unknown fault point {s:?}, expected one of {}", names.join(", "))
            })
    }

    /// A duration in whole milliseconds.
    fn parse_millis(s: &str) -> anyhow::Result<u32> {
        let millis = parse_duration(s)?.as_millis();
        u32::try_from(millis).with_context(|| format!("{s:?} is too long"))
    }

    fn parse_progress_every(s: &str) -> anyhow::Result<Duration> {
        if s == "0" {
            return Ok(Duration::ZERO);
        }
        parse_duration(s)
    }

    fn parse_kill_every(s: &str) -> anyhow::Result<KillEvery> {
        if s == "off" {
            return Ok(KillEvery(None));
        }
        Ok(KillEvery(Some(parse_duration(s)?)))
    }

    fn human_bytes(bytes: u64) -> String {
        const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
        let mut value = bytes as f64;
        let mut unit = 0;
        while value >= 1024.0 && unit + 1 < UNITS.len() {
            value /= 1024.0;
            unit += 1;
        }
        format!("{value:.1} {}", UNITS[unit])
    }

    fn workers(args: &WorkersArgs) -> anyhow::Result<()> {
        let root = RunRoot::new(args.root.clone());
        let tag = args.tag.clone().unwrap_or_else(default_tag);
        let workers = match args.workers {
            Some(workers) => workers,
            None => RunConfig::load(&root)?.workers_per_host_default,
        };
        let progress_every = args.progress.progress_every;
        let done = runtime()?.block_on(supervisor::workers(
            &root,
            tag,
            workers,
            progress_every,
        ))?;
        println!("{}", done.line());
        Ok(())
    }

    fn worker(args: &WorkerArgs) -> anyhow::Result<()> {
        ensure!(is_valid_tag(&args.tag), "invalid tag {:?}", args.tag);
        ensure!(is_valid_slot(&args.slot), "invalid slot {:?}", args.slot);
        let (root, config) = RunConfig::load_resolved(&RunRoot::new(args.root.clone()))?;
        let who = WorkerId {
            tag: args.tag.clone(),
            slot: args.slot.clone(),
            incarnation: args.incarnation,
        };
        let until = SystemTime::UNIX_EPOCH + Duration::from_millis(args.until_ms);
        let runtime = runtime()?;
        if who.slot == TOGGLER_SLOT {
            ensure!(
                config.readonly.is_some(),
                "slot {TOGGLER_SLOT} needs a run with --readonly-every"
            );
            return runtime.block_on(toggler::toggler(&root, &config, &who, until));
        }
        if who.slot == GC_SLOT {
            ensure!(
                config.mode == Mode::Repository && config.gc.is_some(),
                "slot {GC_SLOT} needs a repository-mode run with --gc"
            );
            return runtime.block_on(repo_mode::gc_worker(&root, &config, &who, until));
        }
        match config.mode {
            Mode::Storage => {
                runtime.block_on(storage_mode::worker(&root, &config, &who, until))
            }
            Mode::Repository => {
                runtime.block_on(repo_mode::worker(&root, &config, &who, until))
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use icechunk_fs_stress::verify::DEFAULT_DONE_TIMEOUT;

        use super::*;

        fn init_args(args: &[&str]) -> InitArgs {
            let argv = ["fs-stress", "init", "--root", "r"].iter().chain(args);
            match Cli::try_parse_from(argv).unwrap().command {
                Command::Init(args) => args,
                other => panic!("{other:?}"),
            }
        }

        fn config(args: &InitArgs) -> anyhow::Result<RunConfig> {
            init_config(args)
        }

        #[test]
        fn init_defaults_match_run_config_defaults() {
            let args = init_args(&["--mode", "storage", "--hosts", "3"]);
            assert_eq!(config(&args).unwrap(), RunConfig::defaults(Mode::Storage, 3));
        }

        #[test]
        fn init_flags_set_config_and_derived_defaults_follow() {
            let args = init_args(&[
                "--mode",
                "repository",
                "--hosts",
                "2",
                "--duration",
                "10m",
                "--no-fsync",
                "--workers",
                "4",
                "--kill-p",
                "0.5",
                "--pause-p",
                "0",
                "--pause",
                "3s",
                "--fault-points",
                "Placed,names_synced,STAGED",
                "--external-kill-every",
                "off",
                "--payload-bytes",
                "10",
                "--chunk-bytes",
                "2048",
                "--gc",
                "--gc-every",
                "2s",
                "--initial-backoff",
                "5ms",
                "--max-backoff",
                "1s",
                "--readonly-every",
                "10s",
                "--readonly-hold",
                "4s",
            ]);
            let config = config(&args).unwrap();
            let pause = Duration::from_secs(3);
            let mut expected = RunConfig::defaults(Mode::Repository, 2);
            expected.duration = Duration::from_secs(600);
            expected.fsync = false;
            expected.workers_per_host_default = 4;
            expected.faults = FaultConfig {
                points: vec![
                    PointName::Placed,
                    PointName::NamesSynced,
                    PointName::Staged,
                ],
                kill_probability: 0.5,
                pause_probability: 0.0,
                pause,
            };
            expected.external_kill_every = None;
            expected.payload_bytes = 10;
            expected.chunk_bytes = 2048;
            expected.gc = Some(GcConfig {
                every: Duration::from_secs(2),
                margin: 3 * pause + Duration::from_secs(180),
            });
            expected.repo_update_retries.initial_backoff_ms = 5;
            expected.repo_update_retries.max_backoff_ms = 1000;
            expected.readonly = Some(ReadOnlyConfig {
                every: Duration::from_secs(10),
                hold: Duration::from_secs(4),
            });
            assert_eq!(config, expected);
            config.validate().unwrap();
        }

        #[test]
        fn init_rejects_gc_that_deletes_nothing() {
            let gc = |flags: &[&str]| {
                let base = ["--mode", "repository", "--hosts", "1", "--gc"];
                config(&init_args(&[&base[..], flags].concat()))
            };
            assert!(gc(&[]).is_err());
            assert!(gc(&["--duration", "186s"]).is_err());
            assert!(gc(&["--duration", "187s"]).is_ok());
            assert!(gc(&["--gc-margin", "30s"]).is_ok());
            assert!(gc(&["--gc-margin", "1m"]).is_err());
        }

        #[test]
        fn later_flags_override_earlier_ones() {
            let args = init_args(&[
                "--pause",
                "1s",
                "--mode",
                "storage",
                "--hosts",
                "1",
                "--pause",
                "7s",
                "--external-kill-every",
                "off",
                "--external-kill-every",
                "2s",
            ]);
            let config = config(&args).unwrap();
            assert_eq!(config.faults.pause, Duration::from_secs(7));
            assert_eq!(config.stall_threshold, Duration::from_secs(30));
            assert_eq!(config.external_kill_every, Some(Duration::from_secs(2)));
        }

        #[test]
        fn init_rejects_bad_flags() {
            let base = ["fs-stress", "init", "--root", "r", "--hosts", "1"];
            for bad in [
                &["--mode", "nfs"][..],
                &["--mode", "storage", "--fault-points", "Nope"],
                &["--mode", "storage", "--fault-points", "Compared"],
                &["--mode", "storage", "--stale-after", "1s"],
                &["--mode", "storage", "--external-kill-every", "never"],
                &["--mode", "storage", "--duration", "5"],
                &["--mode", "repository", "--gc-every", "5s"],
                &["--mode", "repository", "--readonly-hold", "5s"],
                &["--mode", "repository", "--max-backoff", "5"],
                &["--mode", "repository", "--initial-backoff", "2000h"],
            ] {
                let argv = base.iter().chain(bad);
                assert!(Cli::try_parse_from(argv).is_err(), "{bad:?}");
            }
            let args = init_args(&["--mode", "storage", "--hosts", "1", "--gc"]);
            assert!(config(&args).is_err());
            let args = init_args(&[
                "--mode",
                "repository",
                "--hosts",
                "1",
                "--readonly-every",
                "5s",
            ]);
            assert_eq!(
                config(&args).unwrap().readonly,
                Some(ReadOnlyConfig {
                    every: Duration::from_secs(5),
                    hold: DEFAULT_READONLY_HOLD
                })
            );
            let args = init_args(&[
                "--mode",
                "storage",
                "--hosts",
                "1",
                "--readonly-every",
                "5s",
            ]);
            assert!(config(&args).unwrap().validate().is_err());
            for invalid in [
                &["--initial-backoff", "0ms"][..],
                &["--initial-backoff", "1s", "--max-backoff", "500ms"],
                &["--max-backoff", "5ms"],
            ] {
                let flags = ["--mode", "repository", "--hosts", "1"];
                let args = init_args(&[&flags[..], invalid].concat());
                assert!(config(&args).unwrap().validate().is_err(), "{invalid:?}");
            }
        }

        fn command(args: &[&str]) -> Command {
            Cli::try_parse_from(["fs-stress"].iter().chain(args)).unwrap().command
        }

        #[test]
        fn run_takes_init_flags_without_hosts() {
            let Command::Run(args) = command(&[
                "run",
                "--root",
                "r",
                "--mode",
                "repository",
                "--gc",
                "--duration",
                "10m",
                "--workers",
                "3",
                "--progress-every",
                "0",
                "--initial-backoff",
                "20ms",
                "--max-backoff",
                "2s",
            ]) else {
                panic!("not run");
            };
            let config = run_config(&args.config, 1).unwrap();
            assert_eq!(config.repo_update_retries.initial_backoff_ms, 20);
            assert_eq!(config.repo_update_retries.max_backoff_ms, 2000);
            assert_eq!(config.hosts, 1);
            assert_eq!(config.workers_per_host_default, 3);
            assert!(config.gc.is_some());
            assert_eq!(args.progress.progress_every, Duration::ZERO);
            let argv =
                ["fs-stress", "run", "--root", "r", "--mode", "storage", "--hosts", "2"];
            assert!(Cli::try_parse_from(argv).is_err());
        }

        #[test]
        fn version_is_the_build() {
            use clap::CommandFactory as _;

            let version = Cli::command().render_version();
            assert_eq!(version, format!("fs-stress ({})\n", Build::current()));
            assert!(version.starts_with("fs-stress (Icechunk "), "{version}");
            assert!(version.contains(", commit "), "{version}");
        }

        #[test]
        fn verify_selftest_and_workers_have_defaults() {
            let Command::Verify(verify) = command(&["verify", "--root", "r"]) else {
                panic!("not verify");
            };
            assert_eq!(verify.done_timeout, DEFAULT_DONE_TIMEOUT);
            let Command::Selftest(selftest) =
                command(&["selftest", "--root-parent", "p", "--mode", "storage"])
            else {
                panic!("not selftest");
            };
            assert_eq!(selftest.duration, Duration::from_secs(20));
            assert_eq!(selftest.mode, SelftestMode::Storage);
            assert_eq!(selftest.progress.progress_every, Duration::from_secs(5));
            let Command::Workers(workers) =
                command(&["workers", "--root", "r", "--progress-every", "1m"])
            else {
                panic!("not workers");
            };
            assert_eq!(workers.progress.progress_every, Duration::from_secs(60));
            assert!(
                Cli::try_parse_from([
                    "fs-stress",
                    "workers",
                    "--root",
                    "r",
                    "--progress-every",
                    "5"
                ])
                .is_err()
            );
        }

        fn help(path: &[&str]) -> String {
            let mut cli = <Cli as clap::CommandFactory>::command();
            let mut command = &mut cli;
            for name in path {
                command = command.find_subcommand_mut(name).unwrap();
            }
            command.render_long_help().to_string()
        }

        /// The `--long` flags a help text lists.
        fn flags(help: &str) -> Vec<String> {
            let mut flags: Vec<_> = help
                .lines()
                .filter_map(|line| line.trim_start().strip_prefix("--"))
                .map(|rest| rest.split([' ', '=', '<']).next().unwrap_or("").to_owned())
                .collect();
            flags.sort();
            flags
        }

        #[test]
        fn qualify_offers_only_hosts_workers_and_max_backoff() {
            for (sub, expected) in [
                ("init", &["hosts", "max-backoff", "root", "workers"][..]),
                ("run", &["max-backoff", "root", "workers"]),
                ("workers", &["root", "tag", "workers"]),
                ("verify", &["done-timeout", "root"]),
                ("stop", &["root"]),
            ] {
                assert_eq!(flags(&help(&["qualify", sub])), expected, "{sub}");
            }
            let help = help(&["qualify"]);
            for sub in ["init", "workers", "verify", "run", "stop"] {
                assert!(help.contains(sub), "{sub} missing from {help}");
            }
        }

        #[test]
        fn qualify_parses_its_flags_and_the_hidden_test_overrides() {
            let Command::Qualify { command: QualifyCommand::Init(args) } =
                command(&["qualify", "init", "--root", "r", "--hosts", "3"])
            else {
                panic!("not qualify init");
            };
            let qualify = qualify_config(args.hosts, &args.config);
            assert_eq!(qualify, Qualify::new(3, None, None, Overrides::default()));
            assert_eq!((qualify.workers_per_host, qualify.max_backoff_ms), (8, 100));

            let Command::Qualify { command: QualifyCommand::Run(args) } = command(&[
                "qualify",
                "run",
                "--root",
                "r",
                "--workers",
                "4",
                "--max-backoff",
                "1s",
                "--duration",
                "20s",
                "--gc-margin",
                "5s",
                "--no-fault-floor",
            ]) else {
                panic!("not qualify run");
            };
            let overrides = Overrides {
                duration: Some(Duration::from_secs(20)),
                gc_margin: Some(Duration::from_secs(5)),
                no_fault_floor: true,
            };
            assert_eq!(
                qualify_config(1, &args.config),
                Qualify::new(1, Some(4), Some(1000), overrides)
            );

            let Command::Qualify { command: QualifyCommand::Workers(args) } =
                command(&["qualify", "workers", "--root", "r"])
            else {
                panic!("not qualify workers");
            };
            assert_eq!(args.second_run_go_after, qualify::SECOND_RUN_GO_AFTER);
            assert_eq!((args.tag, args.workers), (None, None));
            let Command::Qualify { command: QualifyCommand::Workers(args) } = command(&[
                "qualify",
                "workers",
                "--root",
                "r",
                "--tag",
                "a",
                "--second-run-go-after",
                "3s",
            ]) else {
                panic!("not qualify workers");
            };
            assert_eq!(args.second_run_go_after, Duration::from_secs(3));
            let Command::Qualify { command: QualifyCommand::Verify(args) } =
                command(&["qualify", "verify", "--root", "r"])
            else {
                panic!("not qualify verify");
            };
            assert_eq!(args.done_timeout, DEFAULT_DONE_TIMEOUT);

            for bad in [
                &["qualify", "init", "--root", "r"][..],
                &["qualify", "init", "--root", "r", "--hosts", "1", "--mode", "storage"],
                &["qualify", "run", "--root", "r", "--hosts", "1"],
                &["qualify", "run", "--root", "r", "--gc"],
                &["qualify", "run", "--root", "r", "--kill-p", "0"],
                &["qualify", "workers", "--root", "r", "--duration", "1m"],
                &["qualify", "verify", "--root", "r", "--workers", "2"],
            ] {
                let argv = ["fs-stress"].iter().chain(bad);
                assert!(Cli::try_parse_from(argv).is_err(), "{bad:?}");
            }
        }

        #[test]
        fn bundle_takes_a_root_and_an_optional_output_and_exits_3_on_an_error() {
            let Command::Bundle(args) = command(&["bundle", "--root", "r"]) else {
                panic!("not bundle");
            };
            assert_eq!(args.root, PathBuf::from("r"));
            assert_eq!(args.output, None);
            let bundle = command(&["bundle", "--root", "r", "--output", "o.tar.gz"]);
            assert!(bundle.exits_3_on_error());
            let Command::Bundle(args) = bundle else {
                panic!("not bundle");
            };
            assert_eq!(args.output, Some(PathBuf::from("o.tar.gz")));
            assert!(Cli::try_parse_from(["fs-stress", "bundle"]).is_err());
        }

        #[test]
        fn qualify_verify_and_run_exit_3_on_an_error() {
            for (args, exits_3) in [
                (&["qualify", "verify", "--root", "r"][..], true),
                (&["qualify", "run", "--root", "r"], true),
                (&["qualify", "init", "--root", "r", "--hosts", "1"], false),
                (&["qualify", "workers", "--root", "r"], false),
                (&["qualify", "stop", "--root", "r"], false),
            ] {
                assert_eq!(command(args).exits_3_on_error(), exits_3, "{args:?}");
            }
        }

        #[test]
        fn human_bytes_picks_a_unit() {
            assert_eq!(human_bytes(0), "0.0 B");
            assert_eq!(human_bytes(1536), "1.5 KiB");
            assert_eq!(human_bytes(3 * 1024 * 1024 * 1024), "3.0 GiB");
            assert_eq!(human_bytes(u64::MAX), "16777216.0 TiB");
        }
    }
}
