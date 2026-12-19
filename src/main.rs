// This file is part of rubin-queue-cli.
//
// Developed for the Vera C. Rubin Observatory Telescope and Site Systems.
// This product includes software developed by the LSST Project
// (https://www.lsst.org).
// See the COPYRIGHT file at the top-level directory of this distribution
// for details of code ownership.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

//! `rubin-queue-cli`: command-line interface to the Vera Rubin Observatory
//! ScriptQueue.
//!
//! Output contract (relied on by scripts and agents):
//! - stdout carries only the result, as a single line of JSON.
//! - stderr carries log lines and, on failure, one JSON error object
//!   (`{"error":{"kind":...,"message":...}}`).
//! - The exit code identifies the failure class (see [`CliError::exit_code`]).

use clap::{Parser, Subcommand};
use rubin_queue_cli::{
    add_script::{Location, add_script},
    cache::CacheMode,
    error::CliError,
    list_scripts::list_scripts,
    show_schema::show_schema,
};
use salobj::utils::cli::LogLevel;
use serde_json::{Value, json};
use simple_logger::SimpleLogger;
use std::{process::ExitCode, time::Duration};

/// Extra text shown at the end of `rubin-queue-cli --help`.
const MAIN_AFTER_HELP: &str = "\
Output:
  stdout  The result as a single line of JSON. Nothing else is written here.
  stderr  Log lines and, on failure, a JSON error object:
          {\"error\":{\"kind\":\"<kind>\",\"message\":\"<details>\"}}

Exit codes:
  0  Success.
  1  other: any other error (e.g. command not implemented yet).
  2  Invalid command-line usage (plain-text message from the parser).
  3  sal_info: could not set up the ScriptQueue component
     (check LSST_TOPIC_SUBNAME and the queue index).
  4  no_data: no message received from the queue
     (queue offline or broker unreachable; rerun with --log-level debug).
  5  decode: a message was received but could not be decoded
     (likely an interface/schema version mismatch).
  6  command_failed: the ScriptQueue rejected or did not acknowledge a
     command (e.g. showSchema for a script path that does not exist).
  7  invalid_schema: the ScriptQueue published a configuration schema that
     is not valid YAML (a problem in the script, not the CLI).
  8  invalid_config: the --config given to add is not a YAML mapping;
     nothing was sent to the queue.

Environment:
  LSST_TOPIC_SUBNAME             Required. Kafka topic namespace (e.g. the
                                 deployment environment).
  LSST_KAFKA_BROKER_ADDR         Kafka broker address(es), comma-separated.
  LSST_SCHEMA_REGISTRY_URL       Avro schema registry URL.
  LSST_KAFKA_SECURITY_USERNAME   Kafka SASL username.
  LSST_KAFKA_SECURITY_PASSWORD   Kafka SASL password.
  LSST_KAFKA_SECURITY_PROTOCOL   Kafka security protocol (default: SASL_SSL).
  LSST_KAFKA_SECURITY_MECHANISM  Kafka SASL mechanism.

Tip: use --log-level warn (or error) to keep stderr quiet when scripting.";

/// Extra text shown at the end of `rubin-queue-cli list-scripts --help`.
const LIST_SCRIPTS_AFTER_HELP: &str = "\
Output (JSON, one line on stdout):
  queue      \"MT\" or \"AT\" (\"unknown\" for an unexpected SAL index).
  sal_index  ScriptQueue SAL index (1 = MT, 2 = AT).
  as_of      UTC time (RFC 3339) the queue published this list. This is the
             last list published, so it can be days old.
  source     \"cache\" if read from the local cache, \"kafka\" if fetched now.
  fetched_at UTC time (RFC 3339) the data was fetched from Kafka.
  standard  Matching standard scripts (ts_standardscripts). Omitted with
             --external.
  external   Matching external scripts (ts_externalscripts). Omitted with
             --standard.
  total      Number of scripts available before filtering:
             {\"standard\": N, \"external\": M}.
  filter     The --filter values that were applied.

  An empty list means no script matched the filters; a missing list means it
  was excluded with --standard or --external.
  Script paths are relative to their package (e.g. \"maintel/track_target.py\")
  and are the values to pass as --path to show-schema and add.

Cache:
  Fetching from Kafka takes ~10 s, so the unfiltered list is cached on disk
  and reused for --max-age (default 1h); filters apply to cached data too.
  Use --refresh after the queue is restarted or its scripts are updated.
  Cache files live in the OS cache directory under
  rubin-queue-cli/<LSST_TOPIC_SUBNAME>/ (e.g. ~/Library/Caches on macOS,
  ~/.cache on Linux); deleting them is always safe. A cache problem never
  makes the command fail.

Examples:
  rubin-queue-cli list-scripts
  rubin-queue-cli list-scripts -f focus
  rubin-queue-cli list-scripts -q at -e -f latiss
  rubin-queue-cli list-scripts -f maintel -f flat --standard
  rubin-queue-cli list-scripts --refresh
  rubin-queue-cli list-scripts --max-age 10m";

/// Extra text shown at the end of `rubin-queue-cli show-schema --help`.
const SHOW_SCHEMA_AFTER_HELP: &str = "\
Output (JSON, one line on stdout):
  queue      \"MT\" or \"AT\" (\"unknown\" for an unexpected SAL index).
  sal_index  ScriptQueue SAL index (1 = MT, 2 = AT).
  path       The script path.
  standard   true for a standard script, false for an external one.
  as_of      UTC time (RFC 3339) the queue published this schema.
  source     \"cache\" if read from the local cache, \"kafka\" if fetched now.
  fetched_at UTC time (RFC 3339) the data was fetched from Kafka.
  schema     The script's configuration schema, a JSON Schema (draft 7)
             object; null if the script takes no configuration. A
             configuration passed to add must validate against it.

Fetching from the queue makes it load the script to report its schema, which
takes a few seconds. Schemas are cached like list-scripts (see
`list-scripts --help`); use --refresh after scripts are updated.

Examples:
  rubin-queue-cli show-schema -p set_summary_state.py
  rubin-queue-cli show-schema -q at -e -p auxtel/latiss_acquire.py
  rubin-queue-cli show-schema -p maintel/track_target.py --refresh";

/// Extra text shown at the end of `rubin-queue-cli add --help`.
const ADD_AFTER_HELP: &str = "\
This changes the queue: once the script runs, it commands real hardware.
Check the path with list-scripts and the configuration with show-schema first.

The configuration is parsed locally before anything is sent; if it is not a
YAML mapping the command fails with invalid_config and the queue is untouched.
It is not validated against the script's schema here: the queue does that when
it configures the script.

Output (JSON, one line on stdout):
  queue         \"MT\" or \"AT\" (\"unknown\" for an unexpected SAL index).
  sal_index     ScriptQueue SAL index (1 = MT, 2 = AT).
  script_index  SAL index the queue gave the new script (e.g. 100019); use it
                to find the script in LOVE. null if the queue did not report it.
  path          The script path.
  standard      true for a standard script, false for an external one.
  location      Where it was put: \"first\", \"last\", \"before\" or \"after\".
  relative_to   For before/after: the script index it was placed next to.
  config        The configuration sent, as JSON; null if empty.
  descr         The --descr text, if one was given.
  acked_at      UTC time (RFC 3339) the queue acknowledged the add.

Exit code 0 means the queue accepted the script. It does not mean the script
ran or succeeded: follow script_index in LOVE for that. If the command fails
with command_failed because no acknowledgement arrived, the script may still
have been added; check the queue before adding it again.

Examples:
  rubin-queue-cli add -p set_summary_state.py -c 'data: [[MTMount, ENABLED]]' \\
      --descr 'Enable MTMount for the night'
  rubin-queue-cli add -q at -p sleep.py -c 'sleep_for: 10' --location first
  rubin-queue-cli add -p sleep.py -c 'sleep_for: 10' --after 100019";

/// Command-line interface to the Vera Rubin Observatory ScriptQueue.
///
/// Lists the SAL scripts a ScriptQueue can run, shows their configuration
/// schemas, and adds scripts to the queue. Talks to the observatory Kafka/SAL
/// system, so the LSST_* environment variables must be set (see Environment
/// below).
#[derive(Parser)]
#[command(version, after_long_help = MAIN_AFTER_HELP)]
struct Cli {
    /// Minimum level of log messages written to stderr.
    #[arg(value_enum, long = "log-level", default_value_t = LogLevel::Info, global = true, display_order = 100)]
    log_level: LogLevel,

    /// Which ScriptQueue to talk to.
    #[arg(value_enum, short = 'q', long = "queue", default_value_t = Queue::MT, global = true, display_order = 99)]
    pub queue: Queue,

    #[command(subcommand)]
    pub action: Action,
}

impl Cli {
    pub fn get_log_level(&self) -> &LogLevel {
        &self.log_level
    }
}

/// Cache options shared by the commands that read data from Kafka.
///
/// Flattened into each such subcommand (not global), so they go after the
/// subcommand and clap checks their conflicts.
#[derive(clap::Args, Clone, Debug)]
pub struct CacheArgs {
    /// Ignore cached data: fetch from Kafka and update the cache.
    #[arg(long, conflicts_with = "no_cache", display_order = 96)]
    refresh: bool,
    /// Fetch from Kafka without reading or writing the cache.
    #[arg(long, display_order = 97)]
    no_cache: bool,
    /// Use cached data only if fetched less than DURATION ago, e.g. "10m",
    /// "1h", "2days". Older data is fetched again from Kafka.
    #[arg(
        long,
        value_name = "DURATION",
        default_value = "1h",
        value_parser = humantime::parse_duration,
        conflicts_with_all = ["refresh", "no_cache"],
        display_order = 98
    )]
    max_age: Duration,
}

impl CacheArgs {
    /// The [`CacheMode`] these flags select.
    fn mode(&self) -> CacheMode {
        cache_mode(self.refresh, self.no_cache, self.max_age)
    }
}

/// The CLI subcommands.
#[derive(Subcommand, Clone, Debug)]
pub enum Action {
    /// List the scripts available to the ScriptQueue, optionally filtered.
    ///
    /// Reads the last list of available scripts published by the queue and
    /// prints it as JSON. Use --filter to narrow it down, and --standard or
    /// --external to return only one of the two script packages. The list is
    /// cached locally (see Cache below).
    #[command(after_long_help = LIST_SCRIPTS_AFTER_HELP)]
    ListScripts {
        /// Only show scripts whose path contains TEXT (case-insensitive).
        /// Repeat to require all of them, e.g. `-f maintel -f flat`.
        #[arg(short = 'f', long = "filter", value_name = "TEXT")]
        filter: Vec<String>,
        /// Only return external scripts (ts_externalscripts).
        #[arg(short, long, conflicts_with = "standard")]
        external: bool,
        /// Only return standard scripts (ts_standardscripts).
        #[arg(short, long)]
        standard: bool,
        #[command(flatten)]
        cache: CacheArgs,
    },
    /// Show the configuration schema of a script, as a JSON Schema object.
    ///
    /// Asks the queue for the script's configuration schema (or reads it from
    /// the cache) and prints it as JSON, ready to validate a configuration
    /// against before adding the script.
    #[command(after_long_help = SHOW_SCHEMA_AFTER_HELP)]
    ShowSchema {
        /// Script path as returned by list-scripts, e.g. "maintel/track_target.py".
        #[arg(short, long)]
        path: String,
        /// The script is an external script (ts_externalscripts). Without this
        /// flag it is assumed to be a standard script (ts_standardscripts).
        #[arg(short, long)]
        external: bool,
        #[command(flatten)]
        cache: CacheArgs,
    },
    /// Add a script to the queue (changes the queue; see below).
    ///
    /// Sends the script with its configuration to the queue and waits for the
    /// queue to accept it. By default the script goes to the end of the queue.
    #[command(after_long_help = ADD_AFTER_HELP)]
    Add {
        /// Script path as returned by list-scripts, e.g. "maintel/track_target.py".
        #[arg(short = 'p', long = "path")]
        path: String,
        /// The script is an external script (ts_externalscripts). Without this
        /// flag it is assumed to be a standard script (ts_standardscripts).
        #[arg(short, long)]
        external: bool,
        /// Script configuration as a YAML mapping, e.g. 'data: [[MTMount, ENABLED]]'.
        /// It must validate against the script's schema (see show-schema).
        #[arg(
            short = 'c',
            long = "config",
            value_name = "YAML",
            allow_hyphen_values = true
        )]
        config: String,
        /// Put the script at the end of the queue (last) or the front (first,
        /// so it runs next).
        #[arg(
            long,
            value_enum,
            default_value_t = LocationArg::Last,
            conflicts_with_all = ["before", "after"]
        )]
        location: LocationArg,
        /// Put the script just before the queued script with this SAL index.
        #[arg(long, value_name = "SCRIPT_INDEX", conflicts_with = "after")]
        before: Option<i32>,
        /// Put the script just after the queued script with this SAL index.
        #[arg(long, value_name = "SCRIPT_INDEX")]
        after: Option<i32>,
        /// Short description of why you are running the script; shown with
        /// the script in LOVE, e.g. "Enable MTMount for the night".
        #[arg(long, value_name = "TEXT")]
        descr: Option<String>,
        /// How long to wait for the queue to acknowledge the add, e.g. "30s".
        #[arg(
            long,
            value_name = "DURATION",
            default_value = "30s",
            value_parser = humantime::parse_duration
        )]
        timeout: Duration,
    },
}

/// `add --location` values.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocationArg {
    /// Front of the queue: the script runs next.
    First,
    /// End of the queue, after every script already queued.
    Last,
}

/// Combine `add --location`, `--before` and `--after` into a [`Location`].
///
/// # Arguments
///
/// * `location` - `--location`: first or last; used when neither `before`
///   nor `after` is given (clap rejects combining them).
/// * `before` - `--before`: SAL index of the script to go in front of.
/// * `after` - `--after`: SAL index of the script to go behind.
fn add_location(location: LocationArg, before: Option<i32>, after: Option<i32>) -> Location {
    match (before, after) {
        (Some(index), _) => Location::Before(index),
        (None, Some(index)) => Location::After(index),
        (None, None) => match location {
            LocationArg::First => Location::First,
            LocationArg::Last => Location::Last,
        },
    }
}

/// The ScriptQueue instances at the summit.
#[derive(clap::ValueEnum, Clone, Debug, Default)]
enum Queue {
    /// Simonyi Main Telescope queue (SAL index 1).
    #[default]
    MT,
    /// Auxiliary Telescope queue (SAL index 2).
    AT,
}

impl Queue {
    /// SAL index of the ScriptQueue for this queue.
    fn sal_index(&self) -> isize {
        match self {
            Queue::MT => 1,
            Queue::AT => 2,
        }
    }
}

/// Translate the cache flags (see [`CacheArgs`]) into a [`CacheMode`].
///
/// # Arguments
///
/// * `refresh` - `--refresh`: fetch from Kafka and update the cache.
/// * `no_cache` - `--no-cache`: fetch from Kafka without touching the cache.
///   Takes precedence over `refresh` (clap rejects both together anyway).
/// * `max_age` - `--max-age`: how old cached data may be; used only when
///   neither flag is set.
fn cache_mode(refresh: bool, no_cache: bool, max_age: Duration) -> CacheMode {
    if no_cache {
        CacheMode::Disabled
    } else if refresh {
        CacheMode::Refresh
    } else {
        CacheMode::Use { max_age }
    }
}

/// Execute the requested action and return its JSON result.
///
/// # Arguments
///
/// * `cli` - Parsed command line: the action to run with its arguments, and
///   the global options (queue, log level).
///
/// # Errors
///
/// Returns the action's [`CliError`].
async fn run(cli: &Cli) -> Result<Value, CliError> {
    match &cli.action {
        Action::ListScripts {
            filter,
            external,
            standard,
            cache,
        } => {
            log::info!(
                "Listing scripts for ScriptQueue:{} ({:?})...",
                cli.queue.sal_index(),
                cli.queue
            );
            let cache_mode = cache.mode();
            Ok(json!(
                list_scripts(
                    cli.queue.sal_index(),
                    filter,
                    *external,
                    *standard,
                    cache_mode
                )
                .await?
            ))
        }
        Action::ShowSchema {
            path,
            external,
            cache,
        } => {
            log::info!("Show schema for {path} (external={external}).");
            let cache_mode = cache.mode();
            Ok(json!(
                show_schema(cli.queue.sal_index(), path, !*external, cache_mode).await?
            ))
        }
        Action::Add {
            path,
            external,
            config,
            location,
            before,
            after,
            descr,
            timeout,
        } => {
            let location = add_location(*location, *before, *after);
            log::info!(
                "Adding {path} (external={external}) to ScriptQueue:{} at {location:?} \
                 with config: {config}",
                cli.queue.sal_index()
            );
            Ok(json!(
                add_script(
                    cli.queue.sal_index(),
                    path,
                    !*external,
                    config,
                    descr.as_deref(),
                    location,
                    *timeout
                )
                .await?
            ))
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();

    let log_level = match cli.get_log_level() {
        LogLevel::Trace => log::LevelFilter::Trace,
        LogLevel::Debug => log::LevelFilter::Debug,
        LogLevel::Info => log::LevelFilter::Info,
        LogLevel::Warn => log::LevelFilter::Warn,
        LogLevel::Error => log::LevelFilter::Error,
    };

    if let Err(e) = SimpleLogger::new().with_level(log_level).init() {
        let err = CliError::Other(format!("failed to initialize logger: {e}"));
        eprintln!("{}", err.to_json());
        return ExitCode::from(err.exit_code());
    }

    match run(&cli).await {
        Ok(value) => {
            println!("{value}");
            log::info!("Done.");
            ExitCode::SUCCESS
        }
        Err(err) => {
            log::error!("{err}");
            eprintln!("{}", err.to_json());
            ExitCode::from(err.exit_code())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{CommandFactory, error::ErrorKind};

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("rubin-queue-cli").chain(args.iter().copied()))
    }

    /// Unpack the `list-scripts` arguments, failing for any other action.
    fn list_scripts_args(cli: &Cli) -> (&Vec<String>, bool, bool, &CacheArgs) {
        match &cli.action {
            Action::ListScripts {
                filter,
                external,
                standard,
                cache,
            } => (filter, *external, *standard, cache),
            other => panic!("expected list-scripts, got {other:?}"),
        }
    }

    /// Unpack the `show-schema` arguments, failing for any other action.
    fn show_schema_args(cli: &Cli) -> (&str, bool, &CacheArgs) {
        match &cli.action {
            Action::ShowSchema {
                path,
                external,
                cache,
            } => (path, *external, cache),
            other => panic!("expected show-schema, got {other:?}"),
        }
    }

    #[test]
    fn clap_definition_is_valid() {
        Cli::command().debug_assert();
    }

    #[test]
    fn defaults() {
        let cli = parse(&["list-scripts"]).unwrap();
        let (filter, external, standard, cache) = list_scripts_args(&cli);

        assert!(matches!(cli.queue, Queue::MT));
        assert!(matches!(cli.get_log_level(), LogLevel::Info));
        assert!(filter.is_empty());
        assert!(!external && !standard);
        assert_eq!(
            cache.mode(),
            CacheMode::Use {
                max_age: Duration::from_secs(3600)
            }
        );
    }

    #[test]
    fn global_options_work_after_the_subcommand() {
        let cli = parse(&["list-scripts", "-q", "at", "--log-level", "warn"]).unwrap();
        assert!(matches!(cli.queue, Queue::AT));
        assert!(matches!(cli.get_log_level(), LogLevel::Warn));

        let cli = parse(&["--queue", "at", "list-scripts"]).unwrap();
        assert!(matches!(cli.queue, Queue::AT));
    }

    #[test]
    fn filter_is_repeatable() {
        let cli = parse(&["list-scripts", "-f", "maintel", "--filter", "flat"]).unwrap();
        let (filter, ..) = list_scripts_args(&cli);
        assert_eq!(filter, &vec!["maintel".to_string(), "flat".to_string()]);
    }

    #[test]
    fn cache_flags_go_after_the_subcommand() {
        let cli = parse(&["list-scripts", "--refresh"]).unwrap();
        assert_eq!(list_scripts_args(&cli).3.mode(), CacheMode::Refresh);

        let cli = parse(&["show-schema", "-p", "sleep.py", "--no-cache"]).unwrap();
        assert_eq!(show_schema_args(&cli).2.mode(), CacheMode::Disabled);

        let cli = parse(&["list-scripts", "-f", "focus", "--max-age", "10m"]).unwrap();
        assert_eq!(
            list_scripts_args(&cli).3.mode(),
            CacheMode::Use {
                max_age: Duration::from_secs(600)
            }
        );
    }

    #[test]
    fn cache_flags_are_rejected_before_the_subcommand() {
        let err = parse(&["--refresh", "list-scripts"]).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::UnknownArgument);
    }

    #[test]
    fn add_does_not_take_cache_flags() {
        let err = parse(&["add", "-p", "sleep.py", "-c", "{}", "--refresh"])
            .err()
            .unwrap();
        assert_eq!(err.kind(), ErrorKind::UnknownArgument);
    }

    #[test]
    fn max_age_accepts_human_durations() {
        let cli = parse(&["list-scripts", "--max-age", "2days"]).unwrap();
        assert_eq!(
            list_scripts_args(&cli).3.max_age,
            Duration::from_secs(2 * 86_400)
        );
    }

    #[test]
    fn max_age_rejects_garbage() {
        let err = parse(&["list-scripts", "--max-age", "soon"]).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::ValueValidation);
    }

    #[test]
    fn conflicting_flags_are_rejected() {
        for args in [
            &["list-scripts", "-e", "-s"][..],
            &["list-scripts", "--refresh", "--no-cache"],
            &["list-scripts", "--refresh", "--max-age", "5m"],
            &["list-scripts", "--no-cache", "--max-age", "5m"],
            &["show-schema", "-p", "sleep.py", "--refresh", "--no-cache"],
            &[
                "show-schema",
                "-p",
                "sleep.py",
                "--refresh",
                "--max-age",
                "5m",
            ],
        ] {
            let err = parse(args)
                .err()
                .unwrap_or_else(|| panic!("{args:?} should fail"));
            assert_eq!(err.kind(), ErrorKind::ArgumentConflict, "{args:?}");
        }
    }

    #[test]
    fn unknown_queue_is_rejected() {
        let err = parse(&["list-scripts", "-q", "lsst"]).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::InvalidValue);
    }

    #[test]
    fn show_schema_parses_path_and_kind() {
        let cli = parse(&["show-schema", "-p", "set_summary_state.py"]).unwrap();
        let (path, external, _) = show_schema_args(&cli);
        assert_eq!((path, external), ("set_summary_state.py", false));

        let cli = parse(&[
            "show-schema",
            "--path",
            "auxtel/latiss_acquire.py",
            "--external",
            "-q",
            "at",
        ])
        .unwrap();
        let (path, external, _) = show_schema_args(&cli);
        assert_eq!((path, external), ("auxtel/latiss_acquire.py", true));
        assert!(matches!(cli.queue, Queue::AT));
    }

    #[test]
    fn show_schema_requires_path() {
        let err = parse(&["show-schema"]).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
    }

    /// Unpack the `add` location and timeout, failing for any other action.
    fn add_args(cli: &Cli) -> (Location, Duration) {
        match &cli.action {
            Action::Add {
                location,
                before,
                after,
                timeout,
                ..
            } => (add_location(*location, *before, *after), *timeout),
            other => panic!("expected add, got {other:?}"),
        }
    }

    #[test]
    fn add_defaults_to_end_of_queue_and_30s() {
        let cli = parse(&["add", "-p", "sleep.py", "-c", "sleep_for: 1"]).unwrap();
        assert_eq!(add_args(&cli), (Location::Last, Duration::from_secs(30)));
    }

    #[test]
    fn add_location_options() {
        let base = ["add", "-p", "sleep.py", "-c", "sleep_for: 1"];
        for (extra, expected) in [
            (&["--location", "first"][..], Location::First),
            (&["--location", "last"], Location::Last),
            (&["--before", "100019"], Location::Before(100019)),
            (&["--after", "100019"], Location::After(100019)),
        ] {
            let args: Vec<&str> = base.iter().chain(extra).copied().collect();
            let cli = parse(&args).unwrap();
            assert_eq!(add_args(&cli).0, expected, "{extra:?}");
        }
    }

    #[test]
    fn add_location_options_conflict() {
        let base = ["add", "-p", "sleep.py", "-c", "sleep_for: 1"];
        for extra in [
            &["--before", "1", "--after", "2"][..],
            &["--location", "first", "--before", "1"],
            &["--location", "last", "--after", "1"],
        ] {
            let args: Vec<&str> = base.iter().chain(extra).copied().collect();
            let err = parse(&args).err().unwrap();
            assert_eq!(err.kind(), ErrorKind::ArgumentConflict, "{extra:?}");
        }
    }

    #[test]
    fn add_config_may_start_with_a_hyphen() {
        let cli = parse(&["add", "-p", "a.py", "-c", "---\nsleep_for: 1"]).unwrap();
        match &cli.action {
            Action::Add { config, .. } => assert_eq!(config, "---\nsleep_for: 1"),
            other => panic!("expected add, got {other:?}"),
        }
    }

    #[test]
    fn add_descr_is_optional() {
        let cli = parse(&["add", "-p", "a.py", "-c", ""]).unwrap();
        match &cli.action {
            Action::Add { descr, .. } => assert_eq!(descr, &None),
            other => panic!("expected add, got {other:?}"),
        }

        let cli = parse(&["add", "-p", "a.py", "-c", "", "--descr", "Why I run it"]).unwrap();
        match &cli.action {
            Action::Add { descr, .. } => assert_eq!(descr.as_deref(), Some("Why I run it")),
            other => panic!("expected add, got {other:?}"),
        }
    }

    #[test]
    fn add_timeout_accepts_human_durations() {
        let cli = parse(&["add", "-p", "a.py", "-c", "", "--timeout", "2m"]).unwrap();
        assert_eq!(add_args(&cli).1, Duration::from_secs(120));
    }

    #[test]
    fn add_requires_path_and_config() {
        let err = parse(&["add", "-p", "sleep.py"]).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
    }

    #[test]
    fn queue_maps_to_sal_index() {
        assert_eq!(Queue::MT.sal_index(), 1);
        assert_eq!(Queue::AT.sal_index(), 2);
    }

    #[test]
    fn cache_mode_follows_flags() {
        let hour = Duration::from_secs(3600);
        assert_eq!(
            cache_mode(false, false, hour),
            CacheMode::Use { max_age: hour }
        );
        assert_eq!(cache_mode(true, false, hour), CacheMode::Refresh);
        assert_eq!(cache_mode(false, true, hour), CacheMode::Disabled);
        assert_eq!(cache_mode(true, true, hour), CacheMode::Disabled);
    }
}
