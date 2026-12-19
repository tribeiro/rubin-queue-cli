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

//! The `show-schema` action.

use apache_avro::from_value;
use std::{path::Path, time::Duration};

use crate::cache::{self, CacheEntry, CacheMode};
use chrono::{DateTime, Utc};
use salobj::domain::Domain;
use salobj::sal_info::SalInfo;
use salobj::topics::base_sal_topic::BaseSALTopic;
use salobj::topics::{read_topic::ReadTopic, remote_command::RemoteCommand};

use crate::error::CliError;

use crate::topics::{
    DataSource, ScriptQueueCommandShowSchema, ScriptQueueLogeventConfigSchema, ScriptSchema,
};

/// SAL component name of the ScriptQueue.
const COMPONENT: &str = "ScriptQueue";
/// Event the ScriptQueue publishes with scripts configuration schema.
const TOPIC: &str = "logevent_configSchema";
/// Command used to retrieve script schema.
const COMMAND: &str = "command_showSchema";

/// Retrieve the configuration schema of a script.
///
/// With [`CacheMode::Use`], a cached copy younger than `max_age` is returned
/// without contacting the queue; otherwise the queue is asked for the schema
/// with `showSchema`. The YAML schema the queue publishes is parsed into a
/// JSON object (see [`ScriptSchema::schema`]).
///
/// # Arguments
///
/// * `sal_index` - ScriptQueue SAL index (1 = Main Telescope, 2 = Auxiliary
///   Telescope).
/// * `path` - Script path as returned by `list-scripts`, e.g.
///   "set_summary_state.py".
/// * `is_standard` - `true` for a standard script (ts_standardscripts),
///   `false` for an external one (ts_externalscripts).
/// * `cache_mode` - Whether to read and/or write the local cache.
///
/// # Errors
///
/// * [`CliError::SalInfo`] if the SAL component cannot be set up.
/// * [`CliError::CommandFailed`] if the queue rejects `showSchema`.
/// * [`CliError::NoData`] if no matching `configSchema` event is received.
/// * [`CliError::Decode`] if an event cannot be decoded.
/// * [`CliError::InvalidSchema`] if the published schema is not a YAML
///   mapping.
pub async fn show_schema(
    sal_index: isize,
    path: &str,
    is_standard: bool,
    cache_mode: CacheMode,
) -> Result<ScriptSchema, CliError> {
    let (event, source, fetched_at) =
        fetch_config_schema(sal_index, path, is_standard, cache_mode).await?;
    ScriptSchema::from_event(&event, source, fetched_at)
}

/// Get the `configSchema` event for a script, from the cache or the queue.
///
/// The raw event is cached (not the parsed schema), so changes to the parsing
/// apply to cached data too.
///
/// # Arguments
///
/// * `sal_index` - ScriptQueue SAL index.
/// * `path` - Script path as returned by `list-scripts`.
/// * `is_standard` - `true` for a standard script, `false` for an external
///   one.
/// * `cache_mode` - Whether to read and/or write the local cache.
///
/// # Returns
///
/// The event, where it came from, and when it was fetched from Kafka.
///
/// # Errors
///
/// See [`show_schema`], except [`CliError::InvalidSchema`].
async fn fetch_config_schema(
    sal_index: isize,
    path: &str,
    is_standard: bool,
    cache_mode: CacheMode,
) -> Result<(ScriptQueueLogeventConfigSchema, DataSource, DateTime<Utc>), CliError> {
    let cache_path = cache::cache_file(
        COMPONENT,
        sal_index,
        &format!("{TOPIC}-{path}-{is_standard}"),
    );
    if let (CacheMode::Use { max_age }, Some(c_path)) = (cache_mode, &cache_path)
        && let Some(entry) = from_cache(c_path, sal_index, path, is_standard, max_age)
    {
        return Ok((entry.data, DataSource::Cache, entry.fetched_at));
    }
    log::debug!("Starting Remote command and topic reader.");

    let domain = Domain::new();
    let sal_info = SalInfo::new(COMPONENT, sal_index).map_err(|e| CliError::SalInfo {
        component: COMPONENT.into(),
        index: sal_index,
        reason: e.to_string().trim_end_matches('.').to_string(),
    })?;
    let mut remote_command = RemoteCommand::new(COMMAND, &domain, &sal_info);
    remote_command.start().await;
    let mut topic_reader = ReadTopic::new(TOPIC, &sal_info, &domain, 1);
    topic_reader.start().await;
    let command_show_schema = {
        let mut command_show_schema = ScriptQueueCommandShowSchema::default()
            .with_timestamps()
            .with_sal_index(sal_index as i32)
            .with_private_seq_num(123)
            .with_private_origin(domain.get_origin() as i32)
            .with_private_identity(&domain.get_identity());
        command_show_schema.path = path.to_string();
        command_show_schema.isStandard = is_standard;
        command_show_schema
    };
    log::debug!("Sending command to the queue: {command_show_schema:?}.");
    remote_command
        .run_typed::<ScriptQueueCommandShowSchema>(
            &command_show_schema,
            Duration::from_secs(30),
            true,
        )
        .await
        .map_err(|ack| {
            CliError::command_failed(
                COMPONENT,
                sal_index,
                COMMAND,
                &ack,
                Some(
                    "Check that the script path and --external match the output of \
                     list-scripts",
                ),
            )
        })?;
    log::debug!("Waiting for config schema.");
    loop {
        let raw = topic_reader
            .pop_back(false, Duration::from_secs(5))
            .await
            .ok_or_else(|| CliError::NoData {
                component: COMPONENT.into(),
                index: sal_index,
                topic: TOPIC.into(),
            })?;
        let parsed = from_value::<ScriptQueueLogeventConfigSchema>(&raw).map_err(|source| {
            CliError::Decode {
                topic: TOPIC.into(),
                source,
            }
        })?;
        log::debug!("Received: {parsed:?}");
        if parsed.path == path && parsed.isStandard == is_standard {
            let fetched_at = Utc::now();
            if cache_mode.writes() {
                match &cache_path {
                    Some(c_path) => cache::store(c_path, &parsed, fetched_at),
                    None => log::debug!("No cache location available; not caching."),
                }
            }
            return Ok((parsed, DataSource::Kafka, fetched_at));
        }
    }
}

/// Load a cached `configSchema` event, if it is usable for this request.
///
/// Returns `None` (a cache miss) if the file is missing, unreadable, corrupt,
/// older than `max_age`, or holds the event for a different queue or script.
///
/// # Arguments
///
/// * `cache_file` - Cache file to read, as returned by [`cache::cache_file`].
/// * `sal_index` - ScriptQueue SAL index the event must belong to.
/// * `path` - Script path the event must be for.
/// * `is_standard` - Standard/external flag the event must have.
/// * `max_age` - Maximum time since the event was fetched from Kafka.
fn from_cache(
    cache_file: &Path,
    sal_index: isize,
    path: &str,
    is_standard: bool,
    max_age: Duration,
) -> Option<CacheEntry<ScriptQueueLogeventConfigSchema>> {
    let entry = cache::load::<ScriptQueueLogeventConfigSchema>(cache_file, max_age)?;
    let event = &entry.data;
    // The file name is sanitized, so different scripts could share a file
    // (e.g. "a/b.py" and "a_b.py"); check the content, not just the name.
    if event.sal_index as isize != sal_index
        || event.path != path
        || event.isStandard != is_standard
    {
        log::warn!(
            "Ignoring cache file {}: it holds {}:{} (standard={}), expected {sal_index}:{path} \
             (standard={is_standard}).",
            cache_file.display(),
            event.sal_index,
            event.path,
            event.isStandard
        );
        return None;
    }
    log::info!("Using cached data fetched at {}.", entry.fetched_at);
    Some(entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{env, fs, path::PathBuf};

    /// A unique cache file path per test, so tests can run in parallel.
    fn temp_cache_file(test_name: &str) -> PathBuf {
        env::temp_dir()
            .join(format!(
                "rubin-queue-cli-schema-test-{}",
                std::process::id()
            ))
            .join(format!("{test_name}.json"))
    }

    fn event(sal_index: i32, path: &str, is_standard: bool) -> ScriptQueueLogeventConfigSchema {
        // The generated struct has private fields, so struct-update syntax
        // is not available outside the topics module.
        let mut event = ScriptQueueLogeventConfigSchema::default();
        event.sal_index = sal_index;
        event.path = path.into();
        event.isStandard = is_standard;
        event.configSchema = "type: object\nproperties:\n  data:\n    type: array\n".into();
        event
    }

    fn hour() -> Duration {
        Duration::from_secs(3600)
    }

    #[test]
    fn from_cache_returns_matching_entry() {
        let file = temp_cache_file("match");
        let fetched_at = Utc::now();
        cache::store(&file, &event(1, "set_summary_state.py", true), fetched_at);

        let entry = from_cache(&file, 1, "set_summary_state.py", true, hour())
            .expect("matching fresh entry should be a hit");

        assert_eq!(entry.data.path, "set_summary_state.py");
        assert_eq!(entry.fetched_at, fetched_at);
        let _ = fs::remove_file(&file);
    }

    #[test]
    fn from_cache_misses_on_other_queue_script_or_kind() {
        let file = temp_cache_file("mismatch");
        cache::store(&file, &event(1, "set_summary_state.py", true), Utc::now());

        assert!(from_cache(&file, 2, "set_summary_state.py", true, hour()).is_none());
        assert!(from_cache(&file, 1, "sleep.py", true, hour()).is_none());
        assert!(from_cache(&file, 1, "set_summary_state.py", false, hour()).is_none());
        let _ = fs::remove_file(&file);
    }

    #[test]
    fn from_cache_misses_when_expired() {
        let file = temp_cache_file("expired");
        let old = Utc::now() - chrono::Duration::hours(2);
        cache::store(&file, &event(1, "set_summary_state.py", true), old);

        assert!(from_cache(&file, 1, "set_summary_state.py", true, hour()).is_none());
        let _ = fs::remove_file(&file);
    }

    #[test]
    fn cached_event_becomes_parsed_schema() {
        let file = temp_cache_file("parsed");
        cache::store(&file, &event(1, "set_summary_state.py", true), Utc::now());
        let entry = from_cache(&file, 1, "set_summary_state.py", true, hour()).unwrap();

        let output =
            ScriptSchema::from_event(&entry.data, DataSource::Cache, entry.fetched_at).unwrap();

        assert_eq!(output.source, DataSource::Cache);
        assert_eq!(
            output.schema.unwrap()["properties"]["data"]["type"],
            "array"
        );
        let _ = fs::remove_file(&file);
    }
}
