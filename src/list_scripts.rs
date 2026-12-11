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

//! The `list-scripts` action.

use std::{path::Path, time::Duration};

use apache_avro::from_value;
use chrono::Utc;
use salobj::{domain::Domain, sal_info::SalInfo, topics::read_topic::ReadTopic};

use crate::cache::{self, CacheMode};
use crate::error::CliError;
use crate::topics::{
    AvailableScripts, DataSource, ScriptList, ScriptQueueLogeventAvailableScripts,
};

/// SAL component name of the ScriptQueue.
const COMPONENT: &str = "ScriptQueue";
/// Event the ScriptQueue publishes with its list of available scripts.
const TOPIC: &str = "logevent_availableScripts";

/// Retrieve the scripts available to the ScriptQueue with the given SAL index.
///
/// Relies on historical data: returns the last `availableScripts` event the
/// queue published, which may be old (see [`AvailableScripts::as_of`]). With
/// [`CacheMode::Use`], a cached copy younger than `max_age` is returned without
/// contacting Kafka; the output's `source` and `fetched_at` say which was used.
///
/// # Arguments
///
/// * `sal_index` - ScriptQueue SAL index (1 = Main Telescope, 2 = Auxiliary
///   Telescope).
/// * `filter` - Case-insensitive substrings; a script is kept only if its path
///   contains all of them. Empty keeps every script.
/// * `external_only` - Return only external scripts (`standard` is `None`).
/// * `standard_only` - Return only standard scripts (`external` is `None`).
/// * `cache_mode` - Whether to read and/or write the local cache.
///
/// # Errors
///
/// Only when fetching from Kafka (cache problems are never errors):
/// * [`CliError::SalInfo`] if the SAL component cannot be set up (e.g. the
///   environment is incomplete).
/// * [`CliError::NoData`] if no `availableScripts` event is received.
/// * [`CliError::Decode`] if the event cannot be decoded.
pub async fn list_scripts(
    sal_index: isize,
    filter: &[String],
    external_only: bool,
    standard_only: bool,
    cache_mode: CacheMode,
) -> Result<AvailableScripts, CliError> {
    let cache_path = cache::cache_file(COMPONENT, sal_index, TOPIC);

    if let (CacheMode::Use { max_age }, Some(path)) = (cache_mode, &cache_path)
        && let Some(output) = from_cache(
            path,
            sal_index,
            max_age,
            filter,
            external_only,
            standard_only,
        )
    {
        return Ok(output);
    }

    let scripts = fetch_from_kafka(sal_index).await?;
    let fetched_at = Utc::now();

    if cache_mode.writes() {
        match &cache_path {
            Some(path) => cache::store(path, &scripts, fetched_at),
            None => log::debug!("No cache location available; not caching."),
        }
    }

    Ok(AvailableScripts::from_script_list(
        &scripts,
        DataSource::Kafka,
        fetched_at,
        filter,
        external_only,
        standard_only,
    ))
}

/// Build the output from the cache file, if it holds usable data.
///
/// Returns `None` (a cache miss) if the file is missing, unreadable, corrupt,
/// older than `max_age`, or holds data for a different SAL index.
///
/// # Arguments
///
/// * `path` - Cache file to read, as returned by [`cache::cache_file`].
/// * `sal_index` - ScriptQueue SAL index the data must belong to.
/// * `max_age` - Maximum time since the data was fetched from Kafka.
/// * `filter` - Case-insensitive substrings; a script is kept only if its path
///   contains all of them. Empty keeps every script.
/// * `external_only` - Return only external scripts (`standard` is `None`).
/// * `standard_only` - Return only standard scripts (`external` is `None`).
fn from_cache(
    path: &Path,
    sal_index: isize,
    max_age: Duration,
    filter: &[String],
    external_only: bool,
    standard_only: bool,
) -> Option<AvailableScripts> {
    let entry = cache::load::<ScriptList>(path, max_age)?;
    if entry.data.sal_index as isize != sal_index {
        log::warn!(
            "Ignoring cache file {}: it holds SAL index {}, expected {sal_index}.",
            path.display(),
            entry.data.sal_index
        );
        return None;
    }
    log::info!("Using cached data fetched at {}.", entry.fetched_at);
    Some(AvailableScripts::from_script_list(
        &entry.data,
        DataSource::Cache,
        entry.fetched_at,
        filter,
        external_only,
        standard_only,
    ))
}

/// Fetch the last `availableScripts` event from Kafka (~10 s).
///
/// # Arguments
///
/// * `sal_index` - ScriptQueue SAL index (1 = Main Telescope, 2 = Auxiliary
///   Telescope).
///
/// # Errors
///
/// * [`CliError::SalInfo`] if the SAL component cannot be set up.
/// * [`CliError::NoData`] if no `availableScripts` event is received.
/// * [`CliError::Decode`] if the event cannot be decoded.
async fn fetch_from_kafka(sal_index: isize) -> Result<ScriptList, CliError> {
    log::info!(
        "Fetching {TOPIC} for {COMPONENT}:{sal_index} from Kafka (this takes a few seconds)..."
    );
    let domain = Domain::new();
    let sal_info = SalInfo::new(COMPONENT, sal_index).map_err(|e| CliError::SalInfo {
        component: COMPONENT.into(),
        index: sal_index,
        reason: e.to_string().trim_end_matches('.').to_string(),
    })?;

    log::debug!("Creating reader for {COMPONENT}:{sal_index} {TOPIC}...");
    let mut topic_reader = ReadTopic::new(TOPIC, &sal_info, &domain, 1);

    log::debug!("Retrieving last {TOPIC} message...");
    let raw = topic_reader
        .pop_back(false, Duration::from_millis(1))
        .await
        .ok_or_else(|| CliError::NoData {
            component: COMPONENT.into(),
            index: sal_index,
            topic: TOPIC.into(),
        })?;

    let parsed = from_value::<ScriptQueueLogeventAvailableScripts>(&raw).map_err(|source| {
        CliError::Decode {
            topic: TOPIC.into(),
            source,
        }
    })?;

    Ok(ScriptList::from_topic(&parsed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::topics::DataSource;
    use std::{env, fs, path::PathBuf};

    /// A unique cache file path per test, so tests can run in parallel.
    fn temp_cache_file(test_name: &str) -> PathBuf {
        env::temp_dir()
            .join(format!("rubin-queue-cli-test-{}", std::process::id()))
            .join(format!("{test_name}.json"))
    }

    fn sample(sal_index: i32) -> ScriptList {
        ScriptList {
            sal_index,
            efd_stamp: 1_796_079_136.194_599_6,
            standard: vec!["sleep.py".into(), "maintel/focus_sweep_lsstcam.py".into()],
            external: vec!["maintel/focus_telescope.py".into()],
        }
    }

    #[test]
    fn from_cache_returns_fresh_matching_entry() {
        let path = temp_cache_file("fresh");
        let fetched_at = Utc::now();
        cache::store(&path, &sample(1), fetched_at);

        let output = from_cache(&path, 1, Duration::from_secs(3600), &[], false, false)
            .expect("fresh entry for the right index should be a hit");

        assert_eq!(output.source, DataSource::Cache);
        assert_eq!(output.sal_index, 1);
        assert_eq!(
            output.fetched_at,
            fetched_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        );
        assert_eq!(output.standard.unwrap().len(), 2);
        assert_eq!(output.external.unwrap().len(), 1);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn from_cache_applies_filters_and_exclusions() {
        let path = temp_cache_file("filters");
        cache::store(&path, &sample(1), Utc::now());

        let output = from_cache(
            &path,
            1,
            Duration::from_secs(3600),
            &["FOCUS".to_string()],
            false,
            true,
        )
        .expect("should be a hit");

        assert_eq!(
            output.standard,
            Some(vec!["maintel/focus_sweep_lsstcam.py".to_string()])
        );
        assert!(output.external.is_none());
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn from_cache_misses_when_expired() {
        let path = temp_cache_file("expired");
        cache::store(&path, &sample(1), Utc::now() - chrono::Duration::hours(2));

        assert!(from_cache(&path, 1, Duration::from_secs(3600), &[], false, false).is_none());
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn from_cache_misses_on_other_sal_index() {
        let path = temp_cache_file("other-index");
        cache::store(&path, &sample(2), Utc::now());

        assert!(from_cache(&path, 1, Duration::from_secs(3600), &[], false, false).is_none());
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn from_cache_misses_when_file_is_missing() {
        let path = temp_cache_file("missing");
        let _ = fs::remove_file(&path);

        assert!(from_cache(&path, 1, Duration::from_secs(3600), &[], false, false).is_none());
    }
}
