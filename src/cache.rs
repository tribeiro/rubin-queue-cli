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

//! Local on-disk cache for data fetched from Kafka.
//!
//! Fetching a topic's last message from Kafka takes ~10 s, mostly in client
//! setup, while data such as the list of available scripts changes rarely. The
//! cache stores the decoded data together with the time it was fetched, and is
//! used until it is older than a maximum age.
//!
//! Files live in the OS cache directory, one per environment and topic:
//! `<cache dir>/rubin-queue-cli/<LSST_TOPIC_SUBNAME>/<component>-<index>-<topic>.json`,
//! e.g. `~/Library/Caches/rubin-queue-cli/base/ScriptQueue-1-logevent_availableScripts.json`
//! on macOS or `~/.cache/rubin-queue-cli/...` on Linux.
//!
//! The cache never causes a command to fail: an unreadable, corrupt, or
//! outdated cache file is treated as a miss, and a failure to write one is
//! logged as a warning.

use std::{env, fs, path::Path, path::PathBuf, time::Duration};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

/// Version of the cache file format. Bump it when the stored data changes
/// shape, so files written by older versions are treated as misses.
const FORMAT_VERSION: u32 = 1;

/// How a command uses the cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheMode {
    /// Use cached data younger than `max_age`; otherwise fetch from Kafka and
    /// update the cache.
    Use { max_age: Duration },
    /// Always fetch from Kafka, then update the cache.
    Refresh,
    /// Always fetch from Kafka; do not read or write the cache.
    Disabled,
}

impl CacheMode {
    /// Whether data fetched from Kafka should be written to the cache.
    pub fn writes(&self) -> bool {
        !matches!(self, CacheMode::Disabled)
    }
}

/// A cache file: the data plus when it was fetched.
#[derive(Debug, Serialize, Deserialize)]
pub struct CacheEntry<T> {
    /// Cache file format version (see `FORMAT_VERSION` in this module).
    pub format_version: u32,
    /// When the data was fetched from Kafka.
    pub fetched_at: DateTime<Utc>,
    /// The cached data.
    pub data: T,
}

/// Replace characters that are unsafe in a file name with `_`.
///
/// Keeps ASCII letters, digits, `-`, `_` and `.`. A result that is empty or
/// made only of dots (`.`, `..`) is prefixed with `_` so it cannot refer to a
/// directory.
///
/// # Arguments
///
/// * `name` - File or directory name to clean, e.g. an `LSST_TOPIC_SUBNAME`
///   value.
fn sanitize(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    // Avoid empty names and the special "." / ".." directory names.
    if cleaned.chars().all(|c| c == '.') {
        format!("_{cleaned}")
    } else {
        cleaned
    }
}

/// Path of the cache file for a component's topic.
///
/// Returns `None`, which disables the cache for this run, when the OS cache
/// directory is unknown or `LSST_TOPIC_SUBNAME` is not set. The latter also
/// makes the Kafka fetch fail with a clear error.
///
/// # Arguments
///
/// * `component` - SAL component name, e.g. "ScriptQueue".
/// * `index` - SAL index of the component, e.g. 1 for the MT ScriptQueue.
/// * `topic` - SAL topic name, e.g. "logevent_availableScripts".
pub fn cache_file(component: &str, index: isize, topic: &str) -> Option<PathBuf> {
    let subname = env::var("LSST_TOPIC_SUBNAME").ok()?;
    let dir = dirs::cache_dir()?
        .join(env!("CARGO_PKG_NAME"))
        .join(sanitize(&subname));
    Some(dir.join(sanitize(&format!("{component}-{index}-{topic}.json"))))
}

/// Load a cache entry if it exists, is readable, and is not older than
/// `max_age`. Any problem is logged and reported as a miss (`None`).
///
/// # Arguments
///
/// * `path` - Cache file to read, as returned by [`cache_file`].
/// * `max_age` - Maximum time since the data was fetched from Kafka; older
///   entries are a miss. A `fetched_at` in the future counts as age zero.
pub fn load<T: DeserializeOwned>(path: &Path, max_age: Duration) -> Option<CacheEntry<T>> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            log::debug!("No cache file at {}.", path.display());
            return None;
        }
        Err(e) => {
            log::warn!("Ignoring unreadable cache file {}: {e}.", path.display());
            return None;
        }
    };

    let entry: CacheEntry<T> = match serde_json::from_str(&text) {
        Ok(entry) => entry,
        Err(e) => {
            log::warn!("Ignoring corrupt cache file {}: {e}.", path.display());
            return None;
        }
    };

    if entry.format_version != FORMAT_VERSION {
        log::debug!(
            "Ignoring cache file {} with format version {} (expected {FORMAT_VERSION}).",
            path.display(),
            entry.format_version
        );
        return None;
    }

    // A fetched_at in the future (clock change) counts as age zero.
    let age = (Utc::now() - entry.fetched_at)
        .to_std()
        .unwrap_or(Duration::ZERO);
    if age > max_age {
        log::debug!(
            "Cache file {} is {} old, older than --max-age {}.",
            path.display(),
            humantime::format_duration(Duration::from_secs(age.as_secs())),
            humantime::format_duration(max_age)
        );
        return None;
    }

    log::debug!(
        "Using cache file {} ({} old).",
        path.display(),
        humantime::format_duration(Duration::from_secs(age.as_secs()))
    );
    Some(entry)
}

/// Write a cache entry atomically (temporary file + rename), so concurrent
/// runs never read a partial file. Failures are logged as warnings.
///
/// # Arguments
///
/// * `path` - Cache file to write, as returned by [`cache_file`]. Missing
///   parent directories are created.
/// * `data` - Data to cache; stored as JSON together with `fetched_at` and the
///   current `FORMAT_VERSION`.
/// * `fetched_at` - When `data` was fetched from Kafka. [`load`] measures the
///   entry's age from this time.
pub fn store<T: Serialize>(path: &Path, data: &T, fetched_at: DateTime<Utc>) {
    let entry = CacheEntry {
        format_version: FORMAT_VERSION,
        fetched_at,
        data,
    };
    if let Err(e) = write_atomic(path, &entry) {
        log::warn!("Could not write cache file {}: {e}.", path.display());
    } else {
        log::debug!("Wrote cache file {}.", path.display());
    }
}

/// Serialize `value` as JSON to a temporary file next to `path`, then rename
/// it over `path`. The temporary file is removed if any step fails.
///
/// # Arguments
///
/// * `path` - Destination file. Missing parent directories are created.
/// * `value` - Value to serialize as JSON.
///
/// # Errors
///
/// Returns the I/O (or serialization) error of the first step that fails.
fn write_atomic<T: Serialize>(path: &Path, value: &T) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension(format!("json.{}.tmp", std::process::id()));
    let result = serde_json::to_vec(value)
        .map_err(std::io::Error::other)
        .and_then(|bytes| fs::write(&tmp, bytes))
        .and_then(|()| fs::rename(&tmp, path));
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_replaces_unsafe_characters() {
        assert_eq!(sanitize("base"), "base");
        assert_eq!(sanitize("a/b c"), "a_b_c");
        assert_eq!(sanitize(".."), "_..");
        assert_eq!(sanitize(""), "_");
    }

    #[test]
    fn store_then_load_round_trips_and_expires() {
        let dir = env::temp_dir().join(format!("rubin-queue-cli-test-{}", std::process::id()));
        let path = dir.join("entry.json");

        store(&path, &vec!["a.py".to_string()], Utc::now());
        let entry: CacheEntry<Vec<String>> =
            load(&path, Duration::from_secs(60)).expect("fresh entry should load");
        assert_eq!(entry.data, vec!["a.py".to_string()]);

        let old = Utc::now() - chrono::Duration::hours(2);
        store(&path, &vec!["b.py".to_string()], old);
        assert!(load::<Vec<String>>(&path, Duration::from_secs(3600)).is_none());

        fs::write(&path, "not json").unwrap();
        assert!(load::<Vec<String>>(&path, Duration::from_secs(3600)).is_none());

        let _ = fs::remove_dir_all(&dir);
    }
}
