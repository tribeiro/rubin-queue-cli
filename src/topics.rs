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

//! ScriptQueue topic types and the CLI's output types built from them.
//!
//! The raw SAL topic structs (e.g. `ScriptQueueLogeventAvailableScripts`) are
//! generated from ts_xml by `ts_xml_define!`. The types here reshape them into
//! JSON that is easy to read for people and agents.

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use ts_xml_define::ts_xml_define;

use crate::error::CliError;

ts_xml_define!(ScriptQueue);

/// Queue name for a ScriptQueue SAL index: "MT" (1), "AT" (2), or "unknown".
///
/// # Arguments
///
/// * `sal_index` - ScriptQueue SAL index.
pub(crate) fn queue_label(sal_index: i32) -> String {
    match sal_index {
        1 => "MT",
        2 => "AT",
        _ => "unknown",
    }
    .to_string()
}

/// The unfiltered script lists from one `availableScripts` event.
///
/// This is what the cache stores, so filters and `--standard`/`--external`
/// can be applied to cached data the same way as to fresh data.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScriptList {
    /// ScriptQueue SAL index (1 = MT, 2 = AT).
    pub sal_index: i32,
    /// `private_efdStamp` of the event: UTC unix seconds at which the queue
    /// published it.
    pub efd_stamp: f64,
    /// Standard script paths (ts_standardscripts).
    pub standard: Vec<String>,
    /// External script paths (ts_externalscripts).
    pub external: Vec<String>,
}

/// Split a SAL colon-separated list, dropping empty entries.
///
/// An empty string gives an empty vector, not `[""]`.
///
/// # Arguments
///
/// * `list` - Colon-separated script paths, as in the `standard` and
///   `external` fields of `availableScripts`, e.g. "sleep.py:maintel/track_target.py".
fn split_scripts(list: &str) -> Vec<String> {
    list.split(':')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

impl ScriptList {
    /// Build from a raw `availableScripts` event.
    ///
    /// # Arguments
    ///
    /// * `topic` - Decoded `availableScripts` event. Its colon-separated
    ///   script lists are split, and its `private_efdStamp` (UTC) is kept as
    ///   `efd_stamp`.
    pub fn from_topic(topic: &ScriptQueueLogeventAvailableScripts) -> Self {
        Self {
            sal_index: topic.sal_index,
            efd_stamp: topic.private_efd_stamp,
            standard: split_scripts(&topic.standard),
            external: split_scripts(&topic.external),
        }
    }
}

/// Where the data in an output came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DataSource {
    /// Read from the local cache.
    Cache,
    /// Fetched from Kafka during this run.
    Kafka,
}

/// Number of scripts the queue reported, before any filtering.
#[derive(Default, Debug, Serialize)]
pub struct Total {
    /// Number of standard scripts (ts_standardscripts).
    standard: usize,
    /// Number of external scripts (ts_externalscripts).
    external: usize,
}

/// Output of `list-scripts`: the scripts a ScriptQueue can run.
///
/// Serialized as one JSON object. `standard`/`external` are omitted when
/// excluded with `--external`/`--standard`; an empty list means no script
/// matched the filters.
#[derive(Debug, Serialize)]
pub struct AvailableScripts {
    /// Queue name: "MT", "AT", or "unknown" for an unexpected SAL index.
    pub queue: String,
    /// ScriptQueue SAL index (1 = MT, 2 = AT).
    pub sal_index: i32,
    /// UTC time (RFC 3339, millisecond precision) at which the queue published
    /// this list, from `private_efdStamp`; "unknown" if it cannot be
    /// converted. The list is historical data and may be old.
    pub as_of: String,
    /// Whether the data was read from the local cache or fetched from Kafka.
    pub source: DataSource,
    /// UTC time (RFC 3339) at which the data was fetched from Kafka. Equal to
    /// roughly now when `source` is "kafka".
    pub fetched_at: String,
    /// Standard script paths that match the filters; `None` if excluded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub standard: Option<Vec<String>>,
    /// External script paths that match the filters; `None` if excluded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external: Option<Vec<String>>,
    /// Script counts before filtering.
    pub total: Total,
    /// The filters that were applied (as given, before lowercasing).
    pub filter: Vec<String>,
}

/// Convert a UTC unix timestamp in seconds to an RFC 3339 string with
/// millisecond precision and a `Z` suffix, e.g. "2026-11-30T22:52:16.194Z".
///
/// Returns `None` if the timestamp is out of range. The input must be UTC:
/// SAL `private_sndStamp` and `private_kafkaStamp` are TAI (37 s ahead) and
/// need converting first; `private_efdStamp` is already UTC.
///
/// # Arguments
///
/// * `utc` - UTC unix timestamp in seconds, with fractional seconds.
fn unix_to_utc_string(utc: f64) -> Option<String> {
    let secs = utc.floor() as i64;
    let nanos = ((utc - utc.floor()) * 1e9).round().min(999_999_999.0) as u32;
    DateTime::<Utc>::from_timestamp(secs, nanos)
        .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Millis, true))
}

impl AvailableScripts {
    /// Build the output from an unfiltered [`ScriptList`].
    ///
    /// Applies `filter` (case-insensitive; a path must contain every entry)
    /// and drops the list excluded by `external_only`/`standard_only`.
    /// `total` is counted before filtering.
    ///
    /// # Arguments
    ///
    /// * `scripts` - Unfiltered script lists, fresh from Kafka or from the
    ///   cache.
    /// * `source` - Where `scripts` came from; reported as `source`.
    /// * `fetched_at` - When `scripts` was fetched from Kafka; reported as
    ///   `fetched_at`.
    /// * `filter` - Case-insensitive substrings; a script is kept only if its
    ///   path contains all of them. Empty keeps every script.
    /// * `external_only` - Leave out the standard list (`standard` is `None`).
    /// * `standard_only` - Leave out the external list (`external` is `None`).
    pub fn from_script_list(
        scripts: &ScriptList,
        source: DataSource,
        fetched_at: DateTime<Utc>,
        filter: &[String],
        external_only: bool,
        standard_only: bool,
    ) -> Self {
        let filter_lc: Vec<String> = filter.iter().map(|f| f.to_lowercase()).collect();
        let select = |list: &[String]| -> Vec<String> {
            list.iter()
                .filter(|s| {
                    let s = s.to_lowercase();
                    filter_lc.iter().all(|f| s.contains(f.as_str()))
                })
                .cloned()
                .collect()
        };

        Self {
            queue: queue_label(scripts.sal_index),
            sal_index: scripts.sal_index,
            as_of: unix_to_utc_string(scripts.efd_stamp).unwrap_or_else(|| "unknown".into()),
            source,
            fetched_at: fetched_at.to_rfc3339_opts(SecondsFormat::Millis, true),
            standard: (!external_only).then(|| select(&scripts.standard)),
            external: (!standard_only).then(|| select(&scripts.external)),
            total: Total {
                standard: scripts.standard.len(),
                external: scripts.external.len(),
            },
            filter: filter.to_vec(),
        }
    }
}

/// Output of `show-schema`: the configuration schema of one script.
///
/// Serialized as one JSON object. `schema` is the script's JSON Schema as a
/// JSON object, or `null` if the script takes no configuration.
#[derive(Debug, Serialize)]
pub struct ScriptSchema {
    /// Queue name: "MT", "AT", or "unknown" for an unexpected SAL index.
    pub queue: String,
    /// ScriptQueue SAL index (1 = MT, 2 = AT).
    pub sal_index: i32,
    /// Script path, relative to its package, e.g. "set_summary_state.py".
    pub path: String,
    /// `true` for a standard script (ts_standardscripts), `false` for an
    /// external one (ts_externalscripts).
    pub standard: bool,
    /// UTC time (RFC 3339) at which the queue published this schema, from
    /// `private_efdStamp`; "unknown" if it cannot be converted.
    pub as_of: String,
    /// Whether the data was read from the local cache or fetched from Kafka.
    pub source: DataSource,
    /// UTC time (RFC 3339) at which the data was fetched from Kafka.
    pub fetched_at: String,
    /// JSON Schema (draft 7) of the script configuration; `None` (`null`) if
    /// the script takes no configuration.
    pub schema: Option<Value>,
}

impl ScriptSchema {
    /// Build the output from a `configSchema` event, parsing its YAML schema.
    ///
    /// # Arguments
    ///
    /// * `event` - The `configSchema` event, fresh from Kafka or from the
    ///   cache.
    /// * `source` - Where `event` came from; reported as `source`.
    /// * `fetched_at` - When `event` was fetched from Kafka; reported as
    ///   `fetched_at`.
    ///
    /// # Errors
    ///
    /// [`CliError::InvalidSchema`] if the event's `configSchema` is not a YAML
    /// mapping.
    pub fn from_event(
        event: &ScriptQueueLogeventConfigSchema,
        source: DataSource,
        fetched_at: DateTime<Utc>,
    ) -> Result<Self, CliError> {
        Ok(Self {
            queue: queue_label(event.sal_index),
            sal_index: event.sal_index,
            path: event.path.clone(),
            standard: event.isStandard,
            as_of: unix_to_utc_string(event.private_efd_stamp).unwrap_or_else(|| "unknown".into()),
            source,
            fetched_at: fetched_at.to_rfc3339_opts(SecondsFormat::Millis, true),
            schema: parse_schema(&event.configSchema, &event.path)?,
        })
    }
}

/// Parse the YAML-encoded configuration schema published by the ScriptQueue.
///
/// Returns `None` if the script takes no configuration: the schema is empty,
/// whitespace, or YAML `null`.
///
/// # Arguments
///
/// * `yaml` - The `configSchema` field of the event: a JSON Schema encoded as
///   YAML.
/// * `path` - Script path, used only in the error message.
///
/// # Errors
///
/// [`CliError::InvalidSchema`] if `yaml` is not valid YAML or its top level
/// is not a mapping.
fn parse_schema(yaml: &str, path: &str) -> Result<Option<Value>, CliError> {
    if yaml.trim().is_empty() {
        return Ok(None);
    }
    let invalid = |reason: String| CliError::InvalidSchema {
        path: path.into(),
        reason,
    };
    match yaml_serde::from_str::<Value>(yaml).map_err(|e| invalid(e.to_string()))? {
        Value::Null => Ok(None),
        schema @ Value::Object(_) => Ok(Some(schema)),
        other => {
            let found = match other {
                Value::Array(_) => "a list",
                Value::String(_) => "a string",
                Value::Number(_) => "a number",
                Value::Bool(_) => "a boolean",
                Value::Null | Value::Object(_) => unreachable!("handled above"),
            };
            Err(invalid(format!(
                "expected a mapping at the top level, found {found}"
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The published `private_efdStamp` of the MT list used during development.
    const EFD_STAMP: f64 = 1_796_079_136.194_599_6;

    fn sample(sal_index: i32) -> ScriptList {
        ScriptList {
            sal_index,
            efd_stamp: EFD_STAMP,
            standard: vec![
                "sleep.py".into(),
                "maintel/focus_sweep_lsstcam.py".into(),
                "maintel/take_image_lsstcam.py".into(),
                "auxtel/focus_sweep_latiss.py".into(),
            ],
            external: vec![
                "maintel/focus_telescope.py".into(),
                "auxtel/latiss_acquire.py".into(),
            ],
        }
    }

    fn build(
        scripts: &ScriptList,
        filter: &[&str],
        external_only: bool,
        standard_only: bool,
    ) -> AvailableScripts {
        let filter: Vec<String> = filter.iter().map(|f| f.to_string()).collect();
        AvailableScripts::from_script_list(
            scripts,
            DataSource::Kafka,
            Utc::now(),
            &filter,
            external_only,
            standard_only,
        )
    }

    #[test]
    fn split_scripts_splits_on_colons() {
        assert_eq!(
            split_scripts("sleep.py:maintel/track_target.py"),
            vec!["sleep.py", "maintel/track_target.py"]
        );
    }

    #[test]
    fn split_scripts_drops_empty_entries() {
        assert!(split_scripts("").is_empty());
        assert_eq!(split_scripts(":a.py::b.py:"), vec!["a.py", "b.py"]);
    }

    #[test]
    fn script_list_from_topic_copies_fields() {
        let topic = ScriptQueueLogeventAvailableScripts {
            sal_index: 2,
            standard: "sleep.py:auxtel/latiss_acquire.py".into(),
            external: String::new(),
            private_efd_stamp: EFD_STAMP,
            private_kafka_stamp: EFD_STAMP + 37.0,
            ..Default::default()
        };

        let list = ScriptList::from_topic(&topic);

        assert_eq!(list.sal_index, 2);
        assert_eq!(list.efd_stamp, EFD_STAMP, "must use the UTC efdStamp");
        assert_eq!(list.standard, vec!["sleep.py", "auxtel/latiss_acquire.py"]);
        assert!(list.external.is_empty());
    }

    #[test]
    fn unix_to_utc_string_formats_known_value() {
        assert_eq!(
            unix_to_utc_string(EFD_STAMP).as_deref(),
            Some("2026-11-30T22:52:16.194Z")
        );
        assert_eq!(
            unix_to_utc_string(0.0).as_deref(),
            Some("1970-01-01T00:00:00.000Z")
        );
    }

    #[test]
    fn unix_to_utc_string_never_rounds_into_next_second() {
        // The fraction rounds to 1e9 ns; it must clamp instead of overflowing.
        assert_eq!(
            unix_to_utc_string(1.999_999_999_9).as_deref(),
            Some("1970-01-01T00:00:01.999Z")
        );
    }

    #[test]
    fn unix_to_utc_string_rejects_out_of_range() {
        assert_eq!(unix_to_utc_string(1e20), None);
    }

    #[test]
    fn no_filter_keeps_everything() {
        let output = build(&sample(1), &[], false, false);

        assert_eq!(output.standard.as_ref().unwrap().len(), 4);
        assert_eq!(output.external.as_ref().unwrap().len(), 2);
        assert_eq!(output.total.standard, 4);
        assert_eq!(output.total.external, 2);
        assert!(output.filter.is_empty());
    }

    #[test]
    fn filter_is_case_insensitive() {
        let output = build(&sample(1), &["FOCUS"], false, false);

        assert_eq!(
            output.standard.unwrap(),
            vec![
                "maintel/focus_sweep_lsstcam.py",
                "auxtel/focus_sweep_latiss.py"
            ]
        );
        assert_eq!(output.external.unwrap(), vec!["maintel/focus_telescope.py"]);
        assert_eq!(output.filter, vec!["FOCUS"], "filter is echoed as given");
    }

    #[test]
    fn repeated_filters_must_all_match() {
        let output = build(&sample(1), &["maintel", "focus"], false, false);

        assert_eq!(
            output.standard.unwrap(),
            vec!["maintel/focus_sweep_lsstcam.py"]
        );
        assert_eq!(output.external.unwrap(), vec!["maintel/focus_telescope.py"]);
    }

    #[test]
    fn no_match_gives_empty_lists_and_full_totals() {
        let output = build(&sample(1), &["nomatch"], false, false);

        assert_eq!(output.standard, Some(vec![]));
        assert_eq!(output.external, Some(vec![]));
        assert_eq!(output.total.standard, 4);
        assert_eq!(output.total.external, 2);
    }

    #[test]
    fn only_flags_drop_the_other_list() {
        let external_only = build(&sample(1), &[], true, false);
        assert!(external_only.standard.is_none());
        assert!(external_only.external.is_some());

        let standard_only = build(&sample(1), &[], false, true);
        assert!(standard_only.standard.is_some());
        assert!(standard_only.external.is_none());
    }

    #[test]
    fn queue_label_follows_sal_index() {
        assert_eq!(build(&sample(1), &[], false, false).queue, "MT");
        assert_eq!(build(&sample(2), &[], false, false).queue, "AT");
        assert_eq!(build(&sample(7), &[], false, false).queue, "unknown");
    }

    #[test]
    fn json_omits_excluded_list_and_reports_source() {
        let fetched_at = DateTime::parse_from_rfc3339("2026-12-11T06:23:14.055Z")
            .unwrap()
            .with_timezone(&Utc);
        let output = AvailableScripts::from_script_list(
            &sample(1),
            DataSource::Cache,
            fetched_at,
            &[],
            false,
            true,
        );

        let json = serde_json::to_value(&output).unwrap();

        assert!(
            json.get("external").is_none(),
            "excluded list must be omitted"
        );
        assert!(json["standard"].is_array());
        assert_eq!(json["source"], "cache");
        assert_eq!(json["fetched_at"], "2026-12-11T06:23:14.055Z");
        assert_eq!(json["as_of"], "2026-11-30T22:52:16.194Z");
        assert_eq!(json["total"]["standard"], 4);
        assert_eq!(json["total"]["external"], 2);
    }

    #[test]
    fn data_source_serializes_lowercase() {
        assert_eq!(serde_json::to_value(DataSource::Kafka).unwrap(), "kafka");
        assert_eq!(serde_json::to_value(DataSource::Cache).unwrap(), "cache");
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;

    /// The schema the MT ScriptQueue published for set_summary_state.py.
    const SET_SUMMARY_STATE: &str = include_str!("../tests/fixtures/set_summary_state_schema.yaml");

    fn event(config_schema: &str) -> ScriptQueueLogeventConfigSchema {
        ScriptQueueLogeventConfigSchema {
            sal_index: 1,
            path: "set_summary_state.py".into(),
            isStandard: true,
            configSchema: config_schema.into(),
            private_efd_stamp: 1_796_079_136.194_599_6,
            ..Default::default()
        }
    }

    #[test]
    fn parses_real_schema_into_json_object() {
        let schema = parse_schema(SET_SUMMARY_STATE, "set_summary_state.py")
            .unwrap()
            .expect("schema should not be empty");

        assert_eq!(schema["$schema"], "http://json-schema.org/draft-07/schema#");
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["required"], serde_json::json!(["data"]));
        assert_eq!(schema["additionalProperties"], false);
        let properties = schema["properties"].as_object().unwrap();
        let mut names: Vec<&str> = properties.keys().map(String::as_str).collect();
        names.sort();
        assert_eq!(names, ["data", "mute_alarms", "mute_duration"]);
        assert_eq!(schema["properties"]["mute_alarms"]["default"], true);
        assert_eq!(schema["properties"]["mute_duration"]["default"], 30.0);
        assert_eq!(schema["properties"]["data"]["items"]["maxItems"], 3);
    }

    #[test]
    fn empty_or_null_schema_means_no_configuration() {
        for yaml in ["", "  \n\t", "null", "~"] {
            assert_eq!(parse_schema(yaml, "sleep.py").unwrap(), None, "{yaml:?}");
        }
    }

    #[test]
    fn invalid_yaml_is_an_invalid_schema_error() {
        let err = parse_schema("type: object\n  bad: [indent", "broken.py").unwrap_err();
        assert_eq!(err.kind(), "invalid_schema");
        assert!(err.to_string().contains("broken.py"));
    }

    #[test]
    fn non_mapping_top_level_is_rejected() {
        for (yaml, found) in [
            ("- a\n- b\n", "a list"),
            ("just text", "a string"),
            ("42", "a number"),
            ("true", "a boolean"),
        ] {
            let err = parse_schema(yaml, "odd.py").unwrap_err();
            assert_eq!(err.kind(), "invalid_schema", "{yaml:?}");
            assert!(err.to_string().contains(found), "{yaml:?}: {err}");
        }
    }

    #[test]
    fn script_schema_fills_the_envelope() {
        let fetched_at = DateTime::parse_from_rfc3339("2026-12-11T17:20:00.000Z")
            .unwrap()
            .with_timezone(&Utc);
        let output =
            ScriptSchema::from_event(&event(SET_SUMMARY_STATE), DataSource::Cache, fetched_at)
                .unwrap();

        let json = serde_json::to_value(&output).unwrap();
        assert_eq!(json["queue"], "MT");
        assert_eq!(json["sal_index"], 1);
        assert_eq!(json["path"], "set_summary_state.py");
        assert_eq!(json["standard"], true);
        assert_eq!(json["as_of"], "2026-11-30T22:52:16.194Z");
        assert_eq!(json["source"], "cache");
        assert_eq!(json["fetched_at"], "2026-12-11T17:20:00.000Z");
        assert!(
            json["schema"].is_object(),
            "schema must be an object, not a string"
        );
    }

    #[test]
    fn script_without_configuration_has_null_schema() {
        let output = ScriptSchema::from_event(&event(""), DataSource::Kafka, Utc::now()).unwrap();

        let json = serde_json::to_value(&output).unwrap();
        assert!(json["schema"].is_null());
        assert!(json.get("schema").is_some(), "key must be present, as null");
    }

    #[test]
    fn invalid_schema_fails_the_whole_output() {
        let err = ScriptSchema::from_event(
            &event("- not\n- a mapping\n"),
            DataSource::Kafka,
            Utc::now(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), "invalid_schema");
    }
}
