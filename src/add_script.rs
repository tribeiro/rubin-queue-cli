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

//! The `add` action: add a script to a ScriptQueue.
//!
//! Adding a script changes the queue and, once the script runs, drives real
//! hardware. The configuration is checked locally before anything is sent.

use chrono::{SecondsFormat, Utc};
use salobj::domain::Domain;
use salobj::sal_info::SalInfo;
use salobj::topics::base_sal_topic::BaseSALTopic;
use salobj::topics::remote_command::RemoteCommand;
use serde::Serialize;
use serde_json::Value;
use std::time::Duration;

use crate::error::CliError;
use crate::topics::{ScriptQueueCommandAdd, queue_label};

/// SAL component name of the ScriptQueue.
const COMPONENT: &str = "ScriptQueue";
/// Command used to add a script to the queue.
const COMMAND: &str = "command_add";

/// Where in the queue to put the new script (ts_xml `ScriptQueue.Location`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Location {
    /// At the front of the queue: it runs next.
    First,
    /// At the end of the queue: it runs after every script already queued.
    Last,
    /// Just before the queued script with this SAL index.
    Before(i32),
    /// Just after the queued script with this SAL index.
    After(i32),
}

impl Location {
    /// The `location` and `locationSalIndex` values of `command_add`.
    ///
    /// `locationSalIndex` is 0 (ignored by the queue) for `First` and `Last`.
    pub fn sal_values(&self) -> (i8, i32) {
        match *self {
            Location::First => (1, 0),
            Location::Last => (2, 0),
            Location::Before(index) => (3, index),
            Location::After(index) => (4, index),
        }
    }

    /// Name used in the output: "first", "last", "before" or "after".
    pub fn name(&self) -> &'static str {
        match self {
            Location::First => "first",
            Location::Last => "last",
            Location::Before(_) => "before",
            Location::After(_) => "after",
        }
    }

    /// SAL index of the script `Before`/`After` refer to; `None` otherwise.
    pub fn relative_to(&self) -> Option<i32> {
        match *self {
            Location::Before(index) | Location::After(index) => Some(index),
            Location::First | Location::Last => None,
        }
    }
}

/// Output of `add`: the script the queue accepted.
///
/// Serialized as one JSON object. Exit code 0 means the queue acknowledged the
/// add as complete; it does not mean the script has run or will succeed.
#[derive(Debug, Serialize)]
pub struct AddedScript {
    /// Queue name: "MT", "AT", or "unknown" for an unexpected SAL index.
    pub queue: String,
    /// ScriptQueue SAL index (1 = MT, 2 = AT).
    pub sal_index: i32,
    /// SAL index the queue gave the new script, e.g. 100019; use it to find
    /// the script in LOVE. `None` if the acknowledgement did not contain one.
    pub script_index: Option<i32>,
    /// Script path, as given.
    pub path: String,
    /// `true` for a standard script, `false` for an external one.
    pub standard: bool,
    /// Where the script was put: "first", "last", "before" or "after".
    pub location: &'static str,
    /// SAL index of the script `location` refers to, for "before"/"after".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relative_to: Option<i32>,
    /// The configuration sent, parsed from the YAML; `None` (`null`) if empty.
    pub config: Option<Value>,
    /// Description sent with the script (shown in LOVE); omitted if none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub descr: Option<String>,
    /// UTC time (RFC 3339) at which the queue acknowledged the add.
    pub acked_at: String,
}

/// Parse and check the `--config` YAML before sending it.
///
/// Returns `None` for an empty configuration (or YAML `null`), which the queue
/// accepts for scripts without configuration.
///
/// # Arguments
///
/// * `config` - The configuration as YAML text.
///
/// # Errors
///
/// [`CliError::InvalidConfig`] if `config` is not valid YAML or its top level
/// is not a mapping.
pub fn parse_config(config: &str) -> Result<Option<Value>, CliError> {
    if config.trim().is_empty() {
        return Ok(None);
    }
    let invalid = |reason: String| CliError::InvalidConfig { reason };
    match yaml_serde::from_str::<Value>(config).map_err(|e| invalid(e.to_string()))? {
        Value::Null => Ok(None),
        value @ Value::Object(_) => Ok(Some(value)),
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

/// Parse the script SAL index from the `result` of the add acknowledgement.
///
/// The ScriptQueue puts `str(index)` there on success.
///
/// # Arguments
///
/// * `result` - The acknowledgement's `result` text.
fn parse_script_index(result: &str) -> Option<i32> {
    result.trim().parse().ok()
}

/// Add a script to the queue.
///
/// The configuration is parsed first; if it is invalid, nothing is sent. Then
/// `add` is sent and this waits for the queue's final acknowledgement. The
/// queue configures the script and runs it when its turn comes; this function
/// does not follow that.
///
/// # Arguments
///
/// * `sal_index` - ScriptQueue SAL index (1 = Main Telescope, 2 = Auxiliary
///   Telescope).
/// * `path` - Script path as returned by `list-scripts`.
/// * `is_standard` - `true` for a standard script (ts_standardscripts),
///   `false` for an external one (ts_externalscripts).
/// * `config` - Script configuration as YAML text; may be empty.
/// * `descr` - Short description of why the script is run, shown with the
///   script in LOVE; `None` sends an empty description.
/// * `location` - Where in the queue to put the script.
/// * `timeout` - How long to wait for each acknowledgement from the queue.
///
/// # Errors
///
/// * [`CliError::InvalidConfig`] if `config` is not a YAML mapping (nothing
///   is sent).
/// * [`CliError::SalInfo`] if the SAL component cannot be set up.
/// * [`CliError::CommandFailed`] if the queue rejects the add or does not
///   acknowledge it within `timeout`. In the latter case the script may still
///   have been added: check the queue before trying again.
pub async fn add_script(
    sal_index: isize,
    path: &str,
    is_standard: bool,
    config: &str,
    descr: Option<&str>,
    location: Location,
    timeout: Duration,
) -> Result<AddedScript, CliError> {
    let parsed_config = parse_config(config)?;

    let domain = Domain::new();
    let sal_info = SalInfo::new(COMPONENT, sal_index).map_err(|e| CliError::SalInfo {
        component: COMPONENT.into(),
        index: sal_index,
        reason: e.to_string().trim_end_matches('.').to_string(),
    })?;
    let mut remote_command = RemoteCommand::new(COMMAND, &domain, &sal_info);
    remote_command.start().await;

    let (location_code, location_sal_index) = location.sal_values();
    let command_add = {
        let mut command_add = ScriptQueueCommandAdd::default()
            .with_timestamps()
            .with_sal_index(sal_index as i32)
            .with_private_seq_num(123)
            .with_private_origin(domain.get_origin() as i32)
            .with_private_identity(&domain.get_identity());
        command_add.path = path.to_string();
        command_add.isStandard = is_standard;
        command_add.config = config.to_string();
        command_add.descr = descr.unwrap_or_default().to_string();
        command_add.location = location_code;
        command_add.locationSalIndex = location_sal_index;
        command_add
    };
    log::debug!("Sending command to the queue: {command_add:?}.");
    let ack = remote_command
        .run_typed::<ScriptQueueCommandAdd>(&command_add, timeout, true)
        .await
        .map_err(|ack| {
            CliError::command_failed(
                COMPONENT,
                sal_index,
                COMMAND,
                &ack,
                Some(
                    "Check that the script path and --external match the output of \
                     list-scripts, and the config against show-schema",
                ),
            )
        })?;
    let acked_at = Utc::now();

    let script_index = parse_script_index(ack.get_result());
    if script_index.is_none() {
        log::warn!(
            "The queue acknowledged the add without a script index (result: {:?}).",
            ack.get_result()
        );
    }

    Ok(AddedScript {
        queue: queue_label(sal_index as i32),
        sal_index: sal_index as i32,
        script_index,
        path: path.to_string(),
        standard: is_standard,
        location: location.name(),
        relative_to: location.relative_to(),
        config: parsed_config,
        descr: descr.map(str::to_string),
        acked_at: acked_at.to_rfc3339_opts(SecondsFormat::Millis, true),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn location_maps_to_ts_xml_values() {
        assert_eq!(Location::First.sal_values(), (1, 0));
        assert_eq!(Location::Last.sal_values(), (2, 0));
        assert_eq!(Location::Before(100019).sal_values(), (3, 100019));
        assert_eq!(Location::After(100019).sal_values(), (4, 100019));
    }

    #[test]
    fn location_names_and_reference() {
        assert_eq!(Location::Last.name(), "last");
        assert_eq!(Location::Last.relative_to(), None);
        assert_eq!(Location::After(7).name(), "after");
        assert_eq!(Location::After(7).relative_to(), Some(7));
    }

    #[test]
    fn parse_config_accepts_mappings() {
        let config = parse_config("data: [[MTMount, ENABLED]]").unwrap().unwrap();
        assert_eq!(
            config,
            serde_json::json!({"data": [["MTMount", "ENABLED"]]})
        );

        let config = parse_config("{\"duration\": 1}").unwrap().unwrap();
        assert_eq!(config["duration"], 1);
    }

    #[test]
    fn parse_config_treats_empty_as_no_configuration() {
        for config in ["", "  \n", "null", "~"] {
            assert_eq!(parse_config(config).unwrap(), None, "{config:?}");
        }
    }

    #[test]
    fn parse_config_rejects_invalid_yaml_and_non_mappings() {
        for (config, found) in [
            ("data: [[MTMount, ENABLED]", ""),
            ("- a\n- b\n", "a list"),
            ("MTMount", "a string"),
            ("1", "a number"),
        ] {
            let err = parse_config(config).unwrap_err();
            assert_eq!(err.kind(), "invalid_config", "{config:?}");
            assert!(err.to_string().contains(found), "{config:?}: {err}");
            assert!(err.to_string().contains("nothing was sent"));
        }
    }

    #[test]
    fn script_index_comes_from_ack_result() {
        assert_eq!(parse_script_index("100019"), Some(100019));
        assert_eq!(parse_script_index(" 100019\n"), Some(100019));
        assert_eq!(parse_script_index(""), None);
        assert_eq!(parse_script_index("Done"), None);
    }

    #[test]
    fn output_json_shape() {
        let output = AddedScript {
            queue: queue_label(1),
            sal_index: 1,
            script_index: Some(100019),
            path: "set_summary_state.py".into(),
            standard: true,
            location: Location::Last.name(),
            relative_to: Location::Last.relative_to(),
            config: parse_config("data: [[MTMount, ENABLED]]").unwrap(),
            descr: None,
            acked_at: "2026-12-13T10:00:00.000Z".into(),
        };

        let json = serde_json::to_value(&output).unwrap();

        assert_eq!(json["queue"], "MT");
        assert_eq!(json["script_index"], 100019);
        assert_eq!(json["location"], "last");
        assert!(json.get("relative_to").is_none(), "only for before/after");
        assert_eq!(json["config"]["data"][0][0], "MTMount");
        assert!(json.get("ack").is_none() && json.get("private_seqNum").is_none());
        assert!(json.get("descr").is_none(), "omitted when not given");
    }

    #[test]
    fn output_includes_descr_when_given() {
        let output = AddedScript {
            queue: queue_label(2),
            sal_index: 2,
            script_index: Some(200001),
            path: "sleep.py".into(),
            standard: true,
            location: Location::First.name(),
            relative_to: None,
            config: None,
            descr: Some("Checking the CLI".into()),
            acked_at: "2026-12-13T10:00:00.000Z".into(),
        };

        let json = serde_json::to_value(&output).unwrap();

        assert_eq!(json["descr"], "Checking the CLI");
        assert!(json["config"].is_null());
    }
}
