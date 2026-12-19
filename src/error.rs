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

//! Errors reported by the CLI.

use salobj::{sal_enums::SalRetCode, utils::command_ack::CommandAck};
use serde_json::{Value, json};
use thiserror::Error;

/// How a command failed, from its final acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandOutcome {
    /// The command could not be written to Kafka.
    NotSent,
    /// No acknowledgement arrived within the timeout.
    NoAck,
    /// The component rejected the command (`CMD_FAILED`).
    Rejected,
    /// The component did not permit the command (`CMD_NOPERM`).
    NotPermitted,
    /// The component aborted the command (`CMD_ABORTED`).
    Aborted,
    /// The command timed out in the component (`CMD_TIMEOUT`).
    TimedOut,
}

impl CommandOutcome {
    /// Classify a failed command acknowledgement.
    ///
    /// # Arguments
    ///
    /// * `ack` - The `Err` value returned by `RemoteCommand::run_typed`.
    pub fn from_ack(ack: &CommandAck) -> Self {
        match ack.get_ack_enum() {
            SalRetCode::CmdNoack => CommandOutcome::NoAck,
            SalRetCode::CmdFailed => CommandOutcome::Rejected,
            SalRetCode::CmdNoperm => CommandOutcome::NotPermitted,
            SalRetCode::CmdAborted => CommandOutcome::Aborted,
            SalRetCode::CmdTimeout => CommandOutcome::TimedOut,
            // rs_salobj reports a failed write with `CommandAck::invalid_command`,
            // which keeps the default (non-final) `CmdAck` code.
            _ => CommandOutcome::NotSent,
        }
    }
}

/// Message for [`CliError::CommandFailed`]: what happened, the component's
/// reason if any, and what to check next.
///
/// # Arguments
///
/// * `component` - SAL component name.
/// * `index` - SAL index of the component.
/// * `command` - Command name without the `command_` prefix.
/// * `outcome` - How the command failed.
/// * `result` - Reason reported by the component; may be empty.
/// * `rejected_hint` - Next step to suggest when the command was rejected;
///   a generic one is used if `None`.
fn command_failed_message(
    component: &str,
    index: isize,
    command: &str,
    outcome: CommandOutcome,
    result: &str,
    rejected_hint: Option<&str>,
) -> String {
    let target = format!("{component}:{index}");
    let what = match outcome {
        CommandOutcome::NotSent => format!("could not send {command} to {target}"),
        CommandOutcome::NoAck => format!("{target} did not acknowledge {command} in time"),
        CommandOutcome::Rejected => format!("{target} rejected {command}"),
        CommandOutcome::NotPermitted => format!("{target} did not permit {command}"),
        CommandOutcome::Aborted => format!("{target} aborted {command}"),
        CommandOutcome::TimedOut => format!("{command} timed out in {target}"),
    };
    let next = match outcome {
        CommandOutcome::NotSent | CommandOutcome::NoAck => {
            "The queue may be offline, or the Kafka broker unreachable; rerun with \
             --log-level debug for details"
        }
        CommandOutcome::Rejected => rejected_hint.unwrap_or("Check the command's arguments"),
        CommandOutcome::NotPermitted => {
            "The queue may not accept commands from this client or in its current state"
        }
        CommandOutcome::Aborted | CommandOutcome::TimedOut => {
            "Check the queue's state before trying again"
        }
    };
    // The no-ack result is always the generic "No acknowledgment seen."
    let reason = result.trim().trim_end_matches('.');
    if reason.is_empty() || outcome == CommandOutcome::NoAck {
        format!("{what}. {next}")
    } else {
        format!("{what}: {reason}. {next}")
    }
}

/// Errors reported by the CLI actions.
///
/// Each variant has a stable machine-readable [`kind`](CliError::kind) and a
/// distinct process [`exit_code`](CliError::exit_code), so callers can react to
/// a failure without parsing the message. Messages end with a hint about what
/// to check next.
#[derive(Debug, Error)]
pub enum CliError {
    /// The SAL component could not be set up, usually because the
    /// environment is incomplete (e.g. `LSST_TOPIC_SUBNAME` is not set) or
    /// the component/index is not valid.
    #[error(
        "could not set up SAL component {component}:{index}: {reason}. \
         Check that the LSST_* environment variables are set \
         (see `rubin-queue-cli --help`)"
    )]
    SalInfo {
        component: String,
        index: isize,
        reason: String,
    },

    /// No message was received on the topic. Either the component never
    /// published it (queue offline or not deployed) or the broker could not be
    /// reached; the log lines on stderr usually show which.
    #[error(
        "no data received on {component}:{index} {topic}. The queue may be \
         offline, or the Kafka broker unreachable or refusing access; rerun \
         with --log-level debug for details"
    )]
    NoData {
        component: String,
        index: isize,
        topic: String,
    },

    /// A message was received but did not match the expected Avro schema,
    /// usually because the CLI and the deployed component use different
    /// interface (ts_xml) versions.
    #[error(
        "failed to decode {topic}: {source}. The CLI and the deployed \
         ScriptQueue may use different interface (ts_xml) versions"
    )]
    Decode {
        topic: String,
        #[source]
        source: apache_avro::Error,
    },

    /// A command to a component did not succeed: it could not be sent, was
    /// not acknowledged in time, or the component rejected, aborted, or timed
    /// out on it. Build it with [`CliError::command_failed`].
    #[error(
        "{}",
        command_failed_message(.component, *.index, .command, *.outcome, .result, *.rejected_hint)
    )]
    CommandFailed {
        /// SAL component name, e.g. "ScriptQueue".
        component: String,
        /// SAL index of the component.
        index: isize,
        /// Command name without the `command_` prefix, e.g. "showSchema".
        command: String,
        /// How the command failed.
        outcome: CommandOutcome,
        /// Error code reported by the component (0 if none).
        error_code: isize,
        /// Reason reported by the component; may be empty.
        result: String,
        /// Command-specific next step, shown when the command is rejected.
        rejected_hint: Option<&'static str>,
    },

    /// The ScriptQueue published a configuration schema that is not a valid
    /// YAML mapping. The problem is in the script, not in the CLI.
    #[error(
        "the ScriptQueue published an invalid configuration schema for \
         {path}: {reason}. This is a problem in the script itself; report it \
         to the script's maintainers"
    )]
    InvalidSchema { path: String, reason: String },

    /// The `--config` given to `add` is not valid YAML or not a mapping. It is
    /// checked before anything is sent to the queue.
    #[error(
        "invalid --config: {reason}. Pass the configuration as a YAML mapping, \
         e.g. 'data: [[MTMount, ENABLED]]'; nothing was sent to the queue"
    )]
    InvalidConfig { reason: String },

    /// Any other failure; the message describes it.
    #[error("{0}")]
    Other(String),
}

impl CliError {
    /// Build a [`CliError::CommandFailed`] from a failed acknowledgement.
    ///
    /// # Arguments
    ///
    /// * `component` - SAL component name, e.g. "ScriptQueue".
    /// * `index` - SAL index of the component.
    /// * `command` - Command topic name, e.g. "command_showSchema"; the
    ///   `command_` prefix is dropped in the message.
    /// * `ack` - The `Err` value returned by `RemoteCommand::run_typed`.
    /// * `rejected_hint` - Command-specific next step, shown if the component
    ///   rejected the command, e.g. "Check the script path with list-scripts".
    pub fn command_failed(
        component: &str,
        index: isize,
        command: &str,
        ack: &CommandAck,
        rejected_hint: Option<&'static str>,
    ) -> Self {
        CliError::CommandFailed {
            component: component.into(),
            index,
            command: command.trim_start_matches("command_").into(),
            outcome: CommandOutcome::from_ack(ack),
            error_code: ack.get_error() as isize,
            result: ack.get_result().into(),
            rejected_hint,
        }
    }

    /// Stable machine-readable error kind, used in the JSON error output.
    pub fn kind(&self) -> &'static str {
        match self {
            CliError::SalInfo { .. } => "sal_info",
            CliError::NoData { .. } => "no_data",
            CliError::Decode { .. } => "decode",
            CliError::CommandFailed { .. } => "command_failed",
            CliError::InvalidSchema { .. } => "invalid_schema",
            CliError::InvalidConfig { .. } => "invalid_config",
            CliError::Other(_) => "other",
        }
    }

    /// Process exit code for this error.
    ///
    /// 0 is success and 2 is reserved for command-line usage errors (reported
    /// by clap), so they are never returned here.
    pub fn exit_code(&self) -> u8 {
        match self {
            CliError::Other(_) => 1,
            CliError::SalInfo { .. } => 3,
            CliError::NoData { .. } => 4,
            CliError::Decode { .. } => 5,
            CliError::CommandFailed { .. } => 6,
            CliError::InvalidSchema { .. } => 7,
            CliError::InvalidConfig { .. } => 8,
        }
    }

    /// JSON representation written to stderr on failure:
    /// `{"error":{"kind":"<kind>","message":"<message>"}}`.
    pub fn to_json(&self) -> Value {
        json!({
            "error": {
                "kind": self.kind(),
                "message": self.to_string(),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as _;

    /// A failed acknowledgement as returned by `RemoteCommand::run_typed`.
    fn ack(code: SalRetCode, error: isize, result: &str) -> CommandAck {
        CommandAck::new(
            code,
            error,
            result.into(),
            "identity".into(),
            1,
            std::time::Duration::from_secs(5),
            42,
        )
    }

    /// One error of every variant.
    fn all_errors() -> Vec<CliError> {
        let avro_error =
            apache_avro::from_value::<i32>(&apache_avro::types::Value::String("not an int".into()))
                .unwrap_err();
        vec![
            CliError::SalInfo {
                component: "ScriptQueue".into(),
                index: 1,
                reason: "Environment variable LSST_TOPIC_SUBNAME not defined".into(),
            },
            CliError::NoData {
                component: "ScriptQueue".into(),
                index: 1,
                topic: "logevent_availableScripts".into(),
            },
            CliError::Decode {
                topic: "logevent_availableScripts".into(),
                source: avro_error,
            },
            CliError::Other("show-schema is not implemented yet".into()),
            CliError::command_failed(
                "ScriptQueue",
                1,
                "command_showSchema",
                &ack(SalRetCode::CmdFailed, 1, "Failed: no such script: nope.py."),
                Some("Check the script path with list-scripts"),
            ),
            CliError::InvalidSchema {
                path: "set_summary_state.py".into(),
                reason: "expected a mapping at the top level, found a list".into(),
            },
            CliError::InvalidConfig {
                reason: "expected a mapping at the top level, found a list".into(),
            },
        ]
    }

    #[test]
    fn kinds_and_exit_codes_are_stable() {
        let pairs: Vec<(&str, u8)> = all_errors()
            .iter()
            .map(|e| (e.kind(), e.exit_code()))
            .collect();
        assert_eq!(
            pairs,
            vec![
                ("sal_info", 3),
                ("no_data", 4),
                ("decode", 5),
                ("other", 1),
                ("command_failed", 6),
                ("invalid_schema", 7),
                ("invalid_config", 8),
            ]
        );
    }

    #[test]
    fn exit_codes_avoid_success_and_usage_codes() {
        for err in all_errors() {
            assert_ne!(err.exit_code(), 0, "{} must not exit 0", err.kind());
            assert_ne!(err.exit_code(), 2, "{} must not use clap's 2", err.kind());
        }
    }

    #[test]
    fn to_json_has_kind_and_message() {
        for err in all_errors() {
            let json = err.to_json();
            assert_eq!(json["error"]["kind"], err.kind());
            assert_eq!(json["error"]["message"], err.to_string());
            assert_eq!(json.as_object().unwrap().len(), 1, "only the error key");
        }
    }

    #[test]
    fn messages_include_a_next_step() {
        let errors = all_errors();
        assert!(
            errors[0]
                .to_string()
                .contains("LSST_* environment variables")
        );
        assert!(errors[1].to_string().contains("--log-level debug"));
        assert!(errors[2].to_string().contains("ts_xml"));
        assert!(errors[5].to_string().contains("script's maintainers"));
        assert!(
            errors[6]
                .to_string()
                .contains("nothing was sent to the queue")
        );
    }

    #[test]
    fn messages_include_the_context() {
        let errors = all_errors();
        assert!(errors[0].to_string().contains("ScriptQueue:1"));
        assert!(
            errors[0]
                .to_string()
                .contains("LSST_TOPIC_SUBNAME not defined")
        );
        assert!(errors[1].to_string().contains("logevent_availableScripts"));
        assert_eq!(errors[3].to_string(), "show-schema is not implemented yet");
    }

    #[test]
    fn decode_keeps_the_avro_error_as_source() {
        let errors = all_errors();
        assert!(errors[2].source().is_some());
        assert!(errors[0].source().is_none());
    }

    #[test]
    fn command_failed_classifies_acks() {
        let cases = [
            (SalRetCode::CmdFailed, CommandOutcome::Rejected),
            (SalRetCode::CmdNoack, CommandOutcome::NoAck),
            (SalRetCode::CmdNoperm, CommandOutcome::NotPermitted),
            (SalRetCode::CmdAborted, CommandOutcome::Aborted),
            (SalRetCode::CmdTimeout, CommandOutcome::TimedOut),
        ];
        for (code, expected) in cases {
            assert_eq!(CommandOutcome::from_ack(&ack(code, 0, "")), expected);
        }
        // rs_salobj's failed write: CommandAck::invalid_command.
        let not_sent = CommandAck::invalid_command("broker down");
        assert_eq!(CommandOutcome::from_ack(&not_sent), CommandOutcome::NotSent);
    }

    #[test]
    fn command_failed_rejected_message() {
        let err = CliError::command_failed(
            "ScriptQueue",
            1,
            "command_showSchema",
            &ack(SalRetCode::CmdFailed, 1, "Failed: no such script: nope.py."),
            Some("Check the script path with list-scripts"),
        );
        assert_eq!(
            err.to_string(),
            "ScriptQueue:1 rejected showSchema: Failed: no such script: nope.py. \
             Check the script path with list-scripts"
        );
        assert_eq!(err.kind(), "command_failed");
        assert_eq!(err.exit_code(), 6);
    }

    #[test]
    fn command_failed_rejected_without_hint_or_reason() {
        let err = CliError::command_failed(
            "ScriptQueue",
            2,
            "command_add",
            &ack(SalRetCode::CmdFailed, 0, "  "),
            None,
        );
        assert_eq!(
            err.to_string(),
            "ScriptQueue:2 rejected add. Check the command's arguments"
        );
    }

    #[test]
    fn command_failed_no_ack_omits_generic_reason() {
        let err = CliError::command_failed(
            "ScriptQueue",
            1,
            "command_showSchema",
            &ack(SalRetCode::CmdNoack, -1, "No acknowledgment seen."),
            Some("unused for no-ack"),
        );
        let message = err.to_string();
        assert!(message.starts_with("ScriptQueue:1 did not acknowledge showSchema in time."));
        assert!(!message.contains("No acknowledgment seen"));
        assert!(!message.contains("unused for no-ack"));
        assert!(message.contains("--log-level debug"));
    }

    #[test]
    fn command_failed_not_sent_keeps_reason() {
        let err = CliError::command_failed(
            "ScriptQueue",
            1,
            "command_showSchema",
            &CommandAck::invalid_command("Message production error"),
            None,
        );
        assert_eq!(
            err.to_string(),
            "could not send showSchema to ScriptQueue:1: Message production error. \
             The queue may be offline, or the Kafka broker unreachable; rerun with \
             --log-level debug for details"
        );
    }
}
