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

//! Library behind `rubin-queue-cli`, a command-line interface to the Vera
//! Rubin Observatory ScriptQueue.
//!
//! Each CLI action lives in its own module and returns a serializable result
//! or a [`error::CliError`]; the binary only parses arguments and prints.

pub mod add_script;
pub mod cache;
pub mod error;
pub mod list_scripts;
pub mod show_schema;
pub mod topics;
