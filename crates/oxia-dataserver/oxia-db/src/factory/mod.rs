// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The databases of the shards of a data slot, on disk. The [`Factory`] of the slot has them:
//!
//! - it opens each, and converts it to another key sorting if it is asked to;
//! - it [loads a snapshot](Factory::load_snapshot) in the place of one;
//! - it [reads](Factory::read_checkpoint) what the files of a [`Checkpoint`] hold, and tells whether
//!   the database on disk is still the one of the checkpoint.

mod checkpoint;
mod config;
mod factory;

pub use self::checkpoint::{Checkpoint, CheckpointState};
pub use self::config::FactoryConfig;
pub use self::factory::Factory;
