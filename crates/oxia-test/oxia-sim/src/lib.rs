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

//! A workaround for roble's file system: compio-dst under compio's name, in the
//! simulated builds only.
//!
//! roble's `FileFs` depends on `compio` itself, also under `--cfg compio_sim`, so
//! its files would be on the real disk in a simulation. This crate stands in for
//! compio there. It goes once roble builds on compio-dst under that cfg by itself,
//! as fanwal and grpc-compio do; 0.3.5, its newest release, doesn't. See the
//! `README.md`, also for what stays then.

pub use dst::*;
