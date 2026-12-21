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

//! The parsing of the faults' variables, which reads a private function. The
//! other tests of the gRPC faults are in oxia-integration's `tests/harness.rs`.

use std::time::Duration;

use super::*;

#[test]
fn test_grpc_faults_from_vars() {
    let vars = |pairs: &'static [(&'static str, &'static str)]| {
        move |name: &str| {
            let value = pairs.iter().find(|(key, _)| *key == name);
            value.map(|(_, value)| (*value).to_owned())
        }
    };
    assert_eq!(GrpcFaults::from_vars(vars(&[])), GrpcFaults::default());
    let off = vars(&[
        ("OXIA_SIM_GRPC_FAULTS", "0"),
        ("OXIA_SIM_GRPC_FAULT_READ", "7"),
    ]);
    assert_eq!(GrpcFaults::from_vars(off), GrpcFaults::none());
    let set = vars(&[
        ("OXIA_SIM_GRPC_FAULTS", "1"),
        ("OXIA_SIM_GRPC_FAULT_READ", "7"),
        ("OXIA_SIM_GRPC_FAULT_NOTIFY", "400"),
        ("OXIA_SIM_GRPC_FAULT_SCALE", "3"),
        ("OXIA_SIM_GRPC_FAULT_DELAY_MAX_MS", "50"),
    ]);
    let faults = GrpcFaults::from_vars(set);
    assert_eq!(faults.rate(MethodClass::Read), 21);
    assert_eq!(faults.rate(MethodClass::Write), 30);
    assert_eq!(faults.rate(MethodClass::Coordinator), 60);
    assert_eq!(faults.rate(MethodClass::Notify), 1000);
    assert_eq!(faults.delay_max(), Duration::from_millis(50));
}

#[test]
#[should_panic(expected = "OXIA_SIM_GRPC_FAULT_WRITE=\"often\" is not a number")]
fn test_grpc_faults_from_vars_refuses_what_isnt_a_number() {
    let _ = GrpcFaults::from_vars(|name| {
        (name == "OXIA_SIM_GRPC_FAULT_WRITE").then(|| "often".to_owned())
    });
}
