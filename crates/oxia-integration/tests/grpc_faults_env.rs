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

//! The faults of the gRPC calls that the environment asks for
//! (`oxia_rpc::sim_faults`): a binary of its own, with one test, as the test
//! sets the environment of the process.

#![cfg(compio_sim)]

use std::time::Duration;

use oxia_rpc::sim_faults::{GrpcFaults, MethodClass};

#[test]
fn test_grpc_faults_from_env() {
    set_vars(&[]);
    assert_eq!(GrpcFaults::from_env(), GrpcFaults::default());
    set_vars(&[
        ("OXIA_SIM_GRPC_FAULTS", "0"),
        ("OXIA_SIM_GRPC_FAULT_READ", "7"),
    ]);
    assert_eq!(GrpcFaults::from_env(), GrpcFaults::none());
    set_vars(&[
        ("OXIA_SIM_GRPC_FAULTS", "1"),
        ("OXIA_SIM_GRPC_FAULT_READ", "7"),
        ("OXIA_SIM_GRPC_FAULT_NOTIFY", "400"),
        ("OXIA_SIM_GRPC_FAULT_SCALE", "3"),
        ("OXIA_SIM_GRPC_FAULT_DELAY_MAX_MS", "50"),
    ]);
    let faults = GrpcFaults::from_env();
    assert_eq!(faults.rate(MethodClass::Read), 21);
    assert_eq!(faults.rate(MethodClass::Write), 30);
    assert_eq!(faults.rate(MethodClass::Coordinator), 60);
    assert_eq!(faults.rate(MethodClass::Notify), 1000);
    assert_eq!(faults.delay_max(), Duration::from_millis(50));
}

/// Every variable that [`GrpcFaults::from_env`] reads.
const VARS: [&str; 9] = [
    "OXIA_SIM_GRPC_FAULTS",
    "OXIA_SIM_GRPC_FAULT_WRITE",
    "OXIA_SIM_GRPC_FAULT_READ",
    "OXIA_SIM_GRPC_FAULT_SESSION",
    "OXIA_SIM_GRPC_FAULT_NOTIFY",
    "OXIA_SIM_GRPC_FAULT_REPLICATION",
    "OXIA_SIM_GRPC_FAULT_COORDINATOR",
    "OXIA_SIM_GRPC_FAULT_SCALE",
    "OXIA_SIM_GRPC_FAULT_DELAY_MAX_MS",
];

/// Sets the environment to `vars` alone, of the variables of [`VARS`].
fn set_vars(vars: &[(&str, &str)]) {
    for name in VARS {
        let value = vars.iter().find(|(key, _)| *key == name);
        // SAFETY: this binary has one test, which sets the environment before
        // it starts any other thread, and libtest's main thread only waits
        // for it: no thread reads or writes the environment meanwhile.
        #[expect(unsafe_code, reason = "the environment is what from_env reads")]
        unsafe {
            match value {
                Some((_, value)) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }
}
