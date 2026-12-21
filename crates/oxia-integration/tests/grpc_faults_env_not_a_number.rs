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

//! The faults of the gRPC calls refuse an environment that asks for what
//! isn't a number (`oxia_rpc::sim_faults`): a binary of its own, with one
//! test, as the test sets the environment of the process.

#![cfg(compio_sim)]

use oxia_rpc::sim_faults::GrpcFaults;

#[test]
#[should_panic(expected = "OXIA_SIM_GRPC_FAULT_WRITE=\"often\" is not a number")]
fn test_grpc_faults_from_env_refuses_what_isnt_a_number() {
    set_vars(&[("OXIA_SIM_GRPC_FAULT_WRITE", "often")]);
    let _ = GrpcFaults::from_env();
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
