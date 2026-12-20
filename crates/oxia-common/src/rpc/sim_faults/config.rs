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

use std::time::Duration;

use grpc_compio::{Code, rt};

/// The name of the failpoint whose value, forced with compio-sim's
/// `buggify::force_value`, is the [`GrpcFaults`] of the simulation: a value of
/// compio-sim's, so it ends with the simulation and never reaches the next
/// seed.
pub(super) const SWITCH: &str = "oxia.grpc_faults";

/// The metadata key of a call that gets no fault, whatever its class: the
/// calls with which a simulated test checks what the cluster did.
pub const NO_FAULTS: &str = "oxia-sim-no-faults";

/// The prefix of the environment variables of [`GrpcFaults::from_env`].
const ENV_PREFIX: &str = "OXIA_SIM_GRPC_FAULT";

/// The rates of the faults of the defaults, in calls per thousand: low enough
/// that a scenario still gets its work done, so its checks see more than
/// failures.
const DEFAULT_RATE: u32 = 10;
const DEFAULT_COORDINATOR_RATE: u32 = 20;
const DEFAULT_DELAY_MAX: Duration = Duration::from_millis(200);

/// The codes that a call aborted before it opens fails with, as a channel or a
/// proxy fails one.
pub(super) const ABORT_CODES: [Code; 5] = [
    Code::Unavailable,
    Code::DeadlineExceeded,
    Code::Internal,
    Code::Cancelled,
    Code::ResourceExhausted,
];

/// The codes that a call that breaks after it opened fails with: a reset of
/// its stream, or a server that went away.
const BREAK_CODES: [Code; 2] = [Code::Unavailable, Code::Internal];

/// The kinds of calls that the faults have a rate for, by their method.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MethodClass {
    /// The writes of the clients: `Write` and `WriteStream`.
    Write,
    /// The reads of the clients: `Read`, `List`, `RangeScan` and
    /// `GetSequenceUpdates`.
    Read,
    /// The sessions of the clients: `CreateSession`, `KeepAlive` and
    /// `CloseSession`.
    Session,
    /// The notifications of the clients: `GetNotifications`.
    Notify,
    /// The replication from a leader to its followers: `OxiaLogReplication`.
    Replication,
    /// The calls of the coordinator, `OxiaCoordination`, and the assignments
    /// that the clients get from the servers, `GetShardAssignments`.
    Coordinator,
}

impl MethodClass {
    /// Every class, in the order of the rates.
    pub const ALL: [MethodClass; 6] = [
        MethodClass::Write,
        MethodClass::Read,
        MethodClass::Session,
        MethodClass::Notify,
        MethodClass::Replication,
        MethodClass::Coordinator,
    ];

    /// The class of the method `path`, `/<service>/<method>`, or `None` for a
    /// method that gets no fault: the health checks, the admin's.
    #[must_use]
    pub fn of(path: &str) -> Option<MethodClass> {
        let (service, method) = path.strip_prefix('/')?.split_once('/')?;
        match (service, method) {
            ("replication.OxiaLogReplication", _) => Some(MethodClass::Replication),
            ("replication.OxiaCoordination", _) => Some(MethodClass::Coordinator),
            ("io.oxia.proto.v1.OxiaClient", method) => match method {
                "Write" | "WriteStream" => Some(MethodClass::Write),
                "Read" | "List" | "RangeScan" | "GetSequenceUpdates" => Some(MethodClass::Read),
                "CreateSession" | "KeepAlive" | "CloseSession" => Some(MethodClass::Session),
                "GetNotifications" => Some(MethodClass::Notify),
                "GetShardAssignments" => Some(MethodClass::Coordinator),
                _ => None,
            },
            _ => None,
        }
    }

    /// The suffix of the class's variable in the environment:
    /// `OXIA_SIM_GRPC_FAULT_<NAME>`.
    fn env_name(self) -> &'static str {
        match self {
            MethodClass::Write => "WRITE",
            MethodClass::Read => "READ",
            MethodClass::Session => "SESSION",
            MethodClass::Notify => "NOTIFY",
            MethodClass::Replication => "REPLICATION",
            MethodClass::Coordinator => "COORDINATOR",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// The faults of the gRPC calls of a simulation: a rate per [`MethodClass`],
/// in calls per thousand, which each kind of fault uses, and the longest delay.
///
/// A call of a class with rate `r` is, each with chance `r`/1000: delayed by
/// its client, aborted by its client, delayed by its server; stalled by its
/// server with chance `r`/2000. Its first response is lost, by the server or by
/// the client, with chance `r`/1000 each, and each later one of a stream with a
/// tenth of that.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrpcFaults {
    rates: [u32; MethodClass::ALL.len()],
    delay_max: Duration,
}

impl Default for GrpcFaults {
    /// The faults of `just sim-test`: every class at 1%, and the coordinator's
    /// calls at 2%, with delays of up to 200 ms.
    fn default() -> Self {
        let mut faults = GrpcFaults::none().with_delay_max(DEFAULT_DELAY_MAX);
        for class in MethodClass::ALL {
            faults.rates[class.index()] = DEFAULT_RATE;
        }
        faults.with_rate(MethodClass::Coordinator, DEFAULT_COORDINATOR_RATE)
    }
}

impl GrpcFaults {
    /// No fault.
    #[must_use]
    pub fn none() -> Self {
        GrpcFaults {
            rates: [0; MethodClass::ALL.len()],
            delay_max: Duration::ZERO,
        }
    }

    /// The faults that the environment asks for, as `just sim-test` passes it:
    /// none if `OXIA_SIM_GRPC_FAULTS` is `0`, else the defaults, where
    /// `OXIA_SIM_GRPC_FAULT_<CLASS>` sets the rate of a class (`WRITE`,
    /// `READ`, `SESSION`, `NOTIFY`, `REPLICATION`, `COORDINATOR`), in calls
    /// per thousand, `OXIA_SIM_GRPC_FAULT_SCALE` multiplies every rate, as the
    /// nightly run does, and `OXIA_SIM_GRPC_FAULT_DELAY_MAX_MS` sets the
    /// longest delay.
    ///
    /// # Panics
    ///
    /// If a variable is set to what isn't a number.
    #[must_use]
    pub fn from_env() -> Self {
        GrpcFaults::from_vars(|name| std::env::var(name).ok())
    }

    /// The faults that the variables `var` gives ask for, as
    /// [`from_env`](Self::from_env).
    pub(super) fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        if var("OXIA_SIM_GRPC_FAULTS").is_some_and(|value| value == "0") {
            return GrpcFaults::none();
        }
        let mut faults = GrpcFaults::default();
        for class in MethodClass::ALL {
            if let Some(rate) = number(&var, class.env_name()) {
                faults = faults.with_rate(class, rate);
            }
        }
        if let Some(scale) = number(&var, "SCALE") {
            for rate in &mut faults.rates {
                *rate = rate.saturating_mul(scale).min(1000);
            }
        }
        if let Some(millis) = number(&var, "DELAY_MAX_MS") {
            faults = faults.with_delay_max(Duration::from_millis(u64::from(millis)));
        }
        faults
    }

    /// These faults, where `class` has the rate `per_thousand`, at most 1000.
    #[must_use]
    pub fn with_rate(mut self, class: MethodClass, per_thousand: u32) -> Self {
        self.rates[class.index()] = per_thousand.min(1000);
        self
    }

    /// These faults, with delays of up to `delay_max`.
    #[must_use]
    pub fn with_delay_max(mut self, delay_max: Duration) -> Self {
        self.delay_max = delay_max;
        self
    }

    /// The rate of `class`, in calls per thousand.
    #[must_use]
    pub fn rate(&self, class: MethodClass) -> u32 {
        self.rates[class.index()]
    }

    /// The longest delay.
    #[must_use]
    pub fn delay_max(&self) -> Duration {
        self.delay_max
    }

    /// Whether no class has a fault.
    #[must_use]
    pub fn is_none(&self) -> bool {
        self.rates.iter().all(|rate| *rate == 0)
    }

    /// The name of the failpoint whose forced value is the faults of a
    /// simulation, which a simulated test sets with compio-sim's
    /// `buggify::force_value(GrpcFaults::SWITCH, faults)`.
    pub const SWITCH: &str = SWITCH;

    /// The faults of the current simulation, for a call of `path` with
    /// `metadata` where it has the key [`NO_FAULTS`]: the class of the call
    /// and its rate, or `None` when it gets no fault.
    pub(super) fn for_call(path: &str, exempt: bool) -> Option<(GrpcFaults, u32)> {
        if exempt {
            return None;
        }
        let faults = compio_sim_buggify::value::<GrpcFaults>(SWITCH)?;
        let rate = faults.rate(MethodClass::of(path)?);
        (rate > 0).then_some((faults, rate))
    }

    /// A delay of between 1 ms and the longest delay.
    pub(super) fn delay(&self) -> Duration {
        let max = u64::try_from(self.delay_max.as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        Duration::from_millis(1 + rt::random_u64() % max)
    }
}

/// Whether an event with chance `per_ten_thousand` / 10,000 happens: no random
/// number is drawn for a chance of 0.
pub(super) fn chance(per_ten_thousand: u32) -> bool {
    per_ten_thousand > 0 && rt::random_u64() % 10_000 < u64::from(per_ten_thousand)
}

/// A code that a call aborted before it opens fails with.
pub(super) fn abort_code() -> Code {
    pick(&ABORT_CODES)
}

/// A code that a call that breaks after it opened fails with.
pub(super) fn break_code() -> Code {
    pick(&BREAK_CODES)
}

fn pick(codes: &[Code]) -> Code {
    let i = rt::random_u64() % codes.len() as u64;
    codes[usize::try_from(i).unwrap_or_default()]
}

fn number(var: impl Fn(&str) -> Option<String>, name: &str) -> Option<u32> {
    let name = format!("{ENV_PREFIX}_{name}");
    let value = var(&name)?;
    match value.parse() {
        Ok(number) => Some(number),
        Err(_) => panic!("{name}={value:?} is not a number"),
    }
}
