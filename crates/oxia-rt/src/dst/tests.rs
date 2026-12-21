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

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use super::{test, test_name};

#[test]
fn test_test_name_is_the_calling_function() {
    fn of<F>(_: &F) -> &'static str {
        test_name::<F>()
    }
    assert_eq!(
        of(&|| ()),
        "dst::tests::test_test_name_is_the_calling_function"
    );
}

#[test]
fn test_test_name_sees_through_fixtures() {
    fn of<F>(_: &F) -> &'static str {
        test_name::<F>()
    }
    fn fixture<T, G: Fn() -> T>(test: G) -> &'static str {
        of(&move || test())
    }
    assert_eq!(
        fixture(|| ()),
        "dst::tests::test_test_name_sees_through_fixtures"
    );
    assert_eq!(
        fixture(|| fixture(|| (Vec::<(u8, u8)>::new(), [0_u8; 1]))),
        "dst::tests::test_test_name_sees_through_fixtures"
    );
}

#[test]
fn test_test_runs_the_body_with_its_tasks() {
    test(|runtime| async move {
        let start = runtime.now();
        let ran = Rc::new(Cell::new(false));
        let task = runtime.spawn({
            let (runtime, ran) = (runtime.clone(), Rc::clone(&ran));
            async move {
                runtime.sleep(Duration::from_millis(10)).await;
                ran.set(true);
            }
        });
        task.await;
        assert!(ran.get());
        assert!(runtime.now() - start >= Duration::from_millis(10));
    });
}

#[test]
#[should_panic(expected = "the body fails")]
fn test_test_panics_with_the_body() {
    test(|_| async { panic!("the body fails") });
}

#[cfg(compio_sim)]
#[test]
fn test_test_runs_in_virtual_time_from_the_start_date() {
    test(|runtime| async move {
        let (start, date) = (runtime.now(), runtime.system_time());
        assert_eq!(
            date,
            crate::time::start_date() + (start - crate::Instant::default())
        );
        runtime.sleep(Duration::from_secs(600)).await;
        assert_eq!(runtime.now() - start, Duration::from_secs(600));
        assert_eq!(runtime.system_time(), date + Duration::from_secs(600));
    });
}

#[cfg(compio_sim)]
#[test]
fn test_seed_of_reads_the_seed_then_the_first_seed() {
    let env = |vars: &'static [(&'static str, &'static str)]| {
        move |name: &str| {
            vars.iter()
                .find(|(var, _)| *var == name)
                .map(|(_, value)| (*value).to_owned())
        }
    };
    assert_eq!(super::seed_of(env(&[])), 0);
    assert_eq!(super::seed_of(env(&[("OXIA_SIM_FIRST_SEED", "7")])), 7);
    let both = env(&[("OXIA_SIM_FIRST_SEED", "7"), ("OXIA_SIM_SEED", "3")]);
    assert_eq!(super::seed_of(both), 3);
}

#[cfg(compio_sim)]
#[test]
#[should_panic(expected = "OXIA_SIM_SEED=x is not a number")]
fn test_seed_of_rejects_a_seed_that_is_not_a_number() {
    let _ = super::seed_of(|name| (name == "OXIA_SIM_SEED").then(|| "x".to_owned()));
}

#[cfg(compio_sim)]
fn sweeps_of(vars: &[(&str, &str)]) -> [(std::ops::Range<u64>, bool); 2] {
    super::sweeps(|name| {
        vars.iter()
            .find(|(var, _)| *var == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

#[cfg(compio_sim)]
#[test]
fn test_sweeps_run_the_seeds_once_by_default() {
    assert_eq!(sweeps_of(&[]), [(0..0, true), (0..4, false)]);
    assert_eq!(
        sweeps_of(&[("OXIA_SIM_FIRST_SEED", "8"), ("OXIA_SIM_SEEDS", "16")]),
        [(8..8, true), (8..24, false)]
    );
    assert_eq!(
        sweeps_of(&[("OXIA_SIM_CHECK_DETERMINISM", "0"), ("OXIA_SIM_SEEDS", "2")]),
        [(0..0, true), (0..2, false)]
    );
}

#[cfg(compio_sim)]
#[test]
fn test_sweeps_check_every_seed_unless_told_how_many() {
    assert_eq!(
        sweeps_of(&[("OXIA_SIM_CHECK_DETERMINISM", "1"), ("OXIA_SIM_SEEDS", "8")]),
        [(0..8, true), (8..8, false)]
    );
    assert_eq!(
        sweeps_of(&[
            ("OXIA_SIM_CHECK_DETERMINISM", "1"),
            ("OXIA_SIM_CHECK_DETERMINISM_SEEDS", "1"),
            ("OXIA_SIM_FIRST_SEED", "64"),
            ("OXIA_SIM_SEEDS", "8"),
        ]),
        [(64..65, true), (65..72, false)]
    );
    assert_eq!(
        sweeps_of(&[
            ("OXIA_SIM_CHECK_DETERMINISM", "1"),
            ("OXIA_SIM_CHECK_DETERMINISM_SEEDS", "100"),
            ("OXIA_SIM_SEEDS", "8"),
        ]),
        [(0..8, true), (8..8, false)]
    );
}

#[cfg(compio_sim)]
#[test]
fn test_sweeps_replay_one_seed() {
    assert_eq!(
        sweeps_of(&[
            ("OXIA_SIM_SEED", "5"),
            ("OXIA_SIM_SEEDS", "64"),
            ("OXIA_SIM_CHECK_DETERMINISM", "1"),
            ("OXIA_SIM_CHECK_DETERMINISM_SEEDS", "0"),
        ]),
        [(5..5, true), (5..6, false)]
    );
}

#[cfg(compio_sim)]
#[test]
#[should_panic(expected = "OXIA_SIM_SEEDS=many is not a number")]
fn test_sweeps_reject_a_count_that_is_not_a_number() {
    let _ = sweeps_of(&[("OXIA_SIM_SEEDS", "many")]);
}
