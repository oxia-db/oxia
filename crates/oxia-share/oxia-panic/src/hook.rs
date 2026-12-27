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

//! The hook of the panics of the process.

use std::panic;

use signal_hook::low_level::exit;

#[cfg(test)]
#[path = "test/hook.rs"]
mod tests;

/// Has the process exit with 1 on the first panic of any of its threads, once the hook that is set
/// has told of it: a panic is a bug, which may leave a shard half-updated, and compio's executor
/// would keep that of a task for its handle, which nobody may await.
///
/// It is for a binary, which calls it first thing: a library leaves the choice to whoever embeds it.
/// A panic that something would catch ends the process too.
///
/// The exit is `_exit`: nothing runs as the process ends, neither its `atexit` functions nor the
/// destructors of the thread, such as that of its runtime, in the middle of a task. So it can't wait
/// for another thread, nor panic again. The logs are written line by line, and none is lost.
pub fn exit_on_panic() {
    let hook = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        hook(info);
        exit(1);
    }));
}
