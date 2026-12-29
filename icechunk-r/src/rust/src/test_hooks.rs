//! Entry points for the tests only, compiled with the `test-hooks` feature
//! (`ICECHUNK_R_TEST_HOOKS=true`). The R tests call them through the registered routines
//! (`icechunk:::wrap__ic_debug_*`) and skip when the package was built without them.

use std::time::Duration;

use extendr_api::prelude::*;

use crate::{callbacks, error::guard, runtime};

/// Panic inside the error guard, with a `String` payload.
#[extendr]
fn ic_debug_panic(message: &str) -> Robj {
    let message = message.to_string();
    guard(move || panic!("{message}"))
}

/// Panic inside a future driven by the runtime bridge, with a `&str` payload.
#[extendr]
fn ic_debug_panic_async() -> Robj {
    guard(|| {
        runtime::block_on(futures::future::lazy(|_| -> Robj { panic!("async panic") }))
    })
}

/// Sleep on the runtime for `seconds` (interruptible, like a read).
#[extendr]
fn ic_debug_sleep(seconds: f64) -> Robj {
    guard(move || {
        runtime::block_on(tokio::time::sleep(Duration::from_secs_f64(seconds)))?;
        Ok(true.into())
    })
}

/// Sleep on the runtime for `seconds`, running to completion like a write.
#[extendr]
fn ic_debug_sleep_to_completion(seconds: f64) -> Robj {
    guard(move || {
        runtime::block_on_to_completion(tokio::time::sleep(Duration::from_secs_f64(
            seconds,
        )))?;
        Ok(true.into())
    })
}

/// Raise R's interrupt flag from another thread, as Ctrl-C does, `times` times, every
/// `seconds`.
#[extendr]
fn ic_debug_interrupt_after(seconds: f64, times: i32) {
    std::thread::spawn(move || {
        for _ in 0..times {
            std::thread::sleep(Duration::from_secs_f64(seconds));
            runtime::raise_interrupt();
        }
    });
}

/// Number of R credential callbacks currently registered.
#[extendr]
fn ic_callback_count() -> Robj {
    guard(|| Ok((callbacks::registered_count() as f64).into()))
}

extendr_module! {
    mod test_hooks;
    fn ic_debug_panic;
    fn ic_debug_panic_async;
    fn ic_debug_sleep;
    fn ic_debug_sleep_to_completion;
    fn ic_debug_interrupt_after;
    fn ic_callback_count;
}
