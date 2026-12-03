//! Cron expressions are untrusted input: no expression may panic the
//! parser, and every one that parses must have a next fire time that is
//! later than the start, matches the expression, and has a later one.
//! The first 8 bytes are the start time (Unix seconds); the rest is the
//! expression.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((start, text)) = data.split_first_chunk::<8>() else {
        return;
    };
    let Ok(expr) = std::str::from_utf8(text) else {
        return;
    };
    if let Err(broken) = task_io::fuzzing::cron(expr, i64::from_le_bytes(*start)) {
        panic!("{broken}");
    }
});
