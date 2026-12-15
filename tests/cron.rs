//! The public cron parser: the same answers through every entry point, and
//! hostile input refused before any work.

use task_io::{Cron, CronError};

#[test]
fn parse_and_from_str_agree_and_next_after_moves_forward() {
    let a = Cron::parse("0 30 4 * * sun").unwrap();
    let b: Cron = "0 30 4 * * 7".parse().unwrap();
    assert_eq!(a, b);
    // 2026-12-07 00:00:00 UTC (a Monday): the next Sunday 04:30 is the 13th.
    let monday = 1_796_601_600;
    let next = a.next_after(monday).unwrap();
    assert_eq!(next, monday + 6 * 86_400 + 4 * 3_600 + 30 * 60);
    // Strictly after: asking at the fire time gives the following week.
    assert_eq!(a.next_after(next), Some(next + 7 * 86_400));
    // A clone answers the same.
    assert_eq!(a.clone().next_after(monday), Some(next));
}

#[test]
fn hostile_expressions_are_refused_with_an_offset() {
    let long = "1,".repeat(200);
    assert!(matches!(
        Cron::parse(&long),
        Err(CronError::Parse { at: 256, .. })
    ));
    assert!(matches!(
        Cron::parse("* * * * m\u{f6}n"),
        Err(CronError::Parse { at: 9, .. })
    ));
    assert!(matches!(Cron::parse(""), Err(CronError::Parse { .. })));
    assert!(matches!(
        Cron::parse("0 0 31 4 *"),
        Err(CronError::NeverFires)
    ));
    assert!(matches!(
        "* * * *".parse::<Cron>(),
        Err(CronError::Parse { .. })
    ));
}

#[test]
fn times_far_out_of_range_have_no_next_fire_time() {
    let every_second = Cron::parse("* * * * * *").unwrap();
    assert_eq!(every_second.next_after(i64::MIN), None);
    assert_eq!(every_second.next_after(i64::MAX), None);
    assert_eq!(every_second.next_after(-1), Some(0));
}
