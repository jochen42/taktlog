//! Load and faults for a cluster (see `load/mod.rs`).
//!
//! The scenarios are in `tests/scenarios`. `smoke` runs with each `cargo test`. For a different
//! one: `TAKTLOG_SCENARIO=load cargo test --profile measure --test chaos selected -- --ignored
//! --nocapture`. `TAKTLOG_REPORT` is the path of a file for the report.
//!
//! The nodes run on this computer, or on other machines (see `provider/mod.rs`).

mod common;
mod load;
mod machines;
mod ports;
mod processes;
mod provider;

use std::path::{Path, PathBuf};

use load::Scenario;

fn scenarios() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/scenarios")
}

fn scenario(name: &str) -> Scenario {
    Scenario::load(&scenarios().join(format!("{name}.toml")))
}

fn run(name: &str) {
    let scenario = scenario(name);
    let mut provider = provider::local(&scenario.limits(), scenario.nodes);
    load::run(&scenario, &mut *provider);
}

#[test]
fn a_short_load_with_each_kind_of_fault_gives_no_wrong_result() {
    run("smoke");
}

/// Three nodes with a vote, and two that only answer queries.
#[test]
fn a_load_with_faults_of_the_nodes_for_queries_gives_no_wrong_result() {
    run("query-nodes");
}

/// The provider for other machines, with three agents on this computer.
#[test]
fn the_agents_of_other_machines_run_a_scenario() {
    let scenario = scenario("agents");
    let fleet = machines::Fleet::on_this_computer(env!("CARGO_BIN_EXE_taktlog-test-node"), 3);
    let mut provider = provider::Machines::start(fleet, &scenario.limits(), scenario.nodes);
    load::run(&scenario, &mut provider);
}

/// The nodes get the next build one after the other. It has a new format.
#[test]
fn an_upgrade_with_load_and_faults_gives_no_wrong_result() {
    run("upgrade");
}

#[test]
#[ignore = "needs minutes, and a build with optimization"]
fn selected() {
    let name = std::env::var("TAKTLOG_SCENARIO").expect("TAKTLOG_SCENARIO is not set");
    if provider::name() == "gcp" {
        return provider::gcp::run(&name);
    }
    let scenario = scenario(&name);
    let mut provider = provider::selected(&scenario.limits(), scenario.nodes);
    let report = load::run(&scenario, &mut *provider);
    if let Ok(path) = std::env::var("TAKTLOG_REPORT") {
        std::fs::write(path, report).unwrap();
    }
}

#[test]
fn each_scenario_is_valid() {
    let files: Vec<_> = std::fs::read_dir(scenarios()).unwrap().collect();
    assert!(files.len() >= 3);
    for file in files {
        Scenario::load(&file.unwrap().path());
    }
}

/// A small example of each complex query, with results that a person can check.
#[test]
fn the_check_of_the_key_figures_finds_a_wrong_number() {
    let row = |time: i64, series: i64, value: i64| load::kpi::Row {
        time,
        series,
        value,
    };
    let source = load::kpi::Source {
        tables: ["a", "b", "c"],
        base: 0,
        start: 0,
        end: 4000,
        step: 2000,
        // Two series, and a row in each second: 1 to 4, and 7 to 10.
        rows: (0..4)
            .flat_map(|i| [row(i * 1000, 1, i + 1), row(i * 1000, 2, i + 7)])
            .collect(),
    };
    let expected: [&[&[f64]]; 6] = [
        // 1 + 2 + 7 + 8, then 3 + 4 + 9 + 10. 7 is not good, and 10 did not run.
        &[
            &[1.0, 18.0, 11.0 / 18.0, 11.0 / 18.0],
            &[0.75, 26.0, 1.0, 0.75],
        ],
        &[&[2.0, 2.0], &[4.0, 4.0]],
        // The state 0 has 3 and 9, and the state 1 has 1, 4, 7, and 10.
        &[
            &[0.0, 2.0, 2000.0],
            &[1.0, 4.0, 2000.0],
            &[2.0, 2.0, 2000.0],
        ],
        &[&[1.0, 2.0, 10.0, 10.5, 8.5], &[2.0, 1.0, 4.0, 4.5, 2.5]],
        &[&[4.5, 4.5, 4.5], &[6.5, 6.5, 5.5]],
        &[&[26.0, 18.0, 800.0 / 18.0]],
    ];
    for (number, expected) in expected.into_iter().enumerate() {
        let (_, result) = source.query(number);
        assert_eq!(result, expected, "{}", load::kpi::NAMES[number]);
        let text = |rows: &[Vec<f64>]| {
            let line = |row: &Vec<f64>| {
                let cells: Vec<_> = row.iter().map(ToString::to_string).collect();
                format!("| {} |\n", cells.join(" | "))
            };
            format!(
                "+-+\n| x |\n+-+\n{}+-+",
                rows.iter().map(line).collect::<String>()
            )
        };
        assert_eq!(load::kpi::check(&text(&result), &result), Ok(()));
        let mut wrong = result.clone();
        *wrong.last_mut().unwrap().last_mut().unwrap() += 0.001;
        assert!(load::kpi::check(&text(&wrong), &result).is_err());
        assert!(load::kpi::check(&text(&result[1..]), &result).is_err());
    }
}

/// The checks of the load must find a wrong result.
#[test]
fn the_check_of_the_rows_finds_each_kind_of_error() {
    let text = |cells: &str| format!("+--+\n| n | s | m |\n+--+\n{cells}\n+--+");
    assert_eq!(load::rows_of(&text("| 3 | 6 | 3 |")), Ok(3));
    assert_eq!(load::rows_of(&text("| 0 |  |  |")), Ok(0));
    for wrong in [
        "| 2 | 4 | 3 |", // The row 2 is missing.
        "| 4 | 9 | 3 |", // The row 3 is there two times.
        "| 3 | 7 | 3 |", // A row has a wrong value.
        "| 3 |  |  |",
    ] {
        assert!(load::rows_of(&text(wrong)).is_err(), "{wrong}");
    }
    assert!(load::rows_of("++\n++").is_err());

    let averages = |cells: &str| load::averages_of(&text(cells), &[(11, 20), (1, 10)]);
    assert_eq!(
        averages("| a | 10 | 15.5 | 16.0 |\n| b | 10 | 5.5 | 6.0 |"),
        Ok(())
    );
    for wrong in [
        "| a | 10 | 15.5 | 16.0 |",
        "| a | 9 | 15.5 | 16.0 |\n| b | 10 | 5.5 | 6.0 |",
        "| a | 10 | 15.5 | 16.0 |\n| b | 10 | 5.4 | 6.0 |",
        "| b | 10 | 5.5 | 6.0 |\n| a | 10 | 15.5 | 16.0 |",
    ] {
        assert!(averages(wrong).is_err(), "{wrong}");
    }
}
