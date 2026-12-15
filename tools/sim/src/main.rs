//! `sonocast-sim`: headless multi-node simulator for the Sonocast core.
//!
//! Runs N nodes as tokio tasks over an in-process mesh with injectable
//! delay and partitions, then asserts scenario invariants and prints
//! metrics. Exit code 0 = all green.

mod mesh;
mod player;
mod scenarios;

use clap::Parser;

#[derive(Parser)]
#[command(name = "sonocast-sim", about = "Sonocast multi-node simulator")]
struct Args {
    /// Scenario name (see `--list`) or "all".
    #[arg(long, default_value = "all")]
    scenario: String,
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let reports = scenarios::run(&args.scenario).await;
    let mut all_ok = true;
    for r in &reports {
        for (name, ok) in &r.checks {
            println!(
                "[{:22}] {:4}  {}",
                r.name,
                if *ok { "PASS" } else { "FAIL" },
                name
            );
        }
        all_ok &= r.ok();
    }
    println!(
        "{} scenario(s), {}",
        reports.len(),
        if all_ok { "all green" } else { "FAILURES" }
    );
    if all_ok {
        std::process::ExitCode::SUCCESS
    } else {
        std::process::ExitCode::FAILURE
    }
}
