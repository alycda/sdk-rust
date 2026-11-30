// The starter shares type definitions with the worker; the lab half is unused here.
#[allow(dead_code)]
mod lab;
#[allow(dead_code)]
mod verdict;
#[allow(dead_code)]
mod workflows;

use std::{
    process::ExitCode,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use temporalio_client::{
    Client, ClientOptions, Connection, WorkflowGetResultOptions, WorkflowQueryOptions,
    WorkflowStartOptions, envconfig::LoadClientConfigProfileOptions,
};
use workflows::{HoldoutInput, MeshHoldoutWorkflow, Phase, TASK_QUEUE};

/// Exit codes follow `tools/holdout_34/verdict.dart`: 0 PASS, 1 FAIL, 2 the run itself broke.
#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(true) => ExitCode::from(0),
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            eprintln!("holdout_34 did not produce a verdict: {e}");
            ExitCode::from(2)
        }
    }
}

async fn run() -> Result<bool, Box<dyn std::error::Error>> {
    let run_name = std::env::args().nth(1).unwrap_or_else(|| {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        format!("run-{secs}")
    });
    let base = std::env::var("HOLDOUT_RUNS_DIR").unwrap_or_else(|_| "holdout_34_runs".to_owned());
    let run_dir = std::path::absolute(format!("{base}/{run_name}"))?;

    let (conn_opts, client_opts) =
        ClientOptions::load_from_config(LoadClientConfigProfileOptions::default())?;
    let client = Client::new(Connection::connect(conn_opts).await?, client_opts)?;

    let input = HoldoutInput {
        peers: vec!["phone-a".to_owned(), "phone-b".to_owned()],
        run_dir: run_dir.display().to_string(),
        barrier_timeout: Duration::from_secs(20),
        settle: Duration::from_secs(1),
    };
    let workflow_id = format!("holdout-34-{run_name}");
    let handle = client
        .start_workflow(
            MeshHoldoutWorkflow::run,
            input,
            WorkflowStartOptions::new(TASK_QUEUE, &workflow_id).build(),
        )
        .await?;
    println!("started {workflow_id}; evidence in {}", run_dir.display());

    let mut result = std::pin::pin!(handle.get_result(WorkflowGetResultOptions::default()));
    let mut last_phase = None;
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    let outcome = loop {
        tokio::select! {
            r = &mut result => break r,
            _ = tick.tick() => {
                if let Ok(status) = handle
                    .query(MeshHoldoutWorkflow::status, (), WorkflowQueryOptions::default())
                    .await
                    && last_phase != Some(status.phase)
                {
                    println!("  phase: {:?} (epoch {})", status.phase, status.epoch);
                    last_phase = Some(status.phase);
                }
            }
        }
    };
    let outcome = outcome?;
    if last_phase != Some(Phase::Done) {
        println!("  phase: {:?}", Phase::Done);
    }

    println!();
    print!("{}", verdict::render_human(&outcome.report));
    println!("\nverdict: {}", outcome.verdict_path);
    for s in &outcome.snapshots {
        println!(
            "  {:<8} {:<7} {:>2} notes  sha256 {}",
            s.peer,
            s.label,
            s.note_count,
            &s.sha256[..12]
        );
    }
    Ok(outcome.report.pass)
}
