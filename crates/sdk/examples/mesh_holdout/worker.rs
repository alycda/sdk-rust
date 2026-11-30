mod lab;
mod verdict;
mod workflows;

use lab::{Fault, LabActivities};
use temporalio_client::{
    Client, ClientOptions, Connection, envconfig::LoadClientConfigProfileOptions,
};
use temporalio_sdk::{Runtime, Worker, WorkerOptions};
use workflows::{MeshHoldoutWorkflow, TASK_QUEUE};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let fault: Fault = std::env::var("MESH_FAULT").unwrap_or_default().parse()?;
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let (conn_opts, client_opts) =
        ClientOptions::load_from_config(LoadClientConfigProfileOptions::default())?;
    let connection = Connection::connect(conn_opts).await?;
    let client = Client::new(connection, client_opts)?;

    let worker_options = WorkerOptions::new(TASK_QUEUE)
        .register_activities(LabActivities::new(client.clone(), fault))
        .register_workflow::<MeshHoldoutWorkflow>()?
        .build();

    println!("mesh-holdout worker on {TASK_QUEUE:?}, fault: {fault:?}");
    Worker::new(&runtime, client, worker_options)?.run().await?;
    Ok(())
}

/// End-to-end runs against a dev server the test owns. Run with
/// `cargo test --features examples,testing --example mesh-holdout-worker`.
#[cfg(all(test, feature = "testing"))]
mod e2e {
    use super::*;
    use std::{path::PathBuf, time::Duration};
    use temporalio_client::{
        WorkflowGetResultOptions, WorkflowStartOptions, errors::WorkflowGetResultError,
    };
    use temporalio_sdk::testing::{
        EphemeralExe, LocalWorkflowEnvironmentOptions, WorkflowEnvironment,
    };
    use workflows::{BARRIER_TIMEOUT_TYPE, HoldoutInput, HoldoutResult};

    async fn run_scenario(
        fault: Fault,
        name: &str,
    ) -> (Result<HoldoutResult, WorkflowGetResultError>, PathBuf) {
        // Sandboxes that block the SDK's CLI download can point at a local `temporal` binary.
        let options = match std::env::var("TEMPORAL_CLI_PATH") {
            Ok(path) => LocalWorkflowEnvironmentOptions::builder()
                .server_executable(EphemeralExe::ExistingPath(path))
                .build(),
            Err(_) => LocalWorkflowEnvironmentOptions::default(),
        };
        let env = WorkflowEnvironment::start_local(options)
            .await
            .expect("dev server starts");
        let client = env.client().clone();
        let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
        let mut worker = Worker::new(
            &runtime,
            client.clone(),
            WorkerOptions::new(TASK_QUEUE)
                .register_activities(LabActivities::new(client.clone(), fault))
                .register_workflow::<MeshHoldoutWorkflow>()
                .unwrap()
                .build(),
        )
        .unwrap();
        let shutdown = worker.shutdown_handle();

        let run_dir = std::env::temp_dir().join(format!(
            "holdout_34-{name}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let input = HoldoutInput {
            peers: vec!["phone-a".to_owned(), "phone-b".to_owned()],
            run_dir: run_dir.display().to_string(),
            barrier_timeout: Duration::from_secs(5),
            settle: Duration::from_millis(500),
        };
        let starter = async {
            let handle = client
                .start_workflow(
                    MeshHoldoutWorkflow::run,
                    input,
                    WorkflowStartOptions::new(TASK_QUEUE, format!("holdout-34-{name}")).build(),
                )
                .await
                .unwrap();
            let result = handle.get_result(WorkflowGetResultOptions::default()).await;
            shutdown();
            result
        };
        let (result, worker_run) = tokio::join!(starter, worker.run());
        worker_run.unwrap();
        env.shutdown().await.unwrap();
        (result, run_dir)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn healthy_mesh_passes_and_leaves_evidence() {
        let (result, run_dir) = run_scenario(Fault::None, "pass").await;
        let result = result.unwrap();
        assert!(result.report.pass, "{:#?}", result.report);
        assert_eq!(result.report.convergence.expected_union_size, 5);
        assert_eq!(result.snapshots.len(), 6);
        assert!(run_dir.join("verdict.json").is_file());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn first_capture_attempt_failing_is_retried_to_a_pass() {
        // Every first capture attempt fails, so a pass is only reachable through activity retries.
        let (result, _) = run_scenario(Fault::FlakyCapture, "flaky").await;
        assert!(result.unwrap().report.pass);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_note_lost_in_sync_fails_convergence_not_the_run() {
        let (result, _) = run_scenario(Fault::DropNote, "drop").await;
        let report = result.unwrap().report;
        assert!(!report.pass);
        assert_eq!(
            report.convergence.missing_from_b,
            vec!["phone-a-1".to_owned()]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn peers_that_never_meet_fail_the_run_with_a_barrier_timeout() {
        let (result, _) = run_scenario(Fault::NeverMeet, "never").await;
        let err = result.expect_err("barrier must time out");
        assert!(format!("{err:?}").contains(BARRIER_TIMEOUT_TYPE), "{err:?}");
    }
}
