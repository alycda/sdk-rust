#![allow(unreachable_pub)]

use crate::{lab::LabActivities, verdict::Report};
use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};
use temporalio_common::RetryPolicy;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{
    ActivityOptions, ApplicationFailure, SyncWorkflowContext, WorkflowContext, WorkflowContextView,
    WorkflowResult,
    workflows::{join_all, select},
};

pub const TASK_QUEUE: &str = "mesh-holdout";
pub const BARRIER_TIMEOUT_TYPE: &str = "MeshBarrierTimeout";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HoldoutInput {
    /// Exactly two peers. The first plays phone A in the report, the second phone B.
    pub peers: Vec<String>,
    pub run_dir: String,
    pub barrier_timeout: Duration,
    /// How long the peer reports must stay unchanged before the corpus counts as settled.
    /// The manual runner asked a human to watch for 5 s of no changes.
    pub settle: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerReport {
    pub peer: String,
    pub epoch: u32,
    pub peer_count: u32,
    pub note_count: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Phase {
    Boot,
    Preflight,
    CapturePre,
    Meet,
    CapturePost,
    Separate,
    Remeet,
    CaptureRemeet,
    Verdict,
    Done,
}

impl Phase {
    pub fn label(self) -> &'static str {
        match self {
            Phase::Boot => "boot",
            Phase::Preflight => "pre",
            Phase::CapturePre => "pre",
            Phase::Meet => "meet",
            Phase::CapturePost => "post",
            Phase::Separate => "separate",
            Phase::Remeet => "remeet",
            Phase::CaptureRemeet => "remeet",
            Phase::Verdict => "verdict",
            Phase::Done => "done",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Status {
    pub phase: Phase,
    pub epoch: u32,
    pub reports: BTreeMap<String, PeerReport>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CaptureRequest {
    pub peer: String,
    pub label: String,
    pub run_dir: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub peer: String,
    pub label: String,
    pub path: String,
    pub sha256: String,
    pub note_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RadioRequest {
    pub peers: Vec<String>,
    pub on: bool,
    pub epoch: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerdictRequest {
    pub run_dir: String,
    pub pre: [SnapshotRef; 2],
    pub post: [SnapshotRef; 2],
    pub remeet: [SnapshotRef; 2],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HoldoutResult {
    pub report: Report,
    pub verdict_path: String,
    pub snapshots: Vec<SnapshotRef>,
}

#[derive(Clone, Copy)]
enum Want {
    Connected,
    Alone,
}

#[workflow]
pub struct MeshHoldoutWorkflow {
    input: HoldoutInput,
    phase: Phase,
    epoch: u32,
    reports: BTreeMap<String, PeerReport>,
    report_seq: u64,
}

impl MeshHoldoutWorkflow {
    fn barrier_met(&self, want: Want) -> bool {
        self.input.peers.iter().all(|peer| {
            self.reports.get(peer).is_some_and(|r| {
                r.epoch == self.epoch
                    && match want {
                        Want::Connected => r.peer_count >= 1,
                        Want::Alone => r.peer_count == 0,
                    }
            })
        })
    }

    fn barrier_shortfall(&self) -> String {
        self.input
            .peers
            .iter()
            .map(|peer| match self.reports.get(peer) {
                Some(r) if r.epoch == self.epoch => {
                    format!("{peer}: {} peer(s), {} notes", r.peer_count, r.note_count)
                }
                _ => format!("{peer}: no report this epoch"),
            })
            .collect::<Vec<_>>()
            .join("; ")
    }

    fn enter(&mut self, phase: Phase) {
        self.phase = phase;
    }

    async fn capture_all(
        ctx: &mut WorkflowContext<Self>,
        phase: Phase,
    ) -> WorkflowResult<[SnapshotRef; 2]> {
        ctx.state_mut(|s| s.enter(phase));
        let (peers, run_dir) = ctx.state(|s| (s.input.peers.clone(), s.input.run_dir.clone()));
        let captures = peers.into_iter().map(|peer| {
            ctx.execute_activity(
                LabActivities::capture_snapshot,
                CaptureRequest {
                    peer,
                    label: phase.label().to_owned(),
                    run_dir: run_dir.clone(),
                },
                device_options(),
            )
        });
        let mut refs = Vec::with_capacity(2);
        for r in join_all(captures).await {
            refs.push(r?);
        }
        Ok(refs
            .try_into()
            .expect("peer count is validated in init to be two"))
    }

    async fn set_radios(ctx: &mut WorkflowContext<Self>, on: bool) -> WorkflowResult<()> {
        // The epoch advances before the activity is scheduled, so no harness can report against
        // the new epoch until the workflow is already waiting on it.
        let (peers, epoch) = ctx.state_mut(|s| {
            s.epoch += 1;
            (s.input.peers.clone(), s.epoch)
        });
        ctx.execute_activity(
            LabActivities::set_radios,
            RadioRequest { peers, on, epoch },
            device_options(),
        )
        .await?;
        Ok(())
    }

    /// Replaces the manual runner's "watch both pills, then wait 5 s for the count to settle".
    /// Peers report over an Update; the barrier holds until every peer reports the wanted state
    /// for this epoch and no report arrives for `settle`, or fails when the deadline passes.
    async fn barrier(ctx: &mut WorkflowContext<Self>, want: Want) -> WorkflowResult<()> {
        let (deadline, settle) = ctx.state(|s| (s.input.barrier_timeout, s.input.settle));
        let mut wait = std::pin::pin!(
            async {
                loop {
                    ctx.wait_condition(|s| s.barrier_met(want)).await?;
                    let seen = ctx.state(|s| s.report_seq);
                    let quiet = select! {
                        _ = ctx.timer(settle) => true,
                        r = ctx.wait_condition(move |s| s.report_seq != seen) => { r?; false }
                    };
                    if quiet && ctx.state(|s| s.barrier_met(want)) {
                        return Ok::<_, temporalio_sdk::WorkflowTermination>(true);
                    }
                }
            }
            .fuse()
        );
        let met = select! {
            _ = ctx.timer(deadline) => false,
            r = wait => r?,
        };
        if met {
            return Ok(());
        }
        let (phase, shortfall) = ctx.state(|s| (s.phase, s.barrier_shortfall()));
        Err(ApplicationFailure::builder(anyhow::anyhow!(
            "{phase:?} barrier not met within {deadline:?}: {shortfall}"
        ))
        .type_name(BARRIER_TIMEOUT_TYPE.to_owned())
        .non_retryable(true)
        .build()
        .into())
    }
}

fn device_options() -> ActivityOptions {
    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(30))
        .retry_policy(
            RetryPolicy::builder()
                .initial_interval(Duration::from_millis(200))
                .maximum_attempts(3)
                .non_retryable_error_types(["SnapshotInvalid", "PreflightFailed"])
                .build(),
        )
        .build()
}

#[workflow_methods]
impl MeshHoldoutWorkflow {
    #[init]
    pub fn new(_ctx: &WorkflowContextView, input: HoldoutInput) -> Self {
        Self {
            input,
            phase: Phase::Boot,
            epoch: 0,
            reports: BTreeMap::new(),
            report_seq: 0,
        }
    }

    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<HoldoutResult> {
        let (peers, run_dir) = ctx.state(|s| (s.input.peers.clone(), s.input.run_dir.clone()));
        if peers.len() != 2 {
            return Err(ApplicationFailure::non_retryable(anyhow::anyhow!(
                "holdout_34 compares exactly two peers, got {}",
                peers.len()
            ))
            .into());
        }

        ctx.execute_activity(LabActivities::boot_peers, peers.clone(), device_options())
            .await?;
        ctx.state_mut(|s| s.enter(Phase::Preflight));
        ctx.execute_activity(LabActivities::preflight, peers, device_options())
            .await?;

        let pre = Self::capture_all(ctx, Phase::CapturePre).await?;

        ctx.state_mut(|s| s.enter(Phase::Meet));
        Self::set_radios(ctx, true).await?;
        Self::barrier(ctx, Want::Connected).await?;
        let post = Self::capture_all(ctx, Phase::CapturePost).await?;

        // Holdout 3 needs a second meet with no authoring between: separate fully first, so the
        // re-meet is a fresh handshake rather than a no-op on a live link.
        ctx.state_mut(|s| s.enter(Phase::Separate));
        Self::set_radios(ctx, false).await?;
        Self::barrier(ctx, Want::Alone).await?;
        ctx.state_mut(|s| s.enter(Phase::Remeet));
        Self::set_radios(ctx, true).await?;
        Self::barrier(ctx, Want::Connected).await?;
        let remeet = Self::capture_all(ctx, Phase::CaptureRemeet).await?;

        ctx.state_mut(|s| s.enter(Phase::Verdict));
        let snapshots = [pre.clone(), post.clone(), remeet.clone()].concat();
        let (report, verdict_path) = ctx
            .execute_activity(
                LabActivities::verdict,
                VerdictRequest {
                    run_dir,
                    pre,
                    post,
                    remeet,
                },
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(30))
                    .retry_policy(
                        RetryPolicy::builder()
                            .maximum_attempts(2)
                            .non_retryable_error_types(["SnapshotTampered", "SnapshotInvalid"])
                            .build(),
                    )
                    .build(),
            )
            .await?;
        ctx.state_mut(|s| s.enter(Phase::Done));

        Ok(HoldoutResult {
            report,
            verdict_path,
            snapshots,
        })
    }

    #[query]
    pub fn status(&self, _ctx: &WorkflowContextView) -> Status {
        Status {
            phase: self.phase,
            epoch: self.epoch,
            reports: self.reports.clone(),
        }
    }

    // A late report from an earlier epoch (the first meet's harness still flushing) must not
    // satisfy the re-meet barrier, so it is rejected here rather than recorded.
    #[update_validator(report_peer)]
    fn validate_report_peer(
        &self,
        _ctx: &WorkflowContextView,
        report: &PeerReport,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !self.input.peers.contains(&report.peer) {
            return Err(format!("unknown peer {:?}", report.peer).into());
        }
        if report.epoch != self.epoch {
            return Err(format!(
                "stale report: epoch {} while workflow is on epoch {}",
                report.epoch, self.epoch
            )
            .into());
        }
        Ok(())
    }

    #[update]
    pub fn report_peer(&mut self, _ctx: &mut SyncWorkflowContext<Self>, report: PeerReport) -> u64 {
        self.reports.insert(report.peer.clone(), report);
        self.report_seq += 1;
        self.report_seq
    }
}
