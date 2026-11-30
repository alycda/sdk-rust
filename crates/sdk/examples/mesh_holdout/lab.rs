//! A simulated two-phone lab. Each peer stands in for a phone running mesh_rag; the per-peer
//! harness task stands in for the on-device agent that would report mesh state to the workflow.
//! Swap the bodies of these activities for `adb`/`xcrun devicectl` calls to drive real hardware;
//! the workflow does not change.
#![allow(unreachable_pub)]

use crate::{
    verdict::{Snapshots, build_report, parse_snapshot, render_human},
    workflows::{
        CaptureRequest, MeshHoldoutWorkflow, PeerReport, RadioRequest, SnapshotRef, VerdictRequest,
    },
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
    time::Duration,
};
use temporalio_client::{Client, WorkflowExecuteUpdateOptions};
use temporalio_macros::activities;
use temporalio_sdk::{
    ApplicationFailure,
    activities::{ActivityContext, ActivityError},
};

/// Faults the simulated lab can inject, one per worker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    None,
    /// The first capture attempt for every peer and phase fails as if the device dropped off USB.
    FlakyCapture,
    /// Peer B never receives one of A's notes: a real convergence bug, which must FAIL R4.
    DropNote,
    /// Radios come up but peers never find each other.
    NeverMeet,
}

impl FromStr for Fault {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "" | "none" => Ok(Fault::None),
            "flaky-capture" => Ok(Fault::FlakyCapture),
            "drop-note" => Ok(Fault::DropNote),
            "never-meet" => Ok(Fault::NeverMeet),
            other => Err(format!(
                "unknown MESH_FAULT {other:?}; expected none, flaky-capture, drop-note or never-meet"
            )),
        }
    }
}

#[derive(Default)]
struct Peer {
    notes: BTreeMap<String, Value>,
    radios_on: bool,
}

pub struct LabActivities {
    client: Client,
    fault: Fault,
    peers: Mutex<BTreeMap<String, Peer>>,
}

impl LabActivities {
    pub fn new(client: Client, fault: Fault) -> Self {
        Self {
            client,
            fault,
            peers: Mutex::new(BTreeMap::new()),
        }
    }
}

const SEED_TOPICS: [(&str, &str); 5] = [
    (
        "The Sun",
        "A G2V star holding about 99.86% of the solar system's mass.",
    ),
    (
        "Jupiter",
        "The largest planet; its Great Red Spot is a long-lived storm.",
    ),
    (
        "Saturn",
        "Its rings are mostly water ice; it has over 140 known moons.",
    ),
    (
        "Europa",
        "Jupiter's moon with a subsurface ocean under an ice shell.",
    ),
    (
        "Titan",
        "Saturn's largest moon, with a thick nitrogen atmosphere.",
    ),
];

/// Disjoint corpora, like `seed_notes_a.json` and `seed_notes_b.json`: the first peer gets the
/// first three topics, the second the last two.
fn seed(peer_index: usize, peer: &str) -> BTreeMap<String, Value> {
    let range = if peer_index == 0 { 0..3 } else { 3..5 };
    SEED_TOPICS[range]
        .iter()
        .enumerate()
        .map(|(i, (topic, body))| {
            let id = format!("{peer}-{i}");
            let doc = json!({
                "_id": id,
                "topic": topic,
                "contributor": peer,
                "body": body,
                "tags": ["space"],
                "embedding": [0.1 * (i as f64 + 1.0), -0.25, 0.5],
                "createdAt": format!("2026-05-22T19:0{i}:00.000Z"),
                "acceptedBy": [],
                "originalNoteId": "",
                "originalContributor": ""
            });
            (id, doc)
        })
        .collect()
}

fn infra(type_name: &str, msg: String) -> ActivityError {
    ApplicationFailure::builder(anyhow::anyhow!(msg))
        .type_name(type_name.to_owned())
        .build()
        .into()
}

fn fatal(type_name: &str, msg: String) -> ActivityError {
    ApplicationFailure::builder(anyhow::anyhow!(msg))
        .type_name(type_name.to_owned())
        .non_retryable(true)
        .build()
        .into()
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[activities]
impl LabActivities {
    #[activity]
    pub async fn boot_peers(
        self: Arc<Self>,
        _ctx: ActivityContext,
        peers: Vec<String>,
    ) -> Result<(), ActivityError> {
        let mut lab = self.peers.lock();
        lab.clear();
        for (i, peer) in peers.iter().enumerate() {
            lab.insert(
                peer.clone(),
                Peer {
                    notes: seed(i, peer),
                    radios_on: false,
                },
            );
        }
        Ok(())
    }

    /// The manual runner's Phase 0 checklist. A peer that is already meshed would make the
    /// pre-meet snapshot meaningless, so that is a setup error, not something to retry.
    #[activity]
    pub async fn preflight(
        self: Arc<Self>,
        _ctx: ActivityContext,
        peers: Vec<String>,
    ) -> Result<(), ActivityError> {
        let lab = self.peers.lock();
        for peer in &peers {
            match lab.get(peer) {
                None => return Err(fatal("PreflightFailed", format!("{peer} is not booted"))),
                Some(p) if p.radios_on => {
                    return Err(fatal(
                        "PreflightFailed",
                        format!("{peer} is not alone before the meet"),
                    ));
                }
                Some(_) => {}
            }
        }
        Ok(())
    }

    #[activity]
    pub async fn capture_snapshot(
        self: Arc<Self>,
        ctx: ActivityContext,
        req: CaptureRequest,
    ) -> Result<SnapshotRef, ActivityError> {
        if self.fault == Fault::FlakyCapture && ctx.info().attempt == 1 {
            return Err(infra(
                "DeviceUnreachable",
                format!(
                    "{} dropped off the bus during {} capture",
                    req.peer, req.label
                ),
            ));
        }
        let docs: Vec<Value> = {
            let lab = self.peers.lock();
            let peer = lab
                .get(&req.peer)
                .ok_or_else(|| fatal("SnapshotInvalid", format!("{} is not booted", req.peer)))?;
            peer.notes.values().cloned().collect()
        };
        let bytes = serde_json::to_vec_pretty(&docs)
            .map_err(|e| fatal("SnapshotInvalid", e.to_string()))?;
        let dir = PathBuf::from(&req.run_dir);
        tokio::fs::create_dir_all(&dir)
            .await
            .map_err(|e| infra("RunDirUnavailable", e.to_string()))?;
        let path = dir.join(format!("{}-{}.json", req.peer, req.label));
        tokio::fs::write(&path, &bytes)
            .await
            .map_err(|e| infra("RunDirUnavailable", e.to_string()))?;
        Ok(SnapshotRef {
            peer: req.peer,
            label: req.label,
            path: path.display().to_string(),
            sha256: sha256_hex(&bytes),
            note_count: docs.len() as u32,
        })
    }

    #[activity]
    pub async fn set_radios(
        self: Arc<Self>,
        ctx: ActivityContext,
        req: RadioRequest,
    ) -> Result<(), ActivityError> {
        let workflow_id = ctx
            .info()
            .workflow_id
            .clone()
            .ok_or_else(|| fatal("NoWorkflow", "set_radios needs a calling workflow".into()))?;
        {
            let mut lab = self.peers.lock();
            for peer in &req.peers {
                lab.entry(peer.clone()).or_default().radios_on = req.on;
            }
        }
        for (i, peer) in req.peers.iter().enumerate() {
            let harness = Harness {
                lab: self.clone(),
                workflow_id: workflow_id.clone(),
                peer: peer.clone(),
                all_peers: req.peers.clone(),
                epoch: req.epoch,
                radios_on: req.on,
                stagger: Duration::from_millis(150 * i as u64),
            };
            tokio::spawn(harness.run());
        }
        Ok(())
    }

    #[activity]
    pub async fn verdict(
        self: Arc<Self>,
        _ctx: ActivityContext,
        req: VerdictRequest,
    ) -> Result<(crate::verdict::Report, String), ActivityError> {
        let refs = req.pre.iter().chain(&req.post).chain(&req.remeet);
        let mut parsed = BTreeMap::new();
        for r in refs {
            let bytes = tokio::fs::read(&r.path)
                .await
                .map_err(|e| infra("RunDirUnavailable", format!("{}: {e}", r.path)))?;
            // The hash recorded in history at capture time is the evidence; a file that changed
            // on disk since then no longer is.
            if sha256_hex(&bytes) != r.sha256 {
                return Err(fatal(
                    "SnapshotTampered",
                    format!("{} changed after capture", r.path),
                ));
            }
            let text = String::from_utf8_lossy(&bytes);
            let notes = parse_snapshot(&text)
                .map_err(|e| fatal("SnapshotInvalid", format!("{}: {e}", r.path)))?;
            parsed.insert((r.label.clone(), r.peer.clone()), notes);
        }
        let get = |label: &str, peer: &str| &parsed[&(label.to_owned(), peer.to_owned())];
        let (a, b) = (&req.pre[0].peer, &req.pre[1].peer);
        let report = build_report(&Snapshots {
            pre_a: get("pre", a),
            pre_b: get("pre", b),
            post_a: get("post", a),
            post_b: get("post", b),
            remeet_a: get("remeet", a),
            remeet_b: Some(get("remeet", b)),
            top_k_pre: &[],
            top_k_post: &[],
        });

        let dir = Path::new(&req.run_dir);
        let verdict_path = dir.join("verdict.json");
        let json = serde_json::to_vec_pretty(&report)
            .map_err(|e| fatal("SnapshotInvalid", e.to_string()))?;
        tokio::fs::write(&verdict_path, json)
            .await
            .map_err(|e| infra("RunDirUnavailable", e.to_string()))?;
        tokio::fs::write(dir.join("verdict.txt"), render_human(&report))
            .await
            .map_err(|e| infra("RunDirUnavailable", e.to_string()))?;
        Ok((report, verdict_path.display().to_string()))
    }
}

/// Stands in for the on-device agent. It reports twice per change, once on first contact with a
/// partial corpus and once after sync finishes, so the workflow's settle window is exercised.
struct Harness {
    lab: Arc<LabActivities>,
    workflow_id: String,
    peer: String,
    all_peers: Vec<String>,
    epoch: u32,
    radios_on: bool,
    stagger: Duration,
}

impl Harness {
    async fn run(self) {
        tokio::time::sleep(Duration::from_millis(200) + self.stagger).await;
        if !self.radios_on {
            let count = self.note_count();
            self.report(0, count).await;
            return;
        }
        if self.lab.fault == Fault::NeverMeet {
            return;
        }
        let before = self.note_count();
        self.report(1, before).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        self.sync();
        let after = self.note_count();
        self.report(1, after).await;
    }

    fn note_count(&self) -> u32 {
        self.lab
            .peers
            .lock()
            .get(&self.peer)
            .map_or(0, |p| p.notes.len() as u32)
    }

    /// Grow-only union, which is what the notes collection converges to under Ditto's CRDT.
    fn sync(&self) {
        let mut lab = self.lab.peers.lock();
        let mut union: BTreeMap<String, Value> = BTreeMap::new();
        for peer in &self.all_peers {
            if let Some(p) = lab.get(peer).filter(|p| p.radios_on) {
                union.extend(p.notes.iter().map(|(k, v)| (k.clone(), v.clone())));
            }
        }
        let dropped: BTreeSet<String> = match (self.lab.fault, self.all_peers.as_slice()) {
            (Fault::DropNote, [a, b]) if &self.peer == b => {
                [format!("{a}-1")].into_iter().collect()
            }
            _ => BTreeSet::new(),
        };
        if let Some(me) = lab.get_mut(&self.peer) {
            for (id, doc) in union {
                if !dropped.contains(&id) {
                    me.notes.insert(id, doc);
                }
            }
        }
    }

    async fn report(&self, peer_count: u32, note_count: u32) {
        let handle = self
            .lab
            .client
            .get_workflow_handle::<MeshHoldoutWorkflow>(self.workflow_id.clone());
        let report = PeerReport {
            peer: self.peer.clone(),
            epoch: self.epoch,
            peer_count,
            note_count,
        };
        if let Err(e) = handle
            .execute_update(
                MeshHoldoutWorkflow::report_peer,
                report,
                WorkflowExecuteUpdateOptions::default(),
            )
            .await
        {
            eprintln!("harness {}: report rejected: {e}", self.peer);
        }
    }
}
