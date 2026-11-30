# Mesh Holdout (holdout_34 as a workflow)

A port of the two-phone sync check `tools/holdout_34/` from
[alycda/dittoxcactus](https://github.com/alycda/dittoxcactus/tree/main/tools/holdout_34). The
original is an interactive bash checklist: a person captures snapshots, brings the phones into
Bluetooth range, watches both screens for `mesh: 1 peer`, waits about 5 seconds for the note count
to settle, re-meets, and runs a Dart verdict CLI. Here the checklist is a workflow, and the phones
are a simulated lab inside the worker.

It verifies the same two requirements, with the same verdict JSON:

- **R4, bidirectional merge.** After the meet, both peers hold the union of their pre-meet corpora,
  and every shared note is structurally equal on both sides.
- **R3, sync idempotence.** A second meet with no edits in between changes nothing on either peer.

## How each manual step maps

| Manual runner | Workflow |
| --- | --- |
| Phase 0 preflight checklist | `boot_peers` and `preflight` activities; a peer that is already meshed fails with non-retryable `PreflightFailed` |
| Export the corpus on each phone, paste the path | `capture_snapshot` activities, both peers in parallel. Each writes `<peer>-<phase>.json` to the run directory and returns its SHA-256, which is recorded in workflow history |
| Watch both screens for `1 peer`, then wait 5 s with no change | Each peer's harness sends a `report_peer` Update. The barrier waits until every peer reports the wanted state for the current epoch, then for a quiet period (`settle`) with no new reports. A durable timer bounds the whole wait; on expiry the run fails with `MeshBarrierTimeout` and lists what each peer last reported |
| Toggle Bluetooth off and on for the re-meet | `set_radios(false)`, an "all alone" barrier, then `set_radios(true)` and the connected barrier again. Each toggle advances the epoch, and the Update validator rejects reports from an earlier epoch, so a late report from the first meet cannot satisfy the re-meet barrier |
| `dart run verdict.dart --ci` | `verdict` activity. It refuses a snapshot whose hash differs from the one in history (`SnapshotTampered`), then writes `verdict.json` (the Dart `--ci` shape) and `verdict.txt` |
| Exit code 0 / 1 / 2 | The starter exits 0 on PASS, 1 on FAIL, and 2 when the run failed before producing a verdict |

A failed verdict is a completed workflow with `pass: false`, not a workflow failure. The
infrastructure failing (peers never meeting, a run directory that cannot be written) is a failed
workflow. That keeps "the code has a sync bug" and "the lab broke" separate.

## Simulated faults

The worker reads `MESH_FAULT`:

| Value | What the lab does | Expected outcome |
| --- | --- | --- |
| `none` (default) | Peers sync to the union | PASS |
| `flaky-capture` | The first attempt of every capture fails with retryable `DeviceUnreachable` | PASS, through activity retries |
| `drop-note` | Peer B never receives `phone-a-1` | FAIL: R4 reports it missing from B |
| `never-meet` | Radios turn on but peers never report a connection | Workflow fails with `MeshBarrierTimeout` |

## Running it

Start a dev server (`temporal server start-dev`), then from `crates/sdk/`:

```bash
# Terminal 1
MESH_FAULT=none cargo run --features examples --example mesh-holdout-worker

# Terminal 2: optional run name; evidence goes to $HOLDOUT_RUNS_DIR/<run> (default ./holdout_34_runs)
cargo run --features examples --example mesh-holdout-starter my-run
```

The starter prints each phase as the workflow reaches it, then the verdict and each snapshot's hash.

## Tests

```bash
cargo test --features examples,testing --example mesh-holdout-worker
```

This runs the verdict unit tests and four end-to-end scenarios, one per fault, each against a dev
server the test starts and stops. If the sandbox blocks the SDK's CLI download, set
`TEMPORAL_CLI_PATH` to a local `temporal` binary.

## Moving to real phones

Only the bodies of the `LabActivities` methods change; the workflow does not.

- `capture_snapshot`: pull the export with `adb shell run-as … cat` or `xcrun devicectl`, the same
  sources the manual runner lists.
- `set_radios`: toggle Bluetooth with `adb shell cmd bluetooth_manager` or a test-only control in
  the app.
- The harness: an agent on the device, or a host-side log watcher, that sends `report_peer` when
  the mesh-status pill changes.

With more than one device host, the run directory needs shared storage, and each host's worker
should poll a host-specific task queue.

## Not ported

- Top-k drift. The verdict logic supports it, but the manual runner never passed `--topk-pre` or
  `--topk-post`, so the workflow passes empty lists, as the runner did.
- The human sign-off file. A natural next step is an approval Update after a PASS, recorded in
  history instead of in an edited markdown file.
