//! Behavioral tests for atomic batch import: forward sequence references,
//! unique sequence interpretation, separate unreachable/external reporting,
//! generation/completeness validation of old refs, all-or-nothing visibility,
//! and durable exactly-once retry.

use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use weftjournal::{
    parse_text_request, BatchEntry, BatchRef, BatchRequest, BatchRoot, Error, ExternalRefReport,
    ImportItem, ImportRef, ImportRequest, Store, StoreOptions,
};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Image(PathBuf);

impl Image {
    fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "weftjournal-batch-{label}-{}-{id}.img",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    fn path(&self) -> &PathBuf {
        &self.0
    }
}

impl Drop for Image {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn create(image: &Image) -> Store {
    Store::create(
        &image.0,
        StoreOptions {
            arena_len: 1024 * 1024,
        },
    )
    .unwrap()
}

/// Two entries with sparse, explicit sequence numbers. The parent (seq 10) is
/// the first list entry and references seq 20, the child that appears LATER in
/// the list — the forward-reference case the feature must support.
fn forward_batch(batch_id: &str) -> BatchRequest {
    BatchRequest::new(batch_id)
        .with_entry(BatchEntry::new(
            10,
            b"parent-bytes",
            vec![BatchRef::Seq(20)],
        ))
        .with_entry(BatchEntry::new(20, b"leaf-bytes", vec![]))
        .with_root(BatchRoot::new("batch-main", 10))
}

#[test]
fn forward_sequence_reference_resolves_and_survives_reopen() {
    let image = Image::new("forward");
    let mut store = create(&image);
    let request = forward_batch("fwd-1");
    let report = store.import_batch(request).unwrap();

    assert!(!report.replayed);
    assert_eq!(report.epoch, 1);
    assert_eq!(report.entry_count, 2);
    assert_eq!(report.unreachable_sequences, Vec::<u64>::new());
    assert!(report.external_refs.is_empty());

    let parent = report.sequences[&10];
    let leaf = report.sequences[&20];
    assert_ne!(parent, leaf);
    assert_eq!(
        report.roots,
        vec![weftjournal::RootEntry {
            name: "batch-main".into(),
            reference: parent
        }]
    );
    assert_eq!(store.root("batch-main").unwrap(), parent);
    let root_object = store.get_root("batch-main").unwrap();
    assert_eq!(root_object.payload, b"parent-bytes");
    assert_eq!(root_object.children, vec![leaf]);
    assert_eq!(store.get(leaf).unwrap().payload, b"leaf-bytes");

    let audit = store.audit().unwrap();
    assert_eq!(
        audit.hard_error_count(),
        0,
        "audit issues: {:?}",
        audit.issues
    );
    assert_eq!(audit.reachable_objects.len(), 2);
    assert!(audit.unreachable_objects.is_empty());

    drop(store);
    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.epoch(), 1);
    assert_eq!(reopened.root("batch-main").unwrap(), parent);
    let root_object = reopened.get_root("batch-main").unwrap();
    assert_eq!(root_object.children, vec![leaf]);
    assert_eq!(reopened.get(leaf).unwrap().payload, b"leaf-bytes");
    let audit = reopened.audit().unwrap();
    assert_eq!(
        audit.hard_error_count(),
        0,
        "audit issues: {:?}",
        audit.issues
    );
}

#[test]
fn duplicate_sequence_number_is_rejected_and_publishes_nothing() {
    let image = Image::new("dup-seq");
    let mut store = create(&image);
    let request = BatchRequest::new("dup-1")
        .with_entry(BatchEntry::new(1, b"first", vec![]))
        .with_entry(BatchEntry::new(1, b"second", vec![]))
        .with_root(BatchRoot::new("batch-main", 1));
    let err = store.import_batch(request).unwrap_err();
    assert!(
        matches!(err, Error::BatchDuplicateSeq { seq: 1 }),
        "got {err:?}"
    );
    assert_eq!(store.epoch(), 0);
    assert!(matches!(
        store.root("batch-main"),
        Err(Error::UnknownRoot(_))
    ));

    drop(store);
    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.epoch(), 0);
    assert!(matches!(
        reopened.root("batch-main"),
        Err(Error::UnknownRoot(_))
    ));
    assert!(reopened.checkpoint().batches.is_empty());
}

#[test]
fn missing_local_edge_rejected_atomically_and_retry_with_fix_succeeds() {
    let image = Image::new("missing-edge");
    let mut store = create(&image);
    let broken = BatchRequest::new("edge-1")
        .entry(0, b"parent", vec![BatchRef::Seq(404)])
        .root("batch-main", 0);
    let err = store.import_batch(broken).unwrap_err();
    assert!(
        matches!(err, Error::BatchMissingSeq { seq: 404, .. }),
        "got {err:?}"
    );
    assert_eq!(store.epoch(), 0);
    assert!(store.checkpoint().batches.is_empty());

    // Same batch id, corrected content: the failed attempt recorded nothing,
    // so the retry is a genuine first publication.
    let fixed = BatchRequest::new("edge-1")
        .entry(0, b"parent", vec![BatchRef::Seq(1)])
        .entry(1, b"child", vec![])
        .root("batch-main", 0);
    let report = store.import_batch(fixed).unwrap();
    assert!(!report.replayed);
    assert_eq!(report.epoch, 1);
    assert_eq!(store.root("batch-main").unwrap(), report.sequences[&0]);

    drop(store);
    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.epoch(), 1);
    let root = reopened.get_root("batch-main").unwrap();
    assert_eq!(root.children, vec![report.sequences[&1]]);
    assert_eq!(
        reopened.get(report.sequences[&1]).unwrap().payload,
        b"child"
    );
}

#[test]
fn duplicate_root_name_in_batch_is_rejected() {
    let image = Image::new("dup-root");
    let mut store = create(&image);
    let request = BatchRequest::new("duproot")
        .entry(0, b"a", vec![])
        .entry(1, b"b", vec![])
        .root("same", 0)
        .root("same", 1);
    let err = store.import_batch(request).unwrap_err();
    assert!(
        matches!(err, Error::BatchDuplicateRoot { .. }),
        "got {err:?}"
    );
    assert_eq!(store.epoch(), 0);
}

#[test]
fn invalid_root_name_rejected_before_persistence() {
    let image = Image::new("bad-name");
    let mut store = create(&image);
    let request = BatchRequest::new("badname")
        .entry(0, b"a", vec![])
        .root("", 0);
    assert!(matches!(
        store.import_batch(request),
        Err(Error::InvalidFormat(_))
    ));
    assert_eq!(store.epoch(), 0);
}

#[test]
fn unreachable_entries_and_external_old_refs_are_reported_separately() {
    let image = Image::new("report");
    let mut store = create(&image);
    let (old_a, _) = store
        .put_and_publish("old-a", b"old-a-payload", &[])
        .unwrap();
    let (old_b, _) = store
        .put_and_publish("old-b", b"old-b-payload", &[])
        .unwrap();

    let request = BatchRequest::new("report-1")
        // Rooted entry wiring old_a.
        .entry(0, b"batch-root-entry", vec![BatchRef::External(old_a)])
        // Unreachable pair: seq 1 -> seq 2 -> old_b.
        .entry(1, b"orphan-parent", vec![BatchRef::Seq(2)])
        .entry(2, b"orphan-child", vec![BatchRef::External(old_b)])
        .root("batch-root", 0);

    let report = store.import_batch(request).unwrap();

    // The two categories are distinct fields.
    assert_eq!(report.unreachable_sequences, vec![1, 2]);
    assert_eq!(report.unreachable, vec![1, 2]);
    assert_eq!(
        report.unreachable_references,
        vec![report.sequences[&1], report.sequences[&2]]
    );
    assert_eq!(report.external_references, vec![old_a, old_b]);
    assert_eq!(report.external_refs.len(), 2);
    let by_ref: std::collections::BTreeMap<_, &ExternalRefReport> = report
        .external_refs
        .iter()
        .map(|r| (r.reference, r))
        .collect();
    let info_a = by_ref[&old_a];
    assert!(info_a.complete);
    assert_eq!(info_a.generation, old_a.generation);
    assert_eq!(info_a.referenced_by, vec![0]);
    let info_b = by_ref[&old_b];
    assert!(info_b.complete);
    assert_eq!(info_b.referenced_by, vec![2]);
    assert_eq!(
        report.roots,
        vec![weftjournal::RootEntry {
            name: "batch-root".into(),
            reference: report.sequences[&0],
        }]
    );

    // The published root really wires the old object and traversal is intact.
    let root = store.get_root("batch-root").unwrap();
    assert_eq!(root.payload, b"batch-root-entry");
    assert_eq!(root.children, vec![old_a]);
    assert_eq!(store.get(old_a).unwrap().payload, b"old-a-payload");

    // Audit sees exactly the two unreachable batch entries (the old roots keep
    // old_a/old_b reachable through their own names).
    let audit = store.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0, "issues: {:?}", audit.issues);
    assert_eq!(audit.unreachable_objects.len(), 2);
    assert!(audit.unreachable_objects.contains(&report.sequences[&1]));
    assert!(audit.unreachable_objects.contains(&report.sequences[&2]));

    // The unreachable entries are reclaimable through the normal plan.
    let plan = store.plan_reclaim().unwrap();
    assert_eq!(
        plan.reclaim,
        vec![report.sequences[&1], report.sequences[&2]]
    );
    store.apply_reclaim(plan).unwrap();
    let after = store.audit().unwrap();
    assert_eq!(after.hard_error_count(), 0);
    assert!(after.unreachable_objects.is_empty());

    // The ledger survives reclaim and reopen; the identical batch retries as
    // a replay (same fingerprint, including the external edges).
    let retry = BatchRequest::new("report-1")
        .entry(0, b"batch-root-entry", vec![BatchRef::External(old_a)])
        .entry(1, b"orphan-parent", vec![BatchRef::Seq(2)])
        .entry(2, b"orphan-child", vec![BatchRef::External(old_b)])
        .root("batch-root", 0);
    drop(store);
    let mut reopened = Store::open(image.path()).unwrap();
    let replay = reopened.import_batch(retry).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.sequences[&1], report.sequences[&1]);
    assert_eq!(replay.external_references, vec![old_a, old_b]);
}

#[test]
fn stale_external_generation_is_rejected_and_roots_stay_invisible() {
    let image = Image::new("stale-old");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"same-size", &[]).unwrap();
    assert_eq!(old.offset, weftjournal::DATA_START);

    // Replace, pin the old object, then unpin and reclaim it.
    let replacement = {
        let mut tx = store.begin().unwrap();
        let replacement = tx.allocate(b"new-value", &[]).unwrap();
        tx.set_root("main", replacement).unwrap();
        tx.pin(old).unwrap();
        tx.commit().unwrap();
        replacement
    };
    let mut tx = store.begin().unwrap();
    assert!(tx.unpin(old).unwrap());
    tx.commit().unwrap();
    let plan = store.plan_reclaim().unwrap();
    assert_eq!(plan.reclaim, vec![old]);
    store.apply_reclaim(plan).unwrap();

    // Reuse the same offset with a fresh generation.
    let reused = {
        let mut tx = store.begin().unwrap();
        let reused = tx.allocate(b"same-size", &[]).unwrap();
        tx.set_root("secondary", reused).unwrap();
        tx.commit().unwrap();
        reused
    };
    assert_eq!(reused.offset, old.offset);
    assert_ne!(reused.generation, old.generation);
    assert_ne!(replacement, old);

    let epoch_before = store.epoch();
    let request = BatchRequest::new("stale-ref-batch")
        .entry(0, b"batch", vec![BatchRef::External(old)])
        .root("batch-root", 0);
    let err = store.import_batch(request).unwrap_err();
    assert!(
        matches!(err, Error::StaleReference { offset, expected, actual }
        if offset == old.offset && expected == old.generation && actual == reused.generation),
        "got {err:?}"
    );
    assert_eq!(store.epoch(), epoch_before);
    assert!(matches!(
        store.root("batch-root"),
        Err(Error::UnknownRoot(_))
    ));

    drop(store);
    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.epoch(), epoch_before);
    assert!(matches!(
        reopened.root("batch-root"),
        Err(Error::UnknownRoot(_))
    ));
    // The current-generation object at the reused offset is intact.
    assert_eq!(reopened.get(reused).unwrap().payload, b"same-size");
}

#[test]
fn incomplete_external_object_checksum_failure_rejects_batch() {
    let image = Image::new("incomplete-old");
    let mut store = create(&image);
    let (old, _) = store
        .put_and_publish("old", b"old-external-payload", &[])
        .unwrap();
    let epoch_before = store.epoch();
    drop(store);

    // Corrupt the first payload byte of the old object (header is 64 bytes,
    // the object has no child refs so the body starts immediately).
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(image.path())
        .unwrap();
    file.seek(SeekFrom::Start(old.offset + 64)).unwrap();
    file.write_all(&[0x5a]).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let mut store = Store::open(image.path()).unwrap();
    let request = BatchRequest::new("corrupt-old-batch")
        .entry(0, b"batch", vec![BatchRef::External(old)])
        .root("batch-root", 0);
    let err = store.import_batch(request).unwrap_err();
    assert!(matches!(err, Error::Corruption(_)), "got {err:?}");
    assert_eq!(store.epoch(), epoch_before);
    assert!(matches!(
        store.root("batch-root"),
        Err(Error::UnknownRoot(_))
    ));

    drop(store);
    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.epoch(), epoch_before);
    assert!(matches!(
        reopened.root("batch-root"),
        Err(Error::UnknownRoot(_))
    ));
}

#[test]
fn write_failure_during_object_flush_hides_all_new_roots() {
    let image = Image::new("write-fail");
    let mut store = create(&image);
    // One tiny entry consumes two cache lines; the fault fires after two
    // persisted lines, i.e. before the inactive checkpoint's first line.
    store
        .set_fault_plan(weftjournal::FaultPlan::AfterPersistedLines(2))
        .unwrap();
    let request = BatchRequest::new("fail-batch")
        .entry(0, b"x", vec![])
        .root("batch-root", 0);
    let err = store.import_batch(request).unwrap_err();
    assert!(matches!(err, Error::InjectedCrash(_)), "got {err:?}");
    assert!(store.is_poisoned());
    drop(store);

    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.epoch(), 0);
    assert!(matches!(
        reopened.root("batch-root"),
        Err(Error::UnknownRoot(_))
    ));
    assert!(reopened.checkpoint().batches.is_empty());
}

#[test]
fn drain_failure_before_checkpoint_hides_all_new_roots() {
    let image = Image::new("drain-fail");
    let mut store = create(&image);
    // The batch commit's first drain is the data barrier; fail before it.
    store
        .set_fault_plan(weftjournal::FaultPlan::BeforeDrain(1))
        .unwrap();
    let request = forward_batch("drain-fail-batch");
    let err = store.import_batch(request).unwrap_err();
    assert!(matches!(err, Error::InjectedCrash(_)), "got {err:?}");
    assert!(store.is_poisoned());
    drop(store);

    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.epoch(), 0);
    assert!(matches!(
        reopened.root("batch-main"),
        Err(Error::UnknownRoot(_))
    ));
}

#[test]
fn retry_same_batch_is_idempotent_in_process_and_after_reopen() {
    let image = Image::new("idempotent");
    let mut store = create(&image);
    let request = forward_batch("idem-1");

    let first = store.import_batch(request.clone()).unwrap();
    assert!(!first.replayed);
    assert_eq!(first.epoch, 1);
    let epoch_after_first = store.epoch();

    let second = store.import_batch(request.clone()).unwrap();
    assert!(second.replayed);
    assert_eq!(second.epoch, 1);
    assert_eq!(second.sequences, first.sequences);
    assert_eq!(second.roots, first.roots);
    assert_eq!(store.epoch(), epoch_after_first);
    assert_eq!(store.checkpoint().batches.len(), 1);

    drop(store);
    let mut reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.epoch(), 1);
    let third = reopened.import_batch(request.clone()).unwrap();
    assert!(third.replayed);
    assert_eq!(third.sequences, first.sequences);
    assert_eq!(third.roots, first.roots);
    assert_eq!(reopened.epoch(), 1);

    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0, "issues: {:?}", audit.issues);
    assert_eq!(audit.allocated_objects, 2);

    // A different batch id with identical content publishes a fresh generation
    // and fresh references; the old id still replays its own record.
    let request2 = forward_batch("idem-2");
    let other = reopened.import_batch(request2).unwrap();
    assert!(!other.replayed);
    assert_eq!(other.epoch, 2);
    assert_ne!(other.sequences[&10], first.sequences[&10]);
    let replay_old = reopened.import_batch(request).unwrap();
    assert!(replay_old.replayed);
    assert_eq!(replay_old.sequences[&10], first.sequences[&10]);
    assert_eq!(reopened.epoch(), 2);
    assert_eq!(reopened.checkpoint().batches.len(), 2);
}

#[test]
fn same_batch_id_with_different_content_conflicts_even_after_reopen() {
    let image = Image::new("id-conflict");
    let mut store = create(&image);
    let first = BatchRequest::new("same-id")
        .entry(0, b"one", vec![])
        .root("r", 0);
    let report = store.import_batch(first).unwrap();
    assert_eq!(report.epoch, 1);

    let changed = BatchRequest::new("same-id")
        .entry(0, b"two-different", vec![])
        .root("r", 0);
    let err = store.import_batch(changed.clone()).unwrap_err();
    assert!(matches!(err, Error::BatchIdConflict { .. }), "got {err:?}");
    assert_eq!(store.epoch(), 1);

    drop(store);
    let mut reopened = Store::open(image.path()).unwrap();
    let err = reopened.import_batch(changed).unwrap_err();
    assert!(matches!(err, Error::BatchIdConflict { .. }), "got {err:?}");
    assert_eq!(reopened.epoch(), 1);
    // The original content is still what the id resolves to.
    let replay = reopened
        .import_batch(
            BatchRequest::new("same-id")
                .entry(0, b"one", vec![])
                .root("r", 0),
        )
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.sequences[&0], report.sequences[&0]);
}

#[test]
fn durable_crash_after_checkpoint_barrier_then_retry_replays() {
    let image = Image::new("durable-crash");
    let mut store = create(&image);
    // The batch commit issues two drains: data barrier (ordinal 1) and the
    // checkpoint barrier (ordinal 2). Failing after drain 2 leaves the new
    // epoch fully durable even though the call returned an injected crash.
    store
        .set_fault_plan(weftjournal::FaultPlan::AfterDrain(2))
        .unwrap();
    let request = forward_batch("durable-retry");
    let err = store.import_batch(request.clone()).unwrap_err();
    assert!(matches!(err, Error::InjectedCrash(_)), "got {err:?}");
    assert!(store.is_poisoned());
    drop(store);

    let mut reopened = Store::open(image.path()).unwrap();
    // The newest complete slot is the "crashed" commit, ledger included.
    assert_eq!(reopened.epoch(), 1);
    assert!(reopened.checkpoint().batches.contains_key("durable-retry"));

    let replay = reopened.import_batch(request).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.epoch, 1);
    assert_eq!(replay.sequences.len(), 2);
    assert_eq!(reopened.epoch(), 1);

    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0, "issues: {:?}", audit.issues);
    assert_eq!(audit.allocated_objects, 2);
}

#[test]
fn local_cycles_terminate_and_graph_audits_clean() {
    let image = Image::new("cycle");
    let mut store = create(&image);
    let request = BatchRequest::new("cycle-1")
        .entry(0, b"a", vec![BatchRef::Seq(1)])
        .entry(1, b"b", vec![BatchRef::Seq(0)])
        .root("loop", 0);
    let report = store.import_batch(request).unwrap();
    assert!(report.unreachable_sequences.is_empty());
    let root = store.get_root("loop").unwrap();
    assert_eq!(root.children, vec![report.sequences[&1]]);
    let audit = store.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0, "issues: {:?}", audit.issues);
    assert_eq!(audit.reachable_objects.len(), 2);
}

#[test]
fn transaction_level_batch_stages_then_commits_atomically() {
    let image = Image::new("tx-batch");
    let mut store = create(&image);
    let request = forward_batch("tx-batch-1");
    let mut tx = store.begin().unwrap();
    let stage = tx.import_batch(&request).unwrap();
    assert_eq!(stage.sequences.len(), 2);
    assert_eq!(stage.roots.len(), 1);
    assert_eq!(stage.unreachable_sequences, Vec::<u64>::new());
    // Staged bytes are readable through the transaction's working table.
    let leaf_ref = stage.sequences[&20];
    assert_eq!(tx.object(leaf_ref).unwrap().payload, b"leaf-bytes");
    let receipt = tx.commit().unwrap();
    assert_eq!(receipt.committed_epoch, 1);
    assert_eq!(store.root("batch-main").unwrap(), stage.roots[0].reference);
    assert_eq!(
        store.get_root("batch-main").unwrap().children,
        vec![stage.sequences[&20]]
    );

    // Committing the same batch id through a fresh transaction replays.
    let mut tx2 = store.begin().unwrap();
    let replay_stage = tx2.import_batch(&request).unwrap();
    assert_eq!(replay_stage.sequences, stage.sequences);
    tx2.commit().unwrap();
    assert_eq!(store.epoch(), 2); // the empty replay transaction still advances epoch
    assert_eq!(store.checkpoint().batches.len(), 1);
}

#[test]
fn import_request_vocabulary_family_works() {
    let image = Image::new("vocab");
    let mut store = create(&image);
    let request = ImportRequest::new("vocab-1")
        .with_item(ImportItem::new(0, b"leaf", vec![]))
        .with_item(ImportItem::new(1, b"parent", vec![ImportRef::Local(0)]))
        .with_root("vocab-root", 1);
    let report = store.import(request.clone()).unwrap();
    assert!(!report.replayed);
    assert_eq!(report.sequences[&1], report.roots[0].reference);
    let root = store.get_root("vocab-root").unwrap();
    assert_eq!(root.payload, b"parent");
    assert_eq!(root.children, vec![report.sequences[&0]]);

    // Idempotent retry through the vocabulary entry point.
    let replay = store.import(request).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.sequences, report.sequences);
}

#[test]
fn text_batch_parser_and_cli_end_to_end() {
    let text = "\
# a comment
id text-batch-1
entry 0 6c656166
entry 1 706172656e74
local 1 0
root 1 batch root name
";
    let request = parse_text_request(text).unwrap();
    assert_eq!(request.batch_id, "text-batch-1");
    assert_eq!(request.entries.len(), 2);
    assert_eq!(request.entries[0].seq, 0);
    assert_eq!(request.entries[0].payload, b"leaf");
    assert_eq!(request.entries[1].payload, b"parent");
    assert_eq!(request.entries[1].children, vec![BatchRef::Seq(0)]);
    assert_eq!(request.roots, vec![BatchRoot::new("batch root name", 1)]);

    // The parser also accepts the name-first root order used by hand-written files.
    let name_first = parse_text_request(
        "id name-first\nentry 7 61\nroot my root name 7\n",
    )
    .unwrap();
    assert_eq!(name_first.roots, vec![BatchRoot::new("my root name", 7)]);
    assert_eq!(name_first.entries[0].payload, b"a");

    let image = Image::new("cli");
    let batch_file = std::env::temp_dir().join(format!(
        "weftjournal-batch-cli-{}-{}.txt",
        std::process::id(),
        NEXT_ID.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&batch_file, text).unwrap();

    let bin = env!("CARGO_BIN_EXE_weftjournal");
    let create_out = Command::new(bin)
        .args(["create", image.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        create_out.status.success(),
        "{}",
        String::from_utf8_lossy(&create_out.stderr)
    );

    let out = Command::new(bin)
        .args([
            "import-batch",
            image.path().to_str().unwrap(),
            batch_file.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("batch text-batch-1 published epoch=1"),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains("root \"batch root name\" ->"),
        "stdout: {stdout}"
    );

    // Retry via CLI reports replay and does not advance.
    let out2 = Command::new(bin)
        .args([
            "import-batch",
            image.path().to_str().unwrap(),
            batch_file.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(out2.status.success());
    let stdout2 = String::from_utf8_lossy(&out2.stdout);
    assert!(
        stdout2.contains("batch text-batch-1 replayed epoch=1"),
        "stdout2: {stdout2}"
    );

    let get = Command::new(bin)
        .args(["get", image.path().to_str().unwrap(), "batch root name"])
        .output()
        .unwrap();
    assert!(
        get.status.success(),
        "{}",
        String::from_utf8_lossy(&get.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&get.stdout).trim(), "parent");

    let _ = std::fs::remove_file(&batch_file);
}

#[test]
fn batch_extension_round_trips_through_checkpoint_codec() {
    // Exercise many entries/roots to push the extension through encoding and
    // decoding with the CRC and strict trailing-byte checks.
    let image = Image::new("roundtrip");
    let mut store = create(&image);
    let mut request = BatchRequest::new("many");
    for seq in 0..40u64 {
        let children = if seq > 0 {
            vec![BatchRef::Seq(seq - 1)]
        } else {
            vec![]
        };
        request = request.with_entry(BatchEntry::new(seq, &[seq as u8; 16], children));
    }
    request = request.root("chain-head", 39);
    let report = store.import_batch(request).unwrap();
    assert!(report.unreachable_sequences.is_empty());
    drop(store);
    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.epoch(), 1);
    let batch = reopened.checkpoint().batches.get("many").unwrap();
    assert_eq!(batch.entries.len(), 40);
    assert_eq!(batch.roots.len(), 1);
    let root = reopened.get_root("chain-head").unwrap();
    assert_eq!(root.children, vec![batch.entries[38].reference]);
    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0, "issues: {:?}", audit.issues);
}

#[test]
fn per_entry_root_name_sugar_publishes_named_root() {
    let image = Image::new("entry-root");
    let mut store = create(&image);
    let request = BatchRequest::new("entry-root-batch").with_entry(
        BatchEntry::new(0, b"named-entry", vec![]).with_root_name("sugar-root"),
    );
    let report = store.import_batch(request).unwrap();
    assert_eq!(
        report.roots,
        vec![weftjournal::RootEntry { name: "sugar-root".into(), reference: report.sequences[&0] }]
    );
    assert_eq!(store.get_root("sugar-root").unwrap().payload, b"named-entry");

    // A per-entry root name duplicates an explicit root declaration -> ambiguous.
    let dup = BatchRequest::new("entry-root-dup")
        .with_entry(BatchEntry::new(0, b"a", vec![]).with_root_name("same"))
        .with_root(BatchRoot::new("same", 0));
    assert!(matches!(store.import_batch(dup), Err(Error::BatchDuplicateRoot { .. })));
}

#[test]
fn batch_import_on_legacy_v1_image_preserves_legacy_root_and_ledger() {
    let image = Image::new("legacy-batch");
    let original =
        weftjournal::legacy::create_v1_image(image.path(), 1024 * 1024, b"legacy-payload").unwrap();
    let mut store = Store::open(image.path()).unwrap();
    assert_eq!(store.format_version(), 1);

    let request = forward_batch("on-legacy");
    let report = store.import_batch(request).unwrap();
    // The v1 checkpoint is epoch 1; the batch commit advances it to epoch 2
    // and rewrites the slot as v2 with the batch extension.
    assert_eq!(report.epoch, 2);
    assert_eq!(store.format_version(), 2);
    assert_eq!(store.root("legacy").unwrap(), original);
    assert_eq!(store.get_root("legacy").unwrap().payload, b"legacy-payload");
    assert_eq!(store.get_root("batch-main").unwrap().payload, b"parent-bytes");
    assert_eq!(
        store.get_root("batch-main").unwrap().children,
        vec![report.sequences[&20]]
    );

    drop(store);
    let mut reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.format_version(), 2);
    assert_eq!(reopened.epoch(), 2);
    assert_eq!(reopened.root("legacy").unwrap(), original);
    assert_eq!(reopened.get(original).unwrap().payload, b"legacy-payload");
    assert_eq!(reopened.root("batch-main").unwrap(), report.sequences[&10]);

    let replay = reopened.import_batch(forward_batch("on-legacy")).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.sequences, report.sequences);

    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0, "issues: {:?}", audit.issues);
    assert_eq!(audit.reachable_objects.len(), 3);
}
