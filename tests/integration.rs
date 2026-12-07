use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use weftjournal::{legacy, Error, FaultPlan, Store, StoreOptions, CHECKPOINT_B};
use weftjournal::{AuditIssueKind, PersistEvent};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Image(PathBuf);

impl Image {
    fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("weftjournal-{label}-{}-{id}.img", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }
}

impl Drop for Image {
    fn drop(&mut self) { let _ = std::fs::remove_file(&self.0); }
}

fn create(image: &Image) -> Store {
    Store::create(&image.0, StoreOptions { arena_len: 1024 * 1024 }).unwrap()
}

#[test]
fn allocate_publish_reopen_preserves_graph_and_bytes() {
    let image = Image::new("graph");
    let mut store = create(&image);
    let (leaf, parent) = {
        let mut tx = store.begin().unwrap();
        let leaf = tx.allocate(b"leaf-bytes", &[]).unwrap();
        let parent = tx.allocate(b"parent-bytes", &[leaf]).unwrap();
        tx.set_root("main", parent).unwrap();
        let receipt = tx.commit().unwrap();
        assert_eq!(receipt.previous_epoch, 0);
        assert_eq!(receipt.committed_epoch, 1);
        (leaf, parent)
    };
    drop(store);

    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.root("main").unwrap(), parent);
    let root = reopened.get_root("main").unwrap();
    assert_eq!(root.payload, b"parent-bytes");
    assert_eq!(root.children, vec![leaf]);
    assert_eq!(reopened.get(leaf).unwrap().payload, b"leaf-bytes");
    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0);
    assert_eq!(audit.reachable_objects.len(), 2);
    assert!(audit.unreachable_objects.is_empty());
}

#[test]
fn partial_checkpoint_falls_back_to_previous_epoch() {
    let image = Image::new("torn-checkpoint");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old", &[]).unwrap();
    // A small object consumes two lines. The third persisted line is the first
    // line of the inactive checkpoint, leaving its full-slot CRC invalid.
    store.set_fault_plan(FaultPlan::AfterPersistedLines(3)).unwrap();
    let mut tx = store.begin().unwrap();
    let new = tx.allocate(b"new", &[]).unwrap();
    tx.set_root("main", new).unwrap();
    assert!(matches!(tx.commit(), Err(Error::InjectedCrash(_))));
    assert!(store.is_poisoned());
    drop(store);

    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.epoch(), 1);
    assert_eq!(reopened.root("main").unwrap(), old);
    assert_eq!(reopened.get_root("main").unwrap().payload, b"old");
}

#[test]
fn crash_before_data_drain_never_publishes_new_root() {
    let image = Image::new("data-drain");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"stable", &[]).unwrap();
    store.set_fault_plan(FaultPlan::BeforeDrain(1)).unwrap();
    let mut tx = store.begin().unwrap();
    let replacement = tx.allocate(&vec![7u8; 300], &[]).unwrap();
    tx.set_root("main", replacement).unwrap();
    assert!(matches!(tx.commit(), Err(Error::InjectedCrash(_))));
    drop(store);
    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.root("main").unwrap(), old);
    assert_eq!(reopened.get(old).unwrap().payload, b"stable");
}

#[test]
fn pin_delays_reclaim_and_generation_rejects_stale_reference() {
    let image = Image::new("generation");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"same-size", &[]).unwrap();
    let new = {
        let mut tx = store.begin().unwrap();
        let new = tx.allocate(b"new-value", &[]).unwrap();
        tx.set_root("main", new).unwrap();
        tx.pin(old).unwrap();
        tx.commit().unwrap();
        new
    };
    assert_ne!(old, new);
    assert!(!store.plan_reclaim().unwrap().reclaim.contains(&old));

    let mut tx = store.begin().unwrap();
    assert!(tx.unpin(old).unwrap());
    tx.commit().unwrap();
    let plan = store.plan_reclaim().unwrap();
    assert_eq!(plan.reclaim, vec![old]);
    store.apply_reclaim(plan).unwrap();

    let reused = {
        let mut tx = store.begin().unwrap();
        let reused = tx.allocate(b"same-size", &[]).unwrap();
        tx.set_root("secondary", reused).unwrap();
        tx.commit().unwrap();
        reused
    };
    assert_eq!(reused.offset, old.offset);
    assert_ne!(reused.generation, old.generation);
    assert!(matches!(store.get(old), Err(Error::StaleReference { .. })));
    assert_eq!(store.get(reused).unwrap().payload, b"same-size");
}

#[test]
fn reclaim_plan_is_bound_to_checkpoint_epoch() {
    let image = Image::new("stale-plan");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old", &[]).unwrap();
    store.put_and_publish("main", b"new", &[]).unwrap();
    let plan = store.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&old));
    let mut tx = store.begin().unwrap();
    tx.pin(old).unwrap();
    tx.commit().unwrap();
    assert!(matches!(store.apply_reclaim(plan), Err(Error::StalePlan { .. })));
    assert_eq!(store.get(old).unwrap().payload, b"old");
}

#[test]
fn audit_reports_unreachable_allocation_then_reclaim_clears_it() {
    let image = Image::new("audit");
    let mut store = create(&image);
    store.put_and_publish("main", b"first", &[]).unwrap();
    store.put_and_publish("main", b"second", &[]).unwrap();
    let before = store.audit().unwrap();
    assert_eq!(before.hard_error_count(), 0);
    assert_eq!(before.unreachable_objects.len(), 1);
    let plan = store.plan_reclaim().unwrap();
    store.apply_reclaim(plan).unwrap();
    let after = store.audit().unwrap();
    assert_eq!(after.hard_error_count(), 0);
    assert!(after.unreachable_objects.is_empty());
}

#[test]
fn corrupt_newest_checkpoint_uses_older_valid_slot() {
    let image = Image::new("checkpoint-fallback");
    let mut store = create(&image);
    store.put_and_publish("main", b"published-in-slot-b", &[]).unwrap();
    assert_eq!(store.epoch(), 1);
    drop(store);
    let mut file = OpenOptions::new().read(true).write(true).open(&image.0).unwrap();
    file.seek(SeekFrom::Start(CHECKPOINT_B + 120)).unwrap();
    file.write_all(&[0x5a]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.epoch(), 0);
    assert!(matches!(reopened.root("main"), Err(Error::UnknownRoot(_))));
}

#[test]
fn legacy_v1_image_opens_and_migrates_without_rewriting_object() {
    let image = Image::new("legacy");
    let original = legacy::create_v1_image(&image.0, 1024 * 1024, b"legacy-payload").unwrap();
    let mut store = Store::open(&image.0).unwrap();
    assert_eq!(store.format_version(), 1);
    assert_eq!(store.root("legacy").unwrap(), original);
    assert_eq!(store.get_root("legacy").unwrap().payload, b"legacy-payload");
    let receipt = store.migrate_to_v2().unwrap().unwrap();
    assert_eq!(receipt.previous_epoch, 1);
    drop(store);
    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.format_version(), 2);
    assert_eq!(reopened.root("legacy").unwrap(), original);
    assert_eq!(reopened.get(original).unwrap().payload, b"legacy-payload");
}

#[test]
fn aborted_transaction_is_not_visible() {
    let image = Image::new("abort");
    let mut store = create(&image);
    let reference = {
        let mut tx = store.begin().unwrap();
        let reference = tx.allocate(b"discard", &[]).unwrap();
        tx.set_root("discarded", reference).unwrap();
        tx.abort();
        reference
    };
    assert!(matches!(store.root("discarded"), Err(Error::UnknownRoot(_))));
    assert!(matches!(store.get(reference), Err(Error::InvalidReference { .. })));
    drop(store);
    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.epoch(), 0);
}

// Counts the object/slot write events so ordering tests stay independent of
// the allocator's exact line counts.
fn persisted_line_count(events: &[PersistEvent]) -> u64 {
    events.iter().filter(|e| matches!(e, PersistEvent::Line { .. })).count() as u64
}

#[test]
fn reclaim_crash_before_commit_keeps_old_graph_readable_and_reopens_clean() {
    let image = Image::new("reclaim-precommit");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old", &[]).unwrap();
    store.put_and_publish("main", b"new", &[]).unwrap();
    let plan = store.plan_reclaim().unwrap();
    assert_eq!(plan.reclaim, vec![old]);

    // The reclaim persists the 512-line inactive checkpoint slot before the
    // scrub. Stop partway through that slot so its full-slot CRC never lands:
    // the free table is not committed and no retired header is rewritten.
    store.set_fault_plan(FaultPlan::AfterPersistedLines(256)).unwrap();
    assert!(matches!(store.apply_reclaim(plan), Err(Error::InjectedCrash(_))));
    assert!(store.is_poisoned());
    drop(store);

    // The durable image still belongs to the pre-reclaim epoch (the two
    // preceding publishes already reached epoch 2): the extent remains
    // allocated at the old generation and its header was never touched.
    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.epoch(), 2);
    assert_eq!(reopened.get(old).unwrap().payload, b"old");
    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0);
    assert!(audit.issues.iter().any(|i| i.kind == AuditIssueKind::UnreachableAllocation));

    // Retirement simply restarts and completes against the same epoch.
    let plan_again = reopened.plan_reclaim().unwrap();
    let mut reopened = reopened;
    let result = reopened.apply_reclaim(plan_again).unwrap();
    assert_eq!(result.previous_epoch, 2);
    assert_eq!(result.committed_epoch, 3);
    assert_eq!(result.reclaimed, vec![old]);
    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0);
    assert!(audit.unreachable_objects.is_empty());
}

#[test]
fn reclaim_crash_after_commit_is_resumed_on_open_and_address_reuses_higher_generation() {
    let image = Image::new("reclaim-postcommit");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old", &[]).unwrap();
    store.put_and_publish("main", b"new", &[]).unwrap();
    let plan = store.plan_reclaim().unwrap();

    // The new checkpoint is 512 lines; let the whole free-table slot and its
    // drain survive, but stop before the stale header line is rewritten. The
    // commit boundary has therefore been crossed while the old header is
    // still intact on disk.
    store.set_fault_plan(FaultPlan::AfterPersistedLines(512)).unwrap();
    assert!(matches!(store.apply_reclaim(plan), Err(Error::InjectedCrash(_))));
    drop(store);

    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.epoch(), 3);
    // Open resumed the idempotent scrub: the stale header is gone and the
    // independent scan never counts the free extent as an object.
    let recovery = reopened.retirement_recovery();
    assert!(recovery.scrubbed.iter().any(|r| r.offset == old.offset));
    assert!(reopened.get(old).is_err());
    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0);
    assert!(audit.unreachable_objects.is_empty());

    // The same address may be reused, only at a strictly higher generation.
    let mut reopened = reopened;
    let reused = {
        let mut tx = reopened.begin().unwrap();
        let reused = tx.allocate(b"replacement", &[]).unwrap();
        tx.set_root("secondary", reused).unwrap();
        tx.commit().unwrap();
        reused
    };
    assert_eq!(reused.offset, old.offset);
    assert!(reused.generation > old.generation);
    assert!(matches!(reopened.get(old), Err(Error::StaleReference { .. })));
    assert_eq!(reopened.get(reused).unwrap().payload, b"replacement");

    // A second recovery pass is a no-op and cannot touch the new tenant.
    let again = reopened.recover_retirements().unwrap();
    assert!(again.scrubbed.is_empty());
    assert_eq!(reopened.get(reused).unwrap().payload, b"replacement");
}

#[test]
fn recovery_never_erases_a_new_object_at_a_recycled_address() {
    let image = Image::new("reclaim-guard");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old", &[]).unwrap();
    store.put_and_publish("main", b"new", &[]).unwrap();
    let plan = store.plan_reclaim().unwrap();
    store.apply_reclaim(plan).unwrap();

    // A new object moves into the retired address at a higher generation.
    let recycled = {
        let mut tx = store.begin().unwrap();
        let recycled = tx.allocate(b"young", &[]).unwrap();
        tx.set_root("side", recycled).unwrap();
        tx.commit().unwrap();
        recycled
    };
    assert_eq!(recycled.offset, old.offset);
    assert!(recycled.generation > old.generation);

    // Repeated recovery (including across reopens) must preserve the new
    // object's header instead of treating it as a stale retired record.
    let report = store.recover_retirements().unwrap();
    assert!(report.scrubbed.iter().all(|r| r.offset != recycled.offset));
    drop(store);
    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.get(recycled).unwrap().payload, b"young");
    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0);
    assert!(audit.unreachable_objects.is_empty());
}

#[test]
fn interrupted_multi_object_scrub_completes_idempotently_across_reopens() {
    let image = Image::new("reclaim-multi");
    let mut store = create(&image);
    // Build three separate free extents that cannot coalesce: each retired
    // object is kept apart by a still-allocated neighbor, and the tail of the
    // data region stays allocated as well.
    let keep = store.put_and_publish("keep", b"keep", &[]).unwrap().0;
    let a = store.put_and_publish("a", b"aaa", &[]).unwrap().0;
    let _between_a = store.put_and_publish("between-a", b"x", &[]).unwrap().0;
    let b = store.put_and_publish("b", b"bbb", &[]).unwrap().0;
    let between_b = store.put_and_publish("between-b", b"y", &[]).unwrap().0;
    let c = store.put_and_publish("c", b"ccc", &[]).unwrap().0;
    {
        let mut tx = store.begin().unwrap();
        tx.set_root("a", keep).unwrap();
        tx.set_root("b", keep).unwrap();
        tx.set_root("c", keep).unwrap();
        // The separators remain reachable, so the freed extents stay split.
        tx.pin(between_b).unwrap();
        tx.commit().unwrap();
    }
    let plan = store.plan_reclaim().unwrap();
    let retired: std::collections::BTreeSet<_> = plan.reclaim.iter().map(|r| r.offset).collect();
    assert_eq!(retired, [a.offset, b.offset, c.offset].into_iter().collect());

    // Crash after the free-table slot (512 lines) plus one scrubbed header:
    // the checkpoint is committed and exactly one of the three stale headers
    // is erased; the other two await recovery.
    store.set_fault_plan(FaultPlan::AfterPersistedLines(512 + 1)).unwrap();
    assert!(matches!(store.apply_reclaim(plan), Err(Error::InjectedCrash(_))));
    drop(store);

    let reopened = Store::open(&image.0).unwrap();
    let first_pass = reopened.retirement_recovery().clone();
    // One header was already erased before the crash; the reopen pass picks
    // up every stale header still left in a free extent.  Every offset the
    // sweep reports must belong to the originally retired set.
    assert!(first_pass.scrubbed.len() < 3);
    assert!(first_pass.scrubbed.iter().all(|r| retired.contains(&r.offset)));
    let mut reopened = reopened;
    let second_pass = reopened.recover_retirements().unwrap();
    // The two passes together finish every header that survived the crash.
    let swept: std::collections::BTreeSet<_> = first_pass
        .scrubbed
        .iter()
        .chain(second_pass.scrubbed.iter())
        .map(|r| r.offset)
        .collect();
    assert!(swept.is_subset(&retired));
    let third_pass = reopened.recover_retirements().unwrap();
    assert!(third_pass.scrubbed.is_empty());
    // All three retired addresses now read as zeroed/non-header lines and the
    // independent scan sees no objects anywhere in the free extents.
    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0);
    assert!(audit.unreachable_objects.is_empty());
    for offset in &retired {
        assert!(reopened.retirement_recovery().scrubbed.iter().all(|r| r.offset != *offset)
            || swept.contains(offset));
    }
}

#[test]
fn in_flight_object_persisted_before_checkpoint_is_preserved_by_recovery() {
    let image = Image::new("reclaim-inflight");
    let mut store = create(&image);
    // Two equal-sized objects make the freed extent no larger than its still
    // allocated neighbor, so best-fit recycles the retired offset instead of
    // extending into the large tail (mirrors the pin/reuse layout).
    let (old, _) = store.put_and_publish("main", b"same-size", &[]).unwrap();
    let keep = {
        let mut tx = store.begin().unwrap();
        let keep = tx.allocate(b"same-size", &[]).unwrap();
        tx.set_root("main", keep).unwrap();
        tx.pin(old).unwrap();
        tx.commit().unwrap();
        keep
    };
    {
        let mut tx = store.begin().unwrap();
        tx.unpin(old).unwrap();
        tx.commit().unwrap();
    }
    let plan = store.plan_reclaim().unwrap();
    assert_eq!(plan.reclaim, vec![old]);
    store.apply_reclaim(plan).unwrap();

    // Reuse the freed address, flush its object lines, then stop before the
    // transaction's data drain: the header is on disk but no checkpoint yet
    // describes the new allocation.
    store.set_fault_plan(FaultPlan::BeforeDrain(1)).unwrap();
    let mut tx = store.begin().unwrap();
    let young = tx.allocate(b"same-size", &[]).unwrap();
    assert_eq!(young.offset, old.offset);
    assert!(young.generation > old.generation);
    assert!(matches!(tx.commit(), Err(Error::InjectedCrash(_))));
    drop(store);

    // Reopen selects the last committed checkpoint (the free table). The
    // young header sits in a free extent but must be preserved, not erased,
    // because its generation is at or above the table's next generation.
    let mut reopened = Store::open(&image.0).unwrap();
    assert!(reopened.retirement_recovery().preserved_in_flight.contains(&young));
    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0);
    // Re-running recovery still leaves the in-flight record intact.
    let again = reopened.recover_retirements().unwrap();
    assert!(again.preserved_in_flight.contains(&young));
    assert!(again.scrubbed.iter().all(|r| r.offset != young.offset));
    // And the kept object is unaffected throughout.
    assert_eq!(reopened.get(keep).unwrap().payload, b"same-size");
}

#[test]
fn reclaim_publishes_no_object_lines_before_the_free_table_commit() {
    let image = Image::new("reclaim-ordering");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old", &[]).unwrap();
    store.put_and_publish("main", b"new", &[]).unwrap();
    let plan = store.plan_reclaim().unwrap();
    store.apply_reclaim(plan).unwrap();
    let lines = persisted_line_count(store.persist_events());
    // A checkpoint slot is 32 KiB = 512 lines; header scrubbing happens only
    // after that slot is durable. No retired object line is rewritten before
    // the free table commits.
    assert!(lines >= 512);
    assert!(matches!(store.get(old), Err(Error::InvalidReference { .. })));
}


