use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use weftjournal::{legacy, Error, FaultPlan, Store, StoreOptions, CHECKPOINT_B};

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

