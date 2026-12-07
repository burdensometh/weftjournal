use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use weftjournal::{
    legacy, EdgeMapping, Error, FaultPlan, MigrationReceipt, Store, StoreOptions, CHECKPOINT_A,
    CHECKPOINT_B,
};

static NEXT_ID: AtomicU64 = AtomicU64::new(2000);

struct Image(PathBuf);

impl Image {
    fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "weft-migration-{label}-{}-{id}.img",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Image {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

const ARENA: u64 = 1024 * 1024;

/// Standard v1 tree:
///   refs[0] root  (payload "root-payload")
///   refs[1] leaf-a ("leaf-a")
///   refs[2] leaf-b ("leaf-b")
///   refs[3] mid    ("mid-payload")
/// Mapping: root -> [leaf-a, mid]; mid -> [leaf-b]. Every object is reachable
/// from the single v1 `legacy` root once edges are promoted.
struct Tree {
    image: Image,
    refs: Vec<weftjournal::ObjectRef>,
    mapping: EdgeMapping,
}

fn build_tree(label: &str) -> Tree {
    let image = Image::new(label);
    let payloads: &[&[u8]] = &[b"root-payload", b"leaf-a", b"leaf-b", b"mid-payload"];
    let refs = legacy::create_v1_graph(image.path(), ARENA, payloads).unwrap();
    let mapping = EdgeMapping::from_edges(&[
        (refs[0].offset, refs[1].offset),
        (refs[0].offset, refs[3].offset),
        (refs[3].offset, refs[2].offset),
    ]);
    Tree { image, refs, mapping }
}

fn assert_tree_persisted(path: &Path, refs: &[weftjournal::ObjectRef]) {
    let store = Store::open(path).unwrap();
    assert_eq!(store.format_version(), 2);
    assert_eq!(store.epoch(), 2);
    // The legacy root keeps its original offset/generation identity.
    assert_eq!(store.root("legacy").unwrap(), refs[0]);
    let root = store.get_root("legacy").unwrap();
    assert_eq!(root.format_version, 2);
    assert_eq!(root.payload, b"root-payload");
    assert_eq!(root.children, vec![refs[1], refs[3]]);

    let mid = store.get(refs[3]).unwrap();
    assert_eq!(mid.payload, b"mid-payload");
    assert_eq!(mid.children, vec![refs[2]]);
    assert_eq!(store.get(refs[1]).unwrap().payload, b"leaf-a");
    assert_eq!(store.get(refs[2]).unwrap().payload, b"leaf-b");

    let audit = store.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0, "audit issues: {:?}", audit.issues);
    assert_eq!(audit.reachable_objects.len(), 4);
    assert!(audit.unreachable_objects.is_empty());
    assert_eq!(audit.edges[&refs[0]], vec![refs[1], refs[3]]);
    assert_eq!(audit.edges[&refs[3]], vec![refs[2]]);
}

fn slot_magic(path: &Path, offset: u64) -> [u8; 8] {
    let mut file = OpenOptions::new().read(true).open(path).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut magic = [0u8; 8];
    file.read_exact(&mut magic).unwrap();
    magic
}

#[test]
fn mapping_promotes_offsets_to_generational_references_and_keeps_root_offset() {
    let tree = build_tree("happy");
    let mut store = Store::open(tree.image.path()).unwrap();
    assert_eq!(store.format_version(), 1);
    assert_eq!(store.root("legacy").unwrap(), tree.refs[0]);

    let receipt = store.migrate_with_edges(&tree.mapping).unwrap();
    assert_eq!(receipt.previous_epoch, 1);
    assert_eq!(receipt.committed_epoch, 2);
    assert_eq!(receipt.checkpoint_slot, CHECKPOINT_B);
    assert_eq!(receipt.parents_upgraded, 2);
    assert_eq!(receipt.edges_promoted, 3);
    assert!(receipt.rewritten_object_lines >= 4);
    drop(store);

    // The old v1 slot A is untouched and still carries the v1 magic; the new
    // v2 checkpoint lives in slot B.
    assert_eq!(&slot_magic(tree.image.path(), CHECKPOINT_A), b"WFTCP1\0\0");
    assert_eq!(&slot_magic(tree.image.path(), CHECKPOINT_B), b"WFTCP2\0\0");

    assert_tree_persisted(tree.image.path(), &tree.refs);

    // The old root reference is still readable at its original offset with
    // its original generation.
    let reopened = Store::open(tree.image.path()).unwrap();
    let old_root = reopened.get(tree.refs[0]).unwrap();
    assert_eq!(old_root.reference, tree.refs[0]);
    assert_eq!(old_root.payload, b"root-payload");
}

#[test]
fn generic_mapping_inputs_and_commit_receipt_wrapper_work() {
    let tree = build_tree("generic");
    let mut store = Store::open(tree.image.path()).unwrap();

    // Canonical BTreeMap input via the generic entry point.
    let mut map = std::collections::BTreeMap::new();
    map.insert(tree.refs[0].offset, vec![tree.refs[1].offset, tree.refs[3].offset]);
    map.insert(tree.refs[3].offset, vec![tree.refs[2].offset]);
    let receipt: MigrationReceipt = store.migrate_with_mapping(map).unwrap();
    assert_eq!(receipt.edges_promoted, 3);

    // A second call on the v2 image is an idempotent verification success.
    let again = store.migrate_with_edges(&tree.mapping).unwrap();
    assert_eq!(again.committed_epoch, 2);
    drop(store);

    // The CommitReceipt-shaped wrapper reports None once already v2.
    let mut reopened = Store::open(tree.image.path()).unwrap();
    assert!(reopened.migrate_to_v2_with_edges(&tree.mapping).unwrap().is_none());

    // Fresh image + wrapper on a v1 store returns Some(CommitReceipt).
    let tree2 = build_tree("wrapper");
    let mut store2 = Store::open(tree2.image.path()).unwrap();
    let commit = store2.migrate_to_v2_with_edges(&tree2.mapping).unwrap().unwrap();
    assert_eq!(commit.previous_epoch, 1);
    assert_eq!(commit.committed_epoch, 2);
    assert_eq!(commit.checkpoint_slot, CHECKPOINT_B);
    assert_eq!(commit.roots.len(), 1);
    assert_eq!(commit.roots[0].name, "legacy");
    assert_eq!(commit.roots[0].reference, tree2.refs[0]);
}

#[test]
fn missing_edge_endpoint_rejects_entire_upgrade_without_changes() {
    let image = Image::new("missing");
    let refs = legacy::create_v1_graph(image.path(), ARENA, &[b"root", b"child"]).unwrap();
    let mut store = Store::open(image.path()).unwrap();

    // Child offset does not name any allocated extent.
    let mapping = EdgeMapping::from_edges(&[(refs[0].offset, 800_000u64)]);
    let err = store.migrate_with_edges(&mapping).unwrap_err();
    assert!(matches!(err, Error::InvalidReference { offset: 800_000, .. }), "got {err}");
    assert_eq!(store.format_version(), 1);
    assert_eq!(store.get_root("legacy").unwrap().payload, b"root");
    drop(store);

    // Missing parent offset is rejected the same way.
    let mut store = Store::open(image.path()).unwrap();
    let mapping = EdgeMapping::from_offset_rows(vec![(900_000u64, vec![refs[1].offset])]);
    assert!(matches!(
        store.migrate_with_edges(&mapping),
        Err(Error::InvalidReference { offset: 900_000, .. })
    ));
    drop(store);

    // The v1 checkpoint slot is still the active format and the image reopens.
    assert_eq!(&slot_magic(image.path(), CHECKPOINT_A), b"WFTCP1\0\0");
    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.format_version(), 1);
    assert_eq!(reopened.root("legacy").unwrap(), refs[0]);
    let audit = reopened.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0);
}

#[test]
fn duplicate_parent_rows_and_duplicate_edges_reject_upgrade() {
    let image = Image::new("duplicate");
    let refs = legacy::create_v1_graph(image.path(), ARENA, &[b"root", b"a", b"b"]).unwrap();
    let mut store = Store::open(image.path()).unwrap();

    // Same parent declared in two conflicting rows.
    let conflicting = EdgeMapping::from_offset_rows(vec![
        (refs[0].offset, vec![refs[1].offset]),
        (refs[0].offset, vec![refs[2].offset]),
    ]);
    let err = store.migrate_with_edges(&conflicting).unwrap_err();
    assert!(matches!(err, Error::MigrationConflict(_)), "got {err}");
    assert_eq!(store.format_version(), 1);

    // Repeated child offset inside one row.
    let repeated_child =
        EdgeMapping::from_offset_rows(vec![(refs[0].offset, vec![refs[1].offset, refs[1].offset])]);
    let err = store.migrate_with_edges(&repeated_child).unwrap_err();
    assert!(matches!(err, Error::MigrationConflict(_)), "got {err}");

    // Repeated identical flat edge pairs fold into a repeated child.
    let repeated_edge =
        EdgeMapping::from_edges(&[(refs[0].offset, refs[1].offset), (refs[0].offset, refs[1].offset)]);
    assert!(matches!(
        store.migrate_with_edges(&repeated_edge),
        Err(Error::MigrationConflict(_))
    ));

    // No partial promotion: root still has no children and the file is v1.
    let root = store.get_root("legacy").unwrap();
    assert!(root.children.is_empty());
    drop(store);
    assert_eq!(&slot_magic(image.path(), CHECKPOINT_A), b"WFTCP1\0\0");
    let reopened = Store::open(image.path()).unwrap();
    assert_eq!(reopened.format_version(), 1);
    assert_eq!(reopened.get_root("legacy").unwrap().children, Vec::<weftjournal::ObjectRef>::new());
}

#[test]
fn rejected_mapping_does_not_poison_store_for_another_attempt() {
    let tree = build_tree("reject-then-ok");
    let mut store = Store::open(tree.image.path()).unwrap();
    let bad = EdgeMapping::from_edges(&[(tree.refs[0].offset, 123_456u64)]);
    assert!(store.migrate_with_edges(&bad).is_err());
    // Validation failures happen before persistence, so the same store can
    // immediately try the valid mapping.
    let receipt = store.migrate_with_edges(&tree.mapping).unwrap();
    assert_eq!(receipt.committed_epoch, 2);
}

#[test]
fn interrupted_migration_retries_with_same_mapping_at_every_fault_point() {
    let mut plans: Vec<FaultPlan> = (1u64..=30).map(FaultPlan::AfterPersistedLines).collect();
    for n in [100u64, 300, 520, 521, 522] {
        plans.push(FaultPlan::AfterPersistedLines(n));
    }
    for k in 1u64..=4 {
        plans.push(FaultPlan::BeforeDrain(k));
        plans.push(FaultPlan::AfterDrain(k));
    }

    for (index, plan) in plans.iter().enumerate() {
        let tree = build_tree(&format!("crash-{index:03}"));
        let mut store = Store::open(tree.image.path()).unwrap();
        store.set_fault_plan(plan.clone()).unwrap();
        let first = store.migrate_with_edges(&tree.mapping);
        drop(store);

        match first {
            Ok(receipt) => {
                // The fault threshold was beyond every persistence event, so
                // the first attempt completed.
                assert_eq!(receipt.committed_epoch, 2, "plan {plan:?} unexpectedly partial");
                assert_tree_persisted(tree.image.path(), &tree.refs);
            }
            Err(Error::InjectedCrash(_)) => {
                // Retry with the original mapping on a reopened image.
                let mut retry = Store::open(tree.image.path()).unwrap();
                let receipt = retry.migrate_with_edges(&tree.mapping).unwrap();
                assert_eq!(receipt.committed_epoch, 2, "plan {plan:?}");
                drop(retry);
                assert_tree_persisted(tree.image.path(), &tree.refs);
            }
            Err(other) => panic!("unexpected error under plan {plan:?}: {other}"),
        }
    }
}

#[test]
fn reclaim_uses_promoted_graph_only_after_migration() {
    let image = Image::new("reclaim-gate");
    // Five objects: the tree plus an unmapped orphan.
    let payloads: &[&[u8]] = &[b"root-payload", b"leaf-a", b"leaf-b", b"mid-payload", b"orphan"];
    let refs = legacy::create_v1_graph(image.path(), ARENA, payloads).unwrap();
    let mapping = EdgeMapping::from_edges(&[
        (refs[0].offset, refs[1].offset),
        (refs[0].offset, refs[3].offset),
        (refs[3].offset, refs[2].offset),
    ]);
    let orphan = refs[4];

    let mut store = Store::open(image.path()).unwrap();
    // Before promotion the v1 records carry no edges: every non-root object is
    // considered unreachable by reachability reclaim.
    let before = store.plan_reclaim().unwrap();
    assert!(before.reclaim.contains(&refs[1]));
    assert!(before.reclaim.contains(&refs[3]));
    assert!(before.reclaim.contains(&orphan));

    store.migrate_with_edges(&mapping).unwrap();

    // After the complete new graph is durable, only the unmapped orphan is
    // reclaimable; all mapped relationships survive the plan.
    let plan = store.plan_reclaim().unwrap();
    assert_eq!(plan.reclaim, vec![orphan]);
    let result = store.apply_reclaim(plan).unwrap();
    assert_eq!(result.reclaimed, vec![orphan]);
    assert_eq!(result.committed_epoch, 3);

    // The promoted graph is fully intact after reclaim.
    let root = store.get_root("legacy").unwrap();
    assert_eq!(root.children, vec![refs[1], refs[3]]);
    assert_eq!(store.get(refs[3]).unwrap().children, vec![refs[2]]);
    assert!(matches!(store.get(orphan), Err(Error::InvalidReference { .. })));
    let audit = store.audit().unwrap();
    assert_eq!(audit.hard_error_count(), 0, "issues: {:?}", audit.issues);
    assert!(audit.unreachable_objects.is_empty());
}

#[test]
fn empty_mapping_performs_metadata_only_v2_upgrade() {
    let tree = build_tree("empty");
    let mut store = Store::open(tree.image.path()).unwrap();
    let receipt = store.migrate_with_edges(&EdgeMapping::new()).unwrap();
    assert_eq!(receipt.parents_upgraded, 0);
    assert_eq!(receipt.edges_promoted, 0);
    assert_eq!(receipt.committed_epoch, 2);
    drop(store);
    let reopened = Store::open(tree.image.path()).unwrap();
    assert_eq!(reopened.format_version(), 2);
    assert_eq!(reopened.root("legacy").unwrap(), tree.refs[0]);
    // Objects remain payload-only because no edges were supplied.
    assert!(reopened.get_root("legacy").unwrap().children.is_empty());
}

#[test]
fn cli_migrate_reads_mapping_file_and_promotes_graph() {
    let tree = build_tree("cli");
    let mapping_file = std::env::temp_dir().join(format!(
        "weft-migration-cli-{}-{}.txt",
        std::process::id(),
        NEXT_ID.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(
        &mapping_file,
        format!(
            "# sample mapping\n{}: {}, {}\n{} {}\n",
            tree.refs[0].offset,
            tree.refs[1].offset,
            tree.refs[3].offset,
            tree.refs[3].offset,
            tree.refs[2].offset
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_weftjournal");
    let output = Command::new(bin)
        .args(["migrate", tree.image.path().to_str().unwrap(), mapping_file.to_str().unwrap()])
        .output()
        .expect("run weftjournal migrate");
    assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("migrated epoch 1 -> 2"), "stdout: {stdout}");
    let _ = std::fs::remove_file(&mapping_file);

    assert_tree_persisted(tree.image.path(), &tree.refs);
}

#[test]
fn store_options_default_still_opens() {
    let _opts = StoreOptions::default();
    let tree = build_tree("options");
    let store = Store::open(tree.image.path()).unwrap();
    assert_eq!(store.arena_len(), ARENA);
}

#[test]
fn migrate_image_free_function_is_a_working_entry_point() {
    let tree = build_tree("free-fn");
    let receipt = weftjournal::migrate_image(tree.image.path(), &tree.mapping).unwrap();
    assert_eq!(receipt.committed_epoch, 2);
    assert_eq!(receipt.edges_promoted, 3);
    assert_tree_persisted(tree.image.path(), &tree.refs);
}
