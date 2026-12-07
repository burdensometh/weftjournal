use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use weftjournal::{
    legacy, pinned_root_map, Error, ReadView, Store, StoreOptions, ViewInvalidationKind,
};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Image(PathBuf);

impl Image {
    fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "weftjournal-readview-{label}-{}-{id}.img",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        Self(path)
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

#[test]
fn read_view_pins_epoch_and_freezes_root_set() {
    let image = Image::new("pin-epoch");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old", &[]).unwrap();

    let view = store.read_view().unwrap();
    assert_eq!(view.epoch(), 1);
    assert_eq!(view.format_version(), 2);
    assert!(!view.is_closed());
    let roots: Vec<_> = view.roots().collect();
    assert_eq!(roots.len(), 1);
    assert_eq!(roots[0].name, "main");
    assert_eq!(roots[0].reference, old);
    assert_eq!(
        pinned_root_map(&view),
        std::collections::BTreeMap::from([("main".to_owned(), old)])
    );

    // Later commits advance the store; the view must stay on epoch 1.
    let (new, _) = store.put_and_publish("main", b"new", &[]).unwrap();
    store.put_and_publish("added", b"later", &[]).unwrap();

    assert_eq!(view.epoch(), 1);
    assert_eq!(view.root("main").unwrap(), old);
    assert!(matches!(view.root("added"), Err(Error::UnknownRoot(name)) if name == "added"));
    assert_eq!(view.get_root("main").unwrap().payload, b"old");
    assert_eq!(
        pinned_root_map(&view),
        std::collections::BTreeMap::from([("main".to_owned(), old)])
    );

    // A brand-new view sees the epoch-3 root collection.
    let fresh = store.read_view().unwrap();
    assert_eq!(fresh.epoch(), 3);
    assert_eq!(fresh.root("main").unwrap(), new);
    assert_eq!(fresh.get_root("added").unwrap().payload, b"later");
    assert!(fresh.root_names().any(|name| name == "added"));

    // The owned view survives the store handle going away.
    drop(store);
    assert_eq!(view.get_root("main").unwrap().payload, b"old");
}

#[test]
fn one_view_reads_a_whole_graph_from_one_epoch() {
    let image = Image::new("graph-epoch");
    let mut store = create(&image);
    let (leaf, parent) = {
        let mut tx = store.begin().unwrap();
        let leaf = tx.allocate(b"leaf-v1", &[]).unwrap();
        let parent = tx.allocate(b"parent-v1", &[leaf]).unwrap();
        tx.set_root("main", parent).unwrap();
        tx.commit().unwrap();
        (leaf, parent)
    };
    let view = store.read_view().unwrap();

    // Replace the graph with a different epoch's objects.
    let (leaf2, parent2) = {
        let mut tx = store.begin().unwrap();
        let leaf2 = tx.allocate(b"leaf-v2", &[]).unwrap();
        let parent2 = tx.allocate(b"parent-v2", &[leaf2]).unwrap();
        tx.set_root("main", parent2).unwrap();
        tx.commit().unwrap();
        (leaf2, parent2)
    };

    let root_object = view.get_root("main").unwrap();
    assert_eq!(root_object.reference, parent);
    assert_eq!(root_object.payload, b"parent-v1");
    assert_eq!(root_object.children, vec![leaf]);
    let child = view.get(root_object.children[0]).unwrap();
    assert_eq!(child.reference, leaf);
    assert_eq!(child.payload, b"leaf-v1");

    let traversed = view.traverse().unwrap();
    let refs: BTreeSet<_> = traversed.iter().map(|object| object.reference).collect();
    assert_eq!(refs, BTreeSet::from([leaf, parent]));
    assert_eq!(
        view.reachable_refs().unwrap(),
        BTreeSet::from([leaf, parent])
    );

    let new_view = store.read_view().unwrap();
    let new_root = new_view.get_root("main").unwrap();
    assert_eq!(new_root.reference, parent2);
    assert_eq!(new_root.payload, b"parent-v2");
    assert_eq!(new_root.children, vec![leaf2]);
}

#[test]
fn closing_one_view_does_not_touch_other_readers() {
    let image = Image::new("multi-view");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old-value", &[]).unwrap();

    // Two independent views both pinned at epoch 1, before the replacement.
    let first = store.read_view().unwrap();
    let second = store.read_view().unwrap();
    assert_eq!(store.active_read_views(), 2);
    assert_eq!(store.read_view_epochs(), vec![1]);

    store.put_and_publish("main", b"new-value", &[]).unwrap();
    assert_eq!(store.epoch(), 2);

    // Both open views protect the epoch-1 identity from cooperative reclaim.
    let plan = store.plan_reclaim().unwrap();
    assert!(!plan.reclaim.contains(&old));
    assert!(plan.reachable.contains(&old));

    first.close().unwrap();
    assert!(first.is_closed());
    assert_eq!(store.active_read_views(), 1);
    assert_eq!(store.read_view_epochs(), vec![1]);

    // The remaining view is completely unaffected and still pinned.
    assert_eq!(second.epoch(), 1);
    assert_eq!(second.root("main").unwrap(), old);
    assert_eq!(second.get_root("main").unwrap().payload, b"old-value");
    let plan = store.plan_reclaim().unwrap();
    assert!(!plan.reclaim.contains(&old));

    second.close().unwrap();
    assert_eq!(store.active_read_views(), 0);
    assert!(store.read_view_epochs().is_empty());

    // With every reader gone, the old generation is reclaimable again.
    let plan = store.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&old));
}

#[test]
fn open_view_lease_blocks_reclaim_and_close_releases_it() {
    let image = Image::new("lease-reclaim");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old-value", &[]).unwrap();
    let view = store.read_view().unwrap();
    store.put_and_publish("main", b"new-value", &[]).unwrap();

    assert_eq!(view.get_root("main").unwrap().payload, b"old-value");

    // While the lease is held, applying a plan cannot free the pinned object:
    // the planner recomputes reachability with the reader seeds.
    let plan = store.plan_reclaim().unwrap();
    assert!(
        plan.reclaim.is_empty(),
        "leased epoch leaves no reclaimable refs: {plan:?}"
    );
    let applied = store.apply_reclaim(plan).unwrap();
    assert!(applied.reclaimed.is_empty());
    assert_eq!(view.get_root("main").unwrap().payload, b"old-value");

    view.close().unwrap();
    let plan = store.plan_reclaim().unwrap();
    assert_eq!(plan.reclaim, vec![old]);
    let result = store.apply_reclaim(plan).unwrap();
    assert_eq!(result.reclaimed, vec![old]);
    assert!(
        matches!(store.get(old), Err(Error::InvalidReference { offset, generation })
        if offset == old.offset && generation == old.generation)
    );
}

#[test]
fn reading_a_closed_view_reports_the_specific_view_identity() {
    let image = Image::new("closed-identity");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old", &[]).unwrap();
    let view = store.read_view().unwrap();
    let view_id = view.id();
    let epoch = view.epoch();

    view.close().unwrap();
    assert!(view.is_closed());

    let err = view.get(old).unwrap_err();
    match err {
        Error::ViewClosed {
            view_id: got_id,
            epoch: got_epoch,
            reference,
        } => {
            assert_eq!(got_id, view_id);
            assert_eq!(got_epoch, epoch);
            assert_eq!(reference, Some(old));
        }
        other => panic!("expected ViewClosed, got {other:?}"),
    }
    assert_eq!(err.invalidated_reference(), Some(old));

    // A root-named read after close carries no object yet (root resolution is
    // a metadata call) but still names the closed view and epoch.
    let err = view.get_root("main").unwrap_err();
    assert!(matches!(
        err,
        Error::ViewClosed { view_id: id, epoch: e, reference: None } if id == view_id && e == epoch
    ));

    assert!(matches!(view.close(), Err(Error::ViewClosed { .. })));
}

#[test]
fn external_root_replacement_without_reclaim_keeps_old_objects_readable() {
    let image = Image::new("ext-replace-keep");
    let mut writer = create(&image);
    let (old, _) = writer
        .put_and_publish("main", b"untouched-original", &[])
        .unwrap();
    let old_view = writer.read_view().unwrap();

    // Another process opens the same image and publishes a replacement root.
    let mut other = Store::open(&image.0).unwrap();
    assert_eq!(other.epoch(), 1);
    other
        .put_and_publish("main", b"replacement-value", &[])
        .unwrap();

    // The old view is pinned to epoch 1 and the original bytes were never
    // reclaimed, so it keeps serving the unchanged object.
    assert_eq!(old_view.epoch(), 1);
    assert_eq!(old_view.root("main").unwrap(), old);
    assert_eq!(
        old_view.get_root("main").unwrap().payload,
        b"untouched-original"
    );

    // A reader opening the file after the replacement selects the new epoch.
    let fresh_reader = Store::open(&image.0).unwrap();
    assert_eq!(fresh_reader.epoch(), 2);
    assert_eq!(
        fresh_reader.get_root("main").unwrap().payload,
        b"replacement-value"
    );
}

#[test]
fn external_reclaim_and_reuse_reports_exact_invalidated_identity() {
    let image = Image::new("ext-invalidate");
    let mut reader_store = create(&image);
    let (old, _) = reader_store
        .put_and_publish("main", b"old-payload", &[])
        .unwrap();
    let view = reader_store.read_view().unwrap();
    assert_eq!(view.get_root("main").unwrap().payload, b"old-payload");

    // "Other process": independent store handle on the same file.
    let mut other = Store::open(&image.0).unwrap();
    let (new_root, _) = other.put_and_publish("main", b"new-payload", &[]).unwrap();
    assert_ne!(old, new_root);

    // The other process reclaims the old generation...
    let plan = other.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&old));
    other.apply_reclaim(plan).unwrap();

    // ...and a new allocation reuses the old offset with a fresh generation.
    let reused = {
        let mut tx = other.begin().unwrap();
        let reused = tx.allocate(b"old-payload", &[]).unwrap();
        tx.set_root("secondary", reused).unwrap();
        tx.commit().unwrap();
        reused
    };
    assert_eq!(reused.offset, old.offset);
    assert_ne!(reused.generation, old.generation);

    // The pinned view can no longer read the dead identity: the error names
    // the view epoch, the exact ObjectRef and the root it was read through.
    let err = view.get_root("main").unwrap_err();
    let report = err
        .view_invalidation()
        .expect("read failure must be a structured ViewInvalidated report");
    assert_eq!(report.view_id, view.id());
    assert_eq!(report.view_epoch, 1);
    assert_eq!(report.reference, old);
    assert_eq!(report.root.as_deref(), Some("main"));
    match &report.kind {
        ViewInvalidationKind::GenerationSuperseded {
            expected_generation,
            actual_generation,
        } => {
            assert_eq!(*expected_generation, old.generation);
            assert_eq!(*actual_generation, reused.generation);
        }
        kind => panic!("expected GenerationSuperseded, got {kind:?}"),
    }
    assert_eq!(err.invalidated_reference(), Some(old));
    assert!(err.to_string().contains(&old.to_string()));

    // Direct get() carries the same identity without a root name.
    let err = view.get(old).unwrap_err();
    let report = err.view_invalidation().unwrap();
    assert_eq!(report.reference, old);
    assert_eq!(report.root, None);
}

#[test]
fn read_view_opens_standalone_and_serves_legacy_v1_image() {
    let image = Image::new("standalone-legacy");
    let original = legacy::create_v1_image(&image.0, 1024 * 1024, b"legacy-view-payload").unwrap();

    let view = ReadView::open(&image.0).unwrap();
    assert_eq!(view.format_version(), 1);
    assert_eq!(view.epoch(), 1);
    assert_eq!(view.root("legacy").unwrap(), original);
    assert_eq!(
        view.get_root("legacy").unwrap().payload,
        b"legacy-view-payload"
    );
    view.close().unwrap();
    assert!(matches!(view.get(original), Err(Error::ViewClosed { .. })));
}

#[test]
fn concurrent_readers_share_one_view_handle_safely() {
    let image = Image::new("threads");
    let mut store = create(&image);
    let (old, _) = store
        .put_and_publish("main", b"thread-safe-payload", &[])
        .unwrap();
    let view = Arc::new(store.read_view().unwrap());

    let mut handles = Vec::new();
    for _ in 0..8 {
        let view = Arc::clone(&view);
        handles.push(std::thread::spawn(move || {
            for _ in 0..50 {
                let object = view.get_root("main").unwrap();
                assert_eq!(object.payload, b"thread-safe-payload");
                assert_eq!(view.epoch(), 1);
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(view.root("main").unwrap(), old);
    assert_eq!(store.active_read_views(), 1);
}

#[test]
fn overlapping_epoch_leases_release_independently() {
    let image = Image::new("overlap-epochs");
    let mut store = create(&image);
    let (epoch1_ref, _) = store.put_and_publish("main", b"epoch-one", &[]).unwrap();
    let v1 = store.read_view().unwrap(); // pinned epoch 1

    let (epoch2_ref, _) = store.put_and_publish("main", b"epoch-two", &[]).unwrap();
    let v2 = store.read_view().unwrap(); // pinned epoch 2 (table still contains epoch1_ref)
    assert_eq!(store.read_view_epochs(), vec![1, 2]);

    store.put_and_publish("side", b"epoch-three", &[]).unwrap(); // epoch 3

    // Both leases protect the epoch-1 identity via union of lease sets.
    let plan = store.plan_reclaim().unwrap();
    assert!(!plan.reclaim.contains(&epoch1_ref));

    // Releasing the newer view must not release protection still held by v1.
    v2.close().unwrap();
    assert_eq!(store.read_view_epochs(), vec![1]);
    assert_eq!(v1.get_root("main").unwrap().payload, b"epoch-one");
    let plan = store.plan_reclaim().unwrap();
    assert!(!plan.reclaim.contains(&epoch1_ref));
    assert!(plan.reachable.contains(&epoch1_ref));

    // Releasing the last old view makes the old generation reclaimable even
    // though the newer view already went away.
    v1.close().unwrap();
    assert!(store.read_view_epochs().is_empty());
    let plan = store.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&epoch1_ref));
    assert_ne!(epoch1_ref, epoch2_ref);
}

#[test]
fn epoch_zero_view_has_empty_root_collection() {
    let image = Image::new("epoch-zero");
    let mut store = create(&image);
    assert_eq!(store.epoch(), 0);
    let view = store.read_view().unwrap();
    assert_eq!(view.epoch(), 0);
    assert_eq!(view.roots().count(), 0);
    assert!(view.traverse().unwrap().is_empty());
    assert!(view.check_graph().unwrap().is_empty());

    let (root, _) = store.put_and_publish("main", b"first-commit", &[]).unwrap();
    // The epoch-0 view still sees the empty collection it was pinned to.
    assert_eq!(view.epoch(), 0);
    assert!(matches!(view.root("main"), Err(Error::UnknownRoot(_))));
    assert_eq!(view.roots().count(), 0);

    let next = store.read_view().unwrap();
    assert_eq!(next.epoch(), 1);
    assert_eq!(next.root("main").unwrap(), root);
    assert_eq!(next.get_root("main").unwrap().payload, b"first-commit");
    view.close().unwrap();
    next.close().unwrap();
}

#[test]
fn check_graph_collects_every_dead_identity() {
    let image = Image::new("check-graph");
    let mut reader_store = create(&image);
    let (old, _) = reader_store.put_and_publish("main", b"graph-old", &[]).unwrap();
    let view = reader_store.read_view().unwrap();
    assert!(view.check_graph().unwrap().is_empty());

    let mut other = Store::open(&image.0).unwrap();
    other.put_and_publish("main", b"graph-new", &[]).unwrap();
    let plan = other.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&old));
    other.apply_reclaim(plan).unwrap();
    {
        let mut tx = other.begin().unwrap();
        let reused = tx.allocate(b"graph-old", &[]).unwrap();
        tx.set_root("q", reused).unwrap();
        tx.commit().unwrap();
    }

    let reports = view.check_graph().unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].reference, old);
    assert_eq!(reports[0].view_epoch, 1);
    assert!(matches!(
        reports[0].kind,
        ViewInvalidationKind::GenerationSuperseded { .. }
    ));

    // The view itself is still open and a direct read reports the same case.
    assert!(view.is_closed() == false);
    assert!(view.get(old).is_err());
    view.close().unwrap();
}

#[test]
fn external_reclaim_zeroing_header_reports_record_overwritten() {
    let image = Image::new("overwritten");
    let mut reader_store = create(&image);
    let (old, _) = reader_store.put_and_publish("main", b"do-not-reuse-yet", &[]).unwrap();
    let view = reader_store.read_view().unwrap();
    assert_eq!(view.get_root("main").unwrap().payload, b"do-not-reuse-yet");

    // Another process replaces the root and reclaims the old extent, zeroing
    // its header line, but does not reuse the offset yet.
    let mut other = Store::open(&image.0).unwrap();
    other.put_and_publish("main", b"fresh-root", &[]).unwrap();
    let plan = other.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&old));
    other.apply_reclaim(plan).unwrap();

    let err = view.get_root("main").unwrap_err();
    let report = err.view_invalidation().expect("structured report expected");
    assert_eq!(report.reference, old);
    assert_eq!(report.root.as_deref(), Some("main"));
    assert!(
        matches!(report.kind, ViewInvalidationKind::RecordOverwritten),
        "expected RecordOverwritten, got {:?}",
        report.kind
    );
    // The failure identity is still the pinned object, not some new offset.
    assert_eq!(err.invalidated_reference(), Some(old));
    view.close().unwrap();
}

#[test]
fn api_aliases_resolve_to_the_same_view_type() {
    let image = Image::new("aliases");
    let mut store = create(&image);
    let (root, _) = store.put_and_publish("main", b"alias-payload", &[]).unwrap();

    let via_view = store.view().unwrap();
    let via_snapshot = store.snapshot().unwrap();
    let via_read_snapshot = store.read_snapshot().unwrap();
    assert_eq!(via_view.epoch(), 1);
    assert_eq!(via_snapshot.epoch(), 1);
    assert_eq!(via_read_snapshot.get_root("main").unwrap().payload, b"alias-payload");
    assert_eq!(store.active_read_views(), 3);

    // Crate-root and module aliases name the same handle type.
    let _typed: weftjournal::Snapshot = via_view.clone();
    let _typed2: weftjournal::EpochView = via_snapshot.clone();
    let _typed3: weftjournal::ReadSnapshot = via_read_snapshot.clone();
    let _mod: weftjournal::snapshot::Snapshot = store.snapshot().unwrap();
    assert_eq!(_mod.root("main").unwrap(), root);

    via_view.close().unwrap();
    via_snapshot.close().unwrap();
    via_read_snapshot.close().unwrap();
    assert_eq!(store.active_read_views(), 1); // _mod still open
    _mod.close().unwrap();
    assert_eq!(store.active_read_views(), 0);
}

#[test]
fn dropping_a_view_releases_its_lease_without_explicit_close() {
    let image = Image::new("drop-lease");
    let mut store = create(&image);
    let (old, _) = store.put_and_publish("main", b"old-bytes", &[]).unwrap();

    {
        let view = store.read_view().unwrap(); // pinned at epoch 1
        assert_eq!(store.active_read_views(), 1);
        store.put_and_publish("main", b"new-bytes", &[]).unwrap(); // advances to epoch 2
        let plan = store.plan_reclaim().unwrap();
        assert!(!plan.reclaim.contains(&old));
        assert_eq!(view.get_root("main").unwrap().payload, b"old-bytes");
        // `view` goes out of scope here without close(): Drop must release.
    }
    assert_eq!(store.active_read_views(), 0);
    let plan = store.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&old));
    let result = store.apply_reclaim(plan).unwrap();
    assert_eq!(result.reclaimed, vec![old]);

    // The store's current root is unaffected by the dropped view.
    assert_eq!(store.get_root("main").unwrap().payload, b"new-bytes");
}
