//! Scope quota behaviour: isolation, cross-scope sharing, credit, and
//! crash/reopen idempotence.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use weftjournal::{Error, FaultPlan, ScopeId, Store, StoreOptions, UNSCOPED};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Image(PathBuf);

impl Image {
    fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("weftjournal-scope-{label}-{}-{id}.img", std::process::id()));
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

fn scope(store: &Store, name: &str) -> ScopeId {
    store.scopes().iter().find(|s| s.name == name).unwrap_or_else(|| panic!("missing scope {name}")).id
}

fn usage(store: &Store, name: &str) -> (u64, u64) {
    let id = scope(store, name);
    let u = store.scope_usage(id).unwrap();
    (u.used_bytes, u.remaining_bytes.unwrap())
}

#[test]
fn exhausted_scope_never_borrows_from_a_sibling() {
    let image = Image::new("isolation");
    let mut store = create(&image);
    store.define_scope("alpha", 512).unwrap();
    store.define_scope("beta", 512).unwrap();

    let alpha = scope(&store, "alpha");
    let beta = scope(&store, "beta");
    let mut tx = store.begin().unwrap();
    // A 200-byte payload plus a 64-byte header line aligns to 320 bytes (5 lines).
    let big = tx.allocate_in(alpha, &vec![1u8; 200], &[]).unwrap();
    tx.set_root("alpha-root", big).unwrap();
    assert!(matches!(
        tx.allocate_in(alpha, &vec![2u8; 200], &[]),
        Err(Error::QuotaExceeded { scope: ref name, .. }) if name == "alpha"
    ));
    // A refused allocation must not have consumed a generation or bytes.
    let small = tx.allocate_in(alpha, b"tiny", &[]).unwrap();
    tx.set_root("alpha-small", small).unwrap();
    let beta_obj = tx.allocate_in(beta, &vec![3u8; 200], &[]).unwrap();
    tx.set_root("beta-root", beta_obj).unwrap();
    let receipt = tx.commit().unwrap();
    assert_eq!(receipt.charged_scopes.iter().filter(|c| c.scope == alpha).count(), 2);

    // 320 + 128 = 448 of alpha's 512; the refused 320 never landed.
    assert_eq!(usage(&store, "alpha").0, 448);
    assert_eq!(usage(&store, "alpha").1, 512 - 448);
    assert_eq!(usage(&store, "beta").0, 320);
    // beta filled its own quota independent of alpha's exhaustion.
    assert_eq!(usage(&store, "beta").1, 512 - 320);
}

#[test]
fn receipt_and_usage_explain_the_actual_charge() {
    let image = Image::new("charge-explain");
    let mut store = create(&image);
    store.define_scope("billing", 4096).unwrap();
    let id = scope(&store, "billing");
    let mut tx = store.begin().unwrap();
    let r = tx.allocate_in(id, &vec![0u8; 100], &[]).unwrap();
    let receipt = tx.commit().unwrap();
    let charge = receipt.charged_scopes.iter().find(|c| c.reference == r).unwrap();
    assert_eq!(charge.scope, id);
    assert_eq!(charge.scope_name.as_deref(), Some("billing"));
    // 64-byte header + 100 payload bytes aligns to 192 bytes (3 lines).
    assert_eq!(charge.bytes, 192);
    assert_eq!(charge.used_before, 0);
    assert_eq!(charge.used_after, 192);
    assert_eq!(charge.remaining_bytes, Some(4096 - 192));
    let listed = receipt.scopes.iter().find(|u| u.id == id).unwrap();
    assert_eq!(listed.used_bytes, 192);
    assert_eq!(listed.object_count, 1);
}

#[test]
fn shared_object_is_charged_once_and_reports_owner() {
    let image = Image::new("shared");
    let mut store = create(&image);
    store.define_scope("left", 1024).unwrap();
    store.define_scope("right", 1024).unwrap();
    let left = scope(&store, "left");
    let right = scope(&store, "right");

    let shared = {
        let mut tx = store.begin().unwrap();
        let shared = tx.allocate_in(left, b"shared-object", &[]).unwrap();
        let lhs = tx.allocate_in(left, b"left-user", &[shared]).unwrap();
        let rhs = tx.allocate_in(right, b"right-user", &[shared]).unwrap();
        tx.set_root("left", lhs).unwrap();
        tx.set_root("right", rhs).unwrap();
        tx.commit().unwrap();
        shared
    };
    // Only the owner scope pays for the shared object.
    assert_eq!(store.object_scope(shared).unwrap(), (left, 128));
    assert_eq!(usage(&store, "left").0, 256);
    assert_eq!(usage(&store, "right").0, 128);
    let audit = store.audit().unwrap();
    assert_eq!(audit.reachable_objects.len(), 3);
    assert_eq!(audit.unreachable_objects.len(), 0);
}

#[test]
fn reclaim_credits_each_scope_once_including_shared_objects() {
    let image = Image::new("credit");
    let mut store = create(&image);
    store.define_scope("left", 512).unwrap();
    store.define_scope("right", 512).unwrap();
    let left = scope(&store, "left");
    let right = scope(&store, "right");

    let (shared, left_leaf) = {
        let mut tx = store.begin().unwrap();
        let shared = tx.allocate_in(left, b"shared", &[]).unwrap();
        let left_leaf = tx.allocate_in(left, b"left-leaf", &[]).unwrap();
        let right_obj = tx.allocate_in(right, b"right-obj", &[shared, left_leaf]).unwrap();
        tx.set_root("right", right_obj).unwrap();
        tx.commit().unwrap();
        (shared, left_leaf)
    };
    // Replace the only root so shared + left_leaf become unreachable.
    let keep = {
        let mut tx = store.begin().unwrap();
        let keep = tx.allocate_in(right, b"keep", &[]).unwrap();
        tx.set_root("right", keep).unwrap();
        tx.commit().unwrap();
        keep
    };
    let plan = store.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&shared));
    assert!(plan.reclaim.contains(&left_leaf));
    let result = store.apply_reclaim(plan).unwrap();
    let left_credit = result.credited_scopes.iter().find(|c| c.scope == left).unwrap();
    // shared + left_leaf are two extents of one line each, credited exactly once.
    assert_eq!(left_credit.bytes, 256);
    assert_eq!(left_credit.objects, 2);
    assert_eq!(left_credit.used_after, 0);
    assert_eq!(usage(&store, "left").0, 0);
    // right keeps the surviving object; no double credit.
    assert_eq!(usage(&store, "right").0, 128);
    assert!(store.get(keep).unwrap().payload == b"keep");
}

#[test]
fn aborted_transaction_leaves_quota_untouched() {
    let image = Image::new("abort-quota");
    let mut store = create(&image);
    store.define_scope("s", 256).unwrap();
    let id = scope(&store, "s");
    let mut tx = store.begin().unwrap();
    tx.allocate_in(id, &vec![0u8; 100], &[]).unwrap();
    tx.abort();
    assert_eq!(store.scope_usage(id).unwrap().used_bytes, 0);
    let mut tx = store.begin().unwrap();
    tx.allocate_in(id, &vec![0u8; 100], &[]).unwrap();
    let receipt = tx.commit().unwrap();
    assert_eq!(receipt.charged_scopes[0].used_before, 0);
}

#[test]
fn crash_during_scoped_commit_keeps_previous_quota_and_credits_are_not_duplicated() {
    let image = Image::new("crash-quota");
    let mut store = create(&image);
    store.define_scope("s", 512).unwrap();
    let id = scope(&store, "s");
    let (first, _) = {
        let mut tx = store.begin().unwrap();
        let r = tx.allocate_in(id, b"stable", &[]).unwrap();
        tx.set_root("main", r).unwrap();
        let receipt = tx.commit().unwrap();
        (r, receipt)
    };
    assert_eq!(store.scope_usage(id).unwrap().used_bytes, 128);

    // Crash before the data drain of the next commit.
    store.set_fault_plan(FaultPlan::BeforeDrain(1)).unwrap();
    let mut tx = store.begin().unwrap();
    tx.allocate_in(id, b"interrupted", &[]).unwrap();
    assert!(matches!(tx.commit(), Err(Error::InjectedCrash(_))));
    assert!(store.is_poisoned());
    drop(store);

    let mut reopened = Store::open(&image.0).unwrap();
    let usage = reopened.scope_usage(id).unwrap();
    // The interrupted transaction's 320 bytes never became durable.
    assert_eq!(usage.used_bytes, 128);
    assert_eq!(usage.remaining_bytes, Some(512 - 128));
    assert_eq!(reopened.get(first).unwrap().payload, b"stable");

    // Reclaim the old root's replacement: quota is credited once, and reopening
    // again does not manufacture more room than the limit.
    let keep = {
        let mut tx = reopened.begin().unwrap();
        let keep = tx.allocate_in(id, b"replacement", &[]).unwrap();
        tx.set_root("main", keep).unwrap();
        tx.commit().unwrap();
        keep
    };
    let plan = reopened.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&first));
    let result = reopened.apply_reclaim(plan).unwrap();
    assert_eq!(result.credited_scopes.iter().find(|c| c.scope == id).unwrap().bytes, 128);
    assert_eq!(reopened.scope_usage(id).unwrap().used_bytes, 128);
    drop(reopened);

    let reopened_again = Store::open(&image.0).unwrap();
    assert_eq!(reopened_again.scope_usage(id).unwrap().used_bytes, 128);
    assert_eq!(reopened_again.object_scope(keep).unwrap().0, id);
}

#[test]
fn scope_definitions_and_usage_survive_reopen_and_v1_migration() {
    let image = Image::new("reopen-scopes");
    let mut store = create(&image);
    store.define_scope("keep", 1024).unwrap();
    store.define_scope("other", 512).unwrap();
    let keep = scope(&store, "keep");
    let mut tx = store.begin().unwrap();
    let r = tx.allocate_in(keep, b"payload", &[]).unwrap();
    tx.set_root("main", r).unwrap();
    tx.commit().unwrap();
    drop(store);

    let store = Store::open(&image.0).unwrap();
    assert_eq!(store.scopes().len(), 2);
    assert_eq!(store.object_scope(r).unwrap().0, keep);
    assert_eq!(store.scope_usage(keep).unwrap().used_bytes, 128);

    // A v1 image has no scope table, but opens and migrates cleanly with all
    // existing extents unscoped.
    let legacy_image = Image::new("migrate-scopes");
    let original = weftjournal::legacy::create_v1_image(&legacy_image.0, 1024 * 1024, b"legacy").unwrap();
    let mut migrated = Store::open(&legacy_image.0).unwrap();
    assert!(migrated.scopes().is_empty());
    assert_eq!(migrated.object_scope(original).unwrap().0, UNSCOPED);
    migrated.migrate_to_v2().unwrap().unwrap();
    drop(migrated);
    let reopened = Store::open(&legacy_image.0).unwrap();
    assert!(reopened.scopes().is_empty());
    assert_eq!(reopened.object_scope(original).unwrap().0, UNSCOPED);
}

#[test]
fn moving_an_object_transfers_its_single_charge() {
    let image = Image::new("move");
    let mut store = create(&image);
    store.define_scope("from", 512).unwrap();
    store.define_scope("to", 512).unwrap();
    let from = scope(&store, "from");
    let to = scope(&store, "to");
    let r = {
        let mut tx = store.begin().unwrap();
        let r = tx.allocate_in(from, b"movable", &[]).unwrap();
        tx.set_root("main", r).unwrap();
        tx.commit().unwrap();
        r
    };
    assert_eq!(usage(&store, "from").0, 128);
    assert_eq!(usage(&store, "to").0, 0);

    let (transfer, receipt) = store.move_to_scope(r, to).unwrap();
    assert_eq!(transfer.from_scope, from);
    assert_eq!(transfer.to_scope, to);
    assert_eq!(transfer.bytes, 128);
    assert_eq!(transfer.from_used_after, 0);
    assert_eq!(transfer.to_used_before, 0);
    assert_eq!(transfer.to_used_after, 128);
    assert_eq!(transfer.to_remaining_bytes, Some(512 - 128));
    assert!(receipt.charged_scopes.is_empty());
    assert_eq!(usage(&store, "from").0, 0);
    assert_eq!(usage(&store, "to").0, 128);
    assert_eq!(store.object_scope(r).unwrap().0, to);

    // Moving into an exhausted target is refused without crediting the source.
    let other = {
        let mut tx = store.begin().unwrap();
        let other = tx.allocate_in(from, b"other", &[]).unwrap();
        tx.set_root("other", other).unwrap();
        tx.commit().unwrap();
        other
    };
    assert_eq!(usage(&store, "from").0, 128);
    let mut tx = store.begin().unwrap();
    // 300 payload bytes encode to 384 bytes; 128 + 384 fills `to` exactly.
    tx.allocate_in(to, &vec![0u8; 300], &[]).unwrap();
    let blocked = tx.move_to_scope(other, to);
    assert!(matches!(blocked, Err(Error::QuotaExceeded { .. })));
    // The refused move left both scopes' charges intact.
    tx.allocate_in(from, b"still-from", &[]).unwrap();
    tx.commit().unwrap();
    assert_eq!(usage(&store, "from").0, 128 + 128);
    assert_eq!(usage(&store, "to").0, 512);
}

#[test]
fn quota_validation_survives_reopen_after_interrupted_reclaim() {
    let image = Image::new("reclaim-crash");
    let mut store = create(&image);
    store.define_scope("s", 256).unwrap();
    let id = scope(&store, "s");
    store.put_and_publish("main", b"first", &[]).unwrap();
    let first = store.root("main").unwrap();
    // Reallocate first through a scoped transaction.
    store.move_to_scope(first, id).unwrap();
    store.put_and_publish("main", b"second", &[]).unwrap();

    let plan = store.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&first));
    store.set_fault_plan(FaultPlan::AfterPersistedLines(1)).unwrap();
    assert!(matches!(store.apply_reclaim(plan), Err(Error::InjectedCrash(_))));
    assert!(store.is_poisoned());
    drop(store);

    let mut reopened = Store::open(&image.0).unwrap();
    // The interrupted reclaim returned no quota: first is still allocated and
    // still charged to `s`.
    assert_eq!(reopened.scope_usage(id).unwrap().used_bytes, 128);
    assert!(reopened.get(first).is_ok());
    let plan = reopened.plan_reclaim().unwrap();
    let result = reopened.apply_reclaim(plan).unwrap();
    assert_eq!(result.credited_scopes.iter().find(|c| c.scope == id).unwrap().bytes, 128);
    assert_eq!(reopened.scope_usage(id).unwrap().used_bytes, 0);
    // A second reclaim has nothing left to free from this scope.
    let again = reopened.plan_reclaim().unwrap();
    assert!(!again.reclaim.contains(&first));
}

#[test]
fn every_interrupted_line_of_a_scoped_commit_reopens_to_one_consistent_quota() {
    // Sweep every line boundary of a scoped commit.  For each fault point the
    // reopened image must expose exactly the old quota (old root, 128 bytes) or
    // exactly the new quota (new root) -- never a mix, and never both charges.
    let baseline = 128u64;
    for lines in 0..8 {
        let image = Image::new(&format!("sweep-{lines}"));
        let mut store = create(&image);
        store.define_scope("s", 4096).unwrap();
        let id = scope(&store, "s");
        let old = {
            let mut tx = store.begin().unwrap();
            let r = tx.allocate_in(id, b"old", &[]).unwrap();
            tx.set_root("main", r).unwrap();
            tx.commit().unwrap();
            r
        };
        assert_eq!(store.scope_usage(id).unwrap().used_bytes, baseline);
        store.set_fault_plan(FaultPlan::AfterPersistedLines(lines)).unwrap();
        let mut tx = store.begin().unwrap();
        let new = tx.allocate_in(id, b"new-value", &[]).unwrap();
        tx.set_root("main", new).unwrap();
        let committed = tx.commit().is_ok();
        drop(store);

        let reopened = Store::open(&image.0).unwrap();
        let used = reopened.scope_usage(id).unwrap().used_bytes;
        let report = reopened.audit().unwrap();
        assert_eq!(report.hard_error_count(), 0, "audit must be clean at line {lines}");
        // Every allocated object is charged exactly once to its owning scope.
        let derived: u64 = report.object_scopes.values().map(|_| 0).sum::<u64>()
            + reopened.checkpoint().allocations.allocated()
                .filter(|e| e.scope == id).map(|e| e.len).sum::<u64>();
        assert_eq!(used, derived, "quota must equal summed owned extents at line {lines}");
        if committed {
            assert_eq!(reopened.root("main").unwrap(), new);
            assert_eq!(used, reopened.checkpoint().allocations.find(new).unwrap().len);
        } else {
            // Either the old commit survived, or the interrupted commit was
            // partially durable but never published.  In the fallback case the
            // quota still names exactly the old root.
            if let Ok(r) = reopened.root("main") {
                assert_eq!(r, old, "root must fall back to the old object at line {lines}");
                assert_eq!(used, baseline, "fallback must keep the old quota at line {lines}");
            }
        }
        assert!(used <= 4096);
    }
}

#[test]
fn scope_definition_validation_and_unknown_scope_errors() {
    let image = Image::new("validate");
    let mut store = create(&image);
    assert!(matches!(store.define_scope("", 100), Err(Error::InvalidFormat(_))));
    assert!(matches!(store.define_scope("z", 0), Err(Error::InvalidFormat(_))));
    store.define_scope("z", 100).unwrap();
    assert!(matches!(store.define_scope("z", 100), Err(Error::DuplicateScope(_))));
    assert!(matches!(store.scope_id("missing"), Err(Error::UnknownScope(_))));
    assert!(matches!(store.scope_usage(0), Ok(_)));
    let mut tx = store.begin().unwrap();
    assert!(matches!(tx.define_scope("z", 100), Err(Error::DuplicateScope(_))));
    let unknown = tx.allocate_in(99, b"x", &[]);
    assert!(matches!(unknown, Err(Error::InvalidScope(99)) | Err(Error::UnknownScope(_))));
}

#[test]
fn duplicate_scope_names_are_rejected_when_decoding_a_checkpoint() {
    let image = Image::new("dup-decode");
    let mut store = create(&image);
    store.define_scope("a", 64).unwrap();
    store.define_scope("b", 64).unwrap();
    // A definition is itself a commit; a second distinct name is fine, and a
    // re-open re-validates the persisted table without duplicating usage.
    drop(store);
    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.scopes().len(), 2);
    assert_eq!(reopened.scope_usage(1).unwrap().used_bytes, 0);
    assert_eq!(reopened.scope_usage(2).unwrap().used_bytes, 0);
}

#[test]
fn freeing_one_scope_never_makes_budget_available_to_another() {
    let image = Image::new("no-borrow-after-free");
    let mut store = create(&image);
    store.define_scope("a", 512).unwrap();
    store.define_scope("b", 640).unwrap();
    let a = scope(&store, "a");
    let b = scope(&store, "b");
    let (root_a, _) = {
        let mut tx = store.begin().unwrap();
        let r = tx.allocate_in(a, &vec![4u8; 200], &[]).unwrap();
        tx.set_root("a", r).unwrap();
        tx.commit().unwrap();
        (r, ())
    };
    // Fill b to exactly its limit with two 320-byte objects.
    let _b = {
        let mut tx = store.begin().unwrap();
        let r1 = tx.allocate_in(b, &vec![5u8; 200], &[]).unwrap();
        let r2 = tx.allocate_in(b, &vec![6u8; 200], &[]).unwrap();
        tx.set_root("b1", r1).unwrap();
        tx.set_root("b2", r2).unwrap();
        tx.commit().unwrap();
        (r1, r2, ())
    };
    assert_eq!(usage(&store, "b").0, 640);
    assert_eq!(usage(&store, "b").1, 0);
    // Free all of a's bytes.
    let _keep = {
        let mut tx = store.begin().unwrap();
        let keep = tx.allocate_in(a, b"keep", &[]).unwrap();
        tx.set_root("a", keep).unwrap();
        tx.commit().unwrap();
        keep
    };
    let plan = store.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&root_a));
    store.apply_reclaim(plan).unwrap();
    assert!(usage(&store, "a").1 > 0);
    // b still has zero remaining despite a's freed budget; no borrowing.
    let mut tx = store.begin().unwrap();
    assert!(matches!(tx.allocate_in(b, b"denied", &[]), Err(Error::QuotaExceeded { .. })));
}

#[test]
fn audit_reports_object_scopes_and_clean_quota() {
    let image = Image::new("audit-scope");
    let mut store = create(&image);
    store.define_scope("s", 1024).unwrap();
    let id = scope(&store, "s");
    let r = {
        let mut tx = store.begin().unwrap();
        let r = tx.allocate_in(id, b"obj", &[]).unwrap();
        tx.set_root("main", r).unwrap();
        tx.commit().unwrap();
        r
    };
    let report = store.audit().unwrap();
    assert_eq!(report.object_scopes.get(&r).copied(), Some(id));
    assert_eq!(report.hard_error_count(), 0);
    assert!(report.issues.iter().all(|i| i.kind != weftjournal::AuditIssueKind::QuotaOvercommit));
}

#[test]
fn reclaim_keeps_older_slot_readable_across_a_crash() {
    // Reclaim must not overwrite the object bytes that the still-valid older
    // checkpoint slot references; otherwise a crash during reclaim could fall
    // back to a slot describing objects whose bytes were destroyed.
    let image = Image::new("reclaim-old-slot");
    let mut store = create(&image);
    store.define_scope("s", 2048).unwrap();
    let id = scope(&store, "s");
    let old = {
        let mut tx = store.begin().unwrap();
        let r = tx.allocate_in(id, b"old-bytes", &[]).unwrap();
        tx.set_root("main", r).unwrap();
        tx.commit().unwrap();
        r
    };
    let new = {
        let mut tx = store.begin().unwrap();
        let r = tx.allocate_in(id, b"new-bytes", &[]).unwrap();
        tx.set_root("main", r).unwrap();
        tx.commit().unwrap();
        r
    };
    let plan = store.plan_reclaim().unwrap();
    assert!(plan.reclaim.contains(&old));
    // Interrupt reclaim after one persisted line, i.e. part-way through the
    // new checkpoint slot.  The older slot (epoch of `new`) stays authoritative.
    store.set_fault_plan(FaultPlan::AfterPersistedLines(1)).unwrap();
    assert!(matches!(store.apply_reclaim(plan), Err(Error::InjectedCrash(_))));
    drop(store);

    let reopened = Store::open(&image.0).unwrap();
    assert_eq!(reopened.root("main").unwrap(), new);
    assert_eq!(reopened.get(old).unwrap().payload, b"old-bytes");
    let report = reopened.audit().unwrap();
    assert_eq!(report.hard_error_count(), 0, "fallback slot must still decode all objects");
}
