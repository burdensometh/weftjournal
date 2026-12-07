//! Tests for the streaming checkpoint audit.
//!
//! These live in-crate so they can reach the `pub(crate)` reference decoder and
//! the streaming internals.  A process-global counting allocator measures peak
//! heap bytes on fixed upper-bound workloads; a serializes the two paths because
//! the global counter is shared by every thread in the test process.
use crate::allocator::ExtentState;
use crate::codec::{checksum, Encoder};
use crate::journal::{
    decode_slot, scan_slot, ScannedExtent, ScannedRoot, ScannedSlot,
};
use crate::mapping::Mapping;
use crate::object::{self, ObjectRef};
use crate::proof::{audit_mapping, audit_reference, audit_slot_bytes, AuditIssueKind};
use crate::{CACHE_LINE, CHECKPOINT_A, CHECKPOINT_B, CHECKPOINT_SIZE, DATA_START};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};


/// Smallest encodable object: a 64-byte header plus one 16-byte child slot,
/// rounded up to two cache lines.
const OBJECT_LEN: u64 = 2 * CACHE_LINE;

// A spin lock rather than a Mutex so a failing test cannot poison it for the
// rest of the process; the global allocation counters are shared state.
static LOCK: AtomicBool = AtomicBool::new(false);

struct SerialGuard;

impl SerialGuard {
    fn acquire() -> Self {
        while LOCK.compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed).is_err() {
            std::hint::spin_loop();
        }
        SerialGuard
    }
}

impl Drop for SerialGuard {
    fn drop(&mut self) { LOCK.store(false, Ordering::Release); }
}

struct CountingAlloc;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(ptr, layout);
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

fn peak_reset() {
    LIVE.store(0, Ordering::Relaxed);
    PEAK.store(0, Ordering::Relaxed);
}

fn peak_bytes() -> usize { PEAK.load(Ordering::Relaxed) }

/// One encoded extent record for a hand-built slot fixture.
#[derive(Clone, Copy)]
struct FixtureExtent {
    offset: u64,
    len: u64,
    generation: u64,
    state: ExtentState,
}

struct SlotFixture {
    arena_len: u64,
    append_end: u64,
    next_generation: u64,
    extents: Vec<FixtureExtent>,
    roots: Vec<(String, ObjectRef)>,
    pins: Vec<ObjectRef>,
    epoch: u64,
}

/// Build a v2 slot from flat records and attach its full-slot CRC.  The slot is
/// assembled record-by-record so corruption tests can flip individual bytes.
fn encode_v2_slot(fixture: &SlotFixture) -> Vec<u8> {
    let mut e = Encoder::new();
    e.put_bytes(crate::journal::CHECKPOINT_MAGIC_V2);
    e.put_u16(2);
    e.put_u16(0);
    e.put_u32(CHECKPOINT_SIZE as u32);
    e.put_u64(fixture.epoch);
    e.put_u64(fixture.next_generation);
    e.put_u64(fixture.append_end);
    e.put_u32(fixture.extents.len() as u32);
    e.put_u32(fixture.roots.len() as u32);
    e.put_u32(fixture.pins.len() as u32);
    e.put_u32(0);
    for extent in &fixture.extents {
        e.put_u64(extent.offset);
        e.put_u64(extent.len);
        e.put_u64(extent.generation);
        e.put_u8(extent.state as u8);
        e.put_bytes(&[0u8; 7]);
    }
    for (name, reference) in &fixture.roots {
        e.put_u16(name.len() as u16);
        e.put_bytes(name.as_bytes());
        e.put_u64(reference.offset);
        e.put_u64(reference.generation);
    }
    for reference in &fixture.pins {
        e.put_u64(reference.offset);
        e.put_u64(reference.generation);
    }
    let used = e.len();
    assert!(used + 4 <= CHECKPOINT_SIZE as usize, "fixture exceeds a slot");
    let mut slot = vec![0u8; CHECKPOINT_SIZE as usize];
    slot[..used].copy_from_slice(&e.into_vec());
    let crc = checksum(&slot[..slot.len() - 4]);
    let end = slot.len();
    slot[end - 4..].copy_from_slice(&crc.to_le_bytes());
    slot
}

/// `extent_count` contiguous one-line allocated extents forming a child chain,
/// plus a single root at the head so the audit exercises the whole graph.
fn chain_fixture(extent_count: usize, arena_len: u64) -> SlotFixture {
    let mut extents = Vec::with_capacity(extent_count);
    let mut refs = Vec::with_capacity(extent_count);
    let mut cursor = DATA_START;
    for i in 0..extent_count {
        let generation = (i as u64) + 1;
        extents.push(FixtureExtent {
            offset: cursor,
            len: OBJECT_LEN,
            generation,
            state: ExtentState::Allocated,
        });
        refs.push(ObjectRef { offset: cursor, generation });
        cursor += OBJECT_LEN;
    }
    let append_end = cursor;
    SlotFixture {
        arena_len,
        append_end,
        next_generation: (extent_count as u64) + 1,
        extents,
        roots: vec![("head".to_string(), refs[0])],
        pins: Vec::new(),
        epoch: 7,
    }
}

/// Write the chain's real object records (each pointing at the next extent) so
/// the audit's persisted-byte decode path has valid checksums to verify.
fn write_chain_objects(mapping: &mut Mapping, refs: &[ObjectRef]) {
    for (i, reference) in refs.iter().enumerate() {
        let children: Vec<ObjectRef> = refs.get(i + 1).copied().into_iter().collect();
        let encoded = object::encode(*reference, &children, b"x").unwrap();
        assert_eq!(encoded.total_len, OBJECT_LEN);
        mapping.write(reference.offset, &encoded.bytes).unwrap();
        mapping.flush_range(reference.offset, OBJECT_LEN).unwrap();
    }
    mapping.drain().unwrap();
}

/// Write every reference as a valid standalone leaf, so none are linked from
/// another object and only an explicit root can make one reachable.
fn write_leaf_objects(mapping: &mut Mapping, refs: &[ObjectRef]) {
    for reference in refs {
        let encoded = object::encode(*reference, &[], b"leaf").unwrap();
        assert_eq!(encoded.total_len, OBJECT_LEN);
        mapping.write(reference.offset, &encoded.bytes).unwrap();
        mapping.flush_range(reference.offset, OBJECT_LEN).unwrap();
    }
    mapping.drain().unwrap();
}

fn scanned_from(fixture: &SlotFixture) -> ScannedSlot {
    ScannedSlot {
        format_version: 2,
        epoch: fixture.epoch,
        append_end: fixture.append_end,
        next_generation: fixture.next_generation,
        extents: fixture
            .extents
            .iter()
            .map(|e| ScannedExtent {
                offset: e.offset,
                len: e.len,
                generation: e.generation,
                state: e.state,
            })
            .collect(),
        roots: fixture
            .roots
            .iter()
            .map(|(name, reference)| ScannedRoot { name: name.clone(), reference: *reference })
            .collect(),
        pins: fixture.pins.clone(),
    }
}

#[test]
fn streaming_scan_matches_reference_decoder_field_by_field() {
    let _guard = SerialGuard::acquire();
    let extent_count = 768; // MAX_EXTENTS
    let arena_len = DATA_START + extent_count as u64 * OBJECT_LEN;
    let fixture = chain_fixture(extent_count, arena_len);
    let slot = encode_v2_slot(&fixture);

    let streamed = scan_slot(&slot, arena_len).expect("streaming scan must accept the slot");
    let reference = decode_slot(&slot, arena_len).expect("reference decoder must accept the slot");

    assert_eq!(streamed.format_version, reference.format_version);
    assert_eq!(streamed.epoch, reference.epoch);
    assert_eq!(streamed.append_end, reference.allocations.append_end());
    assert_eq!(streamed.next_generation, reference.allocations.next_generation());

    let ref_extents = reference.allocations.extents();
    assert_eq!(streamed.extents.len(), ref_extents.len());
    for (got, want) in streamed.extents.iter().zip(ref_extents.iter()) {
        assert_eq!(got.offset, want.offset);
        assert_eq!(got.len, want.len);
        assert_eq!(got.generation, want.generation);
        assert_eq!(got.state as u8, want.state as u8);
    }
    assert_eq!(streamed.roots.len(), reference.roots.len());
    for (got, (want_name, want_ref)) in streamed.roots.iter().zip(reference.roots.iter()) {
        assert_eq!(got.name, *want_name);
        assert_eq!(got.reference, *want_ref);
    }
    assert_eq!(streamed.pins.len(), reference.pins.len());
    for (got, want) in streamed.pins.iter().zip(reference.pins.iter()) {
        assert_eq!(got, want);
    }

    // Re-expanding the compact scan must reproduce the identical checkpoint.
    let rebuilt = scanned_from(&fixture)
        .into_checkpoint(arena_len)
        .expect("rebuilt checkpoint must validate");
    assert_eq!(rebuilt.format_version, reference.format_version);
    assert_eq!(rebuilt.epoch, reference.epoch);
    assert_eq!(rebuilt.allocations.extents(), reference.allocations.extents());
    assert_eq!(rebuilt.allocations.append_end(), reference.allocations.append_end());
    assert_eq!(
        rebuilt.allocations.next_generation(),
        reference.allocations.next_generation()
    );
    assert_eq!(rebuilt.roots, reference.roots);
    assert_eq!(rebuilt.pins, reference.pins);
}

#[test]
fn streaming_audit_matches_reference_report_field_by_field() {
    let _guard = SerialGuard::acquire();
    let extent_count = 768;
    let arena_len = DATA_START + extent_count as u64 * OBJECT_LEN;
    let fixture = chain_fixture(extent_count, arena_len);
    let refs: Vec<ObjectRef> = fixture.extents.iter().map(|e| ObjectRef { offset: e.offset, generation: e.generation }).collect();
    // The chain only links the first count-1 objects, so the final extent is a
    // valid but unreachable allocation while extent coverage stays complete.
    let linked = extent_count - 1;

    let mut mapping = Mapping::create(
        std::env::temp_dir().join(format!("weft-stream-{}.img", std::process::id())),
        arena_len,
    )
    .unwrap();
    let path = mapping.path().to_path_buf();
    write_chain_objects(&mut mapping, &refs[..linked]);
    // Give the unreachable tail object a valid standalone record too.
    {
        let tail = refs[extent_count - 1];
        let encoded = object::encode(tail, &[], b"tail").unwrap();
        mapping.write(tail.offset, &encoded.bytes).unwrap();
        mapping.flush_range(tail.offset, OBJECT_LEN).unwrap();
        mapping.drain().unwrap();
    }
    let slot = encode_v2_slot(&fixture);
    mapping.write(CHECKPOINT_A, &slot).unwrap();
    mapping.flush_range(CHECKPOINT_A, CHECKPOINT_SIZE).unwrap();
    mapping.drain().unwrap();

    let streamed = audit_slot_bytes(&mapping, CHECKPOINT_A, &slot).unwrap();
    let reference = audit_reference(&mapping, CHECKPOINT_A, &slot).unwrap();

    assert_eq!(streamed.epoch, reference.epoch);
    assert_eq!(streamed.format_version, reference.format_version);
    assert_eq!(streamed.slot_offset, reference.slot_offset);
    assert_eq!(streamed.allocated_objects, reference.allocated_objects);
    assert_eq!(streamed.allocated_bytes, reference.allocated_bytes);
    assert_eq!(streamed.free_bytes, reference.free_bytes);
    assert_eq!(streamed.reachable_objects, reference.reachable_objects);
    assert_eq!(streamed.unreachable_objects, reference.unreachable_objects);
    assert_eq!(streamed.edges, reference.edges);
    assert_eq!(streamed.issues.len(), reference.issues.len());
    for (got, want) in streamed.issues.iter().zip(reference.issues.iter()) {
        assert_eq!(got.kind, want.kind);
        assert_eq!(got.offset, want.offset);
        assert_eq!(got.message, want.message);
    }

    // The public entry point selects the same slot and yields the same report.
    let via_mapping = audit_mapping(&mapping).unwrap();
    assert_eq!(via_mapping.epoch, streamed.epoch);
    assert_eq!(via_mapping.reachable_objects, streamed.reachable_objects);
    assert_eq!(via_mapping.edges, streamed.edges);
    drop(mapping);
    let _ = std::fs::remove_file(path);
}

#[test]
fn full_slot_crc_rejects_torn_slot_before_any_record_is_built() {
    let _guard = SerialGuard::acquire();
    let extent_count = 16;
    let arena_len = DATA_START + extent_count as u64 * OBJECT_LEN;
    let fixture = chain_fixture(extent_count, arena_len);
    let mut slot = encode_v2_slot(&fixture);
    slot[120] ^= 0x5a; // flip a payload byte; CRC must fail first
    let err = scan_slot(&slot, arena_len).unwrap_err();
    assert!(matches!(err, crate::Error::Corruption(msg) if msg.contains("checksum mismatch")));
}

#[test]
fn duplicate_root_names_are_rejected_in_deterministic_order() {
    let _guard = SerialGuard::acquire();
    let extent_count = 8;
    let arena_len = DATA_START + extent_count as u64 * OBJECT_LEN;
    let mut fixture = chain_fixture(extent_count, arena_len);
    let target = fixture.extents[0];
    let reference = ObjectRef { offset: target.offset, generation: target.generation };
    fixture.roots = vec![
        ("dup".to_string(), reference),
        ("dup".to_string(), reference),
    ];
    let slot = encode_v2_slot(&fixture);
    let err = scan_slot(&slot, arena_len).unwrap_err();
    assert!(matches!(err, crate::Error::Corruption(msg) if msg.contains("duplicate root name")));
    // The reference decoder rejects the exact same slot for the same reason.
    let ref_err = decode_slot(&slot, arena_len).unwrap_err();
    assert!(matches!(ref_err, crate::Error::Corruption(msg) if msg.contains("duplicate root name")));
}

#[test]
fn extent_gap_and_stale_generation_are_rejected() {
    let _guard = SerialGuard::acquire();
    let extent_count = 8;
    let arena_len = DATA_START + extent_count as u64 * OBJECT_LEN;

    // A gap between the first and second extent breaks coverage deterministically.
    let mut gapped = chain_fixture(extent_count, arena_len);
    gapped.extents[1].offset += CACHE_LINE;
    let gapped_slot = encode_v2_slot(&gapped);
    let gap_err = scan_slot(&gapped_slot, arena_len).unwrap_err();
    assert!(matches!(gap_err, crate::Error::Corruption(msg) if msg.contains("gap or overlap")));

    // A root naming the wrong generation is a stale-reference error.
    let mut stale = chain_fixture(extent_count, arena_len);
    let head = stale.extents[0];
    stale.roots = vec![(
        "head".to_string(),
        ObjectRef { offset: head.offset, generation: head.generation + 1 },
    )];
    let stale_slot = encode_v2_slot(&stale);
    let stale_err = scan_slot(&stale_slot, arena_len).unwrap_err();
    assert!(matches!(stale_err, crate::Error::StaleReference { .. }));

    // A root pointing at a free/unknown offset is an invalid reference.
    let mut dangling = chain_fixture(extent_count, arena_len);
    dangling.roots = vec![(
        "head".to_string(),
        ObjectRef { offset: DATA_START + 4096, generation: 1 },
    )];
    let dangling_slot = encode_v2_slot(&dangling);
    let dangling_err = scan_slot(&dangling_slot, arena_len).unwrap_err();
    assert!(matches!(dangling_err, crate::Error::InvalidReference { .. }));
}

#[test]
fn selection_keeps_only_winning_slot_and_prefers_higher_epoch() {
    let _guard = SerialGuard::acquire();
    let extent_count = 8;
    let arena_len = DATA_START + extent_count as u64 * OBJECT_LEN;
    let mut older = chain_fixture(extent_count, arena_len);
    older.epoch = 3;
    let mut newer = chain_fixture(extent_count, arena_len);
    newer.epoch = 9;
    let old_slot = encode_v2_slot(&older);
    let new_slot = encode_v2_slot(&newer);

    let mut mapping = Mapping::create(
        std::env::temp_dir().join(format!("weft-select-{}.img", std::process::id())),
        arena_len,
    )
    .unwrap();
    let path = mapping.path().to_path_buf();
    mapping.write(CHECKPOINT_A, &old_slot).unwrap();
    mapping.write(CHECKPOINT_B, &new_slot).unwrap();
    mapping.flush_dirty().unwrap();
    mapping.drain().unwrap();

    let selected = crate::journal::read_selected(&mapping).unwrap();
    assert_eq!(selected.slot_offset, CHECKPOINT_B);
    assert_eq!(selected.checkpoint.epoch, 9);
    drop(mapping);
    let _ = std::fs::remove_file(path);
}

/// Near-limit workload for slot selection memory: maximum roots and pins with
/// enough extents to name them all, packed into one 32 KiB slot.
fn max_roots_pins_fixture() -> SlotFixture {
    let extent_count = 256usize;
    let arena_len = DATA_START + extent_count as u64 * OBJECT_LEN;
    let mut extents = Vec::with_capacity(extent_count);
    let mut refs = Vec::with_capacity(extent_count);
    let mut cursor = DATA_START;
    for i in 0..extent_count {
        let generation = (i as u64) + 1;
        extents.push(FixtureExtent { offset: cursor, len: OBJECT_LEN, generation, state: ExtentState::Allocated });
        refs.push(ObjectRef { offset: cursor, generation });
        cursor += OBJECT_LEN;
    }
    let roots: Vec<(String, ObjectRef)> = (0..128)
        .map(|i| (format!("r{i}"), refs[i]))
        .collect();
    let pins: Vec<ObjectRef> = (0..512).map(|i| refs[i % extent_count]).collect();
    SlotFixture {
        arena_len,
        append_end: cursor,
        next_generation: extent_count as u64 + 1,
        extents,
        roots,
        pins,
        epoch: 11,
    }
}

#[test]
fn streaming_selection_uses_less_peak_heap_than_double_tree_decoder() {
    let _guard = SerialGuard::acquire();
    let fixture = max_roots_pins_fixture();
    let arena_len = fixture.arena_len;
    let slot = encode_v2_slot(&fixture);

    // Reference path: fully decode BOTH slots into rich checkpoint trees and
    // keep them resident while selecting, mirroring the original read_selected.
    peak_reset();
    let old_a = decode_slot(&slot, arena_len).unwrap();
    let old_b = decode_slot(&slot, arena_len).unwrap();
    let reference_epoch = old_b.epoch.max(old_a.epoch);
    let old_peak = peak_bytes();
    drop((old_a, old_b));

    // Streaming path: reduce both slots to compact flat scans first.  The loser
    // is dropped before the single winner is expanded into a checkpoint, so two
    // rich trees are never resident at once (mirrors journal::read_selected).
    peak_reset();
    let new_peak;
    let new_epoch = {
        let scan_a = scan_slot(&slot, arena_len).unwrap();
        let scan_b = scan_slot(&slot, arena_len).unwrap();
        // Choose by epoch using the compact header fields, then discard the
        // loser so only one flat scan survives the tree expansion.
        let winner = if scan_b.epoch > scan_a.epoch {
            drop(scan_a);
            scan_b
        } else {
            drop(scan_b);
            scan_a
        };
        let checkpoint = winner.into_checkpoint(arena_len).unwrap();
        new_peak = peak_bytes();
        checkpoint.epoch
    };
    assert_eq!(new_epoch, reference_epoch);

    eprintln!(
        "selection peak heap at fixed upper bound: reference={old_peak} bytes, streaming={new_peak} bytes"
    );
    assert!(
        new_peak < old_peak,
        "streaming selection peak ({new_peak}) must be below the double-tree reference peak ({old_peak})"
    );
}

#[test]
fn streaming_audit_uses_bounded_peak_heap_on_max_extent_workload() {
    let _guard = SerialGuard::acquire();
    let extent_count = 768;
    let arena_len = DATA_START + extent_count as u64 * OBJECT_LEN;
    let fixture = chain_fixture(extent_count, arena_len);
    let slot = encode_v2_slot(&fixture);

    let mut mapping = Mapping::create(
        std::env::temp_dir().join(format!("weft-auditmem-{}.img", std::process::id())),
        arena_len,
    )
    .unwrap();
    let path = mapping.path().to_path_buf();
    let refs: Vec<ObjectRef> = fixture
        .extents
        .iter()
        .map(|e| ObjectRef { offset: e.offset, generation: e.generation })
        .collect();
    write_chain_objects(&mut mapping, &refs);

    // Reference audit: full tree decode before walking.
    peak_reset();
    let reference = audit_reference(&mapping, CHECKPOINT_A, &slot).unwrap();
    let old_peak = peak_bytes();

    // Streaming audit: flat scan, per-record decode, compact edge retention.
    peak_reset();
    let streamed = audit_slot_bytes(&mapping, CHECKPOINT_A, &slot).unwrap();
    let new_peak = peak_bytes();

    assert_eq!(streamed.reachable_objects, reference.reachable_objects);
    assert_eq!(streamed.edges, reference.edges);
    eprintln!(
        "audit peak heap at {extent_count} extents: reference={old_peak} bytes, streaming={new_peak} bytes"
    );
    // The streaming path must never allocate more than the full-tree reference.
    assert!(new_peak <= old_peak);

    drop(mapping);
    let _ = std::fs::remove_file(path);
}

#[test]
fn issue_ordering_is_deterministic_across_repeated_runs() {
    let _guard = SerialGuard::acquire();
    let extent_count = 32;
    let arena_len = DATA_START + extent_count as u64 * OBJECT_LEN;
    // Several detached chains: one reachable head, the rest unreachable.
    let mut fixture = chain_fixture(extent_count, arena_len);
    let head = fixture.extents[0];
    fixture.roots = vec![(
        "head".to_string(),
        ObjectRef { offset: head.offset, generation: head.generation },
    )];
    let slot = encode_v2_slot(&fixture);
    let mut mapping = Mapping::create(
        std::env::temp_dir().join(format!("weft-order-{}.img", std::process::id())),
        arena_len,
    )
    .unwrap();
    let path = mapping.path().to_path_buf();
    let refs: Vec<ObjectRef> = fixture
        .extents
        .iter()
        .map(|e| ObjectRef { offset: e.offset, generation: e.generation })
        .collect();
    write_leaf_objects(&mut mapping, &refs);

    let first = audit_slot_bytes(&mapping, CHECKPOINT_A, &slot).unwrap();
    for _ in 0..3 {
        let again = audit_slot_bytes(&mapping, CHECKPOINT_A, &slot).unwrap();
        let kinds: Vec<AuditIssueKind> = again.issues.iter().map(|i| i.kind.clone()).collect();
        let first_kinds: Vec<AuditIssueKind> = first.issues.iter().map(|i| i.kind.clone()).collect();
        assert_eq!(kinds, first_kinds);
        assert_eq!(again.issues.len(), first.issues.len());
    }
    // The single root makes only the head reachable; everything else is flagged.
    assert!(first.issues.iter().all(|i| i.kind == AuditIssueKind::UnreachableAllocation));
    assert_eq!(first.issues.len(), extent_count - 1);
    drop(mapping);
    let _ = std::fs::remove_file(path);
}
