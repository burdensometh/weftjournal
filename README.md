# WeftJournal

WeftJournal is a Rust library and small demonstration program for a persistent byte-address space. It allocates aligned object records, connects them with `(offset, generation)` references, publishes named roots through a double-buffered checkpoint, reopens an image after injected partial persistence, and reclaims unreachable records without reviving stale references.

The backend is an ordinary local file. Writes first change a volatile image. Cache-line flushes copy 64-byte lines into the file, and drains call a durability barrier. Tests can stop after any line or before or after a barrier, so crash cases use real partially written images and the same reopen path as normal operation.

## Layout

- `src/mapping/` owns the file image, dirty lines, flushes, drains, and fault schedule.
- `src/allocator/` owns aligned allocated/free extents and nonzero generations.
- `src/object/` encodes checksummed object headers, child references, and payloads.
- `src/journal/` encodes two 32 KiB checkpoint slots and selects the newest complete epoch.
- `src/migration/` validates an offset parent→child mapping and promotes it into v2 `(offset, generation)` edges.
- `src/reclaim/` marks from named roots and durable pins, then produces an epoch-bound plan.
- `src/proof/` independently decodes persisted bytes and rebuilds the graph for audit.

The two checkpoint slots occupy bytes `0..65536`; object storage starts at byte `65536`. A commit persists all newly allocated object lines and drains them before it writes the inactive checkpoint slot. Reopen accepts a slot only when its full-slot CRC and internal allocation contracts are valid.

## Quick run

```text
cargo test
cargo run -- create /tmp/weft.img
cargo run -- put /tmp/weft.img greeting hello
cargo run -- get /tmp/weft.img greeting
cargo run -- audit /tmp/weft.img
```

`make-v1` uses the real legacy writer. Opening that image exposes its single root as `legacy`; the next migration or commit writes v2 metadata while retaining the original object reference.

## Promoting a v1 offset mapping to v2 edges

A v1 file's objects store only payloads: the parent/child relationships exist only in the caller's knowledge. Along with the upgrade you supply a mapping of parent object offsets to child object offsets; the migration resolves every offset to the current allocation's generation and rewrites each mapped parent record in place at its original `(offset, generation)` identity, embedding v2 generational references.

```rust
use weftjournal::{legacy, EdgeMapping, Store};

// Fixture: root is payloads[0]; the remaining payloads are the other v1 objects.
let refs = legacy::create_v1_graph("legacy.img", 4 * 1024 * 1024,
    &[&b"root"[..], &b"leaf-a"[..], &b"leaf-b"[..]])?;

let mut store = Store::open("legacy.img")?;
let mapping = EdgeMapping::from_edges(&[
    (refs[0].offset, refs[1].offset), // root -> leaf-a
    (refs[0].offset, refs[2].offset), // root -> leaf-b
]);
let receipt = store.migrate_with_edges(&mapping)?;
assert_eq!(receipt.committed_epoch, 2);
// The legacy root is still the exact reference returned by the v1 writer.
assert_eq!(store.root("legacy")?, refs[0]);
# Ok::<(), weftjournal::Error>(())
```

`EdgeMapping` also accepts canonical `BTreeMap<u64, Vec<u64>>` values, raw `(u64, Vec<u64>)` rows, and the text format read by the CLI (`parent child...` per line, with `:` and `,` separators and `#` comments):

```text
# parent-offset: child-offsets
65536: 65664, 65792
```

The upgrade contract:

* **All edges must match existing objects.** Every parent and child offset must name an allocated extent; otherwise the upgrade is rejected with `InvalidReference` before any byte is written.
* **Duplicate conflicts reject the whole upgrade.** A parent offset declared in two rows, or a repeated child offset in one row, returns `MigrationConflict`; the v1 image and its checkpoint are left untouched.
* **The old root stays readable at its original offset.** Mapped records keep their offset and generation; slot A (the v1 checkpoint) is never overwritten — the v2 checkpoint is published to the inactive slot B.
* **The complete new graph is persisted before reclaim is armed.** Rewritten object lines (plus a checksummed pre-image journal in the free tail) reach the durability barrier before the v2 checkpoint is written last. Only after that commit does `plan_reclaim` traverse the promoted edges; unmapped objects remain reclaimable exactly as before.
* **Interruption is retryable with the original mapping.** A crash during line flushes leaves a checksummed pre-image journal; reopening and calling `migrate_with_edges` with the same mapping restores/repairs and completes. A crash after the checkpoint barrier is observed as an already-v2 image and the retry verifies the promoted graph idempotently.

The same flow is available on the command line:

```text
cargo run -- make-v1-graph /tmp/legacy.img root-text leaf-a leaf-b
# write the printed parent/child offset lines to /tmp/map.txt
cargo run -- migrate /tmp/legacy.img /tmp/map.txt
cargo run -- audit /tmp/legacy.img
```

## API sketch

```rust
use weftjournal::{Store, StoreOptions};

let mut store = Store::create("arena.img", StoreOptions::default())?;
let mut tx = store.begin()?;
let leaf = tx.allocate(b"leaf", &[])?;
let parent = tx.allocate(b"parent", &[leaf])?;
tx.set_root("main", parent)?;
tx.commit()?;

let reopened = Store::open("arena.img")?;
assert_eq!(reopened.get_root("main")?.payload, b"parent");
# Ok::<(), weftjournal::Error>(())
```

WeftJournal is an experimental storage component. It makes its persistence model observable and testable, but it does not claim that a regular file reproduces every CPU, filesystem, or NVRAM failure mode.

