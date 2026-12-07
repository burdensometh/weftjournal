# WeftJournal

WeftJournal is a Rust library and small demonstration program for a persistent byte-address space. It allocates aligned object records, connects them with `(offset, generation)` references, publishes named roots through a double-buffered checkpoint, reopens an image after injected partial persistence, and reclaims unreachable records without reviving stale references.

The backend is an ordinary local file. Writes first change a volatile image. Cache-line flushes copy 64-byte lines into the file, and drains call a durability barrier. Tests can stop after any line or before or after a barrier, so crash cases use real partially written images and the same reopen path as normal operation.

## Layout

- `src/mapping/` owns the file image, dirty lines, flushes, drains, and fault schedule.
- `src/allocator/` owns aligned allocated/free extents and nonzero generations.
- `src/object/` encodes checksummed object headers, child references, and payloads.
- `src/journal/` encodes two 32 KiB checkpoint slots and selects the newest complete epoch.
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

## Batch imports

`Store::import_batch` atomically imports a whole batch of objects whose edges use
batch-local sequence numbers. A parent may reference a child that appears later
in the list: every entry carries a unique `seq`, and `BatchRef::Seq(seq)` is
resolved through the batch's own `seq -> ObjectRef` map after all extents are
allocated. `BatchRef::External(ObjectRef)` wires an edge to an object already
in the store ("old reference").

```rust
use weftjournal::{BatchEntry, BatchRef, BatchRequest, BatchRoot, Store, StoreOptions};

let mut store = Store::create("batch.img", StoreOptions::default())?;
let request = BatchRequest::new("batch-2026-12-07-01")
    // Parent is listed first and references seq 20, the child listed later.
    .with_entry(BatchEntry::new(10, b"parent", vec![BatchRef::Seq(20)]))
    .with_entry(BatchEntry::new(20, b"child", vec![]))
    .with_root(BatchRoot::new("main", 10));

let report = store.import_batch(request)?;
assert!(!report.replayed);
assert_eq!(report.unreachable_sequences, vec![]);      // entries not rooted from the batch roots
assert!(report.external_refs.is_empty());             // distinct old refs wired in
let parent = report.sequences[&10];
let child = report.sequences[&20];
assert_eq!(store.get_root("main")?.children, vec![child]);
# Ok::<(), weftjournal::Error>(())
```

The contract enforced by the implementation:

- **Unique sequence interpretation.** Duplicate `seq` values, edges or roots
  naming a missing `seq`, and duplicate root names inside one batch are rejected
  before any allocation or write.
- **Two separate reports.** `BatchImportReport.unreachable_sequences` lists
  batch entries not reachable from the batch's declared roots via local edges
  (they are still imported and later appear as reclaimable allocations);
  `BatchImportReport.external_refs` lists every distinct external old reference
  with its verified extent length and the sequences that own it.
- **Old refs must still be the original generation and complete.** Each external
  `(offset, generation)` is checked against the current allocation table (exact
  generation; a reused offset with a new generation is
  `Error::StaleReference`) and the object record is fully decoded with valid
  header/body checksums. A stale or incomplete old ref rejects the whole batch.
- **All-or-nothing visibility.** Structural/validation failures happen before
  mutation and roll the transaction's volatile writes back; persistence
  failures poison the store exactly like a normal commit, and reopen selects
  the newest complete checkpoint. In every failure case none of the batch's new
  roots are visible.
- **Exactly-once retry.** Each request has a client `batch_id`; the committed
  batch ledger is persisted inside the checkpoint extension. Re-submitting the
  same id with the same content returns the original report with
  `replayed == true` (no new epoch, no duplicate objects), in-process and after
  reopen — including when the first attempt's checkpoint became durable just
  as an injected crash was reported. Reusing an id with different content is
  `Error::BatchIdConflict`.

The same operation is available through `Transaction::import_batch` (stage
only; commit the transaction to publish) and through the vocabulary variant
`Store::import(ImportRequest { items, roots, .. })`.

The CLI drives the same path from a line-oriented batch file:

```text
weftjournal import-batch batch.img batch.txt
```

```text
id batch-2026-12-07-01
entry 10 706172656e74
entry 20 6368696c64
local 10 20
external 10 65536 1
root 10 main
```

`entry <seq> [hex-payload]`, `local <owner> <target>`,
`external <owner> <offset> <generation>`, and `root <seq> <name>` (the
name-first order `root <name> <seq>` is also accepted). Re-running the command
prints `replayed` and does not advance the epoch.

