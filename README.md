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

## Epoch-pinned read views

`Store::read_view()` returns an owned `ReadView` fixed to the checkpoint epoch
current at call time. The view freezes that epoch's root map and allocation
table, so every root and every child it reads belongs to the same epoch;
commits made afterwards (by this store or by another process opening the same
file) only advance newer epochs and never change what the view sees. Roots
added later are visible only through a newer view.

```rust
use weftjournal::{Store, StoreOptions, Error};

let mut store = Store::create("arena.img", StoreOptions::default())?;
let (old, _) = store.put_and_publish("main", b"old", &[])?;
let view = store.read_view()?;          // pinned at the epoch publishing `old`

store.put_and_publish("main", b"new", &[])?;   // another commit (or process)
store.put_and_publish("extra", b"later", &[])?;

assert_eq!(view.epoch(), 1);
assert_eq!(view.root("main")?, old);
assert_eq!(view.get_root("main")?.payload, b"old");  // unchanged original bytes
assert!(view.root("extra").is_err());                // later roots belong to new views

let fresh = store.read_view()?;
assert_eq!(fresh.epoch(), 3);
assert_eq!(fresh.get_root("extra")?.payload, b"later");

view.close()?;                          // releases only this view's reader lease
# Ok::<(), weftjournal::Error>(())
```

While a view is open it holds an ephemeral reader lease: reclaim planning
treats the pinned epoch's identities as reachable seeds, so cooperative
reclamation cannot overwrite objects the view may still name. The lease is
process-local and never persisted; closing or dropping the view removes it
without touching other views, and once all views of an old epoch are gone the
old generation is reclaimable again.

If an uncooperative writer (another process) replaces the root and reclaims or
reuses the pinned identity while the view is open, the read fails with
`Error::ViewInvalidated` carrying a `ViewInvalidation` report that names the
exact failed `(offset, generation)`, the view epoch/id, and the root name when
the read went through one. `ReadView::check_graph()` scans the whole pinned
graph and collects every dead identity. Reading a closed view returns
`Error::ViewClosed`. `ReadView::open("arena.img")` creates a standalone view
without an owning store handle.

WeftJournal is an experimental storage component. It makes its persistence model observable and testable, but it does not claim that a regular file reproduces every CPU, filesystem, or NVRAM failure mode.

