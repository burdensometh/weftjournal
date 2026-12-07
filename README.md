# WeftJournal

WeftJournal is a Rust library and small demonstration program for a persistent byte-address space. It allocates aligned object records, connects them with `(offset, generation)` references, publishes named roots through a double-buffered checkpoint, reopens an image after injected partial persistence, and reclaims unreachable records without reviving stale references.

The backend is an ordinary local file. Writes first change a volatile image. Cache-line flushes copy 64-byte lines into the file, and drains call a durability barrier. Tests can stop after any line or before or after a barrier, so crash cases use real partially written images and the same reopen path as normal operation.

## Layout

- `src/mapping/` owns the file image, dirty lines, flushes, drains, and fault schedule.
- `src/allocator/` owns aligned allocated/free extents and nonzero generations.
- `src/object/` encodes checksummed object headers, child references, and payloads.
- `src/journal/` encodes two 32 KiB checkpoint slots and selects the newest complete epoch.
- `src/reclaim/` marks from named roots and durable pins, then produces an epoch-bound plan.
- `src/proof/` independently streams the persisted checkpoint record by record and rebuilds reachability for audit, without materializing two full checkpoint trees.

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

