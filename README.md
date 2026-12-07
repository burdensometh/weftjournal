# WeftJournal

WeftJournal is a Rust library and small demonstration program for a persistent byte-address space. It allocates aligned object records, connects them with `(offset, generation)` references, publishes named roots through a double-buffered checkpoint, reopens an image after injected partial persistence, and reclaims unreachable records without reviving stale references.

The backend is an ordinary local file. Writes first change a volatile image. Cache-line flushes copy 64-byte lines into the file, and drains call a durability barrier. Tests can stop after any line or before or after a barrier, so crash cases use real partially written images and the same reopen path as normal operation.

## Layout

- `src/mapping/` owns the file image, dirty lines, flushes, drains, and fault schedule.
- `src/allocator/` owns aligned allocated/free extents and nonzero generations.
- `src/object/` encodes checksummed object headers, child references, and payloads.
- `src/journal/` encodes two 32 KiB checkpoint slots and selects the newest complete epoch.
- `src/reclaim/` marks from named roots and durable pins, then produces an epoch-bound plan.
- `src/recovery/` performs the recoverable retirement sweep that resumes after any crash.
- `src/proof/` independently decodes persisted bytes and rebuilds the graph for audit.

The two checkpoint slots occupy bytes `0..65536`; object storage starts at byte `65536`. A commit persists all newly allocated object lines and drains them before it writes the inactive checkpoint slot. Reopen accepts a slot only when its full-slot CRC and internal allocation contracts are valid.

## Recoverable retirement

Reclaim never erases an object before the free table is durable. The sequence is split at the checkpoint commit boundary, so every address always has an explainable owner:

1. **Commit the free table first.** `apply_reclaim` marks the unreachable extents free in a new checkpoint and publishes it through the double-buffered slot. Every retired object header is still intact on disk. A stop at any point before this slot is durable simply reopens the previous checkpoint: the extents remain allocated at their original generations and the old graph stays fully readable, so retirement can be retried against the same epoch.
2. **Scrub stale headers afterward.** Once the free table is committed, headers left inside *free* extents are zeroed. This is a cleanup of obsolete records, not a state transition. `Store::open` runs the same idempotent sweep automatically, so a stop mid-scrub is resumed on the next reopen; an explicit `recover_retirements` (or the `recover` CLI command) re-runs it without reopening.

The sweep only erases a header that still parses (magic and header checksum verify), whose recorded offset matches the free extent start and whose record fits inside that extent, and whose generation is older than the checkpoint's persisted `next_generation`. A freshly allocated object — even one whose data lines reached disk before its checkpoint — uses a generation at or above `next_generation`, so it is reported as in-flight and preserved. Repeated recovery therefore cannot erase a new object that recycled a retired address, and reuse always hands out a strictly higher generation (enforced both by the monotonic generation counter in every checkpoint and an in-memory per-offset check in the allocator). The independent audit only traverses extents the committed table marks allocated, so it never revives a stale header from free space.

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

