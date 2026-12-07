# WeftJournal

WeftJournal is a Rust library and small demonstration program for a persistent byte-address space. It allocates aligned object records, connects them with `(offset, generation)` references, publishes named roots through a double-buffered checkpoint, reopens an image after injected partial persistence, and reclaims unreachable records without reviving stale references.

The backend is an ordinary local file. Writes first change a volatile image. Cache-line flushes copy 64-byte lines into the file, and drains call a durability barrier. Tests can stop after any line or before or after a barrier, so crash cases use real partially written images and the same reopen path as normal operation.

## Scoped quotas

A **scope** is a durable, non-borrowable byte budget for one business range.
Bytes are charged to a scope when an object is allocated into it, so a caller
can split a large object from the legacy root into its own reservation without
giving that reservation to anyone else.

```rust
let mut store = Store::open("arena.img")?;
store.define_scope("orders", 4096)?;
let orders = store.scope_id("orders")?;
let mut tx = store.begin()?;
let obj = tx.allocate_in(orders, b"order", &[])?;
tx.set_root("orders.head", obj)?;
let receipt = tx.commit()?;
// receipt.charged_scopes explains the exact extent charged to each scope.
# Ok::<(), weftjournal::Error>(())
```

Guarantees the accounting keeps:

- **Isolation.** `allocate_in` checks only the target scope's remaining budget
  before any mutation. An exhausted scope returns [`Error::QuotaExceeded`] even
  when sibling scopes or the physical arena still have room; a refused
  allocation consumes neither a generation nor a byte.
- **Single ownership.** Every extent records its owning scope. A shared object
  reached through several graphs is charged exactly once, and
  `Store::object_scope` reports the owner.
- **Explainability.** `CommitReceipt::charged_scopes` lists, per created object,
  the scope, the aligned byte extent, usage before/after, and the limit;
  `ScopeUsage` reports live usage per scope. Reclaim returns `credited_scopes`
  naming which scope was credited for which bytes.
- **Crash safety.** Usage is *derived* from the durable extent map rather than
  kept in a mutable counter. Aborted transactions, interrupted commits, and
  reopen therefore cannot lose quota or credit released bytes twice: the
  reopened checkpoint shows exactly the old or exactly the new charge, never
  both.
- **Migration.** V1 images carry no scope table; they open and migrate with all
  pre-existing extents unscoped (`id 0`).

`weftjournal scope <image> <name> <bytes>`, `weftjournal scopes`, and
`weftjournal put-scoped` demonstrate the same behaviour from the CLI.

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

