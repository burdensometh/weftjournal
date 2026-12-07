use std::env;
use std::path::PathBuf;
use weftjournal::{parse_text_request, legacy, Store, StoreOptions};

fn usage() -> ! {
    eprintln!("usage:\n  weftjournal create <image> [bytes]\n  weftjournal put <image> <root> <text>\n  weftjournal get <image> <root>\n  weftjournal audit <image>\n  weftjournal reclaim <image>\n  weftjournal make-v1 <image> <text>\n  weftjournal import-batch <image> <batch-file>");
    std::process::exit(2)
}

fn main() {
    if let Err(err) = run() {
        eprintln!("weftjournal: {err}");
        std::process::exit(1);
    }
}

fn run() -> weftjournal::Result<()> {
    let mut args = env::args().skip(1);
    let Some(command) = args.next() else { usage() };
    match command.as_str() {
        "create" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let arena_len = args.next().map(|v| v.parse::<u64>().unwrap_or_else(|_| usage())).unwrap_or(4 * 1024 * 1024);
            Store::create(&path, StoreOptions { arena_len })?;
            println!("created {} bytes at {}", arena_len, path.display());
        }
        "put" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let root = args.next().unwrap_or_else(|| usage());
            let text = args.next().unwrap_or_else(|| usage());
            let mut store = Store::open(&path)?;
            let (reference, receipt) = store.put_and_publish(&root, text.as_bytes(), &[])?;
            println!("published {root}={reference} at epoch {}", receipt.committed_epoch);
        }
        "get" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let root = args.next().unwrap_or_else(|| usage());
            let store = Store::open(&path)?;
            let object = store.get_root(&root)?;
            println!("{}", String::from_utf8_lossy(&object.payload));
        }
        "audit" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let store = Store::open(&path)?;
            let report = store.audit()?;
            println!("epoch={} format={} allocated={} reachable={} unreachable={} hard_errors={}", report.epoch, report.format_version, report.allocated_objects, report.reachable_objects.len(), report.unreachable_objects.len(), report.hard_error_count());
            for issue in report.issues { println!("{:?}: {}", issue.kind, issue.message); }
        }
        "reclaim" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let mut store = Store::open(&path)?;
            let plan = store.plan_reclaim()?;
            let result = store.apply_reclaim(plan)?;
            println!("epoch={} reclaimed_objects={} reclaimed_bytes={}", result.committed_epoch, result.reclaimed.len(), result.reclaimed_bytes);
        }
        "make-v1" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let text = args.next().unwrap_or_else(|| usage());
            let reference = legacy::create_v1_image(&path, 4 * 1024 * 1024, text.as_bytes())?;
            println!("created v1 legacy root {reference} at {}", path.display());
        }
        "import-batch" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let batch_file = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let text = std::fs::read_to_string(&batch_file)?;
            let request = parse_text_request(&text)?;
            let batch_id = request.batch_id.clone();
            let mut store = Store::open(&path)?;
            let report = store.import_batch(request)?;
            println!(
                "batch {batch_id} {} epoch={} entries={} roots={} unreachable={:?} external={} lines={}",
                if report.replayed { "replayed" } else { "published" },
                report.epoch,
                report.entry_count,
                report.roots.len(),
                report.unreachable_sequences,
                report.external_references.len(),
                report.persisted_object_lines,
            );
            for root in &report.roots {
                println!("  root {:?} -> {}", root.name, root.reference);
            }
            for seq in &report.unreachable_sequences {
                if let Some(reference) = report.sequences.get(seq) {
                    println!("  unreachable seq={seq} ref={reference}");
                }
            }
            for external in &report.external_refs {
                println!("  external {} len={} owners={:?}", external.reference, external.extent_len, external.referenced_by);
            }
        }
        _ => usage(),
    }
    Ok(())
}

