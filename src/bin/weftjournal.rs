use std::env;
use std::path::PathBuf;
use weftjournal::{legacy, Store, StoreOptions};

fn usage() -> ! {
    eprintln!("usage:\n  weftjournal create <image> [bytes]\n  weftjournal put <image> <root> <text>\n  weftjournal get <image> <root>\n  weftjournal audit <image>\n  weftjournal reclaim <image>\n  weftjournal recover <image>\n  weftjournal make-v1 <image> <text>");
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
        "recover" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let mut store = Store::open(&path)?;
            let report = store.recover_retirements()?;
            println!(
                "epoch={} scanned_free_extents={} scrubbed_objects={} scrubbed_bytes={} preserved_in_flight={}",
                store.epoch(),
                report.scanned_free_extents,
                report.scrubbed.len(),
                report.scrubbed_bytes,
                report.preserved_in_flight.len(),
            );
        }
        "make-v1" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let text = args.next().unwrap_or_else(|| usage());
            let reference = legacy::create_v1_image(&path, 4 * 1024 * 1024, text.as_bytes())?;
            println!("created v1 legacy root {reference} at {}", path.display());
        }
        _ => usage(),
    }
    Ok(())
}

