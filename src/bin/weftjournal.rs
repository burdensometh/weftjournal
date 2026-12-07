use std::env;
use std::path::PathBuf;
use weftjournal::{legacy, Store, StoreOptions};

fn usage() -> ! {
    eprintln!("usage:\n  weftjournal create <image> [bytes]\n  weftjournal put <image> <root> <text>\n  weftjournal get <image> <root>\n  weftjournal audit <image>\n  weftjournal reclaim <image>\n  weftjournal scope <image> <name> <limit-bytes>\n  weftjournal scopes <image>\n  weftjournal put-scoped <image> <scope> <root> <text>\n  weftjournal move <image> <root> <scope>\n  weftjournal make-v1 <image> <text>");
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
            for credit in result.credited_scopes {
                let name = credit.scope_name.unwrap_or_else(|| "unscoped".to_string());
                println!("credited scope={name} bytes={} objects={} used_after={}", credit.bytes, credit.objects, credit.used_after);
            }
        }
        "scope" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let name = args.next().unwrap_or_else(|| usage());
            let limit_bytes = args.next().map(|v| v.parse::<u64>().unwrap_or_else(|_| usage())).unwrap_or_else(|| usage());
            let mut store = Store::open(&path)?;
            let record = store.define_scope(&name, limit_bytes)?;
            println!("scope {} id={} limit={}", record.name, record.id, record.limit_bytes);
        }
        "scopes" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let store = Store::open(&path)?;
            for usage in store.scope_usages()? {
                let name = usage.name.unwrap_or_else(|| "unscoped".to_string());
                let limit = usage.limit_bytes.map(|v| v.to_string()).unwrap_or_else(|| "-".to_string());
                let remaining = usage.remaining_bytes.map(|v| v.to_string()).unwrap_or_else(|| "-".to_string());
                println!("scope={name} id={} used={} objects={} limit={limit} remaining={remaining}", usage.id, usage.used_bytes, usage.object_count);
            }
        }
        "put-scoped" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let scope_name = args.next().unwrap_or_else(|| usage());
            let root = args.next().unwrap_or_else(|| usage());
            let text = args.next().unwrap_or_else(|| usage());
            let mut store = Store::open(&path)?;
            let scope = store.scope_id(&scope_name)?;
            let mut tx = store.begin()?;
            let reference = tx.allocate_in(scope, text.as_bytes(), &[])?;
            tx.set_root(&root, reference)?;
            let receipt = tx.commit()?;
            let charge = receipt.charged_scopes.iter().find(|c| c.reference == reference);
            match charge {
                Some(c) => println!("published {root}={reference} at epoch {} scope={} charged={} used={}/{}", receipt.committed_epoch, c.scope, c.bytes, c.used_after, c.limit_bytes.unwrap_or(0)),
                None => println!("published {root}={reference} at epoch {}", receipt.committed_epoch),
            }
        }
        "move" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| usage()));
            let root = args.next().unwrap_or_else(|| usage());
            let scope_name = args.next().unwrap_or_else(|| usage());
            let mut store = Store::open(&path)?;
            let reference = store.root(&root)?;
            let scope = store.scope_id(&scope_name)?;
            let (transfer, _) = store.move_to_scope(reference, scope)?;
            let from = transfer.from_name.unwrap_or_else(|| "unscoped".to_string());
            let to = transfer.to_name.unwrap_or_else(|| "unscoped".to_string());
            println!("moved {reference} bytes={} from={from} to={to} to_used={}", transfer.bytes, transfer.to_used_after);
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

