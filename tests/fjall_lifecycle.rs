//! Full dual-mode lifecycle: init → record → shutdown → reopen.
//!
//! Own binary: `init`/`shutdown` are process-global.

#![cfg(feature = "fjall-backend")]

use tonggeret::{Config, FjallConfig, storage::decode_key};

#[test]
fn recorded_samples_survive_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = FjallConfig::new(dir.path().join("fjall"));
    tonggeret::init(Config::default_light().with_fjall(cfg)).unwrap();
    for _ in 0..100 {
        tonggeret::counter!("lifecycle_total", 1.0, route = "/");
    }
    tonggeret::shutdown().unwrap();
    tonggeret::counter!("lifecycle_total", 1.0, route = "/"); // no-op now

    let handle = tonggeret::handle().unwrap();
    assert!(handle.has_fjall());
    assert_eq!(handle.dropped_count(), 0);
    // The global handle keeps the keyspace open, so read a copy of the files.
    let copy = tempfile::tempdir().unwrap();
    copy_dir(&dir.path().join("fjall"), &copy.path().join("fjall"));
    let reopened =
        tonggeret::storage::open_handles(&FjallConfig::new(copy.path().join("fjall"))).unwrap();
    let names: Vec<String> = reopened
        .partition
        .iter()
        .map(|kv| decode_key(&kv.unwrap().0).unwrap().1)
        .collect();
    assert_eq!(names, vec!["lifecycle_total"; 100]);
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
