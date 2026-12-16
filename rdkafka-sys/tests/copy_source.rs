//! The build copies the librdkafka tree without its `.git`, keeping every other file's mode.

#![cfg(unix)]

#[path = "../copy_source.rs"]
mod copy_source;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

fn fresh(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rdkafka-sys-{name}-{}", std::process::id()));
    if dir.exists() {
        fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn write(path: &Path, text: &str, mode: u32) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

/// A librdkafka checkout as a git submodule leaves it: an executable `configure`, sources, and a `.git` with a
/// read-only pack and an object nobody may read, which a copy of `.git` cannot take.
#[test]
fn the_source_is_copied_with_its_modes_and_without_git() {
    let from = fresh("from");
    let to = fresh("to");
    write(&from.join("configure"), "#!/bin/sh\n", 0o755);
    write(&from.join("mklove/modules/configure.base"), "x\n", 0o644);
    write(&from.join("src/rdkafka.c"), "int x;\n", 0o644);
    write(&from.join(".git/objects/pack/pack-1.pack"), "pack\n", 0o444);
    write(&from.join(".git/objects/pack/locked"), "locked\n", 0o000);

    copy_source::copy_source(&from, &to).unwrap();

    assert!(!to.join(".git").exists(), ".git was copied");
    let configure = fs::metadata(to.join("configure")).unwrap().permissions().mode();
    assert_eq!(configure & 0o777, 0o755, "configure lost its mode");
    assert_eq!(fs::read_to_string(to.join("src/rdkafka.c")).unwrap(), "int x;\n");
    assert!(to.join("mklove/modules/configure.base").exists());

    fs::set_permissions(
        from.join(".git/objects/pack/locked"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    fs::remove_dir_all(&from).unwrap();
    fs::remove_dir_all(&to).unwrap();
}
