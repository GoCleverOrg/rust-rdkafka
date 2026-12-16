use std::io;
use std::path::Path;
use std::process::Command;

/// Copies the librdkafka source tree `from` into the directory `to` with `cp -a`, so file modes are kept and
/// `configure` and its helpers stay executable, but leaves out `.git`. In a git checkout of this crate (a
/// `[patch]` or git dependency) the librdkafka submodule has a `.git` whose pack files are read-only, and copying
/// them with their modes fails on some mounts ("cp: preserving permissions ... Permission denied"). The build
/// needs nothing from `.git`.
pub fn copy_source(from: &Path, to: &Path) -> io::Result<()> {
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        if entry.file_name() != ".git" {
            entries.push(entry.path());
        }
    }
    entries.sort();
    let status = Command::new("cp").arg("-a").args(&entries).arg(to).status()?;
    if status.success() {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "cp -a of {} into {} failed: {status}",
            from.display(),
            to.display()
        )))
    }
}
