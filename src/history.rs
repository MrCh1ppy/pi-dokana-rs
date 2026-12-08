use anyhow::{anyhow, bail, ensure, Context, Result};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, DirBuilder, OpenOptions},
    io::{BufRead, BufReader, ErrorKind},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use crate::pi_messages::is_conversation_message;

pub(crate) fn create_private_dir(path: &Path) -> Result<()> {
    match DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => (),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => (),
        Err(e) => return Err(e).with_context(|| format!("create {}", path.display())),
    }
    check_private_dir(path)
}

fn check_private_dir(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path).with_context(|| format!("stat {}", path.display()))?;
    ensure!(
        meta.is_dir() && meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0,
        "{} is not a private directory owned by the daemon",
        path.display()
    );
    Ok(())
}

fn history_path(scope: &Path, key: &str, fresh: bool) -> Result<PathBuf> {
    ensure!(
        key.len() == 64 && key.bytes().all(|c| c.is_ascii_hexdigit()),
        "invalid session key"
    );
    ensure!(scope.is_absolute(), "session scope must be absolute");
    check_private_dir(scope)?;
    let nodes = scope.join("nodes");
    if fresh {
        create_private_dir(&nodes)?;
    } else {
        check_private_dir(&nodes)?;
    }
    Ok(nodes.join(format!("{key}.jsonl")))
}

/// Read-only validation for a session that must already exist. `scope` is the absolute daemon state directory.
/// Returns the SHA-256 digest of the validated file for comparison immediately before launch.
pub fn history_fingerprint(scope: &Path, key: &str, cwd: &Path) -> Result<String> {
    read_history(&history_path(scope, key, false)?, cwd).map(|(_, fingerprint)| fingerprint)
}

pub(crate) fn prepare_history(
    scope: &Path,
    key: &str,
    cwd: &Path,
    resume: bool,
    fingerprint: Option<&str>,
) -> Result<(PathBuf, Option<String>)> {
    let path = history_path(scope, key, !resume)?;
    if resume {
        let (id, actual) = read_history(&path, cwd)?;
        ensure!(
            fingerprint.is_none_or(|expected| expected == actual),
            "Pi session history changed before launch"
        );
        return Ok((path, Some(id)));
    }
    // Pi initializes an empty explicit session file. Reserve it exclusively; never open a
    // pre-existing path for a fresh task, not even a dangling symlink or an empty file.
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .with_context(|| format!("reserve new Pi history {}", path.display()))?;
    Ok((path, None))
}

fn read_history(path: &Path, cwd: &Path) -> Result<(String, String)> {
    read_history_inner(path, cwd).with_context(|| format!("invalid Pi history {}", path.display()))
}

fn read_history_inner(path: &Path, cwd: &Path) -> Result<(String, String)> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .context("open existing session file")?;
    let meta = file.metadata()?;
    ensure!(
        meta.is_file()
            && meta.nlink() == 1
            && meta.uid() == unsafe { libc::geteuid() }
            && meta.mode() & 0o022 == 0,
        "session must be an owned regular file without links"
    );

    let mut lines = BufReader::new(file);
    let mut line = Vec::new();
    let mut digest = Sha256::new();
    ensure!(
        lines.read_until(b'\n', &mut line)? > 0 && line.ends_with(b"\n"),
        "missing or incomplete Pi session header"
    );
    digest.update(&line);
    let header: Value = serde_json::from_slice(&line).context("invalid session header JSON")?;
    let id = text(&header["id"])
        .filter(|id| {
            id.as_bytes()[0].is_ascii_alphanumeric()
                && id.as_bytes()[id.len() - 1].is_ascii_alphanumeric()
                && id
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        })
        .context("invalid Pi session ID")?;
    // Only accept the worker's current format. Opening old formats lets Pi rewrite history.
    ensure!(
        header["type"] == "session"
            && header["version"].as_u64() == Some(3)
            && timestamp(&header["timestamp"]),
        "invalid Pi session header"
    );
    let cwd = cwd.canonicalize().context("resolve Pi working directory")?;
    ensure!(
        header["cwd"].as_str()
            == Some(
                cwd.to_str()
                    .context("Pi requires a UTF-8 working directory")?
            ),
        "Pi session cwd does not match the daemon"
    );

    let mut entries = HashMap::<String, bool>::new();
    let mut conversation = false;
    for n in 2.. {
        line.clear();
        if lines.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        ensure!(line.ends_with(b"\n"), "incomplete Pi entry on line {n}");
        digest.update(&line);
        let entry: Value =
            serde_json::from_slice(&line).with_context(|| format!("invalid JSON on line {n}"))?;
        let id = text(&entry["id"]).with_context(|| format!("missing entry ID on line {n}"))?;
        let parent_has_messages = match entry.get("parentId") {
            Some(Value::Null) => false,
            Some(Value::String(parent)) => *entries
                .get(parent)
                .with_context(|| format!("invalid parent on line {n}"))?,
            _ => bail!("missing or invalid parent on line {n}"),
        };
        let is_message = match entry["type"].as_str() {
            Some("message") => is_conversation_message(&entry["message"])
                .map_err(|error| anyhow!("{error} on line {n}"))?,
            Some(
                "model_change"
                | "thinking_level_change"
                | "usage"
                | "compaction"
                | "branch_summary"
                | "custom"
                | "custom_message"
                | "context_edit"
                | "label"
                | "session_info",
            ) => false,
            _ => bail!("unknown Pi entry on line {n}"),
        };
        ensure!(
            timestamp(&entry["timestamp"]),
            "invalid entry timestamp on line {n}"
        );
        conversation = parent_has_messages || is_message;
        ensure!(
            entries.insert(id.to_owned(), conversation).is_none(),
            "duplicate entry ID on line {n}"
        );
    }
    ensure!(
        conversation,
        "Pi session has no conversation on its active branch"
    );
    Ok((id.to_owned(), hex::encode(digest.finalize())))
}

fn text(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| !s.trim().is_empty())
}

fn timestamp(value: &Value) -> bool {
    value.as_str().is_some_and(|s| {
        s.len() == 24
            && s.bytes()
                .zip(b"0000-00-00T00:00:00.000Z")
                .all(|(byte, format)| {
                    if *format == b'0' {
                        byte.is_ascii_digit()
                    } else {
                        byte == *format
                    }
                })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pi_messages::user_message_fixture;
    use serde_json::json;
    use std::os::unix::fs::symlink;

    const KEY: &str = "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef";
    const TIME: &str = "2026-12-08T01:02:03.004Z";

    fn header(cwd: &Path) -> Value {
        json!({"type":"session","version":3,"id":"test-session","timestamp":TIME,"cwd":cwd})
    }

    fn entry(parent: Value) -> Value {
        json!({"type":"message","id":"first","parentId":parent,"timestamp":TIME,
            "message":user_message_fixture()})
    }

    fn scope() -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let scope = temp.path().canonicalize().unwrap().join("scope");
        create_private_dir(&scope).unwrap();
        (temp, scope)
    }

    #[test]
    fn validates_existing_pi_history_without_rewriting_it() {
        let (temp, scope) = scope();
        let cwd = temp.path().canonicalize().unwrap();
        assert!(prepare_history(&scope, KEY, &cwd, true, None).is_err());
        assert!(!scope.join("nodes").exists());
        let (path, _) = prepare_history(&scope, KEY, &cwd, false, None).unwrap();
        assert_eq!(path, scope.join("nodes").join(format!("{KEY}.jsonl")));
        assert_eq!(path.metadata().unwrap().mode() & 0o777, 0o600);
        let body = format!("{}\n{}\n", header(&cwd), entry(Value::Null));
        fs::write(&path, &body).unwrap();
        let fingerprint = history_fingerprint(&scope, KEY, &cwd).unwrap();
        let (_, id) = prepare_history(&scope, KEY, &cwd, true, Some(&fingerprint)).unwrap();
        assert_eq!(id.as_deref(), Some("test-session"));
        assert!(prepare_history(&scope, KEY, &cwd, false, None).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), body);
        fs::write(&path, body.replace("test\"", "different\"")).unwrap();
        assert!(prepare_history(&scope, KEY, &cwd, true, Some(&fingerprint)).is_err());
    }

    #[test]
    fn rejects_wrong_scope_links_missing_and_corrupt_history() {
        let (temp, scope) = scope();
        let cwd = temp.path().canonicalize().unwrap();
        assert!(prepare_history(&scope, "../escape", &cwd, false, None).is_err());
        symlink(&cwd, scope.join("nodes")).unwrap();
        assert!(prepare_history(&scope, KEY, &cwd, false, None).is_err());
        fs::remove_file(scope.join("nodes")).unwrap();
        let (path, _) = prepare_history(&scope, KEY, &cwd, false, None).unwrap();
        let good_header = header(&cwd);
        let good_entry = entry(Value::Null);
        for bad in [
            String::new(),
            format!("{good_header}\n"),
            format!("{{}}\n{good_entry}\n"),
            format!("{}\n{good_entry}\n", header(&scope)),
            format!("{good_header}\n{{broken\n"),
            format!("{good_header}\n{good_entry}"),
            format!("{good_header}\n{}\n", entry(json!("missing"))),
        ] {
            fs::write(&path, bad).unwrap();
            assert!(history_fingerprint(&scope, KEY, &cwd).is_err());
        }
        fs::remove_file(&path).unwrap();
        assert!(history_fingerprint(&scope, KEY, &cwd).is_err());
        let other = cwd.join("unrelated.jsonl");
        symlink(&other, &path).unwrap();
        assert!(prepare_history(&scope, KEY, &cwd, false, None).is_err());
        assert!(!other.exists());
        let body = format!("{good_header}\n{good_entry}\n");
        fs::write(&other, &body).unwrap();
        assert!(history_fingerprint(&scope, KEY, &cwd).is_err());
        fs::remove_file(&path).unwrap();
        fs::hard_link(&other, &path).unwrap();
        assert!(history_fingerprint(&scope, KEY, &cwd).is_err());
        assert_eq!(fs::read_to_string(other).unwrap(), body);
    }
}
