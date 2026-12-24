use anyhow::{Context, Result, ensure};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher, event::ModifyKind};
use std::{
    env,
    fs::{self, OpenOptions},
    io::Read,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};
use url::Url;

pub(super) const FILE_NAME: &str = "resource-telemetry-endpoint";

pub(super) fn is_sandbox(root: &Path) -> bool {
    let Some(runtime) = env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from) else {
        return false;
    };
    root == runtime.join("state-home/bkpr")
        && fs::symlink_metadata(runtime.join(".sandbox-name"))
            .is_ok_and(|metadata| metadata.is_file())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Change {
    Reload,
    WatchLost,
}

fn relevant(root: &Path, path: &Path, event: Event) -> Option<Change> {
    if event.paths.iter().any(|entry| entry == root)
        && matches!(
            event.kind,
            EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_))
        )
    {
        return Some(Change::WatchLost);
    }
    (event.need_rescan()
        || (!matches!(event.kind, EventKind::Access(_))
            && (event.paths.is_empty() || event.paths.iter().any(|entry| entry == path))))
    .then_some(Change::Reload)
}

pub(super) fn watch(
    root: &Path,
    mut changed: impl FnMut(Change) + Send + 'static,
) -> notify::Result<RecommendedWatcher> {
    let directory = root.canonicalize().map_err(notify::Error::io)?;
    let observed = directory.clone();
    let path = directory.join(FILE_NAME);
    let mut watcher = notify::recommended_watcher(move |result: notify::Result<Event>| {
        let signal = match result {
            Ok(event) => relevant(&observed, &path, event),
            Err(_) => Some(Change::WatchLost),
        };
        if let Some(signal) = signal {
            changed(signal);
        }
    })?;
    watcher.watch(&directory, RecursiveMode::NonRecursive)?;
    Ok(watcher)
}

pub(super) fn read_endpoint(root: &Path) -> Result<Option<Url>> {
    let opened = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(root.join(FILE_NAME));
    let file = match opened {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("opening resource telemetry configuration"),
    };
    ensure!(
        file.metadata()?.is_file(),
        "{FILE_NAME} must be a regular file"
    );
    let mut config = String::new();
    file.take(1025).read_to_string(&mut config)?;
    ensure!(config.len() <= 1024, "{FILE_NAME} exceeds 1024 bytes");
    let endpoint =
        Url::parse(config.trim()).map_err(|_| anyhow::anyhow!("invalid OTLP base URL"))?;
    ensure!(
        endpoint.scheme() == "http"
            && endpoint.host_str().is_some()
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.query().is_none()
            && endpoint.fragment().is_none(),
        "{FILE_NAME} must contain a credential-free HTTP base URL"
    );
    Ok(Some(endpoint))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn only_a_bounded_regular_endpoint_file_can_enable_export() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let path = root.join(FILE_NAME);
        assert!(read_endpoint(root).unwrap().is_none());
        let target = root.join("elsewhere");
        fs::write(&target, b"http://localhost:14318\n").unwrap();
        symlink(&target, &path).unwrap();
        assert!(read_endpoint(root).is_err());
        fs::remove_file(&path).unwrap();
        fs::write(&path, "x".repeat(1025)).unwrap();
        assert!(read_endpoint(root).is_err());
        fs::rename(target, &path).unwrap();
        assert_eq!(
            read_endpoint(root).unwrap().unwrap().as_str(),
            "http://localhost:14318/"
        );
    }
}
