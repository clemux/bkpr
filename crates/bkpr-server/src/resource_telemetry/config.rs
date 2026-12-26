use anyhow::{Context, Result, ensure};
use std::{
    env,
    fs::{self, OpenOptions},
    io::Read,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};
use url::{Host, Url};

pub(super) const FILE_NAME: &str = "resource-telemetry-endpoint";
const CHANNEL_TRACING: &str = "channel-tracing";

pub(super) fn is_sandbox(root: &Path) -> bool {
    let Some(runtime) = env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from) else {
        return false;
    };
    root == runtime.join("state-home/bkpr")
        && fs::symlink_metadata(runtime.join(".sandbox-name"))
            .is_ok_and(|metadata| metadata.is_file())
}

fn read_setting(root: &Path, name: &str) -> Result<Option<String>> {
    let opened = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(root.join(name));
    let file = match opened {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("opening resource telemetry configuration"),
    };
    ensure!(file.metadata()?.is_file(), "{name} must be a regular file");
    let mut config = String::new();
    file.take(1025).read_to_string(&mut config)?;
    ensure!(config.len() <= 1024, "{name} exceeds 1024 bytes");
    Ok(Some(config))
}

pub(super) fn read_channel_tracing(root: &Path) -> Result<bool> {
    let setting = read_setting(root, CHANNEL_TRACING)?;
    match setting.as_deref().map(str::trim) {
        Some("on") => Ok(true),
        None | Some("off") => Ok(false),
        _ => anyhow::bail!("invalid channel tracing switch"),
    }
}

pub(super) fn read_endpoint(root: &Path) -> Result<Option<Url>> {
    let Some(config) = read_setting(root, FILE_NAME)? else {
        return Ok(None);
    };
    let endpoint =
        Url::parse(config.trim()).map_err(|_| anyhow::anyhow!("invalid OTLP base URL"))?;
    ensure!(
        endpoint.scheme() == "http"
            && endpoint.host().is_some_and(|host| match host {
                Host::Ipv4(address) => address.is_loopback(),
                Host::Ipv6(address) => address.is_loopback(),
                Host::Domain(_) => false,
            })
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
    fn channel_tracing_needs_its_own_explicit_opt_in() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let path = root.join(CHANNEL_TRACING);
        fs::write(root.join(FILE_NAME), "http://127.0.0.1:14318").unwrap();
        assert!(!read_channel_tracing(root).unwrap());
        fs::write(&path, "on\n").unwrap();
        assert!(read_channel_tracing(root).unwrap());
        fs::write(&path, "off\n").unwrap();
        assert!(!read_channel_tracing(root).unwrap());
        for invalid in ["", "ON", "on\noff", "true"] {
            fs::write(&path, invalid).unwrap();
            assert!(read_channel_tracing(root).is_err());
        }
        fs::remove_file(&path).unwrap();
        fs::write(root.join("elsewhere"), "on").unwrap();
        symlink("elsewhere", &path).unwrap();
        assert!(read_channel_tracing(root).is_err());
        assert!(read_endpoint(root).unwrap().is_some());
    }

    #[test]
    fn only_a_bounded_regular_endpoint_file_can_enable_export() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let path = root.join(FILE_NAME);
        assert!(read_endpoint(root).unwrap().is_none());
        let target = root.join("elsewhere");
        fs::write(&target, b"http://127.0.0.1:14318\n").unwrap();
        symlink(&target, &path).unwrap();
        assert!(read_endpoint(root).is_err());
        fs::remove_file(&path).unwrap();
        fs::write(&path, "x".repeat(1025)).unwrap();
        assert!(read_endpoint(root).is_err());
        fs::rename(target, &path).unwrap();
        assert_eq!(
            read_endpoint(root).unwrap().unwrap().as_str(),
            "http://127.0.0.1:14318/"
        );
    }

    #[test]
    fn accepts_loopback_ipv4_and_ipv6_but_never_dns_names_or_remote_addresses() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let path = root.join(FILE_NAME);
        for endpoint in ["http://127.0.0.1:14318", "http://[::1]:14318"] {
            fs::write(&path, endpoint).unwrap();
            assert_eq!(
                read_endpoint(root).unwrap().unwrap().as_str(),
                format!("{endpoint}/")
            );
        }
        for endpoint in [
            "http://localhost:14318",
            "http://10.0.0.1:14318",
            "http://[::2]:14318",
            "http://192.0.2.1:14318",
        ] {
            fs::write(&path, endpoint).unwrap();
            assert!(
                read_endpoint(root).is_err(),
                "accepted non-loopback endpoint {endpoint}"
            );
        }
    }
}
