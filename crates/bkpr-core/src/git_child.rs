//! Linux exec setup for Git metadata commands that take no input.

use std::{
    env,
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::{AsFd, AsRawFd, OwnedFd},
        unix::{net::UnixStream, process::CommandExt},
    },
    process::{self, Child, Command, Stdio},
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::Instant,
};

const MODE: &str = "--internal-git-exec";
static ENABLED: AtomicBool = AtomicBool::new(false);
static FALLBACK_REPORTED: AtomicBool = AtomicBool::new(false);

/// Enable re-execution of the daemon's running image for no-input Git commands.
pub fn configure() {
    ENABLED.store(true, Relaxed);
}

/// Enter the internal Git helper if requested, before starting daemon services.
pub fn exec_if_requested() {
    let mut args = env::args_os().skip(1);
    if args.next().as_deref() != Some(OsStr::new(MODE)) {
        return;
    }
    let input = io::stdin();
    match input.as_fd().try_clone_to_owned() {
        Ok(control) => {
            let error = exec(args).expect_err("exec does not return on success");
            let mut control = File::from(control);
            let _ = control.write_all(&errno(error));
        }
        Err(error) => {
            let bytes = errno(error);
            // Before replacing fd 0 it is still the parent's control socket.
            unsafe { libc::write(input.as_raw_fd(), bytes.as_ptr().cast(), bytes.len()) };
        }
    }
    process::exit(126);
}

fn errno(error: io::Error) -> [u8; 4] {
    error.raw_os_error().unwrap_or(libc::EIO).to_ne_bytes()
}

fn exec(mut args: impl Iterator<Item = OsString>) -> io::Result<()> {
    let parent = args
        .next()
        .and_then(|value| value.to_str()?.parse::<libc::pid_t>().ok())
        .filter(|&pid| pid > 0)
        .ok_or_else(|| io::Error::from_raw_os_error(libc::EINVAL))?;
    if unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::getppid() } != parent {
        return Err(io::Error::from_raw_os_error(libc::ESRCH));
    }
    let null = File::open("/dev/null")?;
    if unsafe { libc::dup2(null.as_raw_fd(), libc::STDIN_FILENO) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // The control socket is close-on-exec. Git receives the original input
    // policy and output pipes, with no status marker in either output stream.
    Err(Command::new("git").args(args).exec())
}

pub(crate) fn start(
    command: &Command,
    source: crate::spawn_telemetry::Source,
) -> Option<(Child, UnixStream)> {
    if !ENABLED.load(Relaxed) || command.get_program() != "git" {
        return None;
    }
    let (parent, child) = UnixStream::pair().inspect_err(report_fallback).ok()?;
    // The executing image can survive deletion or replacement of its path.
    // The new child still refers to that image when it begins this exec.
    let mut launcher = Command::new("/proc/self/exe");
    launcher
        .arg(MODE)
        .arg(process::id().to_string())
        .args(command.get_args())
        .process_group(0)
        .stdin(OwnedFd::from(child))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // The project's Git builder inherits the environment with explicit
    // overrides and removals. Apply them before entering the helper.
    for (name, value) in command.get_envs() {
        if let Some(value) = value {
            launcher.env(name, value);
        } else {
            launcher.env_remove(name);
        }
    }
    if let Some(directory) = command.get_current_dir() {
        launcher.current_dir(directory);
    }
    let child = crate::spawn_telemetry::measure(source, || launcher.spawn())
        .inspect_err(report_fallback)
        .ok()?;
    Some((child, parent))
}

fn report_fallback(error: &io::Error) {
    if !FALLBACK_REPORTED.swap(true, Relaxed) {
        let _ = writeln!(
            io::stderr(),
            "bkprd: Git helper could not start, using direct Git execution: {error}"
        );
    }
}

pub(crate) fn confirm_exec(mut status: UnixStream, deadline: Instant) -> io::Result<()> {
    let mut errno = [0; 4];
    let mut received = 0;
    while received < errno.len() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::from(io::ErrorKind::TimedOut));
        }
        status.set_read_timeout(Some(remaining))?;
        match status.read(&mut errno[received..]) {
            Ok(0) if received == 0 => return Ok(()),
            Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
            Ok(bytes) => received += bytes,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::from_raw_os_error(i32::from_ne_bytes(errno)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{os::unix::process::ExitStatusExt, time::Duration};

    #[test]
    fn a_helper_dying_before_writing_status_does_not_block_the_caller() {
        let (control, child) = UnixStream::pair().unwrap();
        let mut dead = Command::new("/bin/sh")
            .args(["-c", "kill -KILL $$"])
            .stdin(OwnedFd::from(child))
            .spawn()
            .unwrap();
        let confirmed = confirm_exec(control, Instant::now() + Duration::from_secs(3));
        if confirmed.is_err() {
            let _ = dead.kill();
        }
        assert_eq!(dead.wait().unwrap().signal(), Some(libc::SIGKILL));
        assert!(confirmed.is_ok(), "{confirmed:?}");
    }
}
