//! Tells a local relay which Claude turn a traced wake went into.
//!
//! An interactive Claude starts a trace of its own for every turn and ignores one given to it.
//! Its prompt hook does get the turn's trace, so the hook pairs it with the wake's. The relay
//! that Claude's spans pass through can then put the turn under the wake. The relay also takes
//! the secrets out of those spans, so the hook gives it the one that Bkpr made: the launch's
//! capture token, which a command can print. Everything here is best effort: no wake or prompt
//! waits for the relay or fails because of it.
use bkpr_protocol::wire::Traceparent;
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::{
        fs::{FileTypeExt, MetadataExt},
        net::UnixDatagram,
    },
    path::{Path, PathBuf},
};

/// Names the relay's datagram socket. Without it nothing is kept or sent.
const RELAY: &str = "BKPR_TRACE_RELAY";
const OFFERED: &str = "wake-trace";
/// The trace of the turn whose prompt was submitted last.
const TURN: &str = "turn-trace";

/// Keep the trace of the wake about to be offered; only one is offered at a time.
pub(super) fn offered(directory: &Path, batch: &str, traceparent: Option<&str>) {
    if std::env::var_os(RELAY).is_some() {
        keep(directory, batch, traceparent);
    }
}

fn keep(directory: &Path, batch: &str, traceparent: Option<&str>) {
    let _ = match traceparent {
        Some(trace) => super::claude_wake::publish(
            directory,
            OFFERED,
            &json!({"batch":batch, "trace":trace}).to_string(),
        )
        .is_ok(),
        None => fs::remove_file(directory.join(OFFERED)).is_ok(),
    };
}

/// Pair the submitted wake's trace with the turn that took it. A wake can also join a turn that
/// is already under way, whose trace then belongs to what started it.
pub(super) fn submitted(hook: &Value) {
    let Some(relay) = std::env::var_os(RELAY).map(PathBuf::from) else {
        return;
    };
    if let Ok(token) = std::env::var("BKPR_CAPTURE_TOKEN") {
        tell(&relay, &json!({"secret":token}));
    }
    if let (Ok(turn), Ok(directory)) = (
        std::env::var("TRACEPARENT"),
        super::claude_inbox::directory(),
    ) {
        took(&relay, &directory, hook, &turn);
    }
}

/// Keep which turn is under way and use up the offer also while no relay listens: once it is
/// back, a later wake would otherwise go to the wrong turn.
fn took(relay: &Path, directory: &Path, hook: &Value, turn: &str) {
    if let Some(message) = pair(directory, hook, turn) {
        tell(relay, &message);
    }
}

/// Whether only this user can have opened the relay's socket, or can put another in its place.
/// Another process of the same user still can: it could read the launch's token as well.
fn private(relay: &Path) -> bool {
    let ours = |metadata: &fs::Metadata| {
        metadata.uid() == unsafe { libc::geteuid() } && metadata.mode() & 0o077 == 0
    };
    relay.is_absolute()
        && fs::symlink_metadata(relay)
            .is_ok_and(|socket| socket.file_type().is_socket() && ours(&socket))
        && relay
            .parent()
            .and_then(|parent| fs::symlink_metadata(parent).ok())
            .is_some_and(|parent| parent.is_dir() && ours(&parent))
}

/// What to tell the relay when the prompt is the wake offered last. An offer is used once.
fn pair(directory: &Path, hook: &Value, turn: &str) -> Option<Value> {
    Traceparent::parse(turn.as_bytes())?;
    let trace = &turn[3..35];
    let joined = super::claude_wake::read(directory, TURN).ok()?.as_deref() == Some(trace);
    if !joined {
        super::claude_wake::publish(directory, TURN, trace).ok()?;
    }
    let prompt: Value = serde_json::from_str(hook["prompt"].as_str()?).ok()?;
    let offered: Value =
        serde_json::from_str(&super::claude_wake::read(directory, OFFERED).ok()??).ok()?;
    if prompt["channel_wake"]["batch_id"] != offered["batch"] {
        return None;
    }
    fs::remove_file(directory.join(OFFERED)).ok()?;
    Some(json!({"turn":turn, "wake":offered["trace"], "batch":offered["batch"], "joined":joined}))
}

fn tell(relay: &Path, message: &Value) {
    if !private(relay) {
        return;
    }
    let Ok(socket) = UnixDatagram::unbound() else {
        return;
    };
    if socket.set_nonblocking(true).is_ok() {
        let _ = socket.send_to(message.to_string().as_bytes(), relay);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    const WAKE: &str = "00-11111111111111111111111111111111-2222222222222222-01";
    const TURN_A: &str = "00-33333333333333333333333333333333-4444444444444444-01";
    const TURN_B: &str = "00-55555555555555555555555555555555-6666666666666666-01";

    fn prompt(batch: &str) -> Value {
        json!({"prompt":json!({"channel_wake":{"batch_id":batch}}).to_string()})
    }

    #[test]
    fn a_wake_is_paired_with_the_turn_that_took_it() {
        let directory = tempfile::tempdir().unwrap();
        let directory = directory.path();
        let typed = json!({"prompt":"Water the garden"});

        keep(directory, "one", Some(WAKE));
        assert_eq!(pair(directory, &typed, TURN_A), None);
        for malformed in ["bad-parent", &TURN_A.replace("00-3", "ff-3"), ""] {
            assert_eq!(pair(directory, &prompt("one"), malformed), None);
        }
        let joined = pair(directory, &prompt("one"), TURN_A).unwrap();
        assert_eq!(joined["joined"], true);
        assert_eq!(
            (&joined["turn"], &joined["wake"]),
            (&json!(TURN_A), &json!(WAKE))
        );

        assert_eq!(pair(directory, &prompt("one"), TURN_B), None, "used once");
        keep(directory, "two", Some(WAKE));
        let joined = pair(directory, &prompt("two"), TURN_B).unwrap();
        assert_eq!(joined["joined"], true);

        keep(directory, "three", Some(WAKE));
        assert_eq!(pair(directory, &prompt("another"), TURN_A), None);
        assert_eq!(pair(directory, &typed, TURN_B), None);
        let started = pair(directory, &prompt("three"), TURN_A).unwrap();
        assert_eq!(started["joined"], false);

        // An untraced wake leaves nothing of the one before it.
        keep(directory, "four", Some(WAKE));
        keep(directory, "five", None);
        assert_eq!(pair(directory, &prompt("four"), TURN_B), None);
    }

    #[test]
    fn a_relay_that_was_down_gets_later_wakes_right() {
        let directory = tempfile::tempdir().unwrap();
        let directory = directory.path();
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700)).unwrap();
        let relay = directory.join("relay");
        let typed = json!({"prompt":"Water the garden"});
        took(&relay, directory, &typed, TURN_A);
        keep(directory, "missed", Some(WAKE));
        took(&relay, directory, &prompt("missed"), TURN_A);

        let socket = UnixDatagram::bind(&relay).unwrap();
        fs::set_permissions(&relay, fs::Permissions::from_mode(0o700)).unwrap();
        socket.set_nonblocking(true).unwrap();
        took(&relay, directory, &prompt("missed"), TURN_B);
        let mut buffer = [0; 1024];
        assert!(socket.recv(&mut buffer).is_err(), "an offer used before");
        keep(directory, "next", Some(WAKE));
        took(&relay, directory, &prompt("next"), TURN_B);
        let length = socket.recv(&mut buffer).unwrap();
        let said: Value = serde_json::from_slice(&buffer[..length]).unwrap();
        assert_eq!(
            (&said["turn"], &said["joined"]),
            (&json!(TURN_B), &json!(true))
        );
    }

    #[test]
    fn the_token_goes_only_to_a_socket_that_is_private() {
        let directory = tempfile::tempdir().unwrap();
        let allow = |path: &Path, mode| {
            fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        };
        allow(directory.path(), 0o700);
        let relay = directory.path().join("relay");
        assert!(!private(&relay));
        let _socket = UnixDatagram::bind(&relay).unwrap();
        allow(&relay, 0o700);
        assert!(private(&relay));
        allow(&relay, 0o722);
        assert!(!private(&relay));
        allow(&relay, 0o700);
        allow(directory.path(), 0o770);
        assert!(!private(&relay));
        allow(directory.path(), 0o700);

        let link = directory.path().join("link");
        std::os::unix::fs::symlink(&relay, &link).unwrap();
        assert!(!private(&link));
        let file = directory.path().join("file");
        fs::write(&file, "").unwrap();
        allow(&file, 0o600);
        assert!(!private(&file));
    }
}
