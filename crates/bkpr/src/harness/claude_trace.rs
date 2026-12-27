//! Tells a local relay which Claude turn a traced wake went into.
//!
//! An interactive Claude starts a trace of its own for every turn and ignores one given to it.
//! Its prompt hook does get the turn's trace, so the hook pairs it with the wake's. The relay
//! that Claude's spans pass through can then put the turn under the wake. The relay also takes
//! the secrets out of those spans, so the hook gives it the one that Bkpr made: the launch's
//! capture token, which a command can print. Everything here is best effort: no wake or prompt
//! waits for the relay or fails because of it.
use serde_json::{Value, json};
use std::{ffi::OsStr, fs, os::unix::net::UnixDatagram, path::Path};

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
pub(super) fn submitted(directory: &Path, hook: &Value) {
    let Some(relay) = std::env::var_os(RELAY) else {
        return;
    };
    if let Ok(token) = std::env::var("BKPR_CAPTURE_TOKEN") {
        tell(&relay, &json!({"secret":token}));
    }
    if let Some(message) = std::env::var("TRACEPARENT")
        .ok()
        .and_then(|turn| pair(directory, hook, &turn))
    {
        tell(&relay, &message);
    }
}

/// What to tell the relay when the prompt is the wake offered last.
fn pair(directory: &Path, hook: &Value, turn: &str) -> Option<Value> {
    let trace = turn.split('-').nth(1)?;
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
    Some(json!({"turn":turn, "wake":offered["trace"], "batch":offered["batch"], "joined":joined}))
}

fn tell(relay: &OsStr, message: &Value) {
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
        let joined = pair(directory, &prompt("one"), TURN_A).unwrap();
        assert_eq!(joined["joined"], true);
        assert_eq!(
            (&joined["turn"], &joined["wake"]),
            (&json!(TURN_A), &json!(WAKE))
        );

        let started = pair(directory, &prompt("one"), TURN_B).unwrap();
        assert_eq!(started["joined"], false);
        assert_eq!(pair(directory, &prompt("another"), TURN_B), None);

        // An untraced wake leaves nothing of the one before it.
        keep(directory, "two", None);
        assert_eq!(pair(directory, &prompt("one"), TURN_B), None);
    }
}
