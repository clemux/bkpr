//! Tells a local relay which Claude turn a traced wake went into.
//!
//! An interactive Claude starts a trace of its own for every turn and ignores one given to it.
//! Its prompt hook does get the turn's trace, so the hook pairs it with the wake's. The relay
//! that Claude's spans pass through can then put the turn under the wake. Everything here is
//! best effort: no wake or prompt waits for the relay or fails because of it.
use serde_json::{Value, json};
use std::{fs, os::unix::net::UnixDatagram, path::Path};

/// Names the relay's datagram socket. Without it nothing is kept or sent.
const RELAY: &str = "BKPR_TRACE_RELAY";
const OFFERED: &str = "wake-trace";
/// The trace of the turn whose prompt was submitted last.
const TURN: &str = "turn-trace";

/// Keep the trace of the wake about to be offered; only one is offered at a time.
pub(super) fn offered(directory: &Path, batch: &str, traceparent: Option<&str>) {
    if std::env::var_os(RELAY).is_none() {
        return;
    }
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
    let _ = pair(directory, hook);
}

fn pair(directory: &Path, hook: &Value) -> Option<()> {
    let relay = std::env::var_os(RELAY)?;
    let turn = std::env::var("TRACEPARENT").ok()?;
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
    let socket = UnixDatagram::unbound().ok()?;
    socket.set_nonblocking(true).ok()?;
    let message =
        json!({"turn":turn, "wake":offered["trace"], "batch":offered["batch"], "joined":joined});
    socket.send_to(message.to_string().as_bytes(), relay).ok()?;
    Some(())
}
