use std::io::Write;

/// A validated W3C version 00 parent for one native request. Confers no authority.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Traceparent {
    trace_id: [u8; 16],
    parent_id: [u8; 8],
    sampled: bool,
}

impl Traceparent {
    /// Accept exactly 55 lower-case ASCII bytes with nonzero trace and parent IDs.
    pub fn parse(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != 55 || !bytes.starts_with(b"00-") || bytes[35] != b'-' || bytes[52] != b'-'
        {
            return None;
        }
        let hex = |field: &[u8]| field.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        if !hex(&bytes[3..35]) || !hex(&bytes[36..52]) || !hex(&bytes[53..]) {
            return None;
        }
        let value = str::from_utf8(bytes).ok()?;
        let trace_id = u128::from_str_radix(&value[3..35], 16).ok()?;
        let parent_id = u64::from_str_radix(&value[36..52], 16).ok()?;
        let flags = u8::from_str_radix(&value[53..], 16).ok()?;
        (trace_id != 0 && parent_id != 0).then_some(Self {
            trace_id: trace_id.to_be_bytes(),
            parent_id: parent_id.to_be_bytes(),
            sampled: flags & 1 != 0,
        })
    }

    /// Trace identifier in network byte order.
    pub fn trace_id(self) -> [u8; 16] {
        self.trace_id
    }

    /// Calling span identifier in network byte order.
    pub fn parent_id(self) -> [u8; 8] {
        self.parent_id
    }

    /// Whether the caller requested sampling. Local limits still apply.
    pub fn sampled(self) -> bool {
        self.sampled
    }

    pub(super) fn encode(self) -> [u8; 55] {
        let mut bytes = [0; 55];
        write!(
            &mut bytes[..],
            "00-{:032x}-{:016x}-{:02x}",
            u128::from_be_bytes(self.trace_id),
            u64::from_be_bytes(self.parent_id),
            u8::from(self.sampled)
        )
        .expect("fixed-width traceparent");
        bytes
    }
}
