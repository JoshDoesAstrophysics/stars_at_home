//! Signed events, the only way anything changes.
//!
//! On the wire an event is `{"a": author, "p": payload, "s": signature}`.
//! The payload is a JSON document carried as a string, so the signed bytes
//! are exactly the bytes sent. Each author numbers their events and names
//! the one before, which makes every author's history a hash chain.

use crate::crypto::{event_id, parse_hex32, parse_hex64, verify, Id, Keypair, PubKey};
use crate::spec::BatchSpec;
use crate::store::ObjectRef;
use serde::{Deserialize, Serialize};

pub const MAX_EVENT_BYTES: usize = 512 * 1024;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Envelope {
    pub a: String,
    pub p: String,
    pub s: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "t")]
pub enum Body {
    /// The first event of every device: which account it acts for, with the
    /// account's signature saying so. Repeated when the details change.
    #[serde(rename = "hello")]
    Hello {
        account: String,
        cert: String,
        /// "node" (keeps data and may run models) or "tool" (a requester's).
        role: String,
        name: String,
        threads: u32,
        mesa: String,
        agent: String,
    },
    #[serde(rename = "batch.submit")]
    Submit { spec: BatchSpec },
    #[serde(rename = "batch.cancel")]
    Cancel { batch: String },
    /// The requester has its results; nodes may delete them.
    #[serde(rename = "batch.release")]
    ReleaseResults { batch: String },
    /// Take, or keep holding, one segment of one model until `expires`.
    #[serde(rename = "task.claim")]
    Claim {
        batch: String,
        idx: u32,
        #[serde(default)]
        seg: u32,
        run: u64,
        expires: u64,
    },
    /// Give a model back without a result.
    #[serde(rename = "task.release")]
    Release {
        batch: String,
        idx: u32,
        #[serde(default)]
        seg: u32,
        run: u64,
    },
    #[serde(rename = "task.result")]
    TaskResult {
        batch: String,
        idx: u32,
        #[serde(default)]
        seg: u32,
        run: u64,
        /// "done" (MESA gave a termination code), "checkpoint" (the segment
        /// ended and the model continues), "timed_out" or "failed".
        outcome: String,
        #[serde(default)]
        code: String,
        /// Model number reached.
        #[serde(default)]
        model: u64,
        /// SHA-256 of the science output, equal on every honest worker.
        #[serde(default)]
        out: String,
        /// `out` of the checkpoint this segment started from; empty for the first.
        #[serde(default)]
        from: String,
        /// What the segment produced, for the requester.
        archive: ObjectRef,
        /// What the next segment needs to carry on.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint: Option<ObjectRef>,
        wall_s: u32,
        threads: u32,
        #[serde(default)]
        detail: String,
    },
}

#[derive(Serialize, Deserialize)]
struct Payload {
    net: String,
    seq: u64,
    prev: String,
    ts: u64,
    #[serde(flatten)]
    body: Body,
}

#[derive(Debug)]
pub struct Event {
    pub id: Id,
    pub author: PubKey,
    pub net: String,
    pub seq: u64,
    pub prev: Option<Id>,
    pub ts: u64,
    pub body: Body,
    pub envelope: Envelope,
}

impl Event {
    /// Parse an envelope and, unless `trusted`, check its signature.
    pub fn parse(envelope: &Envelope, trusted: bool) -> Result<Event, String> {
        if envelope.p.len() > MAX_EVENT_BYTES {
            return Err("event is too large".into());
        }
        let author = parse_hex32(&envelope.a).ok_or("author is not a public key")?;
        let id = event_id(&author, &envelope.p);
        if !trusted {
            let signature = parse_hex64(&envelope.s).ok_or("signature is malformed")?;
            if !verify(&author, &id, &signature) {
                return Err("signature does not match".into());
            }
        }
        let payload: Payload =
            serde_json::from_str(&envelope.p).map_err(|e| format!("payload is not a valid event: {e}"))?;
        let prev = match payload.prev.as_str() {
            "" => None,
            text => Some(parse_hex32(text).ok_or("prev is not an event id")?),
        };
        if payload.seq == 0 || (payload.seq == 1) != prev.is_none() {
            return Err("seq and prev are inconsistent".into());
        }
        Ok(Event {
            id,
            author,
            net: payload.net,
            seq: payload.seq,
            prev,
            ts: payload.ts,
            body: payload.body,
            envelope: envelope.clone(),
        })
    }

    /// Create and sign the next event of `key`'s chain.
    pub fn create(key: &Keypair, net: &str, seq: u64, prev: Option<&Id>, ts: u64, body: &Body) -> Envelope {
        let payload = Payload {
            net: net.to_string(),
            seq,
            prev: prev.map(hex::encode).unwrap_or_default(),
            ts,
            body: body.clone(),
        };
        let p = serde_json::to_string(&payload).expect("events serialise");
        let author = key.public();
        let s = hex::encode(key.sign(&event_id(&author, &p)));
        Envelope { a: hex::encode(author), p, s }
    }

    pub fn id_hex(&self) -> String {
        hex::encode(self.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_round_trip_and_tampering_is_detected() {
        let key = Keypair::from_seed([3; 32]);
        let body = Body::Claim { batch: "ab".repeat(32), idx: 7, seg: 0, run: 99, expires: 2000 };
        let envelope = Event::create(&key, "0123456789abcdef", 1, None, 1000, &body);
        let event = Event::parse(&envelope, false).unwrap();
        assert_eq!((event.seq, event.ts, event.author), (1, 1000, key.public()));
        assert!(matches!(event.body, Body::Claim { idx: 7, run: 99, .. }));

        let mut forged = envelope.clone();
        forged.p = forged.p.replace("\"idx\":7", "\"idx\":8");
        assert_eq!(Event::parse(&forged, false).unwrap_err(), "signature does not match");
        let mut stolen = envelope.clone();
        stolen.a = Keypair::from_seed([4; 32]).public_hex();
        assert_eq!(Event::parse(&stolen, false).unwrap_err(), "signature does not match");
    }

    #[test]
    fn malformed_events_are_refused() {
        let key = Keypair::from_seed([3; 32]);
        let sign = |p: &str| Envelope {
            a: key.public_hex(),
            p: p.to_string(),
            s: hex::encode(key.sign(&event_id(&key.public(), p))),
        };
        let cases = [
            r#"{"net":"n","seq":1,"prev":"","ts":1,"t":"no.such.type"}"#,
            r#"{"net":"n","seq":0,"prev":"","ts":1,"t":"batch.cancel","batch":"x"}"#,
            r#"{"net":"n","seq":2,"prev":"","ts":1,"t":"batch.cancel","batch":"x"}"#,
            r#"{"net":"n","seq":1,"prev":"zz","ts":1,"t":"batch.cancel","batch":"x"}"#,
            r#"{"net":"n","seq":1,"prev":"","ts":1,"t":"task.claim","batch":"x","idx":-1,"run":1,"expires":2}"#,
            r#"not json"#,
        ];
        for payload in cases {
            assert!(Event::parse(&sign(payload), false).is_err(), "{payload}");
        }
    }
}
