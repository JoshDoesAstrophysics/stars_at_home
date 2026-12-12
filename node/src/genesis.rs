//! The genesis document: the rules every node of one network agrees on.
//!
//! A network is identified by the SHA-256 of this file's exact bytes, and
//! every event names the network it belongs to, so changing a rule makes a
//! different network rather than a disagreement inside one. The document
//! names no keys and no people: whoever writes it has no special standing
//! once the network runs.

use crate::crypto::sha256;
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

fn d_min_grid() -> u32 {
    50
}
fn d_max_grid() -> u32 {
    100_000
}
fn d_max_wall() -> u32 {
    24 * 3600
}
fn d_lease() -> u32 {
    600
}
fn d_attempts() -> u32 {
    3
}
fn d_half_life() -> u32 {
    24 * 3600
}
fn d_max_replication() -> u32 {
    3
}
fn d_retention() -> u32 {
    14
}
fn d_max_result() -> u64 {
    2 << 30
}
fn d_copies() -> u32 {
    2
}
fn d_max_segments() -> u32 {
    10_000
}
fn d_max_start() -> u64 {
    256 << 20
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Genesis {
    pub name: String,
    pub created: u64,
    /// Random text that makes this network's id unlike any other's.
    #[serde(default)]
    pub nonce: String,
    /// The one MESA release this network runs.
    pub mesa_version: String,
    /// Smallest and largest batch a requester may submit.
    #[serde(default = "d_min_grid")]
    pub min_grid_size: u32,
    #[serde(default = "d_max_grid")]
    pub max_grid_size: u32,
    /// Largest wall-time limit, per model or per segment, a batch may ask for.
    #[serde(default = "d_max_wall")]
    pub max_wall_s: u32,
    /// How long a claim holds a model without being renewed.
    #[serde(default = "d_lease")]
    pub lease_s: u32,
    /// Abandoned attempts after which a model is given up.
    #[serde(default = "d_attempts")]
    pub max_attempts: u32,
    #[serde(default = "d_half_life")]
    pub fairshare_half_life_s: u32,
    #[serde(default = "d_max_replication")]
    pub max_replication: u32,
    /// How long nodes keep results nobody has collected.
    #[serde(default = "d_retention")]
    pub result_retention_days: u32,
    /// Largest archive one segment of one model may produce.
    #[serde(default = "d_max_result")]
    pub max_result_bytes: u64,
    /// How many nodes, besides the one that computed it, keep each piece of data.
    #[serde(default = "d_copies")]
    pub storage_copies: u32,
    /// Most checkpointed segments one model may be split into.
    #[serde(default = "d_max_segments")]
    pub max_segments: u32,
    /// Largest starting model or photo a requester may upload with a batch.
    #[serde(default = "d_max_start")]
    pub max_start_bytes: u64,
    /// Output digest every worker's self-test model must reproduce.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selftest_out: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Network {
    pub genesis: Genesis,
    pub raw: String,
    /// Full id (64 hex characters) and the prefix carried by every event.
    pub id: String,
    pub short: String,
}

impl Network {
    pub fn from_raw(raw: String) -> Result<Self> {
        let genesis: Genesis = serde_json::from_str(&raw).context("parsing the genesis document")?;
        if genesis.name.trim().is_empty() || genesis.name.len() > 64 || genesis.name.chars().any(char::is_control) {
            bail!("the network name must be 1 to 64 printable characters");
        }
        if genesis.min_grid_size == 0 || genesis.min_grid_size > genesis.max_grid_size {
            bail!("min_grid_size must be at least 1 and at most max_grid_size");
        }
        if genesis.lease_s < 30 || genesis.max_attempts == 0 || genesis.max_replication == 0 {
            bail!("lease_s must be at least 30; max_attempts and max_replication at least 1");
        }
        if genesis.fairshare_half_life_s == 0 || genesis.max_wall_s < 60 {
            bail!("fairshare_half_life_s must be positive and max_wall_s at least 60");
        }
        if genesis.storage_copies == 0 || genesis.storage_copies > 16 || genesis.max_segments == 0 {
            bail!("storage_copies must be between 1 and 16 and max_segments at least 1");
        }
        let id = hex::encode(sha256(&[raw.as_bytes()]));
        let short = id[..16].to_string();
        Ok(Self { genesis, raw, id, short })
    }
}

/// 'r26.04.1' and '26.4.1' name the same MESA release.
pub fn normalize_version(version: &str) -> String {
    let text = version.trim();
    let text = text.strip_prefix(['r', 'R']).unwrap_or(text);
    let parts: Vec<&str> = text.split('.').collect();
    if !parts.is_empty() && parts.iter().all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit())) {
        parts
            .iter()
            .map(|p| p.trim_start_matches('0'))
            .map(|p| if p.is_empty() { "0" } else { p })
            .collect::<Vec<_>>()
            .join(".")
    } else {
        text.to_string()
    }
}

#[cfg(test)]
pub fn test_network(min_grid: u32) -> Network {
    let genesis = serde_json::json!({
        "name": "test", "created": 1_000_000, "mesa_version": "26.04.1",
        "min_grid_size": min_grid, "lease_s": 600,
    });
    Network::from_raw(genesis.to_string()).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn network_id_is_bound_to_every_byte() {
        let a = test_network(4);
        let b = Network::from_raw(a.raw.replace("\"lease_s\":600", "\"lease_s\":601")).unwrap();
        assert_ne!(a.id, b.id);
        assert_eq!(a.short.len(), 16);
    }

    #[test]
    fn bad_genesis_documents_are_refused() {
        let good = test_network(4).raw;
        assert!(Network::from_raw(good.replace("\"lease_s\":600", "\"lease_s\":5")).is_err());
        assert!(Network::from_raw(good.replace("\"lease_s\"", "\"surprise\"")).is_err());
        assert!(Network::from_raw(good.replace("\"name\":\"test\"", "\"name\":\"\"")).is_err());
        assert!(Network::from_raw("{\"name\":\"x\",\"created\":1}".into()).is_err());
    }

    #[test]
    fn versions_normalise() {
        assert_eq!(normalize_version("r26.04.1"), "26.4.1");
        assert_eq!(normalize_version("26.4.1"), "26.4.1");
        assert_eq!(normalize_version(" R24.08.1\n"), "24.8.1");
        assert_eq!(normalize_version("main"), "main");
    }
}
