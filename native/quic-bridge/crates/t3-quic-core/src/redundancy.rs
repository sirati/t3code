//! Thin configuration helpers mapping T3 Code's CLI/IPC [`RedundancyMode`] onto
//! [`quinn_flaky::AdaptiveRedundancySocket`] and [`quinn_flaky::RedundancyConfig`].

use quinn_flaky::{AdaptiveRedundancySocket, RedundancyConfig};
use serde::{Deserialize, Serialize};

pub use quinn_flaky::FlakyMetrics;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RedundancyMode {
    #[default]
    Auto,
    #[serde(rename = "1")]
    Fixed1,
    #[serde(rename = "2")]
    Fixed2,
    #[serde(rename = "3")]
    Fixed3,
    Off,
}

impl RedundancyMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "1" | "1x" => Some(Self::Fixed1),
            "2" | "2x" => Some(Self::Fixed2),
            "3" | "3x" => Some(Self::Fixed3),
            "off" | "0" | "disabled" => Some(Self::Off),
            _ => None,
        }
    }
}

pub fn client_redundancy_config(mode: RedundancyMode) -> RedundancyConfig {
    let mut cfg = match mode {
        RedundancyMode::Off => RedundancyConfig::disabled(),
        _ => RedundancyConfig::client(),
    };
    cfg.initial_factor = match mode {
        RedundancyMode::Fixed2 => 2,
        RedundancyMode::Fixed3 => 3,
        _ => 1,
    };
    cfg
}

pub fn server_redundancy_config(mode: RedundancyMode) -> RedundancyConfig {
    let mut cfg = match mode {
        RedundancyMode::Off => RedundancyConfig::disabled(),
        _ => RedundancyConfig::server(),
    };
    cfg.initial_factor = match mode {
        RedundancyMode::Fixed2 => 2,
        RedundancyMode::Fixed3 => 3,
        _ => 1,
    };
    cfg
}

pub fn apply_redundancy_mode(socket: &AdaptiveRedundancySocket, mode: RedundancyMode) {
    match mode {
        RedundancyMode::Off => {
            socket.set_enabled(false);
            socket.set_redundancy_factor(1);
        }
        RedundancyMode::Auto | RedundancyMode::Fixed1 => {
            socket.set_enabled(true);
            socket.set_redundancy_factor(1);
        }
        RedundancyMode::Fixed2 => {
            socket.set_enabled(true);
            socket.set_redundancy_factor(2);
        }
        RedundancyMode::Fixed3 => {
            socket.set_enabled(true);
            socket.set_redundancy_factor(3);
        }
    }
}
