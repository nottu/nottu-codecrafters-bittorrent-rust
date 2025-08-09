use std::fmt::Display;

use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct Torrent {
    pub announce: String,
    #[serde(alias = "created_by")]
    pub created_by: Option<String>,
    pub info: Info,
}

#[derive(Debug, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct Info {
    pub length: usize,
    #[serde(skip)]
    pub name: String,
    #[serde(skip)]
    #[serde(alias = "piece length")]
    pub piece_length: usize,
    #[serde(skip)]
    #[serde(with = "serde_bytes")]
    pub pieces: Vec<u8>,
}

impl Display for Torrent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_fmt(format_args!(
            "Tracker URL: {}\nLength: {}",
            self.announce, self.info.length
        ))
    }
}
