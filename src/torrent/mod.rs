use std::fmt::Display;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};

pub mod client;
mod peer;
pub use client::Client;

#[derive(Debug, Serialize, Deserialize)]
pub struct Torrent {
    pub announce: String,
    #[serde(rename = "created by")]
    pub created_by: Option<String>,
    pub info: Info,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[allow(dead_code)]
pub struct Info {
    pub length: usize,
    pub name: Option<String>,
    #[serde(rename = "piece length")]
    pub piece_length: usize,
    #[serde(with = "serde_bytes")]
    pub pieces: Vec<u8>,
}

impl Info {
    pub fn hash(&self) -> Result<Vec<u8>> {
        let mut hasher = Sha1::new();
        let bencoded_info = serde_bencode::to_bytes(self)?;
        debug_assert_eq!(
            self,
            &serde_bencode::from_bytes::<Info>(&bencoded_info).unwrap()
        );
        hasher.update(bencoded_info);
        let hash = hasher.finalize();

        Ok(hash.to_vec())
    }
    pub fn sha1(&self) -> Result<String> {
        let mut hasher = Sha1::new();
        let bencoded_info = serde_bencode::to_bytes(self)?;
        debug_assert_eq!(
            self,
            &serde_bencode::from_bytes::<Info>(&bencoded_info).unwrap()
        );
        hasher.update(bencoded_info);

        let hash = hasher.finalize();
        dbg!(Ok(hex::encode(hash)))
    }
    fn piece_hashes(&self) -> Vec<String> {
        self.pieces.chunks(20).map(hex::encode).collect()
    }
}

impl Display for Torrent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let info_hash = self.info.sha1().map_err(|_| std::fmt::Error)?;
        let piece_hashes = self.info.piece_hashes().join("\n");
        write!(
            f,
            "Tracker URL: {}\nLength: {}\nInfo Hash: {info_hash}\nPiece Length: {},\nPiece Hashes:\n{piece_hashes}",
            self.announce, self.info.length, self.info.piece_length,
        )
    }
}
