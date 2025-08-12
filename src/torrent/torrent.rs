use std::{fs::File, io::Read};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};

#[derive(Debug, Serialize, Deserialize)]
struct TorrentFile {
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
}

#[derive(Debug)]
pub struct Torrent {
    pub tracker_url: String,
    pub _created_by: Option<String>,
    pub info_hash: [u8; 20],
    //in multi file torrent this is dictionary files
    // For the purposes of the other keys, the multi-file case is treated as only having a single file by concatenating the files in the order they appear in the files list. The files list is the value files maps to, and is a list of dictionaries containing the following keys:
    pub file_size: usize,
    pub piece_len: usize,
    pub piece_hashes: Vec<[u8; 20]>,
}

impl Torrent {
    pub fn try_new_from_file(file_path: &str) -> Result<Self> {
        let mut torrent_file = File::open(file_path)?;

        let mut buf = Vec::new();
        torrent_file.read_to_end(&mut buf)?;
        Self::try_new_from_bytes(&buf)
    }
    pub fn try_new_from_bytes(bytes: &[u8]) -> Result<Self> {
        let torrent: TorrentFile = serde_bencode::from_bytes(&bytes)?;
        let info_hash: [u8; 20] = torrent.info.hash()?.as_slice().try_into()?;

        let piece_hashes = torrent
            .info
            .pieces
            .chunks(20)
            .map(|hash_slice| hash_slice.try_into().map_err(anyhow::Error::from))
            .collect::<Result<Vec<[u8; 20]>>>()?;

        Ok(dbg!(Self {
            tracker_url: torrent.announce,
            _created_by: torrent.created_by,
            info_hash,
            file_size: torrent.info.length,
            piece_len: torrent.info.piece_length,
            piece_hashes,
        }))
    }
    pub fn info(&self) -> String {
        format!(
            "Tracker URL: {}\nLength: {}\nInfo Hash: {}\nPiece Length: {},\nPiece Hashes:\n{}",
            self.tracker_url,
            self.file_size,
            self.info_hash(),
            self.piece_len,
            self.piece_hashes().join("\n")
        )
    }
    pub fn info_hash(&self) -> String {
        hex::encode(self.info_hash)
    }
    pub fn piece_hashes(&self) -> Vec<String> {
        self.piece_hashes.iter().map(hex::encode).collect()
    }
    pub fn num_pieces(&self) -> usize {
        self.piece_hashes.len()
    }
}
