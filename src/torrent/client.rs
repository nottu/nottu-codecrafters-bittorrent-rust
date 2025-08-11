use std::{fmt::Display, fs::File, io::Read, net::Ipv4Addr};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha1::Digest;

use crate::torrent::{
    Torrent,
    peer::{BlockRequest, PeerConnection, PeerMessage},
};

pub struct Client {
    id: String,
    client: reqwest::Client,
    torrent: Torrent,
}

impl Client {
    // each block is 16KiB
    const PIECE_BLOCK_LEN: usize = 16 * 1024;

    pub fn new(torrent: Torrent) -> Self {
        let id = "some_random_peer_id1".to_string();
        let client = reqwest::Client::new();

        Self {
            id,
            client,
            torrent,
        }
    }

    pub fn from_path(torrent_path: &str) -> Result<Self> {
        let torrent: Torrent = {
            let mut torrent_file = File::open(torrent_path)?;
            let mut buf = Vec::new();
            torrent_file.read_to_end(&mut buf)?;
            serde_bencode::from_bytes(&buf)?
        };
        Ok(Self::new(torrent))
    }

    pub async fn get_trackers(&self) -> Result<Vec<AddressAndPort>> {
        let info_hash = self.torrent.info.hash()?;
        let info_hash: String = url::form_urlencoded::byte_serialize(&info_hash).collect();
        let params = TrackerParams {
            peer_id: self.id.clone(),
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: self.torrent.info.length,
            compact: 1,
        };

        let mut url = reqwest::Url::parse_with_params(&self.torrent.announce, params)?;
        let mut query = url.query().unwrap().to_owned();
        query.push_str(&format!("&info_hash={}", info_hash));
        url.set_query(Some(&query));

        let request = self.client.get(url);

        let tracker_response = async_compat::Compat::new(async move {
            let response = request.send().await.context("failed to request trackers")?;

            response
                .bytes()
                .await
                .context("failed to read response body as text")
        })
        .await
        .context("get_trackers failed")?;

        // check if its a failure
        if let Ok(failure) = serde_bencode::from_bytes::<TrackerFailure>(&tracker_response) {
            return Err(anyhow::anyhow!(
                "Failed to get trackers with reason: {}",
                failure.failure_reason
            ));
        }
        let tracker_response: TrackerResponse = serde_bencode::from_bytes(&tracker_response)?;

        tracker_response
            .peers
            .chunks(6)
            .map(AddressAndPort::try_from)
            .collect::<Result<Vec<_>>>()
            .context("failed to parse peer addresses")
    }

    pub async fn handshake(&self, peer: &str) -> Result<String> {
        let info_hash = self.torrent.info.hash()?;
        let peer_connection =
            PeerConnection::try_connection(peer, &info_hash, self.id.as_bytes()).await?;
        Ok(peer_connection.id)
    }

    pub async fn download_piece(&self, piece_idx: usize) -> Result<Vec<u8>> {
        let num_pieces = self.torrent.info.pieces.len() / 20;
        if piece_idx >= self.torrent.info.pieces.len() {
            return Err(anyhow::anyhow!(
                "piece_idx out of bounds, requested: {piece_idx}, num pieces: {num_pieces}"
            ));
        }
        eprintln!(
            "Downloading piece: {piece_idx} with hash {}",
            self.torrent.info.pieces[piece_idx]
        );
        let peer = self
            .get_trackers()
            .await?
            .into_iter()
            .map(|a| format!("{a}"))
            .next()
            .unwrap_or_default();

        let info_hash = self.torrent.info.hash()?;
        let mut peer_connection =
            PeerConnection::try_connection(&peer, &info_hash, self.id.as_bytes()).await?;

        let message = peer_connection.read_message().await?;
        if !message.is_bitfield() {
            // change something else to message type
            return Err(anyhow::anyhow!(
                "Expected Bitfield message, got something else"
            ));
        }
        peer_connection
            .write_message(PeerMessage::Interested)
            .await
            .context("sending interested response")?;

        if !peer_connection.read_message().await?.is_unchoke() {
            return Err(anyhow::anyhow!(
                "Expected unchoke message, got something else"
            ));
        }

        let piece_len = self.torrent.info.piece_length;

        let mut output = vec![0; piece_len];
        let mut block_offset = 0;
        while block_offset < piece_len {
            let block_len = Self::PIECE_BLOCK_LEN.min(piece_len - block_offset);
            // download
            let block_request = BlockRequest {
                index: piece_idx,
                offset: block_offset,
                length: block_len,
            };
            dbg!(block_request);
            peer_connection
                .write_message(PeerMessage::Request(block_request))
                .await?;
            let response = peer_connection.read_message().await?;
            // check it's the same piece we requested.
            let PeerMessage::Piece(piece_data) = response else {
                return Err(anyhow::anyhow!("expected a Piece got something else"));
            };
            eprintln!(
                "Index: {}\nOffset: {}\nLen: {}",
                piece_data.index,
                piece_data.offset,
                piece_data.data.len(),
            );
            if piece_data.index != block_request.index
                || piece_data.offset != block_request.offset
                || piece_data.data.len() != block_request.length
            {
                return Err(anyhow::anyhow!(
                    "recieved a different piece than requested. Expected {block_request:?}\nGot: index: {}, offset: {}, length: {}",
                    piece_data.index,
                    piece_data.offset,
                    piece_data.data.len()
                ));
            }

            output[piece_data.offset..piece_data.offset + piece_data.data.len()]
                .copy_from_slice(&piece_data.data);
            // increase offset
            block_offset += block_len;
            eprintln!("bytes remaining: {}", piece_len - block_offset);
        }

        let mut hasher = sha1::Sha1::new();
        hasher.update(&output);
        let calculated_hash: [u8; 20] = hasher.finalize().into();

        let expected_hash = &self.torrent.info.pieces[(20 * piece_idx)..(20 * (1 + piece_idx))];

        if calculated_hash != expected_hash {
            return Err(anyhow::anyhow!(
                "Hash mismatch for piece {piece_idx}. Expected: {:?}, Got: {:?}",
                expected_hash,
                calculated_hash
            ));
        }
        eprintln!("Hashes match, piece downloaded!");
        Ok(output)
    }
}

struct TrackerParams {
    peer_id: String,
    port: u32,
    uploaded: usize,
    downloaded: usize,
    left: usize,
    compact: usize,
}

impl IntoIterator for TrackerParams {
    type Item = (String, String);
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        let params = vec![
            // ("info_hash".to_string(), self.info_hash),
            ("peer_id".to_string(), self.peer_id),
            ("port".to_string(), self.port.to_string()),
            ("uploaded".to_string(), self.uploaded.to_string()),
            ("downloaded".to_string(), self.downloaded.to_string()),
            ("left".to_string(), self.left.to_string()),
            ("compact".to_string(), self.compact.to_string()),
        ];
        params.into_iter()
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct TrackerResponse {
    interval: Option<usize>,
    #[serde(with = "serde_bytes")]
    peers: Vec<u8>,
    min_interval: Option<usize>,
    complete: Option<usize>,
    incomplete: Option<usize>,
}

pub struct AddressAndPort {
    pub addr: Ipv4Addr,
    pub port: u16,
}

impl TryFrom<&[u8]> for AddressAndPort {
    type Error = anyhow::Error;
    fn try_from(value: &[u8]) -> std::result::Result<Self, Self::Error> {
        if value.len() != 6 {
            return Err(anyhow::anyhow!("Expected 6 bytes, got {}", value.len()));
        }
        let port = u16::from_be_bytes([value[4], value[5]]);
        let addr = Ipv4Addr::new(value[0], value[1], value[2], value[3]);
        Ok(Self { addr, port })
    }
}

impl Display for AddressAndPort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.addr, self.port)
    }
}

#[derive(Debug, Deserialize)]
struct TrackerFailure {
    #[serde(rename = "failure reason")]
    failure_reason: String,
}
