use std::{collections::HashMap, fmt::Display, net::Ipv4Addr};

use anyhow::{Context, Result, bail};
use futures::stream::FuturesUnordered;
use serde::{Deserialize, Serialize};
use sha1::Digest;
use smol::{io::AsyncWriteExt, stream::StreamExt};

use crate::torrent::{
    PIECE_BLOCK_LEN,
    peer::{BlockRequest, PeerConnection},
    torrent::Torrent,
};

pub struct Client {
    id: String,
    client: reqwest::Client,
    torrent: Torrent,
    peers: HashMap<String, PeerConnection>,
}

impl Client {
    pub fn new(torrent: Torrent) -> Self {
        let id = "some_random_peer_id1".to_string();
        let client = reqwest::Client::new();

        Self {
            id,
            client,
            torrent,
            peers: HashMap::new(),
        }
    }

    pub async fn list_peers(&self) -> Result<Vec<String>> {
        eprint!("Finding Peers");

        let params = TrackerParams {
            peer_id: self.id.clone(),
            port: 6881,
            // TODO: properly set uploaded and downloaded
            uploaded: 0,
            downloaded: 0,
            left: self.torrent.file_size,
            compact: 1,
        };
        let url: reqwest::Url = {
            let mut url = reqwest::Url::parse_with_params(&self.torrent.tracker_url, params)?;
            let mut query = url.query().unwrap().to_owned();
            let info_hash: String =
                url::form_urlencoded::byte_serialize(&self.torrent.info_hash).collect();
            query.push_str(&format!("&info_hash={}", info_hash));
            url.set_query(Some(&query));
            url
        };
        eprintln!("Tracker URL: {url}");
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

        Ok(tracker_response
            .peers
            .chunks(6)
            .map(AddressAndPort::try_from)
            .filter_map(|try_address| {
                if let Ok(address) = try_address {
                    Some(address.into())
                } else {
                    eprintln!("failed to parse address: {}", try_address.unwrap_err());
                    None
                }
            })
            .collect())
    }

    pub async fn find_peers(&mut self) -> Result<()> {
        let new_peers = self.list_peers().await?;
        // TODO: connect to all of them at the same time?
        for address in new_peers.into_iter() {
            if !self.peers.contains_key(&address) {
                eprintln!("Found new peer with address: {address}");
                eprintln!("Attempting connection");
                let connection = PeerConnection::try_connection(
                    &address,
                    &self.torrent.info_hash,
                    self.id.as_bytes(),
                )
                .await?;
                self.peers.insert(address, connection);
            }
        }
        Ok(())
    }

    pub async fn handshake(&self, peer: &str) -> Result<String> {
        let info_hash = self.torrent.info_hash;
        let peer_connection =
            PeerConnection::try_connection(peer, &info_hash, self.id.as_bytes()).await?;
        Ok(peer_connection.id)
    }

    fn get_piece_len(&self, piece_idx: usize) -> usize {
        if piece_idx == self.torrent.num_pieces() - 1 {
            self.torrent.file_size - piece_idx * self.torrent.piece_len
        } else {
            self.torrent.piece_len
        }
    }

    pub async fn download_file(&mut self, output_path: &str) -> Result<()> {
        if let Err(e) = smol::fs::remove_file(output_path).await {
            eprintln!("Failed to delete file {output_path} with error: {e}")
        }
        self.find_peers().await?;
        // TODO download pieces into separate files and then merge them?
        for piece_idx in 0..self.torrent.num_pieces() {
            eprintln!(
                "Downloading Piece {piece_idx}/{}",
                self.torrent.num_pieces()
            );
            let piece_data = self.download_piece(piece_idx).await?;
            let mut file = smol::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(output_path)
                .await?;
            file.write_all(&piece_data).await?;
        }
        let actual_file_size = smol::fs::metadata(output_path)
            .await
            .context("Failed to get metadata for downloaded file")?
            .len() as usize;

        if actual_file_size != self.torrent.file_size {
            bail!(
                "Downloaded file size mismatch. Expected: {}, Got: {}",
                self.torrent.file_size,
                actual_file_size
            );
        }
        eprintln!("File download completed.");
        Ok(())
    }

    pub async fn download_piece(&mut self, piece_idx: usize) -> Result<Vec<u8>> {
        let num_pieces = self.torrent.num_pieces();
        let piece_len = self.get_piece_len(piece_idx);
        if piece_idx >= num_pieces {
            return Err(anyhow::anyhow!(
                "piece_idx out of bounds, requested: {piece_idx}, num pieces: {num_pieces}"
            ));
        }
        eprintln!(
            "Downloading piece: {piece_idx} with hash {} and len {piece_len}",
            self.torrent.piece_hashes()[piece_idx]
        );

        let mut current_offset = 0;
        let mut bytes_remaining = piece_len;

        let mut block_requests = std::iter::from_fn(move || {
            if bytes_remaining == 0 {
                None
            } else {
                let block_len = PIECE_BLOCK_LEN.min(bytes_remaining);
                let request = BlockRequest {
                    index: piece_idx,
                    offset: current_offset,
                    length: block_len,
                };
                current_offset += block_len;
                bytes_remaining -= block_len;
                Some(request)
            }
        });
        if self.peers.is_empty() {
            eprintln!("No peers found, requesting peers...");
            self.find_peers().await?;
        }

        let mut downloaded_cnt = 0;
        // let mut block_requests = block_requests.skip(11);
        let mut queued_requests = FuturesUnordered::new();
        for connetion in self.peers.values_mut() {
            let Some(request) = block_requests.next() else {
                break;
            };
            queued_requests.push(connetion.get_block(request));
        }

        let mut output = vec![0; piece_len];
        while let Some(maybe_piece) = queued_requests.next().await {
            let Ok((peer, piece_data)) = maybe_piece else {
                let err = maybe_piece.unwrap_err();
                bail!("failed to retrieve block with {err}");
            };
            downloaded_cnt += 1;
            eprintln!("blocks dowloaded {downloaded_cnt}");
            output[piece_data.offset..piece_data.offset + piece_data.data.len()]
                .copy_from_slice(&piece_data.data);
            if let Some(next_block) = block_requests.next() {
                queued_requests.push(peer.get_block(next_block));
            }
        }

        let mut hasher = sha1::Sha1::new();
        hasher.update(&output);
        let calculated_hash: [u8; 20] = hasher.finalize().into();

        let expected_hash = self.torrent.piece_hashes[piece_idx];

        if calculated_hash != expected_hash {
            bail!(
                "Hash mismatch for piece {piece_idx}. Expected: {:?}, Got: {:?}",
                expected_hash,
                calculated_hash
            );
        }
        eprintln!("Hashes match, piece {piece_idx} downloaded!");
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
    type Item = (&'static str, String);
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        let params = vec![
            ("peer_id", self.peer_id),
            ("port", self.port.to_string()),
            ("uploaded", self.uploaded.to_string()),
            ("downloaded", self.downloaded.to_string()),
            ("left", self.left.to_string()),
            ("compact", self.compact.to_string()),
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

#[derive(Debug)]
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

impl From<AddressAndPort> for String {
    fn from(value: AddressAndPort) -> Self {
        format!("{value}")
    }
}

#[derive(Debug, Deserialize)]
struct TrackerFailure {
    #[serde(rename = "failure reason")]
    failure_reason: String,
}
