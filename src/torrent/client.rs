use std::{collections::HashMap, io::Write, path::PathBuf};

use anyhow::{Context, Result, bail};
use futures::stream::FuturesUnordered;
use serde::Deserialize;
use sha1::Digest;
use smol::stream::StreamExt;

use crate::torrent::{
    PIECE_BLOCK_LEN,
    peer::{PeerConnection, PieceRequest, peers::Peers},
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
        let id = "some_random_peer_id2".to_string();
        let client = reqwest::Client::new();

        Self {
            id,
            client,
            torrent,
            peers: HashMap::new(),
        }
    }

    pub async fn list_peers(&self) -> Result<Peers> {
        log::debug!("Finding Peers");

        let params = TrackerRequest {
            info_hash: self.torrent.info_hash.clone(),
            peer_id: self.id.clone(),
            port: 6881,
            // TODO: properly set uploaded and downloaded
            uploaded: 0,
            downloaded: 0,
            left: self.torrent.file_size,
            compact: 1,
        }
        .as_query_string();
        let url: reqwest::Url = {
            let mut url = reqwest::Url::parse(&self.torrent.tracker_url)?;
            url.set_query(Some(&params));
            url
        };
        log::debug!("Tracker URL: {url}");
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
        Ok(tracker_response.peers)
    }

    pub async fn find_peers(&mut self) -> Result<()> {
        let mut connection_futures: FuturesUnordered<_> = self
            .list_peers()
            .await?
            .0
            .into_iter()
            .map(|addr| addr.to_string())
            .filter(|addr| !self.peers.contains_key(addr.as_str()))
            .map(|addr| {
                let connection_request = async || -> Result<(String, PeerConnection)> {
                    log::debug!("Found new peer with address: {addr}");
                    log::debug!("Attempting connection to {addr}");
                    let connection = PeerConnection::try_connection(
                        &addr,
                        &self.torrent.info_hash,
                        self.id.as_bytes(),
                    )
                    .await?;
                    log::debug!("Connected to peer {addr}, peer_id: {}", connection.id);
                    Ok((addr, connection))
                };
                connection_request()
            })
            .collect();
        while let Some(result) = connection_futures.next().await {
            match result {
                Ok((addr, connection)) => {
                    self.peers.insert(addr, connection);
                }
                Err(e) => {
                    log::error!("Failed to connect to peer: {}", e);
                }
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

    pub async fn download_file(&mut self, output_path: &PathBuf) -> Result<()> {
        if let Err(e) = std::fs::remove_file(output_path) {
            log::warn!("Failed to delete file {:?} with error: {e}", output_path)
        }
        self.find_peers().await?;
        // TODO download pieces into separate files and then merge them?
        for piece_idx in 0..self.torrent.num_pieces() {
            let piece_data = self.download_piece(piece_idx).await?;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(output_path)?;
            file.write_all(&piece_data)?;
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
        log::info!("File download completed.");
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
        log::debug!(
            "Downloading piece: {} with hash {} and len {piece_len}",
            piece_idx + 1,
            self.torrent.piece_hashes()[piece_idx]
        );

        let mut current_offset = 0;
        let mut bytes_remaining = piece_len;

        let mut block_requests = std::iter::from_fn(move || {
            if bytes_remaining == 0 {
                None
            } else {
                let block_len = PIECE_BLOCK_LEN.min(bytes_remaining);
                let request = PieceRequest {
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
        let num_blocks = (piece_len + PIECE_BLOCK_LEN / 2) / PIECE_BLOCK_LEN;
        while let Some(maybe_piece) = queued_requests.next().await {
            let Ok((peer, piece_data)) = maybe_piece else {
                let err = maybe_piece.unwrap_err();
                bail!("Failed to retrieve block with {err}");
            };
            downloaded_cnt += 1;
            log::debug!("Blocks Downloaded: [{downloaded_cnt}/{num_blocks}]");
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
        log::debug!("Hashes match, piece {piece_idx} downloaded!");

        Ok(output)
    }

    fn get_piece_len(&self, piece_idx: usize) -> usize {
        if piece_idx == self.torrent.num_pieces() - 1 {
            self.torrent.file_size - piece_idx * self.torrent.piece_len
        } else {
            self.torrent.piece_len
        }
    }
}

struct TrackerRequest {
    info_hash: [u8; 20],
    peer_id: String,
    port: u16,
    uploaded: usize,
    downloaded: usize,
    left: usize,
    compact: u8,
}

impl TrackerRequest {
    fn as_query_string(self) -> String {
        format!(
            "info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact={}",
            url::form_urlencoded::byte_serialize(&self.info_hash).collect::<String>(),
            self.peer_id,
            self.port,
            self.uploaded,
            self.downloaded,
            self.left,
            self.compact
        )
    }
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct TrackerResponse {
    interval: Option<usize>,
    peers: Peers,
    min_interval: Option<usize>,
    complete: Option<usize>,
    incomplete: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct TrackerFailure {
    #[serde(rename = "failure reason")]
    failure_reason: String,
}
