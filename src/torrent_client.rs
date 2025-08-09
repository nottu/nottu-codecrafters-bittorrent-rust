use std::{fmt::Display, fs::File, io::Read, net::Ipv4Addr};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use smol::io::{AsyncReadExt, AsyncWriteExt};

use crate::meta_info::Torrent;

pub struct Client {
    id: String,
    client: reqwest::Client,
    torrent: Torrent,
}

impl Client {
    pub fn new(torrent: Torrent) -> Self {
        // let hostname = hostname::get().unwrap();
        // let hostname = hostname.into_string().unwrap();

        let id = "some_random_peer_id1".to_string();
        // dbg!(id.len());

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
        let mut stream = smol::net::TcpStream::connect(peer).await?;

        let info_hash = self.torrent.info.hash()?;

        let handshake_msg =
            BitTorrentHandshakeMessage::new(info_hash.clone(), self.id.as_bytes().to_vec())
                .to_bytes();

        stream.write_all(&handshake_msg).await?;

        let mut buf = [0; BitTorrentHandshakeMessage::HANDSHAKE_TOTAL_LEN];
        stream.read(&mut buf).await?;

        let response = BitTorrentHandshakeMessage::try_from_bytes(&buf)?;
        if response.hash != info_hash {
            return Err(anyhow::anyhow!("Info hash from handshake does not match"));
        }

        Ok(hex::encode(&response.peer_id))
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

#[derive(Debug)]
struct BitTorrentHandshakeMessage {
    _reserved: [u8; 8],
    hash: Vec<u8>,
    peer_id: Vec<u8>,
}

impl BitTorrentHandshakeMessage {
    // Constants for the BitTorrent handshake protocol
    const PSTR_LEN: u8 = 19;
    const PSTR: &'static [u8] = b"BitTorrent protocol";
    const HANDSHAKE_TOTAL_LEN: usize = 1 + Self::PSTR_LEN as usize + 8 + 20 + 20; // 68 bytes

    /// Creates a new HandshakeMessage.
    /// The `hash` and `peer_id` should each be 20 bytes long.
    fn new(hash: Vec<u8>, peer_id: Vec<u8>) -> Self {
        assert_eq!(20, hash.len());
        assert_eq!(20, peer_id.len());
        Self {
            _reserved: [0; 8],
            hash,
            peer_id,
        }
    }

    /// Converts the HandshakeMessage into a byte vector suitable for sending over the network.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(Self::HANDSHAKE_TOTAL_LEN);

        // pstrlen (length of protocol string)
        buf.push(Self::PSTR_LEN);

        // pstr (protocol string: "BitTorrent protocol")
        buf.extend_from_slice(Self::PSTR);

        // reserved bytes
        buf.extend_from_slice(&self._reserved);

        // info_hash (20-byte SHA1 hash of the torrent's info dictionary)
        buf.extend_from_slice(&self.hash);

        // peer_id (20-byte ID of the client)
        buf.extend_from_slice(&self.peer_id);

        buf
    }

    /// Attempts to parse a byte slice into a HandshakeMessage.
    /// Returns an `anyhow::Result` indicating success or failure.
    ///
    /// The input `bytes` should ideally contain at least 68 bytes representing a full handshake.
    /// Trailing bytes after the handshake message will be ignored by this parser,
    /// as it's common for subsequent messages to be concatenated in the same TCP buffer.
    pub fn try_from_bytes(bytes: &[u8]) -> Result<Self> {
        use anyhow::bail;

        if bytes.len() != Self::HANDSHAKE_TOTAL_LEN {
            bail!(
                "Handshake message too short: expected at least {} bytes, got {}",
                Self::HANDSHAKE_TOTAL_LEN,
                bytes.len()
            );
        }

        let mut cursor = 0;

        // 1. Read pstrlen
        let pstrlen_byte = bytes[cursor];
        cursor += 1;

        if pstrlen_byte != Self::PSTR_LEN {
            bail!(
                "Invalid pstrlen: expected {}, got {}",
                Self::PSTR_LEN,
                pstrlen_byte
            );
        }

        // 2. Read pstr
        let protocol_name_bytes = &bytes[cursor..cursor + Self::PSTR_LEN as usize];
        cursor += Self::PSTR_LEN as usize;

        if protocol_name_bytes != Self::PSTR {
            bail!(
                "Invalid protocol name: expected '{:?}', got '{:?}'",
                Self::PSTR,
                protocol_name_bytes
            );
        }

        // 3. Read reserved bytes
        let mut reserved = [0u8; 8];
        reserved.copy_from_slice(&bytes[cursor..cursor + 8]);
        cursor += 8;

        // 4. Read info_hash
        let hash = bytes[cursor..cursor + 20].to_vec();
        cursor += 20;
        if hash.len() != 20 {
            // Defensive check
            bail!(
                "Info hash has incorrect length: expected 20, got {}",
                hash.len()
            );
        }

        // 5. Read peer_id
        let peer_id = bytes[cursor..cursor + 20].to_vec();
        // cursor += 20;
        if peer_id.len() != 20 {
            // Defensive check
            bail!(
                "Peer ID has incorrect length: expected 20, got {}",
                peer_id.len()
            );
        }

        Ok(Self {
            _reserved: reserved,
            hash,
            peer_id,
        })
    }
}
