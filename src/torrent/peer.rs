use std::{collections::HashSet, usize};

use anyhow::{Result, bail};
use bytes::BufMut;
use smol::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug)]
#[allow(dead_code)]
pub struct PeerConnection {
    pub id: String,
    ip_addr: String,
    info_hash: Vec<u8>,
    client_id: Vec<u8>,
    connection: smol::net::TcpStream,
    chocked: bool,
    interested: bool,
    pieces: Vec<u8>,
}

impl PeerConnection {
    pub async fn try_connection(peer: &str, info_hash: &[u8], client_id: &[u8]) -> Result<Self> {
        let mut connection = smol::net::TcpStream::connect(peer).await?;
        let handshake_msg =
            HandshakeMessage::new(info_hash.to_vec(), client_id.to_vec()).to_bytes();
        connection.write_all(&handshake_msg).await?;

        let mut buf = [0; HandshakeMessage::HANDSHAKE_TOTAL_LEN];
        connection.read(&mut buf).await?;

        let response = HandshakeMessage::try_from_bytes(&buf)?;
        if response.hash != info_hash {
            return Err(anyhow::anyhow!("Info hash from handshake does not match"));
        }
        let mut s = Self {
            id: hex::encode(&response.peer_id),
            ip_addr: peer.to_owned(),
            info_hash: info_hash.to_vec(),
            client_id: client_id.to_vec(),
            connection,
            chocked: true,
            interested: false,
            pieces: vec![],
        };
        let message = s.read_message().await?;
        let PeerMessage::Bitfield(bitfiled) = message else {
            // change something else to message type
            return Err(anyhow::anyhow!(
                "Expected Bitfield message, got something else"
            ));
        };
        s.pieces = bitfiled;
        Ok(s)
    }

    async fn write_message(&mut self, message: PeerMessage) -> Result<()> {
        match self.connection.write_all(&message.into_bytes()).await {
            Ok(_) => Ok(()),
            Err(err) => {
                let new_self =
                    Self::try_connection(&self.ip_addr, &self.info_hash, &self.client_id).await?;
                self.id = new_self.id;
                self.chocked = true;
                self.interested = false;
                self.connection = new_self.connection;
                bail!("Sleeping for one second due to error: {err}")
            }
        }
    }

    async fn read_message(&mut self) -> Result<PeerMessage> {
        // read message header (size, and type)
        eprintln!("reading response");
        let mut buf = [0; 5];
        self.connection.read_exact(&mut buf).await?;
        let message_len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let message_type = buf[4];

        eprintln!("message_len: {message_len}, message_type: {message_type}");
        // aleready read 5 bytes, payload size is remaning bytes.
        let payload_size = (message_len.saturating_sub(1)) as usize;
        let mut payload_buf = vec![0; payload_size];
        self.connection.read_exact(&mut payload_buf).await?;

        match message_type {
            0 => Ok(PeerMessage::Choke),
            1 => Ok(PeerMessage::Unchoke),
            2 => Ok(PeerMessage::Interested),
            5 => Ok(PeerMessage::Bitfield(payload_buf)),
            6 => Ok(PeerMessage::Request(BlockRequest::from_bytes(
                &payload_buf,
            )?)),
            7 => {
                if payload_size < 9 {
                    return Err(anyhow::anyhow!("Not enough bytes in Piece"));
                }
                let index = i32::from_be_bytes(payload_buf[0..4].try_into()?);
                let offset = i32::from_be_bytes(payload_buf[4..8].try_into()?);

                let data = payload_buf[8..].to_vec();
                Ok(PeerMessage::Piece(Piece {
                    index: index as usize,
                    offset: offset as usize,
                    data,
                }))
            }
            _ => Err(anyhow::anyhow!("Unknown message type {message_type}",)),
        }
    }

    pub fn has_piece(&self, idx: usize) -> bool {
        let byte_idx = idx / 8;
        let bit_pos_in_byte = idx % 8;

        if byte_idx >= self.pieces.len() {
            // The piece index is out of the bounds of the received bitfield.
            // This implies the peer doesn't have this piece (or at least hasn't
            // indicated it in its bitfield).
            return false;
        }

        let byte = self.pieces[byte_idx];
        // BitTorrent bitfields are typically MSB-first.
        // The 0th bit corresponds to the most significant bit (1 << 7),
        // the 1st bit to (1 << 6), and so on, up to the 7th bit (1 << 0).
        let mask = 1 << (7 - bit_pos_in_byte);

        (byte & mask) != 0
    }

    pub async fn get_block(
        &mut self,
        block_request: BlockRequest,
    ) -> Result<(&mut Self, Piece), (String, BlockRequest, &mut Self)> {
        if !self.has_piece(block_request.index) {
            return Err((
                format!(
                    "Peer {} doesn't have piece {}",
                    self.id, block_request.index
                ),
                block_request,
                self,
            ));
        }

        if !self.interested || self.chocked {
            eprintln!("Letting peer {} know we're interested", self.id);

            // Send Interested message
            if let Err(internal) = self.write_message(PeerMessage::Interested).await {
                return Err((
                    format!("Failed to send interested message with {internal}"),
                    block_request,
                    self,
                ));
            }

            eprintln!("Waiting for unchoke signal");

            // Read response message
            let response = match self.read_message().await {
                Ok(msg) => msg,
                Err(internal) => {
                    return Err((format!("{internal}"), block_request, self));
                }
            };

            match response {
                PeerMessage::Unchoke => {
                    self.chocked = false;
                    self.interested = true;
                }
                _ => {
                    return Err((
                        format!("Expected unchoke message, got {:?}", response),
                        block_request,
                        self,
                    ));
                }
            }
        }

        if self.chocked {
            return Err((format!("Still choked! Now what?"), block_request, self));
        }

        eprintln!("requesting piece {block_request:?}");
        // BlockRequest is a Copy type, so passing it here creates a copy.
        // The original `block_request` remains available for error returns.
        if let Err(internal) = self
            .write_message(PeerMessage::Request(block_request))
            .await
        {
            return Err((
                format!("Failed to send request message with {internal}"),
                block_request,
                self,
            ));
        }

        let response = match self.read_message().await {
            Ok(msg) => msg,
            Err(internal) => {
                return Err((
                    format!("Failed to read response message: {internal}"),
                    block_request,
                    self,
                ));
            }
        };

        // check it's the same piece we requested.
        match response {
            PeerMessage::Piece(piece_data) => {
                if piece_data.index != block_request.index
                    || piece_data.offset != block_request.offset
                    || piece_data.data.len() != block_request.length
                {
                    return Err((
                        format!(
                            "recieved a different piece than requested. Expected {block_request:?}\nGot: index: {}, offset: {}, length: {}",
                            piece_data.index,
                            piece_data.offset,
                            piece_data.data.len()
                        ),
                        block_request,
                        self,
                    ));
                } else {
                    Ok((self, piece_data))
                }
            }
            PeerMessage::Choke => {
                self.chocked = true;
                return Err((
                    format!("Got choked after request, sleeping for 1 second before retrying"),
                    block_request,
                    self,
                ));
            }
            _ => {
                return Err((
                    format!("Expected a Piece message after request, got {:?}", response),
                    block_request,
                    self,
                ));
            }
        }
    }
}

#[derive(Debug)]
struct HandshakeMessage {
    hash: Vec<u8>,
    peer_id: Vec<u8>,
}

impl HandshakeMessage {
    // Constants for the BitTorrent handshake protocol
    const PSTR_LEN: u8 = 19;
    const PSTR: &'static [u8] = b"BitTorrent protocol";
    pub const HANDSHAKE_TOTAL_LEN: usize = 1 + Self::PSTR_LEN as usize + 8 + 20 + 20; // 68 bytes
    const RESERVED_BYTES: [u8; 8] = [0u8; 8];

    /// Creates a new HandshakeMessage.
    /// The `hash` and `peer_id` should each be 20 bytes long.
    pub fn new(hash: Vec<u8>, peer_id: Vec<u8>) -> Self {
        assert_eq!(20, hash.len());
        assert_eq!(20, peer_id.len());
        Self { hash, peer_id }
    }

    /// Converts the HandshakeMessage into a byte vector suitable for sending over the network.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(Self::HANDSHAKE_TOTAL_LEN);

        // pstrlen (length of protocol string)
        buf.push(Self::PSTR_LEN);

        // pstr (protocol string: "BitTorrent protocol")
        buf.extend_from_slice(Self::PSTR);

        // reserved bytes
        buf.extend_from_slice(&Self::RESERVED_BYTES);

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
        if &bytes[cursor..cursor + 8] != Self::RESERVED_BYTES {
            // bail!(
            //     "Reserved bytes have non zero values {:?}",
            //     &bytes[cursor..cursor + 8]
            // );
        }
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
        if peer_id.len() != 20 {
            // Defensive check
            bail!(
                "Peer ID has incorrect length: expected 20, got {}",
                peer_id.len()
            );
        }

        Ok(Self { hash, peer_id })
    }
}

#[derive(Debug)]
enum PeerMessage {
    Choke,                 // 0
    Unchoke,               // 1
    Interested,            // 2
    Bitfield(Vec<u8>),     // 5
    Request(BlockRequest), // 6
    Piece(Piece),          // 7
}

impl PeerMessage {
    const CHOKE_MESSAGE: [u8; 5] = [0, 0, 0, 1, 0];
    const UNCHOKE_MESSAGE: [u8; 5] = [0, 0, 0, 1, 1];
    const INTERESTED_MESSAGE: [u8; 5] = [0, 0, 0, 1, 2];
    fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::Choke => Vec::from(Self::CHOKE_MESSAGE),
            Self::Unchoke => Vec::from(Self::UNCHOKE_MESSAGE),
            Self::Interested => Vec::from(Self::INTERESTED_MESSAGE),
            Self::Bitfield(v) => {
                let mut output = Vec::with_capacity(v.len() + 4);
                output.put_slice(&(v.len() as u32).to_be_bytes());
                output.push(5); // message id
                output.put_slice(&v);
                output
            }
            Self::Request(request) => {
                let mut output = Vec::with_capacity(4 + 1 + 12); // 4 bytes for length prefix, 1 for message ID, 12 for payload
                let message_len: u32 = 1 + 4 + 4 + 4; // 1 (message ID) + 4 (index) + 4 (begin) + 4 (length) = 13
                output.put_slice(&message_len.to_be_bytes());
                output.push(6); // Message ID for Request
                output.put_slice(&(request.index as u32).to_be_bytes());
                output.put_slice(&(request.offset as u32).to_be_bytes());
                output.put_slice(&(request.length as u32).to_be_bytes());
                output
            }
            Self::Piece(piece) => {
                let mut output = Vec::with_capacity(4 + 1 + piece.data.len() + 8);
                let message_len: u32 = (output.len() - 4) as u32;
                output.put_slice(&message_len.to_be_bytes());
                output.push(7); // Message ID for Request
                output.put_slice(&(piece.index as u32).to_be_bytes());
                output.put_slice(&(piece.offset as u32).to_be_bytes());
                output.put_slice(&piece.data);
                output
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct BlockRequest {
    pub index: usize,
    pub offset: usize,
    pub length: usize,
}

impl BlockRequest {
    pub const BYTE_SIZE: usize = 12;
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        use anyhow::bail;

        if bytes.len() < Self::BYTE_SIZE {
            bail!(
                "BlockRequest bytes too short: expected at least 12 bytes, got {}",
                bytes.len()
            );
        }

        let index_bytes: [u8; 4] = bytes[0..4].try_into()?;
        let begin_bytes: [u8; 4] = bytes[4..8].try_into()?;
        let length_bytes: [u8; 4] = bytes[8..12].try_into()?;

        let index = u32::from_be_bytes(index_bytes) as usize;
        let begin = u32::from_be_bytes(begin_bytes) as usize;
        let length = u32::from_be_bytes(length_bytes) as usize;

        Ok(Self {
            index,
            offset: begin,
            length,
        })
    }
}

#[derive(Debug)]
pub struct Piece {
    pub index: usize,
    pub offset: usize,
    pub data: Vec<u8>,
}

pub struct PeerPool {
    peers: HashSet<PeerConnection>,
}
