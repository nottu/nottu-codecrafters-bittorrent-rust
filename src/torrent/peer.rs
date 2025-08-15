use std::fmt::Display;

use anyhow::{Context, Result, bail};
use bytes::BufMut;
use smol::io::{AsyncReadExt, AsyncWriteExt};

pub mod peers {
    use std::net::{Ipv4Addr, SocketAddrV4};

    use serde::{
        Deserialize, Serialize,
        de::{self, Visitor},
    };

    #[derive(Debug)]
    pub struct Peers(pub Vec<SocketAddrV4>);
    struct PeersVisitor;

    impl<'de> Visitor<'de> for PeersVisitor {
        type Value = Peers;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("6 bytes, the first 4 bytes are the peer's IP address and the last 2 bytes are a peer's port number.")
        }

        fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            if v.len() % 6 != 0 {
                return Err(E::custom(format!("length is {}", v.len())));
            }
            // TODO: use array_chunks when stable; then pattern-match in closure args
            Ok(Peers(
                v.chunks_exact(6)
                    .map(|address_port| {
                        SocketAddrV4::new(
                            Ipv4Addr::new(
                                address_port[0],
                                address_port[1],
                                address_port[2],
                                address_port[3],
                            ),
                            u16::from_be_bytes([address_port[4], address_port[5]]),
                        )
                    })
                    .collect(),
            ))
        }
    }

    impl<'de> Deserialize<'de> for Peers {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: de::Deserializer<'de>,
        {
            deserializer.deserialize_bytes(PeersVisitor)
        }
    }
    impl Serialize for Peers {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            let mut single_silce = Vec::with_capacity(6 * self.0.len());
            for addr in &self.0 {
                single_silce.extend(addr.ip().octets());
                single_silce.extend(addr.port().to_be_bytes());
            }
            serializer.serialize_bytes(&single_silce)
        }
    }
}

#[derive(Debug)]
#[allow(dead_code)]
pub struct Connection {
    pub id: String,
    connection: smol::net::TcpStream,
    chocked: bool,
    interested: bool,
    pieces: Vec<u8>,
}

impl Connection {
    pub async fn try_connection(
        peer: &str,
        info_hash: &[u8; 20],
        client_id: &[u8; 20],
    ) -> Result<Self> {
        let mut connection = smol::net::TcpStream::connect(peer).await?;
        let handshake_msg = HandshakeMessage::new(info_hash.clone(), client_id.clone()).to_bytes();
        connection.write_all(&handshake_msg).await?;

        let mut buf = [0; HandshakeMessage::HANDSHAKE_TOTAL_LEN];
        connection.read(&mut buf).await?;

        let response = HandshakeMessage::try_from_bytes(&buf)?;
        if &response.hash != info_hash {
            return Err(anyhow::anyhow!("Info hash from handshake does not match"));
        }
        let s = Self {
            id: hex::encode(&response.peer_id),
            connection,
            chocked: true,
            interested: false,
            pieces: vec![],
        };
        Ok(s)
    }

    async fn get_available_pieces(&mut self) -> Result<()> {
        let message = self.read_message().await?;
        let Message::Bitfield(bitfiled) = message else {
            // change something else to message type
            return Err(anyhow::anyhow!(
                "Expected Bitfield message, got something else"
            ));
        };
        self.pieces = bitfiled;
        Ok(())
    }

    async fn write_message(&mut self, message: Message) -> Result<()> {
        let bytes = message.into_bytes();
        self.connection.write_all(&bytes).await?;
        Ok(())
    }

    async fn read_message(&mut self) -> Result<Message> {
        log::info!("[{}]: Reading Message", self.id);
        let mut buf = [0; 4];
        self.connection.read_exact(&mut buf).await?;
        // .context("reading message size")?;
        let message_len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        log::info!("[{}]: message_len {message_len}", self.id);

        if message_len == 0 {
            bail!("No message received")
        }

        let mut buf = [0; 1];
        self.connection
            .read_exact(&mut buf)
            .await
            .context("reading message type")?;
        let message_type = buf[0];

        log::info!("[{}]: message_type: {message_type}", self.id);
        // aleready read 5 bytes, payload size is remaning bytes.
        let payload_size = (message_len.saturating_sub(1)) as usize;
        let mut payload_buf = vec![0; payload_size];
        self.connection.read_exact(&mut payload_buf).await?;

        match message_type {
            0 => Ok(Message::Choke),
            1 => Ok(Message::Unchoke),
            2 => Ok(Message::Interested),
            5 => Ok(Message::Bitfield(payload_buf)),
            6 => Ok(Message::Request(PieceRequest::from_bytes(&payload_buf)?)),
            7 => {
                if payload_size < 9 {
                    return Err(anyhow::anyhow!("Not enough bytes in Piece"));
                }
                let index = i32::from_be_bytes(payload_buf[0..4].try_into()?);
                let offset = i32::from_be_bytes(payload_buf[4..8].try_into()?);

                let data = payload_buf[8..].to_vec();
                Ok(Message::Piece(Piece {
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
            return false;
        }

        let bitfield = self.pieces[byte_idx];
        // MSB bitfield.
        // The 0th bit corresponds to the most significant bit (1 << 7),
        // the 1st bit to (1 << 6), and so on, up to the 7th bit (1 << 0).
        let mask = 1 << (7 - bit_pos_in_byte);

        (bitfield & mask) != 0
    }

    pub async fn get_block(&mut self, block_request: PieceRequest) -> Result<(&mut Self, Piece)> {
        // TODO move elsewhere?
        if self.pieces.is_empty() {
            self.get_available_pieces().await?;
        }
        if !self.has_piece(block_request.index as usize) {
            bail!(
                "Peer {} doesn't have piece {}",
                self.id,
                block_request.index
            );
        }

        if !self.interested {
            log::debug!("[{}]: Sending interested message.", self.id);

            // Send Interested message
            if let Err(internal) = self.write_message(Message::Interested).await {
                bail!(format!("Failed to send interested message with {internal}"))
            }

            log::debug!("[{}]: Waiting for unchoke signal.", self.id);

            // Read response message
            let response = self.read_message().await?;

            match response {
                Message::Unchoke => {
                    self.chocked = false;
                    self.interested = true;
                }
                _ => {
                    bail!(
                        "[{}]: Expected unchoke message, got {:?}",
                        self.id,
                        response
                    )
                }
            }
        }

        log::info!("[{}]: Requesting {block_request:?}", &self.id);
        // BlockRequest is a Copy type, so passing it here creates a copy.
        // The original `block_request` remains available for error returns.
        self.write_message(Message::Request(block_request))
            .await
            .context("Failed to send request")?;

        let response = self.read_message().await?;
        // .context(format!("Failed to read response {}", self.id))?;

        // check it's the same piece we requested.
        match response {
            Message::Piece(piece_data) => {
                log::info!("[{}]: Recieved {piece_data}", self.id);
                Ok((self, piece_data))
            }
            Message::Choke => {
                self.chocked = true;
                bail!("Got choked after request")
            }
            _ => bail!("Expected a Piece message after request, got {:?}", response),
        }
    }
}

#[derive(Debug)]
struct HandshakeMessage {
    hash: [u8; 20],
    peer_id: [u8; 20],
}

impl HandshakeMessage {
    // Constants for the BitTorrent handshake protocol
    const PSTR_LEN: u8 = 19;
    const PSTR: &'static [u8] = b"BitTorrent protocol";
    pub const HANDSHAKE_TOTAL_LEN: usize = 1 + Self::PSTR_LEN as usize + 8 + 20 + 20; // 68 bytes
    const EXTENSION_BYTES: [u8; 8] = [0, 0, 0, 0, 0, 16, 0, 0];

    /// Creates a new HandshakeMessage.
    pub fn new(hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        Self { hash, peer_id }
    }

    /// Converts the HandshakeMessage into a byte vector suitable for sending over the network.
    pub fn to_bytes(&self) -> [u8; Self::HANDSHAKE_TOTAL_LEN] {
        let mut buf = [0; Self::HANDSHAKE_TOTAL_LEN];
        let mut cursor = 0;
        buf[cursor] = Self::PSTR_LEN;
        cursor += 1;
        buf[cursor..cursor + Self::PSTR_LEN as usize].copy_from_slice(Self::PSTR);
        cursor += Self::PSTR_LEN as usize;
        buf[cursor..cursor + 8].copy_from_slice(&Self::EXTENSION_BYTES);
        cursor += 8;
        buf[cursor..cursor + 20].copy_from_slice(&self.hash);
        cursor += 20;
        buf[cursor..cursor + 20].copy_from_slice(&self.peer_id);
        buf
    }

    /// Attempts to parse a byte slice into a HandshakeMessage.
    /// Returns an `anyhow::Result` indicating success or failure.
    ///
    /// The input `bytes` should ideally contain at least 68 bytes representing a full handshake.
    /// Trailing bytes after the handshake message will be ignored by this parser,
    /// as it's common for subsequent messages to be concatenated in the same TCP buffer.
    pub fn try_from_bytes(bytes: &[u8]) -> Result<Self> {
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
        if &bytes[cursor..cursor + 8] != Self::EXTENSION_BYTES {
            log::warn!(
                "HandshakeMessage Reserved bytes have non zero values {:?}",
                &bytes[cursor..cursor + 8]
            );
        }
        cursor += 8;

        // 4. Read info_hash
        let hash: [u8; 20] = bytes[cursor..cursor + 20].try_into()?;
        cursor += 20;

        // 5. Read peer_id
        let peer_id: [u8; 20] = bytes[cursor..cursor + 20].try_into()?;

        Ok(Self { hash, peer_id })
    }
}

#[derive(Debug)]
#[repr(u8)]
enum Message {
    Choke = 0,
    Unchoke = 1,
    Interested = 2,
    Bitfield(Vec<u8>) = 5,
    Request(PieceRequest) = 6,
    Piece(Piece) = 7,
}

impl Message {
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
                output.put_slice(&request.as_bytes());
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

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct PieceRequest {
    pub index: u32,
    pub offset: u32,
    pub length: u32,
}

impl PieceRequest {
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

        let index = u32::from_be_bytes(index_bytes);
        let begin = u32::from_be_bytes(begin_bytes);
        let length = u32::from_be_bytes(length_bytes);

        Ok(Self {
            index,
            offset: begin,
            length,
        })
    }
    pub fn as_bytes(&self) -> [u8; Self::BYTE_SIZE] {
        let mut buf = [0; Self::BYTE_SIZE];
        buf[0..4].copy_from_slice(&self.index.to_be_bytes());
        buf[4..8].copy_from_slice(&self.offset.to_be_bytes());
        buf[8..12].copy_from_slice(&self.length.to_be_bytes());
        buf
    }
}

#[derive(Debug)]
pub struct Piece {
    pub index: usize,
    pub offset: usize,
    pub data: Vec<u8>,
}

impl Display for Piece {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Piece {{index: {}, offset: {}, data_len: {}}}",
            self.index,
            self.offset,
            self.data.len()
        )
    }
}

// type PeerRequestResult = Result<(String, Piece), PeerError>;

// enum PeerError {
//     Chocked,
//     ForceClosed,
// }

// pub struct PeerPool {
//     peer_map: std::collections::HashMap<String, PeerConnection>,
//     queued_requests: futures::stream::FuturesUnordered<
//         Box<dyn std::future::Future<Output = PeerRequestResult> + Send>,
//     >,
//     available_peers: HashSet<String>,
// }
