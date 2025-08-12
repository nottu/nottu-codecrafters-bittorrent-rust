use anyhow::Result;
use bytes::BufMut;
use smol::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug)]
#[allow(dead_code)]
pub struct PeerConnection {
    pub id: String,
    connection: smol::net::TcpStream,
    chocked: bool,
    interested: bool,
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
        Ok(Self {
            id: hex::encode(&response.peer_id),
            connection,
            chocked: true,
            interested: false,
        })
    }

    pub async fn write_message(&mut self, message: PeerMessage) -> Result<()> {
        Ok(self.connection.write_all(&message.into_bytes()).await?)
    }

    pub async fn read_message(&mut self) -> Result<PeerMessage> {
        // read message header (size, and type)
        let mut buf = [0; 5];
        self.connection.read(&mut buf).await?;
        let message_len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let message_type = buf[4];

        eprintln!("message_len: {message_len}, message_type: {message_type}");
        // aleready read 5 bytes, payload size is remaning bytes.
        let payload_size = (message_len - 1) as usize;
        let mut payload_buf = vec![0; payload_size];
        self.connection.read_exact(&mut payload_buf).await?;

        match message_type {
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
}

#[derive(Debug)]
pub struct HandshakeMessage {
    pub hash: Vec<u8>,
    pub peer_id: Vec<u8>,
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
pub enum PeerMessage {
    Unchoke,               // 1
    Interested,            // 2
    Bitfield(Vec<u8>),     // 5
    Request(BlockRequest), // 6
    Piece(Piece),          // 7
}

impl PeerMessage {
    const UNCHOKE_MESSAGE: [u8; 5] = [0, 0, 0, 1, 1];
    const INTERESTED_MESSAGE: [u8; 5] = [0, 0, 0, 1, 2];
    pub fn into_bytes(self) -> Vec<u8> {
        match self {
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

    pub fn is_unchoke(&self) -> bool {
        matches!(self, Self::Unchoke)
    }
    #[allow(dead_code)]
    pub fn is_interested(&self) -> bool {
        matches!(self, Self::Interested)
    }
    pub fn is_bitfield(&self) -> bool {
        matches!(self, Self::Bitfield(_))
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
