pub mod client;
mod peer;
pub use client::Client;

pub mod torrent;
pub use torrent::Torrent;

const PIECE_BLOCK_LEN: usize = 16 * 1024;
