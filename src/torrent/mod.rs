pub mod client;
mod peer;
pub use client::Client;

pub mod torrent;
pub use torrent::Torrent;
pub mod magnet;
pub use magnet::Magnet;

const PIECE_BLOCK_LEN: usize = 16 * 1024;
