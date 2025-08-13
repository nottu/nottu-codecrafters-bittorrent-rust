use anyhow::{Ok, Result, bail};
use clap::{Parser, Subcommand};
use std::{collections::BTreeMap, path::PathBuf};

use crate::torrent::{Magnet, Torrent};

mod torrent;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
#[clap(rename_all = "snake_case")]
enum Command {
    Decode {
        value: String,
    },
    Info {
        torrent: PathBuf,
    },
    Peers {
        torrent: PathBuf,
    },
    Handshake {
        torrent: PathBuf,
        peer: String,
    },
    DownloadPiece {
        #[arg(short)]
        output: PathBuf,
        torrent: PathBuf,
        piece: usize,
    },
    Download {
        #[arg(short)]
        output: PathBuf,
        torrent: PathBuf,
    },
    MagnetParse {
        magnet: String,
    },
    MagnetHandshake {
        magnet: String,
    },
}

fn main() -> Result<()> {
    env_logger::builder()
        .format_source_path(false)
        .format_file(true)
        .format_target(false)
        .format_timestamp(None)
        .format_line_number(true)
        .init();
    let args = Args::parse();

    match args.command {
        Command::Decode { value } => {
            let decoded_value = decode_to_string(serde_bencode::from_str(&value)?)?;
            println!("{}", decoded_value);
        }
        Command::Info { torrent } => {
            let torrent = Torrent::try_new_from_file(&torrent)?;
            println!("{}", torrent.info());
        }
        Command::Peers { torrent } => smol::block_on(async {
            let torrent = Torrent::try_new_from_file(&torrent)?;
            let client = torrent::Client::new(torrent);
            for peer in client.list_peers().await?.0 {
                println!("{peer}");
            }
            Ok(())
        })?,
        Command::Handshake { torrent, peer } => smol::block_on(async {
            let torrent = Torrent::try_new_from_file(&torrent)?;
            let client = torrent::Client::new(torrent);
            let peer_id = client.handshake(&peer).await?;
            println!("Peer ID: {peer_id}");
            Ok(())
        })?,
        Command::DownloadPiece {
            output,
            torrent,
            piece,
        } => smol::block_on(async {
            let torrent = Torrent::try_new_from_file(&torrent)?;
            let mut client = torrent::Client::new(torrent);

            let data = client.download_piece(piece).await?;
            std::fs::write(&output, &data)?;
            Ok(())
        })?,
        Command::Download { output, torrent } => smol::block_on(async {
            let torrent = Torrent::try_new_from_file(&torrent)?;
            let mut client = torrent::Client::new(torrent);
            client.download_file(&output).await?;
            Ok(())
        })?,
        Command::MagnetParse { magnet } => {
            let magnet = Magnet::new(&magnet)?;
            println!(
                "Tracker URL: {}\nInfo Hash: {}",
                magnet.tracker_url, magnet.info_hash
            );
        }
        Command::MagnetHandshake { magnet } => smol::block_on(async {
            let torrent: Torrent = Magnet::new(&magnet)?.try_into()?;
            let client = torrent::Client::new(torrent);
            let peer_list = client.list_peers().await?;
            if peer_list.0.is_empty() {
                bail!("No peers")
            }
            let peer_id = client.handshake(&peer_list.0[0].to_string()).await?;
            println!("Peer ID: {peer_id}");
            Ok(())
        })?,
    };
    Ok(())
}

pub fn decode_to_string(encoded_value: serde_bencode::value::Value) -> Result<String> {
    Ok(match encoded_value {
        serde_bencode::value::Value::Int(val) => format!("{}", val),
        serde_bencode::value::Value::Bytes(bytes) => {
            format!(
                "\"{}\"",
                String::from_utf8(bytes.clone()).unwrap_or(format!("{:?}", bytes))
            )
        }
        serde_bencode::value::Value::List(list) => {
            let vals = list
                .into_iter()
                .map(decode_to_string)
                .collect::<Result<Vec<String>>>()?
                .join(",");
            format!("[{vals}]")
        }
        serde_bencode::value::Value::Dict(hash_map) => {
            // create a btree map so output can be sorted...
            let mut btree_map = BTreeMap::new();
            for (key, value) in hash_map.into_iter() {
                btree_map.insert(key, value);
            }
            let key_vals = btree_map
                .into_iter()
                .map(|(key, val)| {
                    Ok(format!(
                        "\"{}\":{}",
                        String::from_utf8(key).unwrap_or("err".to_string()),
                        decode_to_string(val)?,
                    ))
                })
                .collect::<Result<Vec<String>>>()?
                .join(",");
            format!("{{{key_vals}}}")
        }
    })
}
