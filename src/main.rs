use std::{collections::BTreeMap, env};

use anyhow::{Ok, Result, bail};

use crate::torrent::{Magnet, Torrent};

mod torrent;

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

fn main() -> Result<()> {
    env_logger::builder()
        .format_source_path(false)
        .format_file(true)
        .format_target(false)
        .format_timestamp(None)
        .format_line_number(true)
        .init();

    let args: Vec<String> = env::args().collect();
    let command = &args[1];

    match command.as_str() {
        "decode" => {
            let decoded_value = decode_to_string(serde_bencode::from_str(&args[2])?)?;
            println!("{}", decoded_value);
            Ok(())
        }
        "info" => {
            let torrent = Torrent::try_new_from_file(&args[2])?;
            println!("{}", torrent.info());
            Ok(())
        }
        "peers" => peers(&args[2]),
        "handshake" => handshake(&args[2], &args[3]),
        "download_piece" => download_piece(&args[4], &args[3], args[5].parse::<usize>()?),
        "download" => download(&args[4], &args[3]),
        "magnet_parse" => magnet_parse(&args[2]),
        "magnet_handshake" => magnet_handshake(&args[2]),
        _ => Err(anyhow::anyhow!("unknown command: {}", args[1])),
    }
}

fn peers(file_path: &str) -> Result<()> {
    smol::block_on(async {
        let torrent = Torrent::try_new_from_file(file_path)?;
        let client = torrent::Client::new(torrent);
        for peer in client.list_peers().await?.0 {
            println!("{peer}");
        }
        Ok(())
    })
}

fn handshake(file_path: &str, peer_addr: &str) -> Result<()> {
    smol::block_on(async {
        let torrent = Torrent::try_new_from_file(file_path)?;
        let client = torrent::Client::new(torrent);
        let peer_id = client.handshake(peer_addr).await?;
        println!("Peer ID: {peer_id}");
        Ok(())
    })
}

fn download_piece(file_path: &str, output_path: &str, piece_idx: usize) -> Result<()> {
    smol::block_on(async {
        let torrent = Torrent::try_new_from_file(file_path)?;
        let mut client = torrent::Client::new(torrent);

        let data = client.download_piece(piece_idx).await?;
        std::fs::write(output_path, &data)?;
        Ok(())
    })
}

fn download(file_path: &str, output_path: &str) -> Result<()> {
    smol::block_on(async {
        let torrent = Torrent::try_new_from_file(file_path)?;
        let mut client = torrent::Client::new(torrent);
        client.download_file(output_path).await?;
        Ok(())
    })
}

fn magnet_parse(magnet_link: &str) -> Result<()> {
    let magnet = Magnet::new(magnet_link)?;
    println!(
        "Tracker URL: {}\nInfo Hash: {}",
        magnet.tracker_url, magnet.info_hash
    );
    Ok(())
}

fn magnet_handshake(magnet_link: &str) -> Result<()> {
    let torrent: Torrent = Magnet::new(magnet_link)?.try_into()?;
    smol::block_on(async {
        let client = torrent::Client::new(torrent);
        let peer_list = client.list_peers().await?;
        if peer_list.0.is_empty() {
            bail!("No peers")
        }
        let peer_id = client.handshake(&peer_list.0[0].to_string()).await?;
        println!("Peer ID: {peer_id}");
        Ok(())
    })
}
