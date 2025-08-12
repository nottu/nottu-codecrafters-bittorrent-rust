use std::{collections::BTreeMap, env};

use anyhow::{Ok, Result};

use crate::torrent::Torrent;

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
        "peers" => Ok(smol::block_on(async {
            let torrent = Torrent::try_new_from_file(&args[2])?;
            let client = torrent::Client::new(torrent);
            for peer in client.list_peers().await? {
                println!("{peer}");
            }
            Ok(())
        })?),
        "handshake" => Ok(smol::block_on(async {
            let torrent = Torrent::try_new_from_file(&args[2])?;
            let client = torrent::Client::new(torrent);
            let peer_id = client.handshake(&args[3]).await?;
            println!("Peer ID: {peer_id}");
            Ok(())
        })?),
        "download_piece" => Ok(smol::block_on(async {
            let output_path = &args[3];
            let piece_index = args[5].parse::<usize>()?;

            let torrent = Torrent::try_new_from_file(&args[4])?;
            let mut client = torrent::Client::new(torrent);

            let data = client.download_piece(piece_index).await?;
            std::fs::write(output_path, &data)?;
            Ok(())
        })?),
        "download" => Ok(smol::block_on(async {
            let output_path = &args[3];

            let torrent = Torrent::try_new_from_file(&args[4])?;
            let mut client = torrent::Client::new(torrent);

            client.download_file(output_path).await?;
            Ok(())
        })?),
        _ => Err(anyhow::anyhow!("unknown command: {}", args[1])),
    }
}
