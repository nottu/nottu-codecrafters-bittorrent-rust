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
            let encoded_value = &args[2];
            let decoded_value = decode_to_string(serde_bencode::from_str(encoded_value)?)?;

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
        "test" => Ok(smol::block_on(async {
            let torrent = Torrent {
                tracker_url: "http://bittorrent-test-tracker.codecrafters.io/announce".to_string(),
                _created_by: Some("mktorrent 1.1".to_string()),
                info_hash: [
                    112, 237, 202, 194, 97, 26, 136, 41, 235, 244, 103, 166, 132, 159, 93, 132, 8,
                    217, 216, 244,
                ],
                file_size: 2549700,
                piece_len: 262144,
                piece_hashes: vec![
                    [
                        1, 204, 23, 187, 230, 15, 165, 165, 47, 100, 189, 95, 91, 100, 217, 146,
                        134, 213, 10, 165,
                    ],
                    [
                        131, 143, 112, 60, 247, 246, 240, 141, 28, 73, 126, 211, 144, 223, 120,
                        249, 13, 95, 117, 102,
                    ],
                    [
                        69, 191, 16, 151, 75, 88, 22, 73, 30, 48, 98, 139, 120, 163, 130, 202, 54,
                        196, 224, 95,
                    ],
                    [
                        132, 190, 75, 216, 85, 179, 75, 206, 220, 12, 110, 152, 246, 109, 62, 124,
                        99, 53, 61, 30,
                    ],
                    [
                        134, 66, 122, 201, 77, 110, 79, 33, 166, 208, 214, 200, 183, 255, 164, 195,
                        147, 195, 177, 49,
                    ],
                    [
                        124, 112, 205, 95, 68, 209, 172, 85, 5, 203, 133, 93, 82, 108, 235, 15, 95,
                        28, 213, 227,
                    ],
                    [
                        55, 150, 171, 5, 175, 31, 168, 116, 23, 58, 10, 108, 18, 152, 98, 90, 212,
                        123, 79, 230,
                    ],
                    [
                        39, 42, 143, 248, 252, 134, 91, 5, 61, 151, 74, 120, 104, 20, 20, 179, 128,
                        119, 215, 177,
                    ],
                    [
                        176, 113, 40, 211, 166, 1, 128, 98, 191, 231, 121, 219, 150, 211, 169, 60,
                        5, 251, 129, 212,
                    ],
                    [
                        122, 255, 201, 79, 9, 133, 185, 133, 235, 136, 138, 54, 236, 146, 101, 40,
                        33, 162, 27, 228,
                    ],
                ],
            };
            let mut client = torrent::Client::new(torrent);

            let _data = client.download_piece(0).await?;
            Ok(())
        })?),
        _ => Err(anyhow::anyhow!("unknown command: {}", args[1])),
    }
}
