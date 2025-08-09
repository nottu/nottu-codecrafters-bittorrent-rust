use std::{collections::BTreeMap, env, fs::File, io::Read};

use anyhow::{Ok, Result};

use crate::meta_info::Torrent;

mod meta_info;
mod torrent_client;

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
            let mut torrent_file = File::open(&args[2])?;

            let mut buf = Vec::new();
            torrent_file.read_to_end(&mut buf)?;

            let bencoded: meta_info::Torrent = serde_bencode::from_bytes(&buf)?;
            println!("{}", bencoded);

            debug_assert_eq!(buf, serde_bencode::to_bytes(&bencoded).unwrap());
            Ok(())
        }
        "peers" => {
            let client = torrent_client::Client::from_path(&args[2])?;
            Ok(smol::block_on(async {
                let peers = client.get_trackers().await?;
                for peer in peers {
                    println!("{peer}");
                }
                Ok(())
            })?)
        }
        "handshake" => Ok(smol::block_on(async {
            let client = torrent_client::Client::from_path(&args[2])?;
            let peer_id = client.handshake(&args[3]).await?;
            println!("Peer ID: {peer_id}");
            Ok(())
        })?),
        "test" => {
            let torrent_bytes: [u8; 265] = [
                100, 56, 58, 97, 110, 110, 111, 117, 110, 99, 101, 53, 53, 58, 104, 116, 116, 112,
                58, 47, 47, 98, 105, 116, 116, 111, 114, 114, 101, 110, 116, 45, 116, 101, 115,
                116, 45, 116, 114, 97, 99, 107, 101, 114, 46, 99, 111, 100, 101, 99, 114, 97, 102,
                116, 101, 114, 115, 46, 105, 111, 47, 97, 110, 110, 111, 117, 110, 99, 101, 49, 48,
                58, 99, 114, 101, 97, 116, 101, 100, 32, 98, 121, 49, 51, 58, 109, 107, 116, 111,
                114, 114, 101, 110, 116, 32, 49, 46, 49, 52, 58, 105, 110, 102, 111, 100, 54, 58,
                108, 101, 110, 103, 116, 104, 105, 56, 50, 48, 56, 57, 50, 101, 52, 58, 110, 97,
                109, 101, 49, 57, 58, 99, 111, 110, 103, 114, 97, 116, 117, 108, 97, 116, 105, 111,
                110, 115, 46, 103, 105, 102, 49, 50, 58, 112, 105, 101, 99, 101, 32, 108, 101, 110,
                103, 116, 104, 105, 50, 54, 50, 49, 52, 52, 101, 54, 58, 112, 105, 101, 99, 101,
                115, 56, 48, 58, 61, 66, 162, 14, 219, 28, 248, 64, 205, 53, 40, 211, 169, 233, 33,
                219, 99, 56, 164, 99, 105, 248, 133, 179, 152, 138, 82, 255, 176, 53, 145, 152, 84,
                2, 182, 213, 40, 89, 64, 171, 118, 134, 158, 108, 156, 31, 16, 31, 148, 243, 157,
                225, 83, 228, 104, 190, 106, 99, 143, 79, 189, 237, 104, 208, 45, 224, 17, 162,
                182, 135, 247, 91, 88, 51, 244, 108, 206, 142, 62, 156, 101, 101,
            ];
            let torrent: Torrent = serde_bencode::from_bytes(&torrent_bytes)?;

            eprintln!("\n\n{:?}\n\n", torrent);

            eprintln!(
                "Oritinal Torrent File:\n{}",
                decode_to_string(serde_bencode::from_bytes(&torrent_bytes)?)?
            );

            let encoded_value = serde_bencode::to_bytes(&torrent)?;

            eprintln!(
                "reencoded torrent File:\n{}",
                decode_to_string(serde_bencode::from_bytes(&encoded_value)?)?
            );
            assert_eq!(&torrent_bytes, encoded_value.as_slice());
            Ok(())
        }
        _ => Err(anyhow::anyhow!("unknown command: {}", args[1])),
    }
}
