use std::{collections::BTreeMap, env, fs::File, io::Read};

use anyhow::{Ok, Result};

mod meta_info;

pub fn decode_to_string(encoded_value: serde_bencode::value::Value) -> Result<String> {
    Ok(match encoded_value {
        serde_bencode::value::Value::Int(val) => format!("{}", val),
        serde_bencode::value::Value::Bytes(bytes) => {
            format!(
                "\"{}\"",
                String::from_utf8(bytes).unwrap_or("err".to_string())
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

            dbg!(&bencoded);
            dbg!(&buf);
            println!("{}", bencoded);
            assert_eq!(buf, serde_bencode::to_bytes(&bencoded).unwrap());

            Ok(())
        }
        "test" => {
            let t = meta_info::Torrent {
                announce: "http://bittorrent-test-tracker.codecrafters.io/announce".to_string(),
                created_by: Some("mktorrent 1.1".to_string()),
                info: meta_info::Info {
                    length: 0,
                    name: Some("sample.txt".to_string()),
                    piece_length: 0,
                    pieces: Vec::new(),
                },
            };
            let encoded_value = serde_bencode::to_string(&t)?;
            dbg!(&encoded_value);

            let decoded_value = decode_to_string(serde_bencode::from_str(encoded_value.as_str())?)?;

            println!("{}", decoded_value);
            Ok(())
        }
        _ => Err(anyhow::anyhow!("unknown command: {}", args[1])),
    }
}
