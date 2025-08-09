use std::{collections::BTreeMap, env};

use anyhow::Result;

pub fn decode_to_string(encoded_value: serde_bencode::value::Value) -> Result<String> {
    Ok(match encoded_value {
        serde_bencode::value::Value::Int(val) => format!("{}", val),
        serde_bencode::value::Value::Bytes(bytes) => format!("\"{}\"", String::from_utf8(bytes)?),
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
                        String::from_utf8(key)?,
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

    if command == "decode" {
        // You can use print statements as follows for debugging, they'll be visible when running tests.
        eprintln!("Logs from your program will appear here!");

        let encoded_value = &args[2];

        let decoded_value = decode_to_string(serde_bencode::from_str(encoded_value)?)?;
        println!("{}", decoded_value);
    } else {
        println!("unknown command: {}", args[1])
    }
    Ok(())
}
