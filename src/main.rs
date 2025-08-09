use std::env;

use anyhow::Result;

pub fn decode_to_string(encoded_value: serde_bencode::value::Value) -> Result<String> {
    Ok(match encoded_value {
        serde_bencode::value::Value::Int(v) => format!("{}", v),
        serde_bencode::value::Value::Bytes(v) => format!("\"{}\"", String::from_utf8(v)?),
        serde_bencode::value::Value::List(v) => {
            let vals = v
                .into_iter()
                .map(decode_to_string)
                .collect::<Result<Vec<String>>>()?
                .join(", ");
            format!("[{vals}]")
        }
        serde_bencode::value::Value::Dict(v) => {
            let key_vals = v
                .into_iter()
                .map(|(key, val)| {
                    Ok(format!(
                        "{}:{}",
                        decode_to_string(val)?,
                        String::from_utf8(key)?
                    ))
                })
                .collect::<Result<Vec<String>>>()?
                .join(", ");
            format!("{{{key_vals}}}")
        }
        _ => unimplemented!(),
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
