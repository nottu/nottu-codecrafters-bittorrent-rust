use std::env;

use anyhow::Result;

fn decode_bencoded_value(encoded_value: &str) -> Result<serde_json::Value> {
    let s: String = serde_bencode::from_str(encoded_value)?;
    Ok(serde_json::Value::String(s))
}

// Usage: your_program.sh decode "<encoded_value>"
fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    let command = &args[1];

    if command == "decode" {
        // You can use print statements as follows for debugging, they'll be visible when running tests.
        eprintln!("Logs from your program will appear here!");

        let encoded_value = &args[2];
        let decoded_value = decode_bencoded_value(encoded_value)?;
        println!("{decoded_value}");
    } else {
        println!("unknown command: {}", args[1])
    }
    Ok(())
}
