use std::env;

use anyhow::Result;

// Usage: your_program.sh decode "<encoded_value>"
fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    let command = &args[1];

    if command == "decode" {
        // You can use print statements as follows for debugging, they'll be visible when running tests.
        eprintln!("Logs from your program will appear here!");

        let encoded_value = &args[2];
        let decoded_value: serde_bencode::value::Value = serde_bencode::from_str(encoded_value)?;

        match decoded_value {
            serde_bencode::value::Value::Int(v) => println!("{v}"),
            serde_bencode::value::Value::Bytes(v) => {
                let s: String = String::from_utf8(v)?;
                println!("{s}");
            }
            _ => todo!(),
        }
    } else {
        println!("unknown command: {}", args[1])
    }
    Ok(())
}
