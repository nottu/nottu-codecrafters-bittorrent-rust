use std::u32;

use anyhow::Result;
use anyhow::bail;

use crate::torrent::Torrent;

#[derive(Debug)]
pub struct Magnet {
    pub info_hash: String,
    pub _download_name: String,
    pub tracker_url: String,
}

impl Magnet {
    pub fn new(link: &str) -> Result<Self> {
        // 1. Verify it's a magnet link
        if !link.starts_with("magnet:?") {
            bail!("Invalid magnet link: missing 'magnet:?' prefix");
        }

        let mut info_hash_opt: Option<String> = None;
        let mut download_name_opt: Option<String> = None;
        let mut tracker_url_opt: Option<String> = None;

        // The query string starts after "magnet:?". We use slicing to ensure
        // the lifetimes of the extracted parts are tied to the input `link`.
        let query_str = &link["magnet:?".len()..];

        // Iterate through parameters separated by '&'
        for param_pair in query_str.split('&') {
            // Split each parameter by '='. Use splitn(2) to handle cases where
            // the value itself contains an '='.
            let mut parts = param_pair.splitn(2, '=');
            if let Some(key) = parts.next() {
                if let Some(value) = parts.next() {
                    match key {
                        "xt" => {
                            // 2. Verify it's for bittorrent (urn:btih)
                            if value.starts_with("urn:btih:") {
                                // Extract the info hash part (the hexadecimal string after "urn:btih:")
                                info_hash_opt = Some((&value["urn:btih:".len()..]).to_owned());
                            } else {
                                bail!(
                                    "Unsupported 'xt' type in magnet link: expected 'urn:btih:', found '{}'",
                                    value
                                );
                            }
                        }
                        "dn" => {
                            // Download name
                            download_name_opt = Some(value.to_owned());
                        }
                        "tr" => match urlencoding::decode(value) {
                            Ok(decoded_value) => tracker_url_opt = Some(decoded_value.to_string()),
                            Err(e) => bail!("Failed to decode tracker URL: {}", e),
                        },
                        _ => {
                            // Ignore other parameters not explicitly handled by this struct
                        }
                    }
                }
            }
        }

        // The info_hash (urn:btih) is mandatory for this Magnet struct to be valid.
        let Some(info_hash) = info_hash_opt else {
            bail!("Info Hash required but not found")
        };

        Ok(Magnet {
            info_hash,
            _download_name: download_name_opt.unwrap(),
            tracker_url: tracker_url_opt.unwrap(),
        })
    }
}

impl TryFrom<Magnet> for Torrent {
    type Error = anyhow::Error;
    fn try_from(magnet: Magnet) -> Result<Self> {
        let info_hash = hex::decode(magnet.info_hash)?;
        Ok(Self {
            tracker_url: magnet.tracker_url,
            _created_by: None,
            info_hash: info_hash.as_slice().try_into()?,
            file_size: u32::MAX as usize,
            piece_len: u32::MAX as usize,
            piece_hashes: vec![],
        })
    }
}
