use flate2::write::GzEncoder;
use flate2::Compression;
use std::io::{  Write,Error };

pub async fn compressiongzip(json_string: String) -> Result<Vec<u8>, Error> {

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(json_string.as_bytes()).unwrap();
    let enc_data = encoder.finish().unwrap();
    Ok(enc_data)
}