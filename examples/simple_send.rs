//! Minimal example of sending logs to scribe-rs from another Rust program.
//!
//! Run the server first, then:
//!   cargo run --example simple_send

use anyhow::Result;

#[allow(clippy::result_large_err)] // Generated tonic API.
pub mod scribe {
    tonic::include_proto!("scribe");
}

use scribe::scribe_client::ScribeClient;
use scribe::{LogEntry, LogRequest};

#[tokio::main]
async fn main() -> Result<()> {
    let mut client = ScribeClient::connect("http://127.0.0.1:50051").await?;

    let request = LogRequest {
        entries: vec![
            LogEntry {
                category: "example".into(),
                message: "hello from examples/simple_send".into(),
                metadata: Default::default(),
                timestamp_ms: 0,
                message_bytes: Vec::new(),
            },
            LogEntry {
                category: "example".into(),
                message: "second line".into(),
                metadata: [("source".into(), "example".into())].into(),
                timestamp_ms: 0,
                message_bytes: Vec::new(),
            },
        ],
    };

    let response = client.log(request).await?.into_inner();
    println!(
        "accepted = {}, error = {:?}",
        response.accepted, response.error
    );
    Ok(())
}
