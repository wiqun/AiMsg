use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::common::{MetricsRegistry, Result};
use crate::storage::DataDB;

/// Lightweight HTTP/1.1 server exposing `/metrics` (Prometheus text) and `/healthz`.
pub async fn spawn_metrics_server(
    bind_addr: String,
    metrics: Arc<MetricsRegistry>,
    data_db: Arc<DataDB>,
) -> Result<()> {
    let listener = TcpListener::bind(&bind_addr).await?;
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else { continue };
            let m = Arc::clone(&metrics);
            let db = Arc::clone(&data_db);
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let Ok(n) = stream.read(&mut buf).await else { return };
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let first = req.lines().next().unwrap_or("");
                let (status, ctype, body) = if first.starts_with("GET /metrics") {
                    let _ = db.storage_metrics();
                    ("200 OK", "text/plain; version=0.0.4; charset=utf-8", m.render_prometheus())
                } else if first.starts_with("GET /healthz") {
                    let healthy = db.background_error().is_none();
                    if healthy {
                        ("200 OK", "application/json", r#"{"ok":true}"#.to_string())
                    } else {
                        ("503 Service Unavailable", "application/json", r#"{"ok":false}"#.to_string())
                    }
                } else {
                    ("404 Not Found", "text/plain", "not found\n".to_string())
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    Ok(())
}
