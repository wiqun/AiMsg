//! Pure-sync multi-threaded HTTP/1.1 Keep-Alive RPC server for AiHauler.
//! Matches AiDb's zero-tokio philosophy while allowing .NET 10 `HttpClient`
//! persistent connection pooling with zero external NuGet dependencies.

use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use serde::{Deserialize, Serialize};

use crate::codec::MsgStatus;
use crate::engine::{AiHaulerEngine, DeleteMsgItem, ReceivedItem, SendItem};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendMsgReq {
    to_app_id: String,
    msg_key: String,
    msg_data_b64: String,
    #[serde(default)]
    delay_ms: i64,
    #[serde(default)]
    trace_b64: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SendMsgResp {
    created: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendBatchReq {
    messages: Vec<SendMsgReq>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SendBatchResp {
    created: Vec<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReceiveReq {
    app_id: String,
    max_count: usize,
    #[serde(default)]
    wait_timeout_ms: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RecvMsgDto {
    app_id: String,
    msg_key: String,
    msg_data_b64: String,
    status: u8,
    delivery_count: u32,
    part_index: u8,
    trace_b64: String,
}

impl From<ReceivedItem> for RecvMsgDto {
    fn from(it: ReceivedItem) -> Self {
        Self {
            app_id: it.app_id,
            msg_key: it.msg_key,
            msg_data_b64: B64.encode(&it.msg_data),
            status: it.status as u8,
            delivery_count: it.delivery_count,
            part_index: it.part_index,
            trace_b64: B64.encode(&it.trace_context),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReceiveResp {
    messages: Vec<RecvMsgDto>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeleteMsgDto {
    app_id: String,
    msg_key: String,
    delivery_count: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeleteMsgsReq {
    items: Vec<DeleteMsgDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct IntResultsResp {
    results: Vec<i32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReconsumeReq {
    app_id: String,
    msg_key: String,
    delivery_count: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReconsumeResp {
    result: i32,
    next_status: u8,
    next_ready_at_ms: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateTxReq {
    app_id: String,
    id: String,
    db_data_b64: String,
    #[serde(default)]
    trace_b64: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateTxResp {
    app_id: String,
    id: String,
    part_index: u8,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeleteTxDto {
    app_id: String,
    id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeleteTxsReq {
    items: Vec<DeleteTxDto>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClearReq {
    app_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClockAdvanceReq {
    delta_ms: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GrabReq {
    app_id: String,
    msg_key: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StatsResp {
    total_enqueued: u64,
    total_dedup_skipped: u64,
    total_received: u64,
    total_deleted: u64,
    total_reconsumed: u64,
    total_dead_lettered: u64,
    total_fenced_rejects: u64,
    total_tx_created: u64,
    total_tx_timed_out: u64,
    total_tx_deleted: u64,
    total_range_gc_runs: u64,
    aidb_sst_bytes: u64,
    aidb_memtable_bytes: u64,
    aidb_l0_files: usize,
}

pub fn serve(addr: &str, engine: Arc<AiHaulerEngine>) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    eprintln!("[AiHauler] Listening on http://{addr} (AiDb pure-sync HTTP/1.1 keep-alive)");
    for stream in listener.incoming() {
        let Ok(stream) = stream else { continue };
        let _ = stream.set_nodelay(true);
        let eng = Arc::clone(&engine);
        thread::spawn(move || {
            let _ = handle_connection(stream, eng);
        });
    }
    Ok(())
}

fn handle_connection(stream: TcpStream, engine: Arc<AiHaulerEngine>) -> std::io::Result<()> {
    let writer_stream = stream.try_clone()?;
    let mut reader = BufReader::with_capacity(16 * 1024, stream);
    let mut writer = BufWriter::with_capacity(16 * 1024, writer_stream);

    loop {
        let mut req_line = String::new();
        let n = reader.read_line(&mut req_line)?;
        if n == 0 {
            return Ok(());
        }
        let parts: Vec<&str> = req_line.split_whitespace().collect();
        if parts.len() < 2 {
            return Ok(());
        }
        let method = parts[0];
        let path = parts[1];

        let mut content_len: usize = 0;
        let mut is_chunked = false;
        let mut keep_alive = true;
        loop {
            let mut hdr = String::new();
            let h = reader.read_line(&mut hdr)?;
            if h == 0 || hdr == "\r\n" || hdr == "\n" {
                break;
            }
            if let Some((k, v)) = hdr.split_once(':') {
                if k.eq_ignore_ascii_case("content-length") {
                    content_len = v.trim().parse().unwrap_or(0);
                } else if k.eq_ignore_ascii_case("transfer-encoding")
                    && v.to_ascii_lowercase().contains("chunked")
                {
                    is_chunked = true;
                } else if k.eq_ignore_ascii_case("connection")
                    && v.trim().eq_ignore_ascii_case("close")
                {
                    keep_alive = false;
                }
            }
        }

        let body = if is_chunked {
            let mut out = Vec::new();
            loop {
                let mut size_line = String::new();
                if reader.read_line(&mut size_line)? == 0 {
                    break;
                }
                let size_str = size_line.split(';').next().unwrap_or("").trim();
                let chunk_len = usize::from_str_radix(size_str, 16).unwrap_or(0);
                if chunk_len == 0 {
                    let mut trail = String::new();
                    let _ = reader.read_line(&mut trail);
                    break;
                }
                let start = out.len();
                out.resize(start + chunk_len, 0);
                reader.read_exact(&mut out[start..])?;
                let mut crlf = [0u8; 2];
                let _ = reader.read_exact(&mut crlf);
            }
            out
        } else {
            let mut buf = vec![0u8; content_len];
            if content_len > 0 {
                reader.read_exact(&mut buf)?;
            }
            buf
        };

        let (status, resp_body) = dispatch(&engine, method, path, &body);
        let status_text = match status {
            200 => "OK",
            400 => "Bad Request",
            404 => "Not Found",
            _ => "Internal Server Error",
        };
        let conn_hdr = if keep_alive { "keep-alive" } else { "close" };
        write!(
            writer,
            "HTTP/1.1 {status} {status_text}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: {conn_hdr}\r\n\r\n",
            resp_body.len()
        )?;
        writer.write_all(&resp_body)?;
        writer.flush()?;

        if !keep_alive {
            return Ok(());
        }
    }
}

fn dispatch(engine: &AiHaulerEngine, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
    match (method, path) {
        ("GET", "/health") => (200, br#"{"ok":true}"#.to_vec()),
        ("GET", "/v1/stats") => {
            let s = engine.stats();
            let dto = StatsResp {
                total_enqueued: s.total_enqueued,
                total_dedup_skipped: s.total_dedup_skipped,
                total_received: s.total_received,
                total_deleted: s.total_deleted,
                total_reconsumed: s.total_reconsumed,
                total_dead_lettered: s.total_dead_lettered,
                total_fenced_rejects: s.total_fenced_rejects,
                total_tx_created: s.total_tx_created,
                total_tx_timed_out: s.total_tx_timed_out,
                total_tx_deleted: s.total_tx_deleted,
                total_range_gc_runs: s.total_range_gc_runs,
                aidb_sst_bytes: s.aidb_sst_bytes,
                aidb_memtable_bytes: s.aidb_memtable_bytes,
                aidb_l0_files: s.aidb_l0_files,
            };
            ok_json(&dto)
        }
        ("POST", "/v1/messages/send") => {
            let Ok(req) = serde_json::from_slice::<SendMsgReq>(body) else {
                return err_json(400, "invalid SendMsgReq");
            };
            let Ok(data) = B64.decode(&req.msg_data_b64) else {
                return err_json(400, "invalid msgDataB64");
            };
            let trace = B64.decode(&req.trace_b64).unwrap_or_default();
            let item = SendItem {
                to_app_id: req.to_app_id,
                msg_key: req.msg_key,
                msg_data: data,
                delay_ms: req.delay_ms,
                trace_context: trace,
            };
            match engine.send_message(&item) {
                Ok(created) => ok_json(&SendMsgResp { created }),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/messages/send-batch") => {
            let Ok(req) = serde_json::from_slice::<SendBatchReq>(body) else {
                return err_json(400, "invalid SendBatchReq");
            };
            let mut items = Vec::with_capacity(req.messages.len());
            for m in req.messages {
                let Ok(data) = B64.decode(&m.msg_data_b64) else {
                    return err_json(400, "invalid msgDataB64");
                };
                let trace = B64.decode(&m.trace_b64).unwrap_or_default();
                items.push(SendItem {
                    to_app_id: m.to_app_id,
                    msg_key: m.msg_key,
                    msg_data: data,
                    delay_ms: m.delay_ms,
                    trace_context: trace,
                });
            }
            match engine.send_messages_batch(&items) {
                Ok(created) => ok_json(&SendBatchResp { created }),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/messages/receive") => {
            let Ok(req) = serde_json::from_slice::<ReceiveReq>(body) else {
                return err_json(400, "invalid ReceiveReq");
            };
            match engine.receive_messages(
                &req.app_id,
                MsgStatus::Normal,
                req.max_count,
                req.wait_timeout_ms,
            ) {
                Ok(msgs) => ok_json(&ReceiveResp {
                    messages: msgs.into_iter().map(Into::into).collect(),
                }),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/messages/receive-dead") => {
            let Ok(req) = serde_json::from_slice::<ReceiveReq>(body) else {
                return err_json(400, "invalid ReceiveReq");
            };
            match engine.receive_messages(
                &req.app_id,
                MsgStatus::Dead,
                req.max_count,
                req.wait_timeout_ms,
            ) {
                Ok(msgs) => ok_json(&ReceiveResp {
                    messages: msgs.into_iter().map(Into::into).collect(),
                }),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/messages/delete") => {
            let Ok(req) = serde_json::from_slice::<DeleteMsgsReq>(body) else {
                return err_json(400, "invalid DeleteMsgsReq");
            };
            let items: Vec<DeleteMsgItem> = req
                .items
                .into_iter()
                .map(|x| DeleteMsgItem {
                    app_id: x.app_id,
                    msg_key: x.msg_key,
                    delivery_count: x.delivery_count,
                })
                .collect();
            match engine.delete_messages(&items) {
                Ok(results) => ok_json(&IntResultsResp { results }),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/messages/reconsume") => {
            let Ok(req) = serde_json::from_slice::<ReconsumeReq>(body) else {
                return err_json(400, "invalid ReconsumeReq");
            };
            match engine.reconsume_message(&req.app_id, &req.msg_key, req.delivery_count) {
                Ok(r) => ok_json(&ReconsumeResp {
                    result: r.code,
                    next_status: r.next_status as u8,
                    next_ready_at_ms: r.next_ready_at_ms,
                }),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/messages/grab") => {
            let Ok(req) = serde_json::from_slice::<GrabReq>(body) else {
                return err_json(400, "invalid GrabReq");
            };
            match engine.grab_message(&req.app_id, &req.msg_key) {
                Ok(Some(m)) => ok_json(&RecvMsgDto::from(m)),
                Ok(None) => (200, b"null".to_vec()),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/transactions/create") => {
            let Ok(req) = serde_json::from_slice::<CreateTxReq>(body) else {
                return err_json(400, "invalid CreateTxReq");
            };
            let Ok(data) = B64.decode(&req.db_data_b64) else {
                return err_json(400, "invalid dbDataB64");
            };
            let trace = B64.decode(&req.trace_b64).unwrap_or_default();
            match engine.create_transaction(&req.app_id, &req.id, &data, &trace) {
                Ok(part_index) => ok_json(&CreateTxResp {
                    app_id: req.app_id,
                    id: req.id,
                    part_index,
                }),
                Err(e) => err_json(400, &e.to_string()),
            }
        }
        ("POST", "/v1/transactions/receive-timeout") => {
            let Ok(req) = serde_json::from_slice::<ReceiveReq>(body) else {
                return err_json(400, "invalid ReceiveReq");
            };
            match engine.receive_timeout_transactions(
                &req.app_id,
                req.max_count,
                req.wait_timeout_ms,
            ) {
                Ok(msgs) => ok_json(&ReceiveResp {
                    messages: msgs.into_iter().map(Into::into).collect(),
                }),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/transactions/delete") => {
            let Ok(req) = serde_json::from_slice::<DeleteTxsReq>(body) else {
                return err_json(400, "invalid DeleteTxsReq");
            };
            let pairs: Vec<(String, String)> =
                req.items.into_iter().map(|x| (x.app_id, x.id)).collect();
            match engine.delete_transactions(&pairs) {
                Ok(results) => ok_json(&IntResultsResp { results }),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/clear") => {
            let Ok(req) = serde_json::from_slice::<ClearReq>(body) else {
                return err_json(400, "invalid ClearReq");
            };
            match engine.clear(&req.app_id) {
                Ok(()) => (200, br#"{"ok":true}"#.to_vec()),
                Err(e) => err_json(500, &e.to_string()),
            }
        }
        ("POST", "/v1/clock/advance") => {
            let Ok(req) = serde_json::from_slice::<ClockAdvanceReq>(body) else {
                return err_json(400, "invalid ClockAdvanceReq");
            };
            let offset = engine.advance_clock_ms(req.delta_ms);
            (200, format!(r#"{{"offsetMs":{offset}}}"#).into_bytes())
        }
        ("POST", "/v1/clock/reset") => {
            engine.reset_clock();
            (200, br#"{"offsetMs":0}"#.to_vec())
        }
        _ => err_json(404, "not found"),
    }
}

fn ok_json<T: Serialize>(v: &T) -> (u16, Vec<u8>) {
    match serde_json::to_vec(v) {
        Ok(b) => (200, b),
        Err(e) => err_json(500, &e.to_string()),
    }
}

fn err_json(status: u16, msg: &str) -> (u16, Vec<u8>) {
    let payload = serde_json::json!({ "error": msg });
    (status, payload.to_string().into_bytes())
}
