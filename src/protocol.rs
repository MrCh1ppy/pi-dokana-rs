use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
static NEXT_CONNECTION: AtomicU64 = AtomicU64::new(1);
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};
use tokio::{net::unix::OwnedWriteHalf, sync::Mutex};

use crate::{
    db_actor::Db,
    live::{Failure, Registry},
    worker::{worker_token, Supervisor},
};

#[derive(Serialize)]
struct RpcError {
    code: i32,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Failure>,
}
impl From<String> for RpcError {
    fn from(message: String) -> Self {
        Self {
            code: -32000,
            message,
            data: None,
        }
    }
}
impl From<Failure> for RpcError {
    fn from(f: Failure) -> Self {
        Self {
            code: -32000,
            message: f.to_string(),
            data: Some(f),
        }
    }
}
#[derive(Serialize, Deserialize)]
struct Request {
    jsonrpc: String,
    id: Value,
    method: String,
    #[serde(default)]
    params: Value,
}

struct ForegroundLease(Registry, u64);
impl Drop for ForegroundLease {
    fn drop(&mut self) {
        self.0.frontend_disconnect(self.1);
    }
}

pub(crate) async fn client(
    stream: UnixStream,
    db: &Db,
    token: &str,
    workers: &Supervisor,
) -> Result<()> {
    let connection = NEXT_CONNECTION.fetch_add(1, Ordering::Relaxed);
    // Dropping the sender on any reader exit invalidates a bound lifecycle
    // stream, including callbacks whose socket reply may have been lost.
    let (_lease, disconnect) = tokio::sync::watch::channel(());
    let (r, w) = stream.into_split();
    let w = Arc::new(Mutex::new(w));
    let mut lines = BufReader::new(r).lines();
    let mut authorized = false;
    let mut kind: Option<String> = None;
    let mut identity: Option<(String, i64)> = None;
    let mut _foreground = None;
    while let Some(line) = lines.next_line().await? {
        let req: Request = match serde_json::from_str(&line) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let p = req.params;
        if !authorized && matches!(req.method.as_str(), "send" | "steer" | "follow_up") {
            let failure =
                Failure::not_sent(p["task_id"].as_str().unwrap_or_default(), "unauthorized");
            write_reply(&w, req.id, Err(failure.into())).await?;
            continue;
        }
        let result = if !authorized {
            if req.method == "hello" && matches!(p["kind"].as_str(), Some("frontend" | "worker")) {
                let valid = if p["kind"] == "worker" {
                    let id = p["worker_id"].as_str().unwrap_or_default();
                    let generation = p["generation"].as_str().and_then(|v| v.parse::<i64>().ok());
                    let identity_valid = if let Some(generation) = generation {
                        let expected = worker_token(token, id, generation)?;
                        p["token"].as_str() == Some(expected.as_str())
                    } else {
                        false
                    };
                    identity_valid
                        && db
                            .call(
                                "validate_worker",
                                json!({"worker_id":id,"generation":generation}),
                            )
                            .await
                            .map(|v| v["valid"] == true)
                            .unwrap_or(false)
                } else {
                    p["token"] == token
                };
                if !valid {
                    Err("invalid connection credentials".into())
                } else {
                    if p["kind"] == "worker" {
                        identity = Some((
                            p["worker_id"].as_str().unwrap_or_default().to_owned(),
                            p["generation"]
                                .as_str()
                                .and_then(|v| v.parse().ok())
                                .unwrap_or_default(),
                        ));
                    } else {
                        _foreground = Some(ForegroundLease(workers.live.clone(), connection));
                    }
                    kind = p["kind"].as_str().map(str::to_owned);
                    authorized = true;
                    Ok(json!({"ok":true}))
                }
            } else {
                Err("unauthorized".into())
            }
        } else {
            // Credentials come from the authenticated connection, not the request.
            let mut call = json!({"kind":kind,"method":req.method,"params":p});
            if let Some((id, generation)) = &identity {
                call["worker_id"] = json!(id);
                call["generation"] = json!(generation);
            }
            if matches!(req.method.as_str(), "input_open" | "input_fence") {
                // Private bridge handshake, never accept a caller-selected target.
                let result = match &identity {
                    Some((id, generation)) => {
                        match serde_json::from_value(call["params"].clone()) {
                            Ok(boundary) => workers
                                .input_boundary(
                                    id,
                                    *generation,
                                    req.method == "input_open",
                                    boundary,
                                    connection,
                                    disconnect.clone(),
                                )
                                .await
                                .map_err(|e| e.to_string()),
                            Err(e) => Err(format!("invalid lifecycle notification: {e}")),
                        }
                    }
                    None => Err("input boundary requires worker credentials".into()),
                };
                match result {
                    Ok(rx) => {
                        let w = w.clone();
                        tokio::spawn(async move {
                            let r = tokio::time::timeout(crate::live::DEADLINE * 2, rx)
                                .await
                                .map_err(|_| {
                                    "worker lifecycle acknowledgement timed out".to_string()
                                })
                                .and_then(|r| {
                                    r.map_err(|_| "worker exited before boundary".to_string())
                                })
                                .and_then(|r| {
                                    r.map(|activation| match activation {
                                        Some(id) => json!({"ok":true,"activation":id}),
                                        None => json!({"ok":true}),
                                    })
                                    .map_err(|e| e.to_string())
                                });
                            let _ = write_reply(&w, req.id, r.map_err(Into::into)).await;
                        });
                    }
                    Err(e) => write_reply(&w, req.id, Err(e.into())).await?,
                }
                continue;
            }
            if matches!(
                req.method.as_str(),
                "frontend_live_poll" | "frontend_live_ack"
            ) {
                let result = if kind.as_deref() != Some("frontend") {
                    Err(anyhow::anyhow!(
                        "foreground live delivery requires frontend credentials"
                    ))
                } else if req.method == "frontend_live_poll" {
                    serde_json::from_value(call["params"].take())
                        .map_err(anyhow::Error::from)
                        .and_then(|p| workers.live.frontend_poll(connection, p))
                } else {
                    serde_json::from_value(call["params"].take())
                        .map_err(anyhow::Error::from)
                        .and_then(|p| workers.live.frontend_ack(connection, p))
                };
                write_reply(&w, req.id, result.map_err(|e| e.to_string().into())).await?;
                continue;
            }
            if matches!(req.method.as_str(), "send" | "steer" | "follow_up") {
                // Do not block the connection reader behind a Pi receipt; a later
                // request (including cancel) can finish first on the same socket.
                match workers.live.submit(db, call, connection).await {
                    Ok(receipt) => {
                        let w = w.clone();
                        tokio::spawn(async move {
                            let result = receipt.wait().await.map(|r| json!(r)).map_err(Into::into);
                            let _ = write_reply(&w, req.id, result).await;
                        });
                    }
                    Err(e) => write_reply(&w, req.id, Err(e.into())).await?,
                }
                continue;
            }
            let mut result = db
                .call("authorized_call", call)
                .await
                .map_err(|e| e.to_string());
            if let Ok(value) = &mut result {
                match req.method.as_str() {
                    "delegate" => {
                        let created = value.as_object_mut().and_then(|obj| obj.remove("created"));
                        if created == Some(Value::Bool(true)) {
                            if let Some(task_id) = value["task_id"].as_str() {
                                // A retry or a connection reopening the session never
                                // acquires the original live reply address.
                                if kind.as_deref() == Some("frontend") {
                                    workers.live.bind_frontend_task(task_id, connection);
                                }
                                workers.spawn(task_id);
                            }
                        }
                    }
                    "cancel" => workers.dispatch(value).await,
                    _ => {}
                }
            }
            result
        };
        write_reply(&w, req.id, result.map_err(Into::into)).await?;
    }
    Ok(())
}

async fn write_reply(
    w: &Mutex<OwnedWriteHalf>,
    id: Value,
    result: Result<Value, RpcError>,
) -> Result<()> {
    let response = match result {
        Ok(v) => json!({"jsonrpc":"2.0","id":id,"result":v}),
        Err(e) => json!({"jsonrpc":"2.0","id":id,"error":e}),
    };
    let mut frame = serde_json::to_vec(&response)?;
    frame.push(b'\n');
    w.lock().await.write_all(&frame).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_and_legacy_errors_have_distinct_wire_shapes() {
        let err = RpcError::from(Failure::not_sent("t", "unauthorized"));
        assert_eq!(
            json!(err),
            json!({"code":-32000,"message":"message not sent: unauthorized","data":{"task_id":"t","delivery_status":"not_sent"}})
        );
        assert_eq!(
            json!(RpcError::from(String::from("unauthorized"))),
            json!({"code":-32000,"message":"unauthorized"})
        );
    }
}
