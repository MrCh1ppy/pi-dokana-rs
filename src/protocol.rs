use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};

use crate::{
    db_actor::Db,
    worker::{worker_token, Supervisor},
};

#[derive(Serialize, Deserialize)]
struct Request {
    jsonrpc: String,
    id: Value,
    method: String,
    #[serde(default)]
    params: Value,
}

pub(crate) async fn client(
    stream: UnixStream,
    db: &Db,
    token: &str,
    workers: &Supervisor,
) -> Result<()> {
    let (r, mut w) = stream.into_split();
    let mut lines = BufReader::new(r).lines();
    let mut authorized = false;
    let mut role: Option<String> = None;
    let mut identity: Option<(String, i64)> = None;
    let mut viewer_credential: Option<String> = None;
    while let Some(line) = lines.next_line().await? {
        let req: Request = match serde_json::from_str(&line) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let p = req.params;
        let result = if !authorized {
            if req.method == "hello"
                && matches!(p["role"].as_str(), Some("frontend" | "worker" | "viewer"))
            {
                let valid_worker = if p["role"] == "worker" {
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
                } else if p["role"] == "viewer" {
                    db.call("viewer_valid", json!({"token":p["token"]}))
                        .await
                        .map(|v| v["valid"] == true)
                        .unwrap_or(false)
                } else {
                    p["token"] == token
                };
                if !valid_worker {
                    Err("stale worker identity".into())
                } else {
                    if p["role"] == "worker" {
                        identity = Some((
                            p["worker_id"].as_str().unwrap_or_default().to_owned(),
                            p["generation"]
                                .as_str()
                                .and_then(|v| v.parse().ok())
                                .unwrap_or_default(),
                        ));
                    }
                    if p["role"] == "viewer" {
                        viewer_credential = p["token"].as_str().map(str::to_owned);
                    }
                    role = p["role"].as_str().map(str::to_owned);
                    authorized = true;
                    Ok(json!({"ok":true}))
                }
            } else {
                Err("unauthorized".into())
            }
        } else {
            let mut auth = json!({"role":role,"method":req.method});
            if let Some((id, generation)) = &identity {
                auth["worker_id"] = json!(id);
                auth["generation"] = json!(generation);
            }
            for key in ["task_id", "request_id", "event_id"] {
                if let Some(v) = p.get(key) {
                    auth[key] = v.clone();
                }
            }
            let permitted = if role.as_deref() == Some("viewer") {
                if matches!(
                    req.method.as_str(),
                    "viewer_snapshot" | "viewer_wait" | "observe"
                ) {
                    if let Some(credential) = viewer_credential.as_deref() {
                        db.call("viewer_valid", json!({"token":credential}))
                            .await
                            .map(|v| v["valid"] == true)
                            .unwrap_or(false)
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else if role.as_deref() == Some("frontend") && req.method == "viewer_scope" {
                true
            } else {
                db.call("authorize", auth)
                    .await
                    .map(|v| v["valid"] == true)
                    .unwrap_or(false)
            };
            if !permitted {
                Err("method not authorized for this connection role or generation".into())
            } else {
                match req.method.as_str() {
                    "viewer_scope" if role.as_deref() == Some("frontend") => {
                        db.call("viewer_scope", p).await.map_err(|e| e.to_string())
                    }
                    "viewer_revoke" if role.as_deref() == Some("frontend") => {
                        db.call("viewer_revoke", p).await.map_err(|e| e.to_string())
                    }
                    "viewer_scope" | "viewer_revoke" => Err("frontend role required".into()),
                    "viewer_snapshot" | "observe" | "viewer_wait"
                        if role.as_deref() == Some("viewer") =>
                    {
                        let mut params = p;
                        if let Some(credential) = &viewer_credential {
                            params["token"] = json!(credential);
                        }
                        db.call(&req.method, params)
                            .await
                            .map_err(|e| e.to_string())
                    }
                    "delegate" | "task_status" | "wait" | "cancel" | "ack" | "poll" | "settled" => {
                        let method = req.method;
                        let mut params = p;
                        if method == "task_status"
                            && role.as_deref() == Some("frontend")
                            && !params["anchors"].is_array()
                        {
                            params["anchors"] = json!([]);
                        }
                        if matches!(
                            method.as_str(),
                            "delegate" | "wait" | "settled" | "task_status"
                        ) {
                            if let Some((id, generation)) = &identity {
                                params["worker_id"] = json!(id);
                                params["generation"] = json!(generation);
                            } else if method == "settled" {
                                return Err(anyhow!("worker identity required"));
                            } else if method == "delegate" {
                                if let Some(obj) = params.as_object_mut() {
                                    obj.remove("worker_id");
                                    obj.remove("generation");
                                }
                            }
                        }
                        let mut call = json!({"role":role,"method":method,"params":params});
                        if let Some((id, generation)) = &identity {
                            call["worker_id"] = json!(id);
                            call["generation"] = json!(generation);
                        }
                        let result = db
                            .call("authorized_call", call)
                            .await
                            .map_err(|e| e.to_string());
                        if let Ok(value) = &result {
                            match method.as_str() {
                                "delegate" => {
                                    if let Some(task_id) = value["task_id"].as_str() {
                                        workers.spawn(task_id);
                                    }
                                }
                                "settled" | "cancel" => workers.dispatch(value).await,
                                _ => {}
                            }
                        }
                        result
                    }
                    _ => Err("unknown method".into()),
                }
            }
        };
        let response = match result {
            Ok(v) => json!({"jsonrpc":"2.0","id":req.id,"result":v}),
            Err(e) => json!({"jsonrpc":"2.0","id":req.id,"error":{"code":-32000,"message":e}}),
        };
        w.write_all(serde_json::to_string(&response)?.as_bytes())
            .await?;
        w.write_all(b"\n").await?;
    }
    Ok(())
}
