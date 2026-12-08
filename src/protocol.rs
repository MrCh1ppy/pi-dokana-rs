use anyhow::Result;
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
    while let Some(line) = lines.next_line().await? {
        let req: Request = match serde_json::from_str(&line) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let p = req.params;
        let result = if !authorized {
            if req.method == "hello" && matches!(p["role"].as_str(), Some("frontend" | "worker")) {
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
                    role = p["role"].as_str().map(str::to_owned);
                    authorized = true;
                    Ok(json!({"ok":true}))
                }
            } else {
                Err("unauthorized".into())
            }
        } else {
            // The connection role and credentials are separate from the requested task role.
            let mut call = json!({"role":role,"method":req.method,"params":p});
            if let Some((id, generation)) = &identity {
                call["worker_id"] = json!(id);
                call["generation"] = json!(generation);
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
                                workers.spawn(task_id);
                            }
                        }
                    }
                    "settled" | "cancel" => workers.dispatch(value).await,
                    _ => {}
                }
            }
            result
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
