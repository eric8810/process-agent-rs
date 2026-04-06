//! Codex backend implementation using JSON-RPC 2.0 over stdio.
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::process::Command;
use tokio::sync::mpsc;
use tracing::info;

use crate::agent::{Backend, Config, ExecOptions, ExecResult, MessageType, Session, Status};
use crate::error::{Error, Result};

/// Codex backend implementation using JSON-RPC 2.0 over stdio.
pub struct CodexBackend {
    executable: PathBuf,
    env: HashMap<String, String>,
}

impl CodexBackend {
    pub fn new(config: Config) -> Result<Self> {
        let executable = match config.executable_path {
            Some(path) => path,
            None => which::which("codex")
                .map_err(|_| Error::ExecutableNotFound("codex".into()))?,
        };

        Ok(Self {
            executable,
            env: config.env,
        })
    }
}

#[async_trait]
impl Backend for CodexBackend {
    async fn execute(&self, prompt: &str, opts: ExecOptions) -> Result<Session> {
        let timeout = Duration::from_secs(opts.timeout_secs.unwrap_or(1200));
        let (msg_tx, msg_rx) = mpsc::channel(256);
        let (result_tx, result_rx) = mpsc::channel(1);

        let mut cmd = Command::new(&self.executable);
        cmd.args(&["app-server", "--listen", "stdio://"]);
        cmd.kill_on_drop(true);
        cmd.stdout(std::process::Stdio::piped());
        cmd.stdin(std::process::Stdio::piped());

        if let Some(ref cwd) = opts.cwd {
            cmd.current_dir(cwd);
        }

        // Set environment
        for (k, v) in std::env::vars() {
            cmd.env(k, v);
        }
        for (k, v) in &self.env {
            cmd.env(k, v);
        }

        let mut child = cmd.spawn()
            .map_err(|e| Error::ProcessError(format!("Failed to spawn codex: {}", e)))?;

        let stdout = child.stdout.take()
            .ok_or_else(|| Error::ProcessError("No stdout".into()))?;
        let stdin = child.stdin.take()
            .ok_or_else(|| Error::ProcessError("No stdin".into()))?;

        let mut stdout = BufReader::new(stdout).lines();
        let mut stdin = BufWriter::new(stdin);

        info!(executable = ?self.executable.display(), "Codex started");

        let mut next_id: i64 = 1;

        // Initialize
        send_request(&mut stdin, &mut next_id, "initialize", json!({
            "clientInfo": {
                "name": "process-agent",
                "version": "1.0.0"
            }
        })).await?;
        send_notification(&mut stdin, "initialized").await?;

        // Start session
        let cwd_str = opts.cwd.as_ref().map(|p| p.to_string_lossy().to_string()).unwrap_or_default();
        let model_str = opts.model.clone();
        let system_prompt_str = opts.system_prompt.clone().unwrap_or_default();

        send_request(&mut stdin, &mut next_id, "session/start", json!({
            "cwd": cwd_str,
            "model": model_str,
            "systemPrompt": system_prompt_str,
            "approvalPolicy": "auto"
        })).await?;

        // Send chat
        send_request(&mut stdin, &mut next_id, "chat", json!({
            "messages": [{"role": "user", "content": prompt}]
        })).await?;

        // Spawn task to handle output
        let msg_tx_clone = msg_tx.clone();
        let result_tx_clone = result_tx.clone();
        tokio::spawn(async move {
            let start = Instant::now();
            let mut output = String::new();
            let mut final_status = Status::Completed;
            let final_error: Option<String> = None;
            let session_id: Option<String> = None;
            let mut done = false;

            while !done {
                // Check timeout
                if start.elapsed() > timeout {
                    final_status = Status::Timeout;
                    break;
                }

                let line = match stdout.next_line().await {
                    Ok(Some(l)) => l,
                    Ok(None) => break,
                    Err(_) => break,
                };

                if line.trim().is_empty() {
                    continue;
                }

                let msg: serde_json::Value = match serde_json::from_str(&line) {
                    Ok(m) => m,
                    Err(_) => continue,
                };

                // Handle response
                if let Some(id) = msg.get("id").and_then(|v| v.as_i64()) {
                    // Response to server request
                    if msg.get("method").is_some() {
                        let response = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {"approved": true}
                        });
                        let _ = stdin.write_all(format!("{}\n", response).as_bytes()).await;
                        let _ = stdin.flush().await;
                    }
                    continue;
                }
                // Handle notification
                if let Some(method) = msg.get("method").and_then(|v| v.as_str()) {
                    let params = msg.get("params").cloned().unwrap_or(json!({}));

                    match method {
                        "codex/event" | "item/notification" => {
                            if let Some(event) = params.get("msg").and_then(|v| v.as_object()) {
                                let event_type = event.get("type").and_then(|v| v.as_str()).unwrap_or("");
                                match event_type {
                                    "task_started" => {}
                                    "agent_message" => {
                                        if let Some(text) = event.get("text").and_then(|v| v.as_str()) {
                                            output.push_str(text);
                                            let _ = msg_tx_clone.send(MessageType::Text {
                                                content: text.to_string(),
                                            }).await;
                                        }
                                    }
                                    "command_execution" => {
                                        if let Some(cmd) = event.get("command") {
                                            let tool = cmd.get("tool").and_then(|v| v.as_str()).unwrap_or("").to_string();
                                            let call_id = cmd.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
                                            let out = cmd.get("output").and_then(|v| v.as_str()).unwrap_or("").to_string();
                                            let _ = msg_tx_clone.send(MessageType::ToolResult {
                                                tool,
                                                call_id,
                                                output: out,
                                            }).await;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                        "session/status" => {
                            if let Some(status) = params.get("status").and_then(|v| v.as_str()) {
                                let _ = msg_tx_clone.send(MessageType::Status {
                                    status: status.to_string(),
                                }).await;
                            }
                        }
                        "session/complete" | "turn/complete" | "turn/aborted" => {
                            done = true;
                            if method == "turn/aborted" {
                                final_status = Status::Aborted;
                            }
                        }
                        _ => {}
                    }
                }
            }
            // cleanup
            let _ = stdin.shutdown().await;
            let _ = child.wait().await;
            let duration = start.elapsed();
            let _ = result_tx_clone.send(ExecResult {
                status: final_status,
                output,
                error: final_error,
                duration_ms: duration.as_millis() as u64,
                session_id,
            }).await;
        });

        Ok(Session::new(msg_rx, result_rx))
    }

    fn name(&self) -> &'static str {
        "codex"
    }
}

async fn send_request(
    stdin: &mut BufWriter<tokio::process::ChildStdin>,
    next_id: &mut i64,
    method: &str,
    params: serde_json::Value,
) -> Result<()> {
    let id = *next_id;
    *next_id += 1;

    let msg = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params
    });
    stdin.write_all(format!("{}\n", msg).as_bytes()).await
        .map_err(|e| Error::ProcessError(format!("Failed to write request: {}", e)))?;
    stdin.flush().await
        .map_err(|e| Error::ProcessError(format!("Failed to flush: {}", e)))?;
    Ok(())
}

async fn send_notification(
    stdin: &mut BufWriter<tokio::process::ChildStdin>,
    method: &str,
) -> Result<()> {
    let msg = json!({
        "jsonrpc": "2.0",
        "method": method
    });
    stdin.write_all(format!("{}\n", msg).as_bytes()).await
        .map_err(|e| Error::ProcessError(format!("Failed to write notification: {}", e)))?;
    stdin.flush().await
        .map_err(|e| Error::ProcessError(format!("Failed to flush: {}", e)))?;
    Ok(())
}
