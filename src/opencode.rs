//! OpenCode backend implementation using JSON-RPC 2.0 over stdio.
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::process::Command;
use tokio::sync::mpsc;
use tracing::info;

use crate::agent::{Backend, Config, ExecOptions, ExecResult, MessageType, Session, Status};
use crate::error::{Error, Result};

/// OpenCode backend implementation using JSON-RPC 2.0 over stdio.
pub struct OpenCodeBackend {
    executable: PathBuf,
    env: HashMap<String, String>,
}

impl OpenCodeBackend {
    pub fn new(config: Config) -> Result<Self> {
        let executable = match config.executable_path {
            Some(path) => path,
            None => which::which("opencode")
                .map_err(|_| Error::ExecutableNotFound("opencode".into()))?,
        };

        Ok(Self {
            executable,
            env: config.env,
        })
    }
}

#[async_trait]
impl Backend for OpenCodeBackend {
    async fn execute(&self, _prompt: &str, opts: ExecOptions) -> Result<Session> {
        let timeout = Duration::from_secs(opts.timeout_secs.unwrap_or(1200));
        let (msg_tx, msg_rx) = mpsc::channel(256);
        let (result_tx, result_rx) = mpsc::channel(1);

        let mut cmd = Command::new(&self.executable);
        cmd.args(&["--json-stdio"]);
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
            .map_err(|e| Error::ProcessError(format!("Failed to spawn opencode: {}", e)))?;

        let stdout = child.stdout.take()
            .ok_or_else(|| Error::ProcessError("No stdout".into()))?;
        let stdin = child.stdin.take()
            .ok_or_else(|| Error::ProcessError("No stdin".into()))?;

        let mut stdout = BufReader::new(stdout).lines();
        let mut stdin = BufWriter::new(stdin);

        info!(executable = ?self.executable.display(), "OpenCode started");

        let msg_tx_clone = msg_tx.clone();
        let result_tx_clone = result_tx.clone();
        tokio::spawn(async move {
            let start = Instant::now();
            let mut output = String::new();
            let mut final_status = Status::Completed;
            let final_error: Option<String> = None;
            let mut session_id: Option<String> = None;
            let mut done = false;

            while !done {
                if start.elapsed() > timeout {
                    final_status = Status::Timeout;
                    break;
                }

                let line = match stdout.next_line().await {
                    Ok(Some(l)) => l,
                    Ok(None) => break,
                    Err(_) => break,
                };

                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }

                let msg: serde_json::Value = match serde_json::from_str(trimmed) {
                    Ok(m) => m,
                    Err(_) => continue,
                };

                let msg_type = msg.get("type").and_then(|v| v.as_str()).unwrap_or("");
                match msg_type {
                    "system" => {
                        if let Some(s) = msg.get("session_id").and_then(|v| v.as_str()) {
                            session_id = Some(s.to_string());
                        }
                    }
                    "assistant" => {
                        if let Some(message) = msg.get("message") {
                            if let Some(content) = message.get("content") {
                                if let Some(blocks) = content.as_array() {
                                    for block in blocks {
                                        let block_type = block.get("type").and_then(|v| v.as_str()).unwrap_or("");
                                        match block_type {
                                            "text" => {
                                                if let Some(text) = block.get("text").and_then(|v| v.as_str()) {
                                                    output.push_str(text);
                                                    let _ = msg_tx_clone.send(MessageType::Text {
                                                        content: text.to_string(),
                                                    }).await;
                                                }
                                            }
                                            "thinking" => {
                                                if let Some(text) = block.get("text").and_then(|v| v.as_str()) {
                                                    let _ = msg_tx_clone.send(MessageType::Thinking {
                                                        content: text.to_string(),
                                                    }).await;
                                                }
                                            }
                                            "tool_use" => {
                                                let tool = block.get("name").and_then(|v| v.as_str()).unwrap_or("");
                                                let call_id = block.get("id").and_then(|v| v.as_str()).unwrap_or("");
                                                let input: HashMap<String, serde_json::Value> = block
                                                    .get("input")
                                                    .and_then(|v| serde_json::from_value(v.clone()).ok())
                                                    .unwrap_or_default();
                                                let _ = msg_tx_clone.send(MessageType::ToolUse {
                                                    tool: tool.to_string(),
                                                    call_id: call_id.to_string(),
                                                    input,
                                                }).await;
                                            }
                                            _ => {}
                                        }
                                    }
                                }
                            }
                        }
                    }
                    "user" => {
                        if let Some(message) = msg.get("message") {
                            if let Some(content) = message.get("content") {
                                if let Some(blocks) = content.as_array() {
                                    for block in blocks {
                                        let block_type = block.get("type").and_then(|v| v.as_str()).unwrap_or("");
                                        if block_type == "tool_result" {
                                            let tool_use_id = block.get("tool_use_id").and_then(|v| v.as_str()).unwrap_or("");
                                            let output_content = block.get("content").and_then(|v| v.as_str()).unwrap_or("");
                                            let _ = msg_tx_clone.send(MessageType::ToolResult {
                                                tool: String::new(),
                                                call_id: tool_use_id.to_string(),
                                                output: output_content.to_string(),
                                            }).await;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    "result" => {
                        done = true;
                    }
                    _ => {}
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
        "opencode"
    }
}
