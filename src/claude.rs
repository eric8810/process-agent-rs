//! Claude Code backend implementation using JSON Lines streaming.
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

/// Claude Code backend implementation using JSON lines streaming.
pub struct ClaudeBackend {
    executable: PathBuf,
    env: HashMap<String, String>,
}

impl ClaudeBackend {
    pub fn new(config: Config) -> Result<Self> {
        let executable = match config.executable_path {
            Some(path) => path,
            None => which::which("claude")
                .map_err(|_| Error::ExecutableNotFound("claude".into()))?,
        };

        Ok(Self {
            executable,
            env: config.env,
        })
    }
}

#[async_trait]
impl Backend for ClaudeBackend {
    async fn execute(&self, prompt: &str, opts: ExecOptions) -> Result<Session> {
        let timeout = Duration::from_secs(opts.timeout_secs.unwrap_or(1200));
        let (msg_tx, msg_rx) = mpsc::channel(256);
        let (result_tx, result_rx) = mpsc::channel(1);

        let mut args = vec![
            "--output-format".to_string(),
            "stream-json".to_string(),
            "--verbose".to_string(),
            "--permission-mode".to_string(),
            "bypassPermissions".to_string(),
        ];

        if let Some(ref model) = opts.model {
            args.push("--model".to_string());
            args.push(model.clone());
        }
        if let Some(ref max_turns) = opts.max_turns {
            args.push("--max-turns".to_string());
            args.push(max_turns.to_string());
        }
        if let Some(ref system_prompt) = opts.system_prompt {
            args.push("--append-system-prompt".to_string());
            args.push(system_prompt.clone());
        }
        if let Some(ref session_id) = opts.resume_session_id {
            args.push("--resume".to_string());
            args.push(session_id.clone());
        }
        args.push("-p".to_string());
        args.push(prompt.to_string());

        let mut cmd = Command::new(&self.executable);
        cmd.args(&args);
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
            .map_err(|e| Error::ProcessError(format!("Failed to spawn claude: {}", e)))?;

        let stdout = child.stdout.take()
            .ok_or_else(|| Error::ProcessError("no stdout".into()))?;
        let stdin = child.stdin.take()
            .ok_or_else(|| Error::ProcessError("no stdin".into()))?;

        let mut stdout = BufReader::new(stdout).lines();
        let mut stdin = BufWriter::new(stdin);

        info!(executable = ?self.executable.display(), "Claude started");

        let msg_tx_clone = msg_tx.clone();
        let result_tx_clone = result_tx.clone();
        tokio::spawn(async move {
            let start = Instant::now();
            let mut output = String::new();
            let mut session_id: Option<String> = None;
            let mut final_status = Status::Completed;
            let mut final_error: Option<String> = None;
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

                let msg_type = msg.get("type").and_then(|v| v.as_str()).unwrap_or("");
                match msg_type {
                    "system" => {
                        if let Some(session) = msg.get("session_id").and_then(|v| v.as_str()) {
                            session_id = Some(session.to_string());
                        }
                        if let Some(aborted) = msg.get("is_error").and_then(|v| v.as_bool()) {
                            if aborted {
                                let error = msg.get("error").and_then(|v| v.as_str()).unwrap_or("");
                                final_status = Status::Aborted;
                                final_error = Some(format!("session aborted: {}", error));
                                done = true;
                            }
                        }
                    }
                    "control_request" => {
                        // Auto-approve
                        let request_id = msg.get("request_id").and_then(|v| v.as_str()).unwrap_or("");
                        let response = json!({
                            "type": "control_response",
                            "response": {
                                "subtype": "success",
                                "request_id": request_id,
                                "response": {
                                    "behavior": "allow"
                                }
                            }
                        });
                        let _ = stdin.write_all(format!("{}\n", response).as_bytes()).await;
                        let _ = stdin.flush().await;
                    }
                    "result" => {
                        if let Some(result) = msg.get("result") {
                            if let Some(id) = result.get("id") {
                                session_id = Some(id.to_string());
                            }
                        }
                        done = true;
                    }
                    "assistant" => {
                        if let Some(content) = msg.get("message").and_then(|m| m.get("content")) {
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
                    "user" => {
                        if let Some(content) = msg.get("message").and_then(|m| m.get("content")) {
                            if let Some(blocks) = content.as_array() {
                                for block in blocks {
                                    if block.get("type").and_then(|v| v.as_str()) == Some("tool_result") {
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
        "claude"
    }
}
