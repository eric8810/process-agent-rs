//! Core types and traits for the process-agent SDK.

use std::collections::HashMap;
use std::path::PathBuf;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

pub use crate::error::Result;
/// Configuration for creating a Backend.
#[derive(Debug, Clone)]
pub struct Config {
    pub executable_path: Option<PathBuf>,
    pub env: HashMap<String, String>,
}

 impl Default for Config {
    fn default() -> Self {
        Self {
            executable_path: None,
            env: HashMap::new(),
        }
    }
}

 /// Options for execution.
#[derive(Debug, Clone, Default)]
pub struct ExecOptions {
    pub cwd: Option<PathBuf>,
    pub model: Option<String>,
    pub system_prompt: Option<String>,
    pub max_turns: Option<usize>,
    pub timeout_secs: Option<u64>,
    pub resume_session_id: Option<String>,
}
 /// Message types emitted during execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MessageType {
    Text { content: String },
    Thinking { content: String },
    ToolUse {
        tool: String,
        call_id: String,
        input: HashMap<String, serde_json::Value>,
    },
    ToolResult {
        tool: String,
        call_id: String,
        output: String,
    },
    Status { status: String },
    Error { message: String },
}
 /// Execution status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Pending,
    Running,
    Completed,
    Failed,
    Aborted,
    Timeout,
}
 /// Final execution result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecResult {
    pub status: Status,
    pub output: String,
    pub error: Option<String>,
    pub duration_ms: u64,
    pub session_id: Option<String>,
}
 /// Session handle for streaming results.
pub struct Session {
    receiver: mpsc::Receiver<MessageType>,
    result_rx: mpsc::Receiver<ExecResult>,
}
 impl Session {
    pub(crate) fn new(
        receiver: mpsc::Receiver<MessageType>,
        result_rx: mpsc::Receiver<ExecResult>,
    ) -> Self {
        Self { receiver, result_rx }
    }
    pub fn try_recv(&mut self) -> Option<MessageType> {
        self.receiver.try_recv().ok()
    }
    pub async fn recv(&mut self) -> Option<MessageType> {
        self.receiver.recv().await
    }
    pub async fn result(mut self) -> ExecResult {
        self.result_rx.recv().await.unwrap_or(ExecResult {
            status: Status::Failed,
            output: String::new(),
            error: Some("Channel closed".into()),
            duration_ms: 0,
            session_id: None,
        })
    }
}
 /// Backend trait for different agent implementations.
#[async_trait]
pub trait Backend: Send + Sync {
    async fn execute(&self, prompt: &str, opts: ExecOptions) -> Result<Session>;
    fn name(&self) -> &'static str;
}
