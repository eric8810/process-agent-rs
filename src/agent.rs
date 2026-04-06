//! Core types and traits for the process-agent SDK.

use std::collections::HashMap;
use std::path::PathBuf;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

pub use crate::error::Result;

// Re-export for tests
#[allow(unused_imports)]
use crate::error::Result as _Result;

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
    /// Create a new session.
    pub(crate) fn new(
        receiver: mpsc::Receiver<MessageType>,
        result_rx: mpsc::Receiver<ExecResult>,
    ) -> Self {
        Self { receiver, result_rx }
    }

    /// Receive the next message (non-blocking).
    pub fn try_recv(&mut self) -> Option<MessageType> {
        self.receiver.try_recv().ok()
    }

    /// Receive the next message.
    pub async fn recv(&mut self) -> Option<MessageType> {
        self.receiver.recv().await
    }

    /// Get the final result.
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
    /// Execute a prompt and return a session for streaming.
    async fn execute(&self, prompt: &str, opts: ExecOptions) -> crate::error::Result<Session>;

    /// Get the backend name.
    fn name(&self) -> &'static str;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;

    #[test]
    fn test_config_default() {
        let config = Config::default();
        assert!(config.executable_path.is_none());
        assert!(config.env.is_empty());
    }

    #[test]
    fn test_exec_options_default() {
        let opts = ExecOptions::default();
        assert!(opts.cwd.is_none());
        assert!(opts.model.is_none());
        assert!(opts.system_prompt.is_none());
        assert!(opts.max_turns.is_none());
        assert!(opts.timeout_secs.is_none());
        assert!(opts.resume_session_id.is_none());
    }

    #[test]
    fn test_message_type_text() {
        let msg = MessageType::Text {
            content: "Hello world".to_string(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("text"));
        assert!(json.contains("Hello world"));
    }

    #[test]
    fn test_message_type_thinking() {
        let msg = MessageType::Thinking {
            content: "Thinking...".to_string(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("thinking"));
    }

    #[test]
    fn test_message_type_tool_use() {
        let mut input = HashMap::new();
        input.insert("command".to_string(), serde_json::json!("ls -la"));

        let msg = MessageType::ToolUse {
            tool: "bash".to_string(),
            call_id: "call-123".to_string(),
            input,
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("tool_use"));
        assert!(json.contains("bash"));
        assert!(json.contains("call-123"));
    }

    #[test]
    fn test_message_type_tool_result() {
        let msg = MessageType::ToolResult {
            tool: "bash".to_string(),
            call_id: "call-123".to_string(),
            output: "file1.txt\nfile2.txt".to_string(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("tool_result"));
    }

    #[test]
    fn test_message_type_status() {
        let msg = MessageType::Status {
            status: "running".to_string(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("status"));
        assert!(json.contains("running"));
    }

    #[test]
    fn test_message_type_error() {
        let msg = MessageType::Error {
            message: "Something went wrong".to_string(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("error"));
        assert!(json.contains("Something went wrong"));
    }

    #[test]
    fn test_status_values() {
        assert_eq!(Status::Pending, Status::Pending);
        assert_eq!(Status::Running, Status::Running);
        assert_eq!(Status::Completed, Status::Completed);
        assert_eq!(Status::Failed, Status::Failed);
        assert_eq!(Status::Aborted, Status::Aborted);
        assert_eq!(Status::Timeout, Status::Timeout);

        assert_ne!(Status::Completed, Status::Failed);
    }

    #[test]
    fn test_exec_result() {
        let result = ExecResult {
            status: Status::Completed,
            output: "Task completed".to_string(),
            error: None,
            duration_ms: 1234,
            session_id: Some("session-abc".to_string()),
        };

        assert_eq!(result.status, Status::Completed);
        assert_eq!(result.output, "Task completed");
        assert!(result.error.is_none());
        assert_eq!(result.duration_ms, 1234);
        assert_eq!(result.session_id, Some("session-abc".to_string()));
    }

    #[test]
    fn test_exec_result_serialization() {
        let result = ExecResult {
            status: Status::Completed,
            output: "Done".to_string(),
            error: None,
            duration_ms: 500,
            session_id: None,
        };

        let json = serde_json::to_string(&result).unwrap();
        let parsed: ExecResult = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.status, Status::Completed);
        assert_eq!(parsed.output, "Done");
        assert_eq!(parsed.duration_ms, 500);
    }

    #[test]
    fn test_message_type_deserialization() {
        let json = r#"{"type":"text","content":"Hello"}"#;
        let msg: MessageType = serde_json::from_str(json).unwrap();

        match msg {
            MessageType::Text { content } => {
                assert_eq!(content, "Hello");
            }
            _ => panic!("Expected Text variant"),
        }
    }

    #[test]
    fn test_error_unknown_agent_type() {
        let err = Error::UnknownAgentType("unknown".to_string());
        let msg = err.to_string();
        assert!(msg.contains("Unknown agent type"));
        assert!(msg.contains("unknown"));
    }

    #[test]
    fn test_error_executable_not_found() {
        let err = Error::ExecutableNotFound("claude".to_string());
        let msg = err.to_string();
        assert!(msg.contains("Executable not found"));
        assert!(msg.contains("claude"));
    }

    #[test]
    fn test_error_process_error() {
        let err = Error::ProcessError("Failed to spawn".to_string());
        let msg = err.to_string();
        assert!(msg.contains("Process error"));
    }
}
