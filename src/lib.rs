//! Process Agent - Unified SDK for coding agents
//!
//! A unified interface for executing prompts via coding agents
//! (Claude Code, Codex, OpenCode). Abstracts away the different
//! communication protocols used by each CLI.
//!
//! # Example
//!
//! ```no_run
//! use process_agent::{Backend, Config, ExecOptions, Session};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let backend = process_agent::new("claude", Config::default())?;
//!
//!     let mut session = backend.execute(
//!         "Write a hello world in Rust",
//!         ExecOptions {
//!             cwd: Some(".".into()),
//!             timeout_secs: Some(300),
//!             ..Default::default()
//!         }
//!     ).await?;
//!
//!     // Stream messages
//!     while let Some(msg) = session.recv().await {
//!         match msg {
//!             MessageType::Text(content) => print!("{}", content),
//!             MessageType::ToolUse { tool, .. } => {
//!                 println!("\n[tool: {}]", tool);
//!             }
//!             _ => {}
//!         }
//!     }
//!
//!     // Get final result
//!     let result = session.result().await;
//!     println!("\nStatus: {:?}", result.status);
//!
//!     Ok(())
//! }
//! ```

mod agent;
mod claude;
mod codex;
mod opencode;
mod error;

pub use agent::{Backend, Config, ExecOptions, ExecResult, MessageType, Session, Status};
pub use error::{Error, Result};

/// Create a new backend for the given agent type.
///
/// Supported types: "claude", "codex", "opencode"
pub fn new(agent_type: &str, config: Config) -> Result<Box<dyn Backend>> {
    match agent_type {
        "claude" => Ok(Box::new(claude::ClaudeBackend::new(config)?)),
        "codex" => Ok(Box::new(codex::CodexBackend::new(config)?)),
        "opencode" => Ok(Box::new(opencode::OpenCodeBackend::new(config)?)),
        _ => Err(Error::UnknownAgentType(agent_type.to_string())),
    }
}

/// Detect the version of an agent CLI.
pub fn detect_version(executable_path: &str) -> Result<String> {
    use std::process::Command;

    let output = Command::new(executable_path)
        .arg("--version")
        .output()
        .map_err(|e| Error::ProcessError(format!("failed to run {}: {}", executable_path, e)))?;

    if !output.status.success() {
        return Err(Error::ProcessError(format!(
            "{} --version failed",
            executable_path
        )));
    }

    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}
