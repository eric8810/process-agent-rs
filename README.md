# process-agent-rs

Unified Rust SDK for executing prompts via coding agent CLIs (Claude Code, Codex, OpenCode).

## Features

- **Unified Backend trait** for different CLI-based coding agents
- **JSON Lines streaming** (Claude Code)
- **JSON-RPC 2.0 over stdio** (Codex, OpenCode)
- **Auto-approve** for daemon/autonomous mode
- **Session resumption** support
- **Streaming message types**: text, thinking, tool_use, tool_result, status, error

## Supported Agents

| Agent   | Protocol      | Auto-approve |
|---------|--------------|--------------|
| claude  | JSON Lines   | control_response |
| codex   | JSON-RPC 2.0 | session/start |
| opencode| JSON-RPC 2.0 | --json-stdio |

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
process-agent = { git = "https://github.com/eric8810/process-agent-rs" }
tokio = { version = "1", features = ["full"] }
```

## Usage

```rust
use process_agent::{new, Config, ExecOptions, MessageType, Session, Status};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create backend
    let backend = new("claude", Config::default())?;

    // Execute prompt
    let mut session = backend.execute(
        "Write a hello world in Rust",
        ExecOptions {
            cwd: Some(".".into()),
            timeout_secs: Some(300),
            ..Default::default()
        }
    ).await?;

    // Stream messages
    while let Some(msg) = session.recv().await {
        match msg {
            MessageType::Text { content } => print!("{}", content),
            MessageType::ToolUse { tool, .. } => {
                println!("\n[tool: {}]", tool);
            }
            MessageType::Thinking { content } => {
                println!("\n[thinking: {}]", content);
            }
            _ => {}
        }
    }

    // Get final result
    let result = session.result().await;
    println!("\nStatus: {:?}", result.status);
    println!("Duration: {}ms", result.duration_ms);
    if let Some(session_id) = result.session_id {
        println!("Session ID: {}", session_id);
    }

    Ok(())
}
```

## API

### `new(agent_type, config) -> Result<Box<dyn Backend>>`

Create a new backend. Supported types: `"claude"`, `"codex"`, `"opencode"`.

### `Backend::execute(prompt, opts) -> Result<Session>`

Execute a prompt and return a session handle for streaming.

### `Session`

```rust
// Receive next message (non-blocking)
pub fn try_recv(&mut self) -> Option<MessageType>

// Receive next message (async)
pub async fn recv(&mut self) -> Option<MessageType>

// Get final result (consumes session)
pub async fn result(self) -> ExecResult
```

### `MessageType`

```rust
pub enum MessageType {
    Text { content: String },
    Thinking { content: String },
    ToolUse { tool: String, call_id: String, input: HashMap<String, Value> },
    ToolResult { tool: String, call_id: String, output: String },
    Status { status: String },
    Error { message: String },
}
```

### `ExecResult`

```rust
pub struct ExecResult {
    pub status: Status,
    pub output: String,
    pub error: Option<String>,
    pub duration_ms: u64,
    pub session_id: Option<String>,
}
```

## License

MIT
