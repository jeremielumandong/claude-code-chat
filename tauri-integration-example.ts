/**
 * tauri-integration-example.ts
 *
 * Example showing how to use claude-cli-bridge in a Tauri v2 app.
 *
 * Architecture:
 *   [Tauri WebView frontend]  <-- Tauri IPC (invoke/listen) -->  [Tauri Rust sidecar OR Node sidecar]
 *                                                                        |
 *                                                                  ClaudeCLIBridge
 *                                                                        |
 *                                                               claude CLI (child process)
 *
 * There are two approaches to integrate this in Tauri:
 *
 * ─── APPROACH 1: Node.js Sidecar ─────────────────────────────────────────────
 * Run this file as a Tauri sidecar (Node process). Communicate with the
 * Tauri frontend via stdio or a local WebSocket.
 *
 * ─── APPROACH 2: Rust-side spawn ─────────────────────────────────────────────
 * Port the protocol to Rust and spawn the claude CLI from a Tauri command.
 * This file serves as reference for the exact JSON protocol.
 *
 * Below is a working example for Approach 1 using a WebSocket server
 * that the Tauri frontend connects to.
 * ──────────────────────────────────────────────────────────────────────────────
 */

import { ClaudeCLIBridge, PermissionRequestEvent } from './claude-cli-bridge';

// ─── 1. Standalone CLI usage (no Tauri, good for testing) ────────────────────

async function standaloneExample() {
  const bridge = new ClaudeCLIBridge({
    cwd: process.cwd(),
    // model: 'sonnet',       // optional model override
    // yolo: true,            // optional: skip all permission prompts
  });

  // Listen for Claude's text output
  bridge.on('text', ({ text }) => {
    process.stdout.write(text);
  });

  // Listen for thinking blocks
  bridge.on('thinking', ({ thinking }) => {
    console.log('\n[Thinking]', thinking);
  });

  // Listen for tool invocations
  bridge.on('tool_use', ({ name, input }) => {
    console.log(`\n[Tool] ${name}`, JSON.stringify(input).slice(0, 200));
  });

  // Listen for tool results
  bridge.on('tool_result', ({ content, isError }) => {
    const prefix = isError ? '[Tool Error]' : '[Tool Result]';
    console.log(`${prefix}`, content.slice(0, 200));
  });

  // Handle permission requests — auto-approve for this example
  bridge.on('permission_request', (req: PermissionRequestEvent) => {
    console.log(`\n[Permission] ${req.toolName}`, JSON.stringify(req.input).slice(0, 100));
    req.approve(); // or req.deny()
  });

  // Session lifecycle
  bridge.on('session_init', ({ sessionId }) => {
    console.log(`\n[Session] ${sessionId}`);
  });

  bridge.on('result', (result) => {
    console.log('\n[Done]', {
      cost: `$${result.costUsd.toFixed(4)}`,
      duration: `${(result.durationMs / 1000).toFixed(1)}s`,
      tokens: `${result.totalInputTokens}in/${result.totalOutputTokens}out`,
    });
  });

  bridge.on('error', (err) => {
    console.error('[Error]', err.message);
  });

  bridge.on('cli_not_found', () => {
    console.error('Claude CLI not found. Install it with: npm install -g @anthropic-ai/claude-code');
  });

  // Send a message
  await bridge.send('What files are in this directory?');
}

// ─── 2. WebSocket bridge for Tauri frontend ──────────────────────────────────

/**
 * This creates a WebSocket server that acts as the bridge between your
 * Tauri WebView frontend and the Claude CLI.
 *
 * Frontend sends:   { action: 'send', message: '...' }
 *                   { action: 'stop' }
 *                   { action: 'new_session' }
 *                   { action: 'permission_response', requestId: '...', approved: true, alwaysAllow: false }
 *
 * Frontend receives: { type: 'text', text: '...' }
 *                    { type: 'thinking', thinking: '...' }
 *                    { type: 'tool_use', name: '...', input: {...} }
 *                    { type: 'tool_result', content: '...', isError: false }
 *                    { type: 'permission_request', requestId: '...', toolName: '...', input: {...} }
 *                    { type: 'session_init', sessionId: '...' }
 *                    { type: 'result', ... }
 *                    { type: 'error', message: '...' }
 *                    { type: 'exit', code: 0 }
 *
 * To use in Tauri:
 *   1. Add this as a sidecar in tauri.conf.json
 *   2. In your frontend, connect: new WebSocket('ws://localhost:9847')
 *   3. Exchange JSON messages as described above
 */
async function tauriWebSocketBridge(cwd: string, port = 9847) {
  // Using 'ws' package — install with: npm install ws
  // In a real app you'd import this properly
  const { WebSocketServer } = await import('ws');

  const wss = new WebSocketServer({ port });
  console.log(`Claude CLI bridge listening on ws://localhost:${port}`);

  wss.on('connection', (ws) => {
    console.log('Frontend connected');

    const bridge = new ClaudeCLIBridge({ cwd });

    // Pending permission requests (so frontend can respond asynchronously)
    const pendingPermissions = new Map<
      string,
      { approve: (alwaysAllow?: boolean) => void; deny: () => void }
    >();

    // Forward all bridge events to the frontend
    bridge.on('text', (e) => ws.send(JSON.stringify({ type: 'text', ...e })));
    bridge.on('thinking', (e) => ws.send(JSON.stringify({ type: 'thinking', ...e })));
    bridge.on('tool_use', (e) => ws.send(JSON.stringify({ type: 'tool_use', ...e })));
    bridge.on('tool_result', (e) => ws.send(JSON.stringify({ type: 'tool_result', ...e })));
    bridge.on('session_init', (e) => ws.send(JSON.stringify({ type: 'session_init', ...e })));
    bridge.on('result', (e) => ws.send(JSON.stringify({ type: 'result', ...e })));
    bridge.on('token_usage', (e) => ws.send(JSON.stringify({ type: 'token_usage', ...e })));
    bridge.on('compacting', (e) => ws.send(JSON.stringify({ type: 'compacting', ...e })));
    bridge.on('error', (e) => ws.send(JSON.stringify({ type: 'error', message: e.message })));
    bridge.on('exit', (code) => ws.send(JSON.stringify({ type: 'exit', code })));
    bridge.on('cli_not_found', () => ws.send(JSON.stringify({ type: 'cli_not_found' })));

    // Permission requests need special handling — store callbacks for later
    bridge.on('permission_request', (req: PermissionRequestEvent) => {
      pendingPermissions.set(req.requestId, {
        approve: req.approve,
        deny: req.deny,
      });
      ws.send(
        JSON.stringify({
          type: 'permission_request',
          requestId: req.requestId,
          toolName: req.toolName,
          input: req.input,
          decisionReason: req.decisionReason,
        })
      );
    });

    // Handle messages from the frontend
    ws.on('message', async (raw) => {
      try {
        const msg = JSON.parse(raw.toString());

        switch (msg.action) {
          case 'send':
            await bridge.send(msg.message);
            break;

          case 'stop':
            await bridge.stop();
            break;

          case 'new_session':
            bridge.newSession();
            break;

          case 'resume_session':
            bridge.resumeSession(msg.sessionId);
            break;

          case 'permission_response': {
            const pending = pendingPermissions.get(msg.requestId);
            if (pending) {
              pendingPermissions.delete(msg.requestId);
              if (msg.approved) {
                pending.approve(msg.alwaysAllow || false);
              } else {
                pending.deny();
              }
            }
            break;
          }
        }
      } catch (err) {
        console.error('Invalid message from frontend:', err);
      }
    });

    ws.on('close', async () => {
      console.log('Frontend disconnected');
      await bridge.stop();
    });
  });
}

// ─── 3. Tauri Rust command approach (reference) ──────────────────────────────

/**
 * If you prefer to keep everything in Rust, here's the protocol reference
 * for implementing the bridge in a Tauri command:
 *
 * ```rust
 * // In your Tauri src-tauri/src/main.rs or lib.rs:
 *
 * use std::process::Stdio;
 * use tokio::process::Command;
 * use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
 * use tauri::Manager;
 *
 * #[tauri::command]
 * async fn send_to_claude(
 *     app: tauri::AppHandle,
 *     message: String,
 *     cwd: String,
 *     session_id: Option<String>,
 * ) -> Result<(), String> {
 *     let mut args = vec![
 *         "--output-format", "stream-json",
 *         "--input-format", "stream-json",
 *         "--verbose",
 *         "--permission-prompt-tool", "stdio",
 *     ];
 *
 *     if let Some(ref sid) = session_id {
 *         args.push("--resume");
 *         args.push(sid);
 *     }
 *
 *     let mut child = Command::new("claude")
 *         .args(&args)
 *         .current_dir(&cwd)
 *         .stdin(Stdio::piped())
 *         .stdout(Stdio::piped())
 *         .stderr(Stdio::piped())
 *         .env("NO_COLOR", "1")
 *         .spawn()
 *         .map_err(|e| e.to_string())?;
 *
 *     let mut stdin = child.stdin.take().unwrap();
 *
 *     // Send user message
 *     let user_msg = serde_json::json!({
 *         "type": "user",
 *         "session_id": session_id.unwrap_or_default(),
 *         "message": {
 *             "role": "user",
 *             "content": [{ "type": "text", "text": message }]
 *         },
 *         "parent_tool_use_id": null
 *     });
 *     stdin.write_all(format!("{}\n", user_msg).as_bytes()).await.unwrap();
 *
 *     // Read stdout line by line
 *     let stdout = child.stdout.take().unwrap();
 *     let reader = BufReader::new(stdout);
 *     let mut lines = reader.lines();
 *
 *     while let Some(line) = lines.next_line().await.unwrap() {
 *         if let Ok(json) = serde_json::from_str::<serde_json::Value>(&line) {
 *             // Emit to frontend via Tauri events
 *             app.emit("claude-message", &json).unwrap();
 *
 *             // Close stdin when result arrives
 *             if json["type"] == "result" {
 *                 drop(stdin);
 *                 break;
 *             }
 *         }
 *     }
 *
 *     Ok(())
 * }
 * ```
 *
 * Then in your frontend:
 * ```typescript
 * import { invoke } from '@tauri-apps/api/core';
 * import { listen } from '@tauri-apps/api/event';
 *
 * // Listen for messages from Claude
 * await listen('claude-message', (event) => {
 *     const json = event.payload;
 *     switch (json.type) {
 *         case 'assistant': // handle text, tool_use, thinking
 *         case 'result':    // handle completion
 *         case 'control_request': // handle permissions
 *     }
 * });
 *
 * // Send a message
 * await invoke('send_to_claude', {
 *     message: 'Hello Claude!',
 *     cwd: '/my/project',
 *     sessionId: null,
 * });
 * ```
 */

// ─── Run ─────────────────────────────────────────────────────────────────────

const mode = process.argv[2];

if (mode === 'ws') {
  const cwd = process.argv[3] || process.cwd();
  const port = parseInt(process.argv[4] || '9847', 10);
  tauriWebSocketBridge(cwd, port);
} else {
  standaloneExample();
}
