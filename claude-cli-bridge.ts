/**
 * claude-cli-bridge.ts
 *
 * Portable Claude Code CLI communication bridge.
 * Extracted from the claude-code-chat VS Code extension and stripped of all
 * VS Code dependencies so it can be embedded in Tauri, Electron, or any
 * Node/Deno/Bun runtime that can spawn child processes.
 *
 * Usage:
 *   const bridge = new ClaudeCLIBridge({ cwd: '/my/project' });
 *   bridge.on('text', (text) => console.log(text));
 *   bridge.on('tool_use', (tool) => console.log(tool));
 *   bridge.on('permission_request', (req) => { req.approve(); });
 *   bridge.on('result', (result) => console.log('done', result));
 *   bridge.on('error', (err) => console.error(err));
 *   await bridge.send('Explain this codebase');
 */

import { spawn, ChildProcess } from 'child_process';
import { EventEmitter } from 'events';

// ─── Types ───────────────────────────────────────────────────────────────────

export interface BridgeOptions {
  /** Working directory for the Claude CLI process */
  cwd: string;
  /** Path to the `claude` binary (default: 'claude', found via PATH) */
  claudePath?: string;
  /** Model override, e.g. 'opus', 'sonnet' */
  model?: string;
  /** Skip all permission prompts (--dangerously-skip-permissions) */
  yolo?: boolean;
  /** Enable plan mode (--permission-mode plan) */
  planMode?: boolean;
  /** Extra CLI arguments to pass through */
  extraArgs?: string[];
}

/** Emitted when Claude streams a text chunk */
export interface TextEvent {
  text: string;
}

/** Emitted when Claude streams a thinking chunk */
export interface ThinkingEvent {
  thinking: string;
}

/** Emitted when Claude invokes a tool */
export interface ToolUseEvent {
  name: string;
  input: Record<string, unknown>;
  toolUseId?: string;
}

/** Emitted when a tool execution completes */
export interface ToolResultEvent {
  toolUseId: string;
  content: string;
  isError: boolean;
}

/** Emitted when Claude asks for permission to run a tool */
export interface PermissionRequestEvent {
  requestId: string;
  toolName: string;
  input: Record<string, unknown>;
  suggestions?: any[];
  toolUseId: string;
  decisionReason?: string;
  /** Call this to approve the tool use */
  approve: (alwaysAllow?: boolean) => void;
  /** Call this to deny the tool use */
  deny: () => void;
}

/** Emitted when a session initializes */
export interface SessionInitEvent {
  sessionId: string;
  tools: string[];
  mcpServers: string[];
}

/** Emitted when the request completes */
export interface ResultEvent {
  sessionId: string;
  costUsd: number;
  durationMs: number;
  numTurns: number;
  totalInputTokens: number;
  totalOutputTokens: number;
}

/** Emitted with token usage updates during streaming */
export interface TokenUsageEvent {
  inputTokens: number;
  outputTokens: number;
  cacheCreationTokens: number;
  cacheReadTokens: number;
}

/** Emitted when the conversation is being compacted */
export interface CompactingEvent {
  isCompacting: boolean;
  trigger?: string;
  preTokens?: number;
}

/** Account info returned from the initialize handshake */
export interface AccountInfo {
  subscriptionType?: string;
  [key: string]: unknown;
}

// Event map for type-safe listeners
export interface BridgeEvents {
  text: (event: TextEvent) => void;
  thinking: (event: ThinkingEvent) => void;
  tool_use: (event: ToolUseEvent) => void;
  tool_result: (event: ToolResultEvent) => void;
  permission_request: (event: PermissionRequestEvent) => void;
  session_init: (event: SessionInitEvent) => void;
  result: (event: ResultEvent) => void;
  token_usage: (event: TokenUsageEvent) => void;
  compacting: (event: CompactingEvent) => void;
  account_info: (event: AccountInfo) => void;
  error: (err: Error) => void;
  exit: (code: number | null) => void;
  cli_not_found: () => void;
}

// ─── Bridge ──────────────────────────────────────────────────────────────────

export class ClaudeCLIBridge extends EventEmitter {
  private options: Required<
    Pick<BridgeOptions, 'cwd' | 'claudePath' | 'yolo'>
  > &
    BridgeOptions;

  private process: ChildProcess | undefined;
  private abortController: AbortController | undefined;
  private sessionId: string | undefined;
  private accountInfoFetched = false;

  // Cumulative stats
  private totalInputTokens = 0;
  private totalOutputTokens = 0;
  private totalCostUsd = 0;
  private requestCount = 0;

  constructor(options: BridgeOptions) {
    super();
    this.options = {
      claudePath: 'claude',
      yolo: false,
      ...options,
    };
  }

  // ── Public API ────────────────────────────────────────────────────────────

  /** Send a user message to Claude. Spawns a new CLI process per message. */
  async send(message: string): Promise<void> {
    const args = this.buildArgs();

    this.abortController = new AbortController();

    const proc = spawn(this.options.claudePath!, args, {
      signal: this.abortController.signal,
      cwd: this.options.cwd,
      stdio: ['pipe', 'pipe', 'pipe'],
      env: {
        ...process.env,
        FORCE_COLOR: '0',
        NO_COLOR: '1',
      },
    });

    this.process = proc;

    // ── stdin: initialize + send user message ──
    if (proc.stdin) {
      // Fetch account info on first message of this bridge instance
      if (!this.accountInfoFetched) {
        this.accountInfoFetched = true;
        this.writeJSON(proc, {
          type: 'control_request',
          request_id: `init-${Date.now()}`,
          request: { subtype: 'initialize' },
        });
      }

      this.writeJSON(proc, {
        type: 'user',
        session_id: this.sessionId || '',
        message: {
          role: 'user',
          content: [{ type: 'text', text: message }],
        },
        parent_tool_use_id: null,
      });
    }

    // ── stdout: parse line-delimited JSON ──
    let buffer = '';
    proc.stdout?.on('data', (chunk: Buffer) => {
      buffer += chunk.toString();
      const lines = buffer.split('\n');
      buffer = lines.pop() || '';

      for (const line of lines) {
        if (!line.trim()) continue;
        try {
          const json = JSON.parse(line.trim());
          this.handleMessage(json, proc);
        } catch {
          // Non-JSON line — ignore
        }
      }
    });

    // ── stderr: collect error output ──
    let stderr = '';
    proc.stderr?.on('data', (chunk: Buffer) => {
      stderr += chunk.toString();
    });

    // ── lifecycle ──
    proc.on('close', (code) => {
      this.process = undefined;
      if (code !== 0 && stderr.trim()) {
        this.emit('error', new Error(stderr.trim()));
      }
      this.emit('exit', code);
    });

    proc.on('error', (err: NodeJS.ErrnoException) => {
      this.process = undefined;
      if (
        err.message.includes('ENOENT') ||
        err.message.includes('command not found')
      ) {
        this.emit('cli_not_found');
      } else {
        this.emit('error', err);
      }
    });
  }

  /** Resume a previous session by ID */
  resumeSession(sessionId: string): void {
    this.sessionId = sessionId;
  }

  /** Start a fresh session (clears session ID) */
  newSession(): void {
    this.sessionId = undefined;
    this.accountInfoFetched = false;
  }

  /** Get the current session ID */
  getSessionId(): string | undefined {
    return this.sessionId;
  }

  /** Get cumulative usage stats */
  getStats() {
    return {
      totalInputTokens: this.totalInputTokens,
      totalOutputTokens: this.totalOutputTokens,
      totalCostUsd: this.totalCostUsd,
      requestCount: this.requestCount,
    };
  }

  /** Stop the running Claude process */
  async stop(): Promise<void> {
    this.abortController?.abort();
    this.abortController = undefined;

    const proc = this.process;
    if (!proc?.pid) return;

    // Try SIGTERM first
    try {
      process.kill(-proc.pid, 'SIGTERM');
    } catch {
      try {
        proc.kill('SIGTERM');
      } catch {
        // already dead
      }
    }

    // Wait up to 2s then SIGKILL
    await new Promise<void>((resolve) => {
      const timeout = setTimeout(() => {
        try {
          process.kill(-proc.pid!, 'SIGKILL');
        } catch {
          try {
            proc.kill('SIGKILL');
          } catch {
            // already dead
          }
        }
        resolve();
      }, 2000);

      proc.once('exit', () => {
        clearTimeout(timeout);
        resolve();
      });
    });

    this.process = undefined;
  }

  /** Check if Claude is currently processing */
  isRunning(): boolean {
    return this.process !== undefined && !this.process.killed;
  }

  // ── Private helpers ───────────────────────────────────────────────────────

  private buildArgs(): string[] {
    const args = [
      '--output-format',
      'stream-json',
      '--input-format',
      'stream-json',
      '--verbose',
    ];

    if (this.options.yolo) {
      args.push('--dangerously-skip-permissions');
    } else {
      args.push('--permission-prompt-tool', 'stdio');
    }

    if (this.options.planMode) {
      args.push('--permission-mode', 'plan');
    }

    if (this.options.model) {
      args.push('--model', this.options.model);
    }

    if (this.sessionId) {
      args.push('--resume', this.sessionId);
    }

    if (this.options.extraArgs) {
      args.push(...this.options.extraArgs);
    }

    return args;
  }

  private writeJSON(proc: ChildProcess, data: unknown): void {
    proc.stdin?.write(JSON.stringify(data) + '\n');
  }

  /** Central message router for all JSON messages from the CLI */
  private handleMessage(json: any, proc: ChildProcess): void {
    switch (json.type) {
      case 'control_request':
        this.handleControlRequest(json, proc);
        break;

      case 'control_response':
        this.handleControlResponse(json);
        break;

      case 'system':
        this.handleSystemMessage(json);
        break;

      case 'assistant':
        this.handleAssistantMessage(json);
        break;

      case 'user':
        this.handleUserMessage(json);
        break;

      case 'result':
        this.handleResult(json, proc);
        break;
    }
  }

  // ── Message handlers ──────────────────────────────────────────────────────

  private handleSystemMessage(json: any): void {
    if (json.subtype === 'init') {
      this.sessionId = json.session_id;
      this.emit('session_init', {
        sessionId: json.session_id,
        tools: json.tools || [],
        mcpServers: json.mcp_servers || [],
      } as SessionInitEvent);
    } else if (json.subtype === 'status') {
      if (json.status === 'compacting') {
        this.emit('compacting', { isCompacting: true } as CompactingEvent);
      } else if (json.status === null) {
        this.emit('compacting', { isCompacting: false } as CompactingEvent);
      }
    } else if (json.subtype === 'compact_boundary') {
      this.totalInputTokens = 0;
      this.totalOutputTokens = 0;
      this.emit('compacting', {
        isCompacting: false,
        trigger: json.compact_metadata?.trigger,
        preTokens: json.compact_metadata?.pre_tokens,
      } as CompactingEvent);
    }
  }

  private handleAssistantMessage(json: any): void {
    const message = json.message;
    if (!message?.content) return;

    // Token usage
    if (message.usage) {
      this.totalInputTokens += message.usage.input_tokens || 0;
      this.totalOutputTokens += message.usage.output_tokens || 0;
      this.emit('token_usage', {
        inputTokens: message.usage.input_tokens || 0,
        outputTokens: message.usage.output_tokens || 0,
        cacheCreationTokens:
          message.usage.cache_creation_input_tokens || 0,
        cacheReadTokens: message.usage.cache_read_input_tokens || 0,
      } as TokenUsageEvent);
    }

    // Content blocks
    for (const block of message.content) {
      if (block.type === 'text' && block.text?.trim()) {
        this.emit('text', { text: block.text.trim() } as TextEvent);
      } else if (block.type === 'thinking' && block.thinking?.trim()) {
        this.emit('thinking', {
          thinking: block.thinking.trim(),
        } as ThinkingEvent);
      } else if (block.type === 'tool_use') {
        this.emit('tool_use', {
          name: block.name,
          input: block.input || {},
          toolUseId: block.id,
        } as ToolUseEvent);
      }
    }
  }

  private handleUserMessage(json: any): void {
    const message = json.message;
    if (!message?.content) return;

    for (const block of message.content) {
      if (block.type === 'tool_result') {
        this.emit('tool_result', {
          toolUseId: block.tool_use_id,
          content:
            typeof block.content === 'object'
              ? JSON.stringify(block.content, null, 2)
              : block.content || 'Tool executed successfully',
          isError: block.is_error || false,
        } as ToolResultEvent);
      }
    }
  }

  private handleResult(json: any, proc: ChildProcess): void {
    if (json.subtype !== 'success') return;

    // Close stdin — we're done with this turn
    if (proc.stdin && !proc.stdin.destroyed) {
      proc.stdin.end();
    }

    // Capture session ID
    if (json.session_id) {
      this.sessionId = json.session_id;
    }

    // Update cumulative stats
    this.requestCount++;
    if (json.total_cost_usd) {
      this.totalCostUsd += json.total_cost_usd;
    }

    this.emit('result', {
      sessionId: json.session_id,
      costUsd: json.total_cost_usd || 0,
      durationMs: json.duration_ms || 0,
      numTurns: json.num_turns || 0,
      totalInputTokens: this.totalInputTokens,
      totalOutputTokens: this.totalOutputTokens,
    } as ResultEvent);
  }

  // ── Permission handling ───────────────────────────────────────────────────

  private handleControlRequest(json: any, proc: ChildProcess): void {
    const request = json.request;
    const requestId = json.request_id;

    if (request?.subtype !== 'can_use_tool') return;

    const toolName = request.tool_name || 'Unknown Tool';
    const input = request.input || {};
    const suggestions = request.permission_suggestions;
    const toolUseId = request.tool_use_id;

    const permissionEvent: PermissionRequestEvent = {
      requestId,
      toolName,
      input,
      suggestions,
      toolUseId,
      decisionReason: request.decision_reason,
      approve: (alwaysAllow = false) => {
        this.sendPermissionResponse(proc, requestId, true, {
          input,
          suggestions,
          toolUseId,
        }, alwaysAllow);
      },
      deny: () => {
        this.sendPermissionResponse(proc, requestId, false, {
          input,
          suggestions,
          toolUseId,
        });
      },
    };

    this.emit('permission_request', permissionEvent);
  }

  private sendPermissionResponse(
    proc: ChildProcess,
    requestId: string,
    approved: boolean,
    context: {
      input: Record<string, unknown>;
      suggestions?: any[];
      toolUseId: string;
    },
    alwaysAllow = false
  ): void {
    if (!proc.stdin || proc.stdin.destroyed) return;

    const response = approved
      ? {
          type: 'control_response',
          response: {
            subtype: 'success',
            request_id: requestId,
            response: {
              behavior: 'allow',
              updatedInput: context.input,
              updatedPermissions: alwaysAllow
                ? context.suggestions
                : undefined,
              toolUseID: context.toolUseId,
            },
          },
        }
      : {
          type: 'control_response',
          response: {
            subtype: 'success',
            request_id: requestId,
            response: {
              behavior: 'deny',
              message: 'User denied permission',
              interrupt: true,
              toolUseID: context.toolUseId,
            },
          },
        };

    this.writeJSON(proc, response);
  }

  private handleControlResponse(json: any): void {
    // Response to our initialize request — contains account info
    if (json.response?.account_info) {
      this.emit('account_info', json.response.account_info as AccountInfo);
    }
  }
}
