# Qihive 架构设计

本文档描述 M0 单 Agent 内核的分层架构、模块职责、事件流与数据流，以及为 M1 多 Agent 集群预留的扩展点。

## 1. 设计目标

- **低开销**：Rust 单二进制，无 Node/浏览器运行时；TUI 事件驱动重绘，不轮询空转。
- **可扩展**：Provider、工具、Agent、事件接收器、集群调度器均以 trait 抽象，M1 可在不改动 M0 内核的前提下叠加多 Worker 调度。
- **安全可控**：文件工具严格限制在工作目录内；危险工具默认需要用户确认；取消信号贯穿网络流、确认等待与子进程。
- **可测试**：纯逻辑与终端解耦，通过 `EventSink` 与 `Provider` mock 在测试中驱动完整循环。

## 2. 分层架构

```text
┌──────────────────────────────────────────────────────────────────────┐
│ 表现层                                                               │
│  ┌──────────────────────────┐        ┌────────────────────────────┐  │
│  │ tui/  (ratatui+crossterm)│        │ print.rs (--print)         │  │
│  │ AppState / render / text │        │ PrintSink + 退出码映射      │  │
│  └────────────┬─────────────┘        └──────────────┬─────────────┘  │
└───────────────┼──────────────────────────────────────┼───────────────┘
                │ AgentCommand::Prompt                 │ EventSink
                ▼                                      ▼
┌──────────────────────────────────────────────────────────────────────┐
│ 编排层                                                               │
│  agent/  Agent trait · SingleAgent · ApprovalHandle · PermissionMode │
│  event.rs  AgentEvent · AgentOutcome · FinishReason · EventSink      │
│  cluster/  M1 预留：Scheduler · Verifier · WorkerSpec                │
└───────┬───────────────────────────────┬──────────────────────────────┘
        │ Provider::stream_chat         │ ToolRegistry::execute
        ▼                               ▼
┌──────────────────────────┐   ┌──────────────────────────────────────┐
│ Provider 层 (provider/)  │   │ 工具层 (tools/)                      │
│ Provider trait           │   │ Tool trait · ToolRegistry            │
│ sse.rs · transport.rs    │   │ path.rs 路径校验                     │
│ openai.rs · anthropic.rs │   │ fs.rs · shell.rs                     │
└───────────┬──────────────┘   └──────────────────────────────────────┘
            │ HTTP/SSE
            ▼
       模型服务
┌──────────────────────────────────────────────────────────────────────┐
│ 基础层                                                               │
│  cli.rs · config.rs · session/ (JSONL) · util.rs · error.rs          │
└──────────────────────────────────────────────────────────────────────┘
```

## 3. 模块职责

| 模块 | 路径 | 职责 |
| --- | --- | --- |
| 入口 | `src/main.rs` | 解析参数、加载配置、构建 Provider/工具/会话，分发 TUI 或 `--print`；收集 `--print` 提示词与退出码 |
| 命令行 | `src/cli.rs` | clap 参数定义与中文帮助 |
| 配置 | `src/config.rs` | 合并 CLI > 环境变量 > `~/.qihive/config.toml` > 默认值；校验 URL、轮数、预算与工作目录 |
| 事件模型 | `src/event.rs` | 定义 `AgentEvent`、`AgentOutcome`、`FinishReason`、`EventSink` |
| Provider 抽象 | `src/provider/mod.rs`、`types.rs` | `Provider` trait、统一消息/工具/请求/流式事件/用量类型、HTTP Client 工厂 |
| SSE 解析 | `src/provider/sse.rs` | 字节级增量 SSE 解析器，产出 `SseFrame` |
| 传输层 | `src/provider/transport.rs` | reqwest 请求、状态码中文错误、自动重试一次、流读取与帧解码调度 |
| OpenAI | `src/provider/openai.rs` | 请求编码（system/assistant tool_calls/tool 消息）、流式解码与 `tool_calls` 聚合 |
| Anthropic | `src/provider/anthropic.rs` | 请求编码（tool_use/tool_result 合并）、流式解码与 `input_json_delta` 聚合 |
| Agent | `src/agent/mod.rs` | `Agent` trait、`SingleAgent` 循环、流消费、工具执行、权限确认、取消、预算、历史完整性修复 |
| 工具抽象 | `src/tools/mod.rs` | `Tool` trait、`ToolRegistry`、`ToolContext`、`ToolOutput` 结构化错误、参数读取辅助 |
| 路径安全 | `src/tools/path.rs` | 工作目录内路径解析、越界与符号链接拒绝 |
| 文件工具 | `src/tools/fs.rs` | `read_file` / `write_file` / `edit_file` / `list_dir` / `grep` |
| Shell 工具 | `src/tools/shell.rs` | `run_shell`：跨平台 Shell、UTF-8 输出、超时、取消、输出截断 |
| 会话 | `src/session/mod.rs` | JSONL 事件追加、会话恢复、列表摘要、损坏尾部容错 |
| TUI | `src/tui/` | 终端初始化/恢复、输入线程、事件循环、状态归并、绘制、中文排版 |
| Print | `src/print.rs` | stdout 流式文本与 stderr 工具日志、Ctrl+C 监听、退出码 |
| 集群预留 | `src/cluster/mod.rs` | M1 的 `Scheduler` / `Verifier` / `WorkerSpec` 接口 |
| 工具函数 | `src/util.rs` | UTC 时间格式化、会话 ID、截断、布尔解析、会话 ID 校验 |

## 4. 核心数据模型

### 4.1 对话与工具

```rust
pub struct ChatMessage {
    pub role: Role,                 // User | Assistant | Tool
    pub content: String,
    pub tool_calls: Vec<ToolCall>,  // 助手消息携带；arguments 为 JSON 字符串
    pub tool_call_id: Option<String>, // 工具结果对应调用
    pub is_error: bool,             // 工具结果是否失败（Anthropic 映射为 is_error）
}

pub struct ChatRequest {
    pub system: String,             // 系统提示词单独传递
    pub messages: Vec<ChatMessage>,
    pub tools: Vec<ToolDefinition>,
    pub max_output_tokens: u32,
}
```

- 系统提示词不进入消息历史，也不写入 JSONL 会话；恢复会话时使用当前配置的 `system_prompt`。
- 工具调用参数在内部始终保存为 JSON 字符串，便于直接写入 OpenAI `arguments` 与会话 JSONL；转 Anthropic 时解析为对象作为 `tool_use.input`。

### 4.2 Provider 流式事件

```rust
pub enum StreamEvent {
    TextDelta(String),
    ToolCallDelta { index: usize, id: Option<String>, name: Option<String>, arguments_delta: String },
    ToolCallComplete { index: usize, id: String, name: String, arguments: String },
    Usage { input_tokens: u64, output_tokens: u64 },
    Done { stop_reason: Option<String> },
    Error { message: String, retryable: bool },
}
```

- `Usage` 表示「当前这次响应的累计快照」，由解码器在收尾阶段统一发出一次，避免增量累加重复计数。
- `ToolCallDelta` 用于完整表达协议增量；Agent 只消费 `ToolCallComplete`，由 Provider 解码器负责跨包聚合。
- `Error.retryable` 标记该错误是否属于可重试类型（传输层已自动重试一次，最终仍失败时给出）。

### 4.3 Agent 事件

```rust
pub enum AgentEvent {
    UserMessage { content },
    TurnStarted { turn },
    TextDelta(String),
    ToolCallStarted { id, name, arguments, summary, read_only },
    ApprovalRequested { request_id, call_id, tool, summary },
    ApprovalResolved { request_id, call_id, allowed, remember },
    ToolResult { id, name, content, is_error },
    Usage { input_tokens, output_tokens, total_input_tokens, total_output_tokens },
    Error { message },
    TurnFinished(AgentOutcome),
}
```

`TurnFinished` 在每次 `run_turn` 结束时必然发出一次（成功、取消、超预算、出错均如此），表现层据此恢复空闲状态。

## 5. 事件流与执行流程

### 5.1 一次用户请求的完整时序

```text
用户 Enter
  │ TUI: 本地加入用户气泡，创建 CancellationToken，发送 AgentCommand::Prompt
  ▼
SingleAgent::run_turn
  │ 1. emit UserMessage；追加用户消息到 history 与 JSONL
  │ 2. 循环（每轮）：
  │      emit TurnStarted
  │      Provider::stream_chat(ChatRequest{history, tools})
  │        └─ transport: POST → SSE 帧 → Decoder → StreamEvent
  │      Agent 边收边 emit TextDelta；聚合 ToolCallComplete；记录 Usage
  │      取消令牌触发 → 立即丢弃流并返回 Cancelled
  │      流内 Error → emit Error 并返回 Error（不写入不完整的助手消息）
  │      累计 Usage，更新总用量；追加助手消息到 history 与 JSONL
  │      没有工具调用 → Completed
  │      有工具调用：
  │        预算耗尽 → 为剩余调用写入合成错误结果 → TokenBudgetExceeded
  │        对每个调用：
  │          emit ToolCallStarted
  │          只读工具 / --yolo / 本会话已全部允许 → 直接执行
  │          交互模式 → 注册 oneshot，emit ApprovalRequested，等待 TUI resolve
  │          拒绝 → ToolOutput::error("permission_denied", ...)
  │          执行 → ToolRegistry::execute → 结构化 ToolOutput
  │          追加 Tool 消息到 history 与 JSONL；emit ToolResult
  │        若取消发生在工具调用期间：为剩余调用补写 cancelled 工具结果，保证历史合法
  │ 3. emit TurnFinished(AgentOutcome)
  ▼
TUI / PrintSink 更新界面或输出
```

### 5.2 取消语义与历史完整性

取消令牌（`tokio_util::sync::CancellationToken`）是唯一的取消信号来源：

- **TUI**：`Esc` / `Ctrl+C` 触发当前轮的令牌；确认弹窗中 `Esc` / `Ctrl+C` 同时拒绝并取消；`Ctrl+Q` 取消后退出。
- **Print**：`tokio::signal::ctrl_c()` 触发令牌，退出码 130。
- **流式消费**：`tokio::select!` 同时等待 `stream.next()` 与 `cancel.cancelled()`，取消时立即 drop 流（关闭 HTTP 连接）。
- **工具执行**：`ToolContext` 携带同一令牌，文件工具执行前检查，Shell 在 `select!` 中监听并终止子进程。

为保证取消或预算耗尽后历史仍能被下一次模型请求接受（OpenAI 要求 `assistant.tool_calls` 后必须有对应 `tool` 消息；Anthropic 要求 `tool_use` 后必须有 `tool_result`）：

- 在流式输出阶段取消：不追加不完整的助手消息，历史以用户消息结尾。
- 在工具调用阶段取消 / 预算耗尽：已经追加的助手消息中的每一个 `tool_call` 都会补写一条 `is_error=true` 的合成工具结果（`cancelled` / `budget_exceeded`），再结束本轮。
- 流式阶段出现错误：同样不追加不完整的助手消息，避免污染后续请求。

`tests/agent_loop.rs` 中的 `assert_history_tool_results_valid` 对上述不变量做了显式断言。

### 5.3 权限确认流

```text
SingleAgent                         ApprovalHandle                    TUI AppState
    │ register(request_id) -> rx ────────▶ │                              │
    │ emit ApprovalRequested ─────────────┼──────────────────────────────▶ 显示确认弹窗
    │ await rx / cancel                   │                              │
    │                                     │ ◀── resolve(id, Allow/Deny/AllowSession) ── 用户按键
    │ emit ApprovalResolved               │                              │ 关闭弹窗，更新工具状态
    │ 执行或拒绝工具                       │                              │
```

- `ApprovalHandle` 内部是 `Arc<Mutex<HashMap<String, oneshot::Sender<ApprovalDecision>>>>`，可克隆并在 TUI 与 Agent 之间共享。
- 选择 `AllowSession` 后 Agent 置位 `session_auto_approve`，同一会话后续危险工具不再询问；该标记仅存在于进程内，不写入会话文件。
- `--print` 默认使用 `PermissionMode::Deny`，不等待输入；`--yolo` 使用 `PermissionMode::Auto`。

## 6. Provider 流式传输设计

### 6.1 分层

```text
reqwest Response::bytes_stream()
        │ 任意大小字节块（可能拆在 CRLF / 多字节 UTF-8 中间）
        ▼
SseParser::push(bytes) ──▶ Vec<SseFrame { event, data }>
        │
        ▼
SseDecoder::handle_frame(frame) ──▶ Vec<StreamEvent>
        │ 流结束
        ▼
SseDecoder::finish() ──▶ 补发 ToolCallComplete / Usage / Done
```

- `SseParser` 以 `Vec<u8>` 缓冲整行后再做 UTF-8 解码，天然支持多字节字符跨包拆分；`finish()` 处理末尾无换行与未派发事件。
- `OpenAiDecoder` 用 `BTreeMap<usize, PendingCall>` 按 `index` 聚合工具调用，在 `[DONE]` 或 EOF 时一次性产出 `ToolCallComplete`、`Usage`、`Done`。
- `AnthropicDecoder` 在 `content_block_start(tool_use)` 记录块，`input_json_delta` 累积 `partial_json`，`content_block_stop` 立即产出 `ToolCallComplete`；`message_stop` 或 EOF 产出 `Usage` 与 `Done`。
- 两个解码器遇到协议 `error` 对象/事件或无法解析的 JSON 时，输出中文 `StreamEvent::Error` 并进入 fatal 状态，不再产出后续事件。

### 6.2 重试策略

`transport::stream_sse` 状态机：

| 场景 | 行为 |
| --- | --- |
| 连接失败、读取响应头失败 | 自动重试一次（最多尝试 2 次），最终失败给出中文网络错误并附「已自动重试 1 次仍失败」 |
| HTTP 408 / 429 / 5xx | 自动重试一次；仍失败按状态码给出中文提示与重试说明 |
| HTTP 400 / 401 / 403 / 404 等 | 不重试，立即给出对应中文提示 |
| 流式读取过程中连接中断，且尚未向调用方产出任何内容事件 | 自动重试一次（重建解码器与解析器） |
| 流式读取中断，但已经产出文本/工具增量 | 不重试，避免重复内容；输出中文中断提示并建议重新发送 |
| 解码器返回协议 `Error` 事件 | 直接传给 Agent；Agent 中止本轮并展示错误 |

重试等待默认 250ms，可在 `TransportConfig` 中调整（测试使用默认值）。

## 7. 工具系统与安全模型

### 7.1 Tool trait 与注册表

```rust
#[async_trait]
pub trait Tool: Send + Sync {
    fn name(&self) -> &'static str;
    fn description(&self) -> &'static str;
    fn parameters(&self) -> serde_json::Value; // JSON Schema
    fn read_only(&self) -> bool { false }
    fn approval_summary(&self, args: &Value) -> String;
    async fn execute(&self, args: &Value, ctx: &ToolContext) -> ToolOutput;
}
```

- `ToolRegistry::coding_default()` 以固定顺序注册六个工具；`definitions()` 导出给 Provider。
- `ToolRegistry::execute(name, arguments, ctx)` 统一解析 JSON 参数（必须为对象，空字符串视为 `{}`），未知工具/参数错误/执行失败都转换为 `ToolOutput { content, is_error: true }`，不 panic。
- M1 扩展 MCP 工具或 git 工具时，只需实现 `Tool` 并注册到 `ToolRegistry`。

### 7.2 工具结果约定

- 成功：`content` 为便于模型阅读的纯文本，`is_error = false`（`run_shell` 非零退出码为 `is_error = true`，但内容仍包含退出码、stdout、stderr 方便模型分析）。
- 失败：`content` 为 JSON 字符串 `{"ok":false,"error":{"code":"...","message":"..."}}`，`is_error = true`。
- Anthropic 请求中 `is_error = true` 的工具消息会映射为 `tool_result.is_error = true`；OpenAI 兼容请求通过内容中的 JSON 错误与文本提示表达。

### 7.3 路径解析算法（`tools/path.rs`）

`resolve_path(root, raw)` 的 `root` 为已规范化的工作目录绝对路径：

1. 拒绝空路径、含 NUL 的路径。
2. 同时按 `/` 与 `\` 拆分检查是否存在 `..` 段（跨平台一致）。
3. `Path::is_absolute()` 为真直接拒绝；遍历 `Path::components()` 时再拒绝 `RootDir`、`Prefix`、`ParentDir`，只保留 `Normal` 组件。
4. 从 `root` 开始逐段拼接并调用 `symlink_metadata`：
   - 普通已存在文件/目录：继续；
   - 符号链接：`canonicalize` 后要求目标仍以 `root` 开头；失效链接或越界链接拒绝；
   - `NotFound`：剩余组件按普通文件名拼接（允许 `write_file` 创建新文件/目录）。
5. 最终校验结果以 `root` 开头。

该算法同时防御了词法 `..`、绝对路径、UNC/盘符路径、符号链接越界与失效符号链接。

### 7.4 编辑与 CRLF 处理

`read_file` 通过 `str::lines()` 展示内容，会统一为 LF 视图。Windows 文件常使用 CRLF；`edit_file` 先做精确匹配，若未找到且原文件含 `\r\n`、`old_string` 不含 `\r`，则将文件内容规范化成 LF 后再次唯一匹配，替换后恢复 CRLF 写回。多匹配与未找到分别返回 `tool_error` / `not_found`。

### 7.5 Shell 执行

- Windows：优先 `powershell.exe -NoLogo -NoProfile -NonInteractive -Command`，并在命令前注入 `[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)` 修复 PowerShell 5.1 管道输出使用 GBK 导致中文乱码的问题；`powershell.exe` 不存在时回退 `cmd.exe /D /S /C`。启动时设置 `CREATE_NO_WINDOW` 避免在 TUI 中闪出控制台窗口。
- 类 Unix：`sh -c`。
- stdin 置空；stdout/stderr 由独立任务读取，各自最多保留 16,000 字节，但继续读走剩余数据避免子进程因管道写满阻塞。
- `tokio::select!` 同时等待子进程退出、超时定时器与取消令牌；超时/取消时 `kill().await` 并回收输出。
- 子进程设置 `kill_on_drop(true)` 兜底。

## 8. 会话持久化格式

```jsonl
{"type":"session_meta","version":1,"id":"...","created_at":"...Z","provider":"openai","model":"...","cwd":"..."}
{"type":"message","message":{"role":"user","content":"...","tool_calls":[],"tool_call_id":null,"is_error":false}}
{"type":"message","message":{"role":"assistant","content":"...","tool_calls":[...]}}
{"type":"message","message":{"role":"tool","content":"...","tool_call_id":"call_1","is_error":false}}
{"type":"usage","input_tokens":22,"output_tokens":11}
```

- 首次写入 `session_meta`，后续事件全部追加并 `flush`。
- `Session::open` 重放事件，重建消息列表与最近一次累计用量；若最后一行是不完整 JSON 则忽略，中间行损坏报中文错误。
- `--resume` 的错误消息提示使用 `--list-sessions` 查看可用会话；会话 ID 仅允许字母、数字、`-`、`_`，防止路径穿越。
- `list_sessions` 扫描会话目录并按文件修改时间倒序生成摘要。

## 9. TUI 架构

### 9.1 线程与任务模型

```text
stdin/stdout (crossterm)
   │ 阻塞 read() 的独立线程（std::thread）
   │ 发送 LoopEvent::Input(Key/Paste) / LoopEvent::Redraw
   ▼
主异步任务：run_draw_loop
   │ 仅当 app.dirty 时 terminal.draw()
   │ 事件驱动，无固定帧率轮询
   │   ├─ LoopEvent::Input   → AppState::handle_key / handle_paste
   │   ├─ LoopEvent::Agent   → AppState::handle_agent_event
   │   └─ LoopEvent::Redraw  → 标记重绘（终端 Resize）
   ▼
Agent 工作任务（tokio::spawn）
   │ 持有 SingleAgent，接收 AgentCommand::Prompt
   │ 通过 ChannelSink 发送 AgentEvent → forwarder → LoopEvent::Agent
   ▼
AppState（纯状态机，可单元测试）
```

- `AppState` 维护对话条目（`ChatItem`）、输入字符数组与光标、滚动偏移、`follow` 标志、状态栏数据、待确认请求、工具调用索引表。
- 流式文本：`TextDelta` 累加到当前 `live_assistant` 条目；遇到工具调用或新一轮时封存，下一段文本新建助手条目。
- 工具卡片：默认折叠显示首行预览与 `…`；`Ctrl+T` 切换 `expand_tools` 显示完整结果（最多渲染 120 行）。
- 滚动：渲染时计算 `max_scroll = total_lines - viewport_height`；`follow=true` 时自动贴底；`PageUp` 关闭跟随，`PageDown` 到底后恢复。
- 输入排版：`tui/text.rs` 按 `unicode-width` 计算中文宽字符；`layout_input` 同时给出换行后的可视行与光标所在（行、列），渲染时输入区高度随行数在 3～8 行之间自适应，并滚动保证光标可见。
- 退出：`run_tui` 无论成功或出错都会关闭原始模式、禁用 Bracketed Paste、离开备选屏幕并显示光标；Agent 工作任务与事件转发任务在循环结束后 `abort`。

### 9.2 渲染测试

`render.rs` 内使用 `ratatui::backend::TestBackend` 将 `draw` 渲染到内存缓冲区，还原逻辑文本（跳过宽字符占位单元）并断言：

- 流式文本、工具状态、确认弹窗、状态栏（协议/模型/轮次/Token/目录）均出现；
- 工具结果默认折叠、`expand_tools=true` 后完整展示；
- 窄终端（20×8、32×10、60×6）下不 panic。

## 10. 配置合并

`config::resolve_config(cli, env_reader, file, current_dir, home_dir)` 为纯函数，环境变量通过闭包注入，便于单元测试与集成测试：

```text
provider   : CLI --provider > QIHIVE_PROVIDER > file.provider > OpenAi
model      : CLI --model    > QIHIVE_MODEL    > file.model    > provider.default_model()
planner    : CLI --planner-model > QIHIVE_PLANNER_MODEL > file.planner_model > model
verifier   : CLI --verifier-model > QIHIVE_VERIFIER_MODEL > file.verifier_model > model
base_url   : CLI --base-url > QIHIVE_BASE_URL > file.base_url > provider.default_base_url()
api_key    : CLI --api-key  > QIHIVE_API_KEY  > OPENAI_API_KEY / ANTHROPIC_API_KEY > file.api_key
yolo       : CLI --yolo     > QIHIVE_YOLO     > file.yolo     > false
max_turns  : CLI            > QIHIVE_MAX_TURNS > file          > 24
max_tokens : CLI            > QIHIVE_MAX_TOKENS > file         > 200000
max_output : CLI            > QIHIVE_MAX_OUTPUT_TOKENS > file  > 4096
system     :                 QIHIVE_SYSTEM_PROMPT > file       > 默认提示词
cwd        : CLI --cwd      > QIHIVE_CWD      > 当前工作目录（随后 canonicalize）
```

空字符串视作未设置；`config.toml` 启用 `deny_unknown_fields`，未知字段会以中文错误提示；`base_url` 必须以 `http://` 或 `https://` 开头；`max_turns` 范围 1～1000。

## 11. 为 M1 预留的扩展点

| 扩展点 | 位置 | M1 用法 |
| --- | --- | --- |
| `Agent` trait | `src/agent/mod.rs` | 调度器以 `Box<dyn Agent>` / 泛型持有 Worker；可包装重试、预算、日志或不同角色策略 |
| `AgentEvent` / `EventSink` | `src/event.rs` | 作为事件总线统一事件模型；TUI 或调度器实现汇聚 Sink，订阅多个 Worker 事件 |
| `Scheduler` trait | `src/cluster/mod.rs` | 输入 `Vec<WorkerSpec>`，输出 `Vec<AgentOutcome>`；实现 DAG 依赖、并发上限、失败策略 |
| `Verifier` trait + `VerificationReport` | `src/cluster/mod.rs` | 校验 Worker 产出，返回 `passed`、`summary` 与可选的返工 `feedback` |
| `WorkerSpec` | `src/cluster/mod.rs` | 描述子任务 ID、提示词、worktree 路径与角色（coder / reviewer / tester） |
| `ToolRegistry` / `Tool` | `src/tools/mod.rs` | Worker 复用同一工具集；可替换为带权限规则、审计日志或工作区隔离的工具注册表 |
| `Provider` trait | `src/provider/mod.rs` | 在 Provider 之上叠加模型路由、请求日志、缓存或限流装饰器 |
| `Session` JSONL | `src/session/mod.rs` | 为每个 Worker/子任务分配独立会话目录；后续可增加事件类型（如 worktree、merge 记录）并保持向后兼容 |
| TUI 事件循环 | `src/tui/` | 在 `LoopEvent` 中增加集群事件/命令变体，新增 Worker 面板、任务树与验证报告面板 |
| `PermissionMode` / `ApprovalHandle` | `src/agent/mod.rs` | 扩展为规则引擎（按工具、路径、命令模式匹配）与集群级审批策略 |

### 建议的 M1 目录演进

```text
src/
├── cluster/
│   ├── mod.rs          # WorkerSpec / VerificationReport / 公共接口
│   ├── scheduler.rs    # 任务 DAG、并发控制、Worker 生命周期
│   ├── worktree.rs     # git worktree 创建、清理、diff 汇总
│   ├── verifier.rs     # 测试/审查 Verifier 实现
│   └── events.rs       # 集群事件总线（基于 EventSink）
└── tui/
    └── cluster_panel.rs # Worker 列表、任务树与验证结果视图
```

M1 不需要修改 `Provider`、`Tool` 与 `SingleAgent` 的核心循环：调度器为每个 Worker 创建独立的 `SingleAgent`（各自持有 Provider、ToolRegistry、Session 与 worktree 根目录），通过 `EventSink` 汇聚事件，并用 `VerificationReport.feedback` 驱动返工轮次。

## 12. 测试策略

| 层级 | 方式 | 典型用例 |
| --- | --- | --- |
| SSE 解析 | 直接向 `SseParser` 喂入拆包字节 | 单包多事件、CRLF 拆包、中文 UTF-8 字符中间拆包、注释/多行 data/`finish` |
| Provider 解码 | 直接调用解码器 / 编码函数 | `tool_calls` 跨 chunk 聚合、Anthropic `input_json_delta` 跨事件聚合、请求体映射与 tool_result 合并 |
| Provider 传输 | 本地 `TcpListener` mock HTTP 服务器 | 请求行/鉴权头/请求体、SSE 流式拆包、500 重试成功、503 重试失败中文提示、401 不重试 |
| Agent 循环 | `ScriptedProvider` + `EventCollector` / 闭包 Sink | 多轮工具循环、自动/拒绝/交互权限、取消、最大轮数、预算、非法参数、会话恢复 |
| 工具 | 临时目录 + `ToolRegistry` | 文件流程、CRLF、路径越界、Shell echo/非零退出/超时/取消/截断 |
| 配置 | 注入环境变量闭包 + 临时 config.toml | CLI > 环境变量 > 文件 > 默认值 |
| TUI | `AppState` 事件归并 + `TestBackend` 渲染 | 流式文本合并、工具状态、弹窗、状态栏、折叠/展开、窄终端 |
| 端到端 | release 二进制 + `examples/mock_gateway.rs` | Windows 上 OpenAI 与 Anthropic 双协议完整流程、`--resume`、`--list-sessions`、`--help` |

---

## 13. M1 集群架构（M1.0–M1.5）

M1 在保留 M0 单 Agent 内核与顶层 `--print`/TUI 入口的前提下，新增 `qihive plan`、`qihive run`、`qihive diff` 等子命令及 `src/cluster/` 模块：

- **规划（M1.0）**：`cluster/planner.rs` 通过强制 `submit_plan` 工具调用生成结构化 DAG 计划，本地严格校验字段、路径、依赖环、写范围与校验命令白名单/黑名单；支持文本 JSON 回退、修复重试、单任务降级或 abort；`PlanInput` 收集 git 上下文与探测校验命令；`qihive plan` 只规划不执行。
- **工作区与持久化（M1.1）**：`cluster/worktree.rs`（`GitWorktreeManager`）负责独立 worktree/分支 `qihive/<run-id>/<task-id>`、依赖基线合并、快照提交（固定身份、禁用 hooks/签名）、diff/补丁与清理；`cluster/store.rs`（`RunStore`）负责 `runs/<run-id>/` 下 `run.json`、`plan.json`、`events.jsonl`、`tasks/<id>/task.json`、`verifications/`、`patches/`、`planner/` 的原子快照（临时文件 + `sync_all` + rename）与独占文件锁；`cluster/event.rs` 提供先持久化后广播的 `ClusterEventBus`、`WorkerEventSink`、`BusPlannerObserver`。
- **并发调度、预算与安全（M1.2）**：`cluster/scheduler.rs` 的 `DagScheduler` 按 `--agents N` 并发调度就绪任务、写范围冲突串行化、失败重试矩阵与致命 401/403 终止；`cluster/budget.rs` 的 `BudgetLedger` 按 Run/Planner/Worker/Verifier 作用域记账并触发 70%/90%/100% 阈值、90% 软暂停与墙钟控制，支持持久化恢复与 `--extend-budget`；`cluster/shell_policy.rs` 的 `GuardedShellTool` 默认按白名单约束 Worker `run_shell`，`--allow-shell` 仍拒绝控制符/危险程序/危险 git 组合，所有放行与拒绝写入 `ShellAudit`，子进程环境剔除敏感变量。
- **独立 Verifier 与返工（M1.3）**：`cluster/verifier.rs` 提供静态检查（diff 非空/文档放行、`git diff --check`、冲突标记）、`CommandVerifier`（任务/CLI/自动探测命令、超时与输出截录、`ShellAudit`）、`LlmVerifier`（独立会话、只读 `read_file`/`list_dir`/`grep` + `submit_verification`、严格 Schema 解析与重试、Verifier 预算记账）与 `CompositeVerifier`（`auto`/`commands`/`llm`/`none`、`degraded`/`unverified`）；Worker 快照后异步校验，`Failed` 且未耗尽时在同一 worktree/分支/会话携带失败 checks、issues 与 feedback 返工，`Error` 不消耗返工次数、重试校验一次后 `verification_error`；校验结果完整进入 `verifications/attempt-N.json`、`summary.json` 与 `report.md`。
- **恢复、完整 CLI 与 TUI（M1.4）**：
  - `RunSnapshot` 持久化预算与校验/Shell 选项及首次启动时间；`resume_command.rs` 实现 `resume`/`runs`/`attach`/`clean`，其中 `resume` 使用 `RunStore::open_existing` 文件锁、重建预算账本（预算不重置、告警标记不重复、90% 软限制跨 resume 保持暂停直到 `--extend-budget`）、通过 `WorktreeManager::reconcile`/`recover_lease` 对账并从分支恢复缺失 worktree；`DagScheduler::resume` 按任务快照恢复 Completed（不重跑）、Running/Cancelled（WIP 快照后返工）、Verifying（复用完整结果或重跑校验）、Reworking（沿用 feedback）等状态，事件序号续写并追加 `RunResumed`。
  - `src/tui/cluster.rs` 提供 `ClusterAppState` 与 `draw_cluster`：顶部预算/墙钟/活跃状态栏、左侧任务 DAG、右上实时输出、右下校验/补丁/历史视图、底部事件日志、退出确认弹窗；TTY 下 `run`/`resume` 自动启用并通过 `run_tui_with_scheduler` 与调度器同进程运行；`c` 通过 `TaskCancelRegistry` 取消单任务，`C` 取消整个 Run，`Ctrl+Q`/`q` 运行中确认后协作取消并保存快照。`attach` 以只读方式回放历史事件。
- **角色模型、集成分支、diff 与计划确认（M1.5）**：
  - **角色模型分离**：`config.rs` 解析 `planner_model`/`verifier_model`（CLI > 环境变量 > config.toml > 回退 `model`）；`run_command::build_role_providers` 为 Planner / Worker / Verifier 分别创建 Provider，`LlmPlanner`、`WorkerEngine`、`LlmVerifier` 各自使用对应模型；`BudgetLedger` 增加 `worker_used()` 与 `role_usage()`（Worker = Run 总量 - Planner - Verifier），`RunSummary` 增加 `models: ModelRoles` 与 `role_usage: RoleUsage`，`RunSnapshot` 持久化角色模型与 Planner/Verifier 用量，恢复时沿用；`report.md` 与 CLI 摘要展示角色模型/用量；错误提示包含角色与模型名。
  - **集成合并**：`cluster/integration.rs` 的 `integrate_run` 在调度器 `finalize` 阶段按 DAG 拓扑顺序把 `Completed` 任务分支合并到 `qihive/integration/<run-id>`。合并只在 `<QIHIVE_HOME>/worktrees/<run-id>/integration-merge` 临时 worktree 内执行（固定 git 身份、禁用 hooks/签名），结束后移除临时 worktree 并保留集成分支；绝不修改 main 或用户当前分支，不 push。冲突时执行 `git merge --abort`，记录 `MergeConflict { task_id, branch, files, message }` 后继续尝试其余分支；`MergeReport` 写入 `summary.json.merge` 并在 `report.md`「集成合并」章节展示，同时导出 `integration.diff` 与 `diff_stat`。存在冲突时 `exit_code_for_summary` 返回退出码 5；默认 `MergeStrategy::None` 不创建任何集成分支。
  - **`qihive diff`**：`diff_command.rs` 只读访问 `runs/<run-id>/`：整 Run 优先展示 `integration.diff`，否则按拓扑顺序拼接任务补丁；`--task` 展示单任务补丁；`--stat` 解析 unified diff 输出按文件增删统计；`--output/--export` 导出原始补丁；不获取 Run 文件锁。
  - **计划确认**：`run_command::prompt_plan_review` 在规划完成、创建 worktree 之前把计划摘要输出到 stderr 并读取 `y/yes/是`；非交互场景（stdin/stdout 非 TTY 或 `--json`）未指定 `--yes` 返回 `NonInteractive`；拒绝/未确认时以 `RunStatus::Cancelled` + 错误码 `plan_rejected` 收尾并返回退出码 6，不创建 worktree、不执行任务。
  - **TUI 打磨**：`ClusterAppState` 新增 `single_task_view` 与 `DetailView::{Output, Verification, Patch, History}`；`Tab` 切换单任务聚焦视图，数字键 `1`～`4` 直达对应视图，`v` 循环切换；任务列表与输出/校验面板展示错误码与摘要；窄终端（宽度 < 96）自动改为纵向堆叠，顶部状态栏在宽度 < 80 时切换紧凑模式，极小终端显示尺寸提示。
