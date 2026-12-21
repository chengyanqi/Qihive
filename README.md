# Qihive

> 低开销、高性能、功能强大的编码 Agent 集群工具。

**Qihive** 是继 Qimoor 之后的新项目：`Qi` 前缀沿用 Qimoor，`hive` = 蜂巢，寓意**个体轻量、分工协作、高并发集群**。

当前版本完成 **M0：Rust CLI/TUI 单 Agent 内核骨架**、**M1.0：Planner + DAG 规划骨架**（`qihive plan`）、**M1.1：git worktree 隔离 + RunStore 持久化 + 单 Worker 执行闭环**、**M1.2：多 Worker 并发调度、预算账本、失败重试矩阵与集群 Shell 权限收紧**、**M1.3：独立 Verifier（Command / LLM / Composite）与自动返工闭环**、**M1.4：持久化恢复、完整 CLI 入口（`resume`/`runs`/`attach`/`clean`）与集群 TUI 多面板**，以及 **M1.5：角色模型分离（`--planner-model` / `--verifier-model`）、集成分支合并（`--merge-strategy integration`）、`qihive diff` 与 `--plan-review` 计划确认**。单个编码 Agent 可以在终端中流式对话，安全地读写文件、搜索代码、执行命令并持久化会话；集群模式能按 DAG 依赖并发执行任务，在独立 git worktree 中完成快照提交并产出分支/补丁/报告，通过静态检查、校验命令与独立只读 LLM 审查验证产出；校验失败时在同一 worktree/分支/会话中携带反馈自动返工；崩溃/取消/预算耗尽后可通过 `qihive resume` 对账 worktree、保留已完成任务、提交 WIP 并按持久化预算继续；可选把成功任务分支按拓扑顺序合并到 `qihive/integration/<run-id>`（绝不修改 main、不 push），并可用 `qihive diff` 查看/导出改动；TTY 下 `qihive run`/`resume` 默认启动多面板 TUI（预算状态、任务 DAG、实时输出、校验与 Diff、事件日志），完整设计见 [docs/m1-design.md](docs/m1-design.md)。

---

## 一、核心特性（M0）

- **单二进制 CLI + TUI**：Rust 编写，`cargo build --release` 产出单一可执行文件；不依赖 Node / Electron / 浏览器。
- **自研完整 Agent 循环**：流式消费模型输出 → 文本实时渲染 → 聚合工具调用 → 权限确认 → 执行工具 → 回填结果 → 继续推理。
- **双协议 Provider（流式）**：
  - OpenAI 兼容：`POST {base_url}/chat/completions`，支持 `tool_calls` 增量聚合、`usage`、`[DONE]`，适配本机网关 / vLLM / Ollama 等兼容端点。
  - Anthropic Messages API：`POST {base_url}/messages`，支持 `tool_use` / `input_json_delta`、`message_delta` 用量与 `error` 事件。
  - 统一事件模型、SSE 拆包解析、网络/非 200 中文错误提示、**自动重试一次**（仅在尚未输出任何内容时重试，避免重复文本）。
- **内置编码工具**：`read_file`、`write_file`、`edit_file`、`list_dir`、`grep`、`run_shell`。
- **路径安全与权限确认**：拒绝绝对路径、`..`、失效符号链接与指向工作目录外的符号链接；默认对 `write_file` / `edit_file` / `run_shell` 弹窗确认，`--yolo` 可显式放行。
- **会话持久化**：JSONL 追加写入 `~/.qihive/sessions/<id>/events.jsonl`，支持 `--resume` 恢复上下文与 `--list-sessions` 查看列表。
- **TUI**：ratatui + crossterm，流式文本边收边渲染、工具卡片折叠/展开、状态栏显示协议/模型/轮次/Token/目录，支持多行输入、滚动与快捷键。
- **保护机制**：Ctrl+C / Esc 取消、最大模型轮数、单轮 token 预算。
- **M1.0 任务规划骨架**：`qihive plan "<任务>"` 强制调用 `submit_plan` 工具生成结构化 DAG 计划，本地校验字段/路径/依赖环/写入范围/校验命令策略，失败时修复重试一次并支持单任务回退或中止；支持 `--plan-file` 严格校验本地计划与 `--json` 输出。
- **M1.1 单 Worker 集群闭环**：`qihive run "<任务>" --agents 1`（当前仅支持单 Worker）自动规划并按 DAG 顺序执行任务：每个任务在 `<QIHIVE_HOME>/worktrees/<run-id>/<task-id>` 的独立 worktree 与分支 `qihive/<run-id>/<task-id>` 上运行 M0 `SingleAgent`；自动快照提交（固定身份 `Qihive <qihive@local>`，禁用 hooks/签名）、导出补丁、记录简化 diff-only 校验结果；支持依赖基线/多依赖合并与冲突失败策略；RunStore 持久化 `run.json`/`plan.json`/`events.jsonl`/`tasks/<id>/task.json`/校验结果/报告/补丁，提供原子快照与文件锁；Planner 原始输出落盘并发布 `PlanRepairAttempt`/`PlanFallback` 事件。
- **M1.2 并发调度与安全收紧**：`qihive run` 支持 `--agents N`（默认 3，1～16）多 Worker 并发执行就绪任务，依赖任务等待上游 `Completed`，无依赖但 `write_scope` 重叠的任务串行化并发出警告；预算账本统一记录 Run / 单任务 / Planner / Verifier token（单任务预算跨尝试共享），70%/90% 发出 `BudgetWarning`、90% 暂停派发新任务、100% 协作取消 Run；支持 Run 墙钟（`--max-wall-secs`）与单任务单次尝试墙钟（`--max-task-secs`）超时；失败重试矩阵（Worker 错误/最大轮数/token 预算/任务超时在同一 worktree、分支与会话内重试，尝试耗尽后失败并跳过下游；401/403 鉴权失败为致命错误立即终止 Run；依赖合并冲突不重试）；集群 `run_shell` 默认按白名单校验命令（内置只读前缀、探测命令、计划与 `--verify-command`），`--allow-shell` 可放开白名单但仍拒绝 shell 控制符、危险程序与危险 git 组合，放行/拒绝均写入 `ShellAudit` 审计事件，子进程环境剔除 `QIHIVE_API_KEY` / `OPENAI_API_KEY` / `ANTHROPIC_API_KEY` / `GITHUB_TOKEN` / `GH_TOKEN`。
- **M1.3 独立 Verifier 与返工闭环**：`qihive run` 支持 `--verify <auto|commands|llm|none>`（默认 `auto`）；静态检查（diff 非空、`git diff --check`、冲突标记扫描）始终执行；`CommandVerifier` 顺序执行计划 `verify_commands`、`--verify-command` 与自动探测命令（`--no-auto-verify` 可关闭）并复用 Shell 进程捕获与 120s 单命令超时；`LlmVerifier` 使用独立会话与只读工具（`read_file`/`list_dir`/`grep`）+ `submit_verification` 提交结论，不共享 Worker 会话、不能写文件或执行 Shell；`auto` 先命令后 LLM 审查，命令失败直接带输出反馈返工；`Verdict` 区分 `Passed`/`Failed`/`Error`，无有效校验能力时标记 `degraded=true`，`--verify none` 标记 `unverified=true`；校验失败在同一 worktree/分支/会话中携带 feedback 与问题自动返工（遵守 `max_attempts` 与预算账本），基础设施错误先重试校验一次后以 `verification_error` 失败；校验结果完整写入 `tasks/<id>/verifications/attempt-N.json`、`summary.json` 与 `report.md`，Verifier 用量计入 Run/任务预算作用域。
- **M1.4 持久化恢复、完整 CLI 与集群 TUI**：`RunSnapshot` 持久化预算/校验与 Shell 选项/首次启动时间；`--resume` 通过 RunStore 独占文件锁与尾部修复读取历史状态，`WorktreeManager::reconcile` 对账分支/worktree，缺失 worktree 可从保留分支重建；恢复规则覆盖 Completed 不重跑、Running/Cancelled 提交 WIP 快照后返工、Verifying 复用已有完整校验结果或重跑校验（不消耗尝试次数）、Reworking 沿用上次 verification feedback；预算从 `run.json`、任务快照与持久化 `BudgetUpdated`/Agent Usage 事件重建不清零，70%/90% 告警标记恢复后不重复，90% 软限制跨 resume 保持暂停（除非 `--extend-budget` 显式追加），墙钟从首次启动时间跨恢复累计；新增 `qihive resume <RUN_ID>`（等价 `qihive run --resume <RUN_ID>`）、`qihive runs [--json]`、`qihive attach <RUN_ID> [--json]`（只读观察/TUI 回放）、`qihive clean <RUN_ID> | --all`（清理残留 worktree，保留分支与补丁）；新增 `src/tui/cluster.rs` 集群多面板 TUI（顶部预算/墙钟/活跃状态栏、任务 DAG 列表、实时输出、校验/补丁/历史视图、事件日志、退出确认弹窗、`c` 单任务取消与 `C` 取消整个 Run）；mock 网关保持 OpenAI/Anthropic 双协议与按任务演示文件。
- **M1.5 角色模型分离、集成分支与计划确认**：新增 `--planner-model` / `--verifier-model`（同时支持 `~/.qihive/config.toml` 的 `planner_model`/`verifier_model` 与环境变量 `QIHIVE_PLANNER_MODEL`/`QIHIVE_VERIFIER_MODEL`，未指定时回退到 `--model`），Planner / Worker / Verifier 各自使用独立模型；预算账本按角色统计用量（Planner / Worker / Verifier），`summary.json`、`report.md` 与 CLI 摘要均记录角色模型与用量，Planner/Verifier/Worker 错误提示标明角色与模型；新增 `--merge-strategy integration`，在临时 worktree 内把成功任务分支按拓扑顺序合并到 `qihive/integration/<run-id>`（仅写 `qihive/*` 分支，绝不修改 main/用户分支、不 push），冲突时中止当前合并、保留冲突文件与 git 输出摘要并写入 `summary.json`/`report.md`，继续合并其余任务并保留全部任务补丁，冲突退出码 5，默认 `none` 行为不变；新增 `qihive diff <run-id> [--task <id>] [--stat] [--output/--export <PATH>]` 查看 Run/任务改动、统计与导出补丁；新增 `--plan-review`，运行前展示计划并交互确认（y/N），拒绝或非交互未加 `--yes` 时以退出码 6 中止且不创建 worktree、不执行任务；集群 TUI 新增单任务聚焦视图（`Tab` 切换、数字键 `1`～`4` 切换实时输出/校验结果/补丁 Diff/历史尝试）、更清晰的错误展示与窄终端纵向自适应布局。
- **测试齐全**：206 个测试覆盖 SSE 拆包、双协议 HTTP 流式解析与重试、Agent 工具循环、权限与取消、工具安全、配置优先级与角色模型解析、TUI 渲染与单任务视图/窄终端安全、DAG/Planner 校验与回退、`qihive plan`、真实 git worktree、RunStore/文件锁、单/多 Worker 调度闭环、预算账本与告警/取消、墙钟超时、失败重试与鉴权终止、Shell 白名单与审计、静态/命令/LLM/Composite Verifier、解析重试与降级、同 worktree 返工闭环与预算耗尽、持久化恢复/预算不重置/90% 软限制跨 resume、`runs`/`attach`/`clean`、角色模型与按角色用量、integration 合并成功/冲突、`qihive diff` 统计与导出、`--plan-review` 确认与退出码、`qihive run` CLI 等。

---

## 二、架构总览

```text
┌──────────────────────────── 用户入口 ────────────────────────────┐
│  qihive（默认 TUI）           qihive --print（脚本/非交互）       │
│  多行输入 / 工具确认弹窗      位置参数或 stdin 提示词             │
└───────────────┬───────────────────────────────┬──────────────────┘
                │ AgentCommand                  │ EventSink
                ▼                               ▼
┌───────────────────────────────┐    ┌─────────────────────────────┐
│         Agent 循环            │───▶│  AgentEvent 事件流          │
│  SingleAgent (agent/mod.rs)   │    │  文本增量 / 工具状态 / 用量  │
│  轮数 & Token 预算 / 取消      │    │  TurnFinished / Error       │
└───────┬───────────────┬───────┘    └─────────────────────────────┘
        │               │
        │ ChatRequest   │ ToolCall
        ▼               ▼
┌───────────────┐  ┌─────────────────────────────────────────────┐
│  Provider 层  │  │  ToolRegistry（tools/）                     │
│  openai.rs    │  │  read/write/edit/list_dir/grep/run_shell    │
│  anthropic.rs │  │  路径校验 · 权限确认 · 结构化错误            │
│  sse/transport│  └─────────────────────────────────────────────┘
└───────┬───────┘
        │ HTTPS / SSE
        ▼
  模型服务（OpenAI 兼容 / Anthropic）
```

更详细的模块职责、事件流与 M1 扩展点见 [docs/architecture.md](docs/architecture.md)。

### 目录结构

```text
qihive/
├── Cargo.toml / Cargo.lock
├── README.md
├── docs/
│   └── architecture.md          # 架构、事件流、M1 扩展点
├── examples/
│   └── mock_gateway.rs          # 本地 mock 网关（OpenAI + Anthropic），用于端到端自测
├── src/
│   ├── main.rs                  # 二进制入口：解析参数 → 会话 → TUI / print
│   ├── lib.rs                   # 库导出，便于集成测试
│   ├── cli.rs                   # clap 命令行参数
│   ├── config.rs                # 配置合并（CLI > 环境变量 > config.toml）
│   ├── error.rs                 # 应用级错误
│   ├── event.rs                 # AgentEvent / AgentOutcome / EventSink
│   ├── print.rs                 # --print 模式输出
│   ├── util.rs                  # 时间、会话 ID、截断等小工具
│   ├── provider/
│   │   ├── mod.rs               # Provider trait 与工厂
│   │   ├── types.rs             # ChatMessage / ChatRequest / StreamEvent / Usage
│   │   ├── sse.rs               # 不依赖第三方 SSE 的增量解析器
│   │   ├── transport.rs         # reqwest SSE 传输、状态码中文错误、重试一次
│   │   ├── openai.rs            # OpenAI 兼容请求编码与流式解码
│   │   └── anthropic.rs         # Anthropic Messages 请求编码与流式解码
│   ├── agent/
│   │   └── mod.rs               # Agent trait、单 Agent 循环、权限与取消
│   ├── tools/
│   │   ├── mod.rs               # Tool trait、ToolRegistry、结构化 ToolOutput
│   │   ├── path.rs              # 工作区路径安全解析
│   │   ├── fs.rs                # read/write/edit/list_dir/grep
│   │   └── shell.rs             # run_shell（超时、取消、输出截断）
│   ├── session/
│   │   └── mod.rs               # JSONL 会话持久化、恢复与列表
│   ├── tui/
│   │   ├── mod.rs               # 终端初始化/恢复、输入线程、事件循环
│   │   ├── state.rs             # AppState、按键处理、AgentEvent 归并
│   │   ├── render.rs            # ratatui 绘制（对话、输入框、状态栏、弹窗）
│   │   └── text.rs              # 中文宽字符换行与输入光标定位
│   └── cluster/
│       ├── mod.rs               # M1 集群模块导出
│       ├── model.rs             # Task/Plan/TaskStatus/WorkerSpec/ClusterEvent/VerificationResult/RunMeta/TaskSnapshot 等
│       ├── dag.rs               # DAG 校验、拓扑分层、就绪计算、下游传播、写入范围冲突检测
│       ├── planner.rs           # Planner（submit_plan 工具调用 + 校验 + 修复重试 + 回退 + 观察者）与仓库上下文收集
│       ├── scheduler.rs         # DagSchedule 状态机 + M1.3 DagScheduler 多 Worker 并发调度、异步校验、返工闭环、重试矩阵与预算收尾
│       ├── verifier.rs          # M1.3 静态检查、CommandVerifier、只读 LlmVerifier、CompositeVerifier 与校验输出 Schema
│       ├── budget.rs            # M1.2 BudgetLedger / RunBudget：Run/任务/Planner/Verifier 记账与 70%/90%/100% 阈值
│       ├── shell_policy.rs      # M1.2 WorkerShellPolicy 与 GuardedShellTool：run_shell 白名单/拒绝策略与 ShellAudit 审计
│       ├── worktree.rs          # GitWorktreeManager：worktree/分支、依赖基线合并与冲突、快照提交、diff/补丁、清理
│       ├── integration.rs       # M1.5 集成分支合并：按拓扑顺序合并到 qihive/integration/<run-id>，记录冲突与 integration.diff
│       ├── worker.rs            # WorkerEngine：复用 M0 SingleAgent/Session 在 worktree 内执行任务（支持会话复用与预算 hook）
│       ├── event.rs             # ClusterEventBus（广播 + JSONL 持久化适配）、WorkerEventSink、BusPlannerObserver、WorkerBudgetHook
│       ├── store.rs             # RunStore：run.json/plan.json/events.jsonl/tasks/verifications/planner 原始输出/文件锁
│       └── aggregate.rs         # RunSummary 构建与 report.md 渲染（含角色模型/用量与集成合并章节）
├── plan_command.rs              # qihive plan 子命令输出与退出码
├── run_command.rs               # qihive run 子命令：角色 Provider/配置/预算/规划/计划确认/调度/TUI/产物输出与失败收尾
├── resume_command.rs            # M1.4 resume / runs / attach / clean 子命令与预算重建
├── diff_command.rs              # M1.5 qihive diff：查看 Run/任务补丁、--stat 统计与导出补丁
└── tests/
    ├── agent_loop.rs            # Agent 循环、权限、取消、预算、会话恢复
    ├── tools.rs                 # 工具行为、路径越界、Shell 超时、截断与环境变量清洗
    ├── provider_http.rs         # 本地 mock HTTP 服务器验证 SSE、请求头、重试与 Planner tool_choice
    ├── config_priority.rs       # 配置优先级
    ├── planner.rs               # Planner 工具调用、修复重试、回退、plan-file 与 git 上下文收集
    ├── cli_plan.rs              # qihive plan CLI：--plan-file、JSON/人类可读输出、退出码
    ├── cluster_worktree.rs      # 真实 git worktree 创建/快照/diff/补丁/清理/依赖合并与冲突
    ├── cluster_store.rs         # RunStore 原子快照、事件 JSONL、校验结果、文件锁与尾部修复
    ├── cluster_run.rs           # M1.2/M1.3 并发调度、重试矩阵、鉴权终止、墙钟、预算告警/暂停/取消、返工闭环与校验预算
    ├── cluster_verifier.rs      # M1.3 静态检查、Command/Llm/Composite Verifier、解析重试、降级与审计
    ├── cluster_resume.rs        # M1.4 恢复规则：Completed 不重跑、WIP/Verifying/Reworking 恢复、预算与 90% 软限制
    ├── cluster_integration.rs   # M1.5 集成合并：拓扑合并、冲突记录、不修改 main/用户工作区
    ├── cluster_shell_policy.rs  # M1.2 Shell 白名单/危险命令拒绝/审计事件与工具注册替换
    ├── cli_run.rs               # qihive run CLI 端到端（本地 mock HTTP Provider + 真实 git 仓库）
    ├── cli_cluster_ops.rs       # M1.4 runs/attach/resume/clean 与文件锁 CLI 端到端
    └── cli_m15.rs               # M1.5 CLI 端到端：角色模型/用量、config.toml 角色模型、integration 合并成功/冲突、diff、plan-review
```

---

## 三、构建与运行

### 环境要求

- Rust stable（开发验证版本：rustc 1.100.1）。
- Windows 10/11、Linux、macOS。Windows 优先使用 MSVC 或 GNU 工具链；代码本身跨平台。
- 无需 Node.js / Python 运行时。

### 构建

```bash
cargo build --release
# Windows: target\release\qihive.exe
# Linux / macOS: target/release/qihive
```

安装到 PATH（可选）：

```bash
cargo install --path .
```

### 快速开始

```bash
# 1. 启动 TUI（默认）
qihive

# 2. 指定协议 / 模型 / 本地 OpenAI 兼容网关
qihive --provider openai --model gpt-4.1-mini \
  --base-url http://127.0.0.1:8000/v1 --api-key local-key

# 3. 非交互单轮模式（stdout 只输出模型文本，工具日志走 stderr）
qihive --print --yolo "读取 README.md 并总结这个项目"

# 4. 从 stdin 读取提示词
echo "列出当前目录并说明结构" | qihive --print --yolo

# 5. 用 Anthropic 协议
qihive --provider anthropic --model claude-sonnet-4-5 --print "解释 src/main.rs"

# 6. 查看 / 恢复会话
qihive --list-sessions
qihive --resume 20261221-023131-9e38

# 7. M1.0 任务规划（只生成并校验 DAG 计划，不创建 worktree、不执行 Worker）
qihive plan "为项目添加用户登录功能" --agents 3

# 8. 直接校验本地计划文件（严格校验，不回退）
qihive plan --plan-file plan.json --json

# 9. M1.2 多 Worker 并发集群运行（在独立 git worktree 中并行执行，默认 --agents 3）
qihive run "为项目添加用户登录功能" --agents 3 --print

# 10. 使用本地计划文件运行（跳过 LLM 规划，严格校验计划）
qihive run --plan-file plan.json --agents 2 --print

# 11. 指定预算 / 超时 / Shell 策略
qihive run "重构日志模块" --agents 2 --max-tokens-total 500000 \
  --max-tokens-per-task 100000 --max-wall-secs 600 --max-task-secs 120 \
  --max-attempts 2 --allow-shell --print

# 12. M1.3 校验模式与返工控制
qihive run "修复解析边界问题" --agents 2 --verify auto --print
qihive run "只跑校验命令" --agents 1 --verify commands --verify-command "cargo test" --print
qihive run "只做 LLM 审查" --agents 1 --verify llm --no-auto-verify --print
qihive run "仅生成补丁不校验" --agents 1 --verify none --print

# 13. M1.4 恢复与管理命令
qihive runs
qihive attach <RUN_ID>
qihive resume <RUN_ID> --print --extend-budget 200000
qihive run --resume <RUN_ID> --print
qihive clean <RUN_ID>
qihive clean --all

# 14. M1.5 角色模型分离（未指定时回退到 --model）
qihive run "实现登录功能" --agents 3 --model worker-model \
  --planner-model planner-model --verifier-model verifier-model --print

# 15. M1.5 集成分支合并（仅写 qihive/integration/<run-id>，不改 main、不 push）
qihive run "实现登录功能" --agents 2 --merge-strategy integration --print

# 16. M1.5 查看 Run / 任务改动、统计与导出补丁
qihive diff <RUN_ID>
qihive diff <RUN_ID> --task t1 --stat
qihive diff <RUN_ID> --task t1 --output t1.patch

# 17. M1.5 运行前计划确认（交互终端 y/N；脚本可用 --yes 跳过）
qihive run "实现登录功能" --agents 2 --plan-review
qihive run --plan-file plan.json --plan-review --yes --print
```

> `--print` 默认**拒绝**需要确认的 `write_file` / `edit_file` / `run_shell`，不会挂起等待输入；需要自动执行时显式加 `--yolo`。请只在可信提示词与可信工作目录下使用 `--yolo`。`qihive run` / `qihive resume` 在交互式 TTY 且未指定 `--print`/`--json` 时启动集群多面板 TUI；非 TTY 或指定 `--print`/`--json` 时输出非交互摘要/JSON。

### `qihive plan`（M1.0）

`qihive plan` 在当前 git 仓库上下文中调用 Planner：模型必须通过 `submit_plan` 工具提交符合 JSON Schema 的计划；若网关不支持 `tool_choice` 会自动回退为文本 JSON 模式；本地对字段、任务 ID、DAG（环/悬空依赖/重复依赖/深度）、路径、校验命令策略（默认安全白名单 + 危险命令黑名单）进行严格校验，并将写范围重叠转为警告。校验失败会附带错误列表让模型修复一次（最多 2 次规划尝试），仍失败时默认降级为单任务（`--planner-fallback single-task`）或中止（`abort`）。

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--agents <N>` | `3` | 写入规划上下文的并行 Worker 上限（1～16） |
| `--max-tasks <N>` | `12` | 计划最大任务数（1～32） |
| `--plan-file <PATH>` | 无 | 跳过模型规划，严格校验本地计划 JSON（兼容 `qihive plan --json` 输出，含 `metadata` 时会忽略旧元数据并重新校验）；校验失败退出码 4，不回退 |
| `--planner-fallback <single-task\|abort>` | `single-task` | 两次规划尝试均失败后的策略 |
| `--allow-planner-commands` | 关 | 允许默认白名单之外的校验命令（仍拒绝高风险命令与 shell 控制符） |
| `--verify-command <CMD>` | 可重复 | 额外允许的完整校验命令 |
| `--plan-hint <TEXT>` | 无 | 给 Planner 的补充约束 |
| `--json` | 关 | stdout 输出完整 Plan JSON（含 `metadata.warnings`） |
| `--provider / --model / --base-url / --api-key / --cwd` | 沿用配置链 | 与 M0 相同的配置优先级 |

退出码：`0` 规划成功（含单任务回退，回退信息在输出/警告中标注）；`1` 配置、网络、鉴权、读取文件或 git 上下文错误；`4` 计划校验失败且策略为 `abort` 或 `--plan-file` 校验失败。

### `qihive run`（M1.4）

`qihive run` 在同一 git 仓库中执行计划：先完成规划（或加载 `--plan-file`），随后按 DAG 依赖进行**最多 `--agents N` 个任务并发**的调度，每个任务都在独立 worktree 中由 Worker 执行：

- 并发与依赖：`--agents N` 限制同时在途 Worker 数（1～16，默认 3）；仅 `Ready` 任务参与派发，下游任务严格等待所有依赖 `Completed`；候选按优先级与拓扑位置排序；无依赖但 `write_scope` 可能重叠的任务自动串行化，并发出非致命 `write_scope_conflict` 警告；
- 每个任务创建独立 worktree：`<QIHIVE_HOME>/worktrees/<run-id>/<task-id>`，分支名 `qihive/<run-id>/<task-id>`（基线为 `HEAD`；工作区 dirty 只提示，不 stash、不修改用户文件）；
- 依赖任务：单依赖基于上游分支 tip；多依赖在任务 worktree 内合并为内部基线提交（自动剪枝已被包含的祖先提交）；合并冲突不自动解决，清理半成品 worktree/分支并将任务标记 `dependency_merge_conflict`（不重试，下游 `Skipped`）；
- Worker 复用 M0 `SingleAgent`、`ToolRegistry`、`Session` 与 `Provider`，`AgentEvent` 实时封装为 `ClusterEvent::Agent` 写入事件总线与 `events.jsonl`；配置为 `PermissionMode::Auto`，但 `run_shell` 由集群策略包装；
- **Shell 权限收紧**：默认仅允许白名单命令（只读内置前缀、规划阶段探测到的命令、计划各任务 `verify_commands`、CLI `--verify-command`）；`--allow-shell` 放开白名单但仍始终拒绝 shell 控制符（`;`、`&`、`|`、`$`、`>`、`<` 等）、危险程序（如 `rm -rf`、`curl`、`wget`、`powershell -enc` 等）与危险 git 组合（如 `git push`、`git reset --hard`、`git clean -fd`、强制推送等）以及包含 `..` 的参数；每次放行/拒绝都发布 `ClusterEvent::ShellAudit { command, allowed, reason }` 并落入 `events.jsonl`；子进程环境自动剔除 `QIHIVE_API_KEY`、`OPENAI_API_KEY`、`ANTHROPIC_API_KEY`、`GITHUB_TOKEN`、`GH_TOKEN`；
- **预算账本**：统一记录 Run 总 token（含 Planner / Worker）、单任务 token（跨所有尝试共享）、Planner/Verifier 用量；Run 预算默认 1,000,000 token、单任务默认 200,000 token，支持 `--extend-budget` 追加 Run 总预算；70%/90% 阈值各触发一次 `BudgetWarning`，90% 暂停派发新任务并在收尾时以 `BudgetExhausted` 结束 Run，100% 触发 `BudgetExhausted` 并对所有在途任务发出协作式取消；Run 墙钟超时（默认 1800s）取消全部任务并发布 `run_wall` 的 `BudgetExhausted`；单任务单次尝试墙钟超时（默认 600s）按 `worker_limit` 失败并进入重试；单任务 token 预算耗尽时任务标记 `Failed(worker_limit)` 且不再重试；
- **失败处理与重试矩阵**：Worker 返回错误、达到最大轮数、任务 token 预算耗尽或任务墙钟超时后保留 WIP 快照提交，在**同一 worktree/分支/会话**内重试（最多 `--max-attempts N` 次，默认 3，单任务可覆盖），重试提示词附带上次失败原因与重试说明；尝试耗尽后任务 `Failed`、下游 `Skipped`；模型返回 HTTP 401/403 或鉴权失败被判定为致命 `auth_error`，立即取消全部任务并将 Run 标记为 `Failed`，不重试；依赖合并冲突与 worktree 基础设施错误不重试；
- Worker 成功后自动快照提交（固定身份 `Qihive <qihive@local>`、`--no-verify`、禁用 hooks/签名），无改动则不产生新提交；生成累计补丁 `patches/<task-id>.diff`；实时同步每任务 token 与轮数到任务快照；
- **独立 Verifier**：Worker 快照后任务进入 `Verifying` 并异步执行 `CompositeVerifier`（不阻塞其它 Worker 的调度槽位计算之外的主循环）：
  - 静态检查（`auto`/`commands`/`llm` 始终执行）：`static:diff_present`（代码/测试类任务无 diff 判失败，文档任务允许无改动）、`static:diff_check`（`git diff --check`）、`static:conflict_markers`（扫描改动文件中的冲突标记）；
  - `CommandVerifier`：按顺序执行任务 `verify_commands`、CLI `--verify-command` 与自动探测命令（如 `Cargo.toml` → `cargo test`、`package.json` test 脚本等；`--no-auto-verify` 关闭），单命令默认超时 120s，输出截录到 4000 字符；非零退出/超时判 `Failed`，Shell 启动失败判 `Error`；命令执行前再次校验安全策略并将放行/拒绝写入 `ShellAudit`；
  - `LlmVerifier`：独立会话与只读 `SingleAgent`（仅 `read_file`/`list_dir`/`grep` + `submit_verification`，不共享 Worker 历史、无写文件/Shell 工具），输入包含任务/验收标准、累计 diff（24,000 字符截断，可继续用只读工具查看文件）与命令结果摘要；严格校验输出 Schema，解析/调用失败自动重试一次，仍失败判 `Verdict::Error`；用量计入预算账本 `Verifier(task_id, attempt)` 作用域与任务/运行总量；
  - `auto` 模式：先静态再命令；命令失败或错误直接返回，不再调用 LLM；命令通过后（或有命令不可用时）再执行 LLM 审查；两者任一失败即 `Failed`；既无命令也无 LLM 时仅静态检查并 `degraded=true`、给出 `degraded_reason`；`--verify none` 直接通过但标记 `unverified=true` 与 `degraded=true`；
- **自动返工闭环**：校验 `Failed` 且 `attempt < max_attempts` 时进入 `Reworking`，发出 `ReworkScheduled { next_attempt, feedback }`，下一次尝试复用同一 worktree/分支/Worker 会话，返工提示词附带上轮结论、失败 checks、issues 与 feedback；累计 diff 对基线重新校验；尝试耗尽后任务 `Failed(verification_failed)`、下游 `Skipped`；`Verdict::Error` 不消耗返工次数，先重试校验一次，仍失败则 `Failed(verification_error)`；返工使用同一 Worker 槽位与任务预算；
- 校验结果（含 checks/issues/feedback/commit_sha/diff_sha256/duration）完整写入 `tasks/<task-id>/verifications/attempt-N.json`，同步进入 `task.json.last_verification`、`summary.json` 与 `report.md`（任务表校验列、检查项输出、问题与返工反馈）；
- 默认成功后清理 worktree、始终保留分支与补丁；失败/取消任务保留 worktree 供排查；`--keep-worktrees` 保留全部 worktree；**默认不自动合并到用户分支**，不执行 git push/reset；`--merge-strategy integration` 仅把成功任务分支按拓扑顺序合并到 `qihive/integration/<run-id>`（详见 M1.5 章节）；
- 角色模型（M1.5）：`--planner-model` / `--verifier-model` 可分别指定 Planner 与 Verifier 使用的模型（支持 CLI、`~/.qihive/config.toml` 的 `planner_model`/`verifier_model` 与 `QIHIVE_PLANNER_MODEL`/`QIHIVE_VERIFIER_MODEL`，未指定时回退到 `--model`）；Worker 使用 `--model`；预算账本按 Planner / Worker / Verifier 分角色统计并写入 `summary.json.role_usage` 与 `report.md`，`summary.json.models` 记录三角色模型名；Planner/Verifier/Worker 错误提示会标明角色与模型名；
- 计划确认（M1.5）：`--plan-review` 在规划完成、创建 worktree 之前于 stderr 展示计划并提示 `[y/N]`；仅 `y/yes/是` 继续，其他输入或 EOF 拒绝；非交互场景（stdin/stdout 非 TTY 或 `--json`）未加 `--yes` 时拒绝执行；拒绝/未确认时 Run 标记 `Cancelled`（`plan_rejected`），不创建任何 worktree、不执行任务，退出码 6；`--yes` 自动确认并继续；
- RunStore 持久化：`runs/<run-id>/run.json`、`plan.json`、`events.jsonl`、`tasks/<task-id>/task.json`、`verifications/`、`patches/`、`report.md`、`summary.json`、`planner/attempt-N.raw.txt`（LLM 规划时）、`integration.diff`（`--merge-strategy integration` 时），所有快照采用临时文件 + `sync_all` + rename 原子替换，Run 目录持有独占文件锁（fs2）。

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--agents <N>` | `3` | Worker 并发上限（1～16） |
| `--max-tasks <N>` | `12` | 计划最大任务数（1～32） |
| `--plan-file <PATH>` | 无 | 使用本地计划 JSON（严格校验，不回退；校验失败退出码 4） |
| `--planner-fallback <single-task\|abort>` | `single-task` | LLM 规划两次尝试失败后的策略 |
| `--allow-planner-commands` / `--verify-command <CMD>` | 关 / 可重复 | 校验命令安全策略（与 `qihive plan` 一致），同时作为任务级校验命令参与 Verifier 执行并纳入 Worker `run_shell` 白名单；不安全命令在启动前被拒绝 |
| `--verify <auto\|commands\|llm\|none>` | `auto` | 校验模式：`auto` 静态检查 + 命令 + 可用时的只读 LLM 审查；`commands` 仅命令；`llm` 仅 LLM；`none` 跳过校验（任务标记 `unverified=true`） |
| `--no-auto-verify` | 关 | 关闭自动探测的仓库校验命令（仅使用计划 `verify_commands` 与 `--verify-command`） |
| `--plan-hint <TEXT>` | 无 | 给 Planner 的补充约束 |
| `--max-attempts <N>` | `3` | 每任务最大尝试次数（1～4，含首次；失败/超时后在同一 worktree/分支/会话重试） |
| `--max-turns <N>` / `--max-output-tokens <TOKENS>` | 沿用配置链 | 传给 Worker `SingleAgent` 的保护上限 |
| `--max-tokens-total <TOKENS>` | `1000000` | Run 总 token 预算（输入 + 输出，含 Planner/Worker） |
| `--max-tokens-per-task <TOKENS>` | `200000` | 单任务 token 预算（含该任务所有尝试与 Verifier 用量，跨尝试共享） |
| `--max-wall-secs <SECS>` | `1800` | Run 墙钟上限（秒） |
| `--max-task-secs <SECS>` | `600` | 单任务单次尝试墙钟上限（秒） |
| `--extend-budget <TOKENS>` | 无 | 额外追加 Run 总 token 预算（当前直接加入本次 Run 总预算，为后续 `--resume` 预留） |
| `--allow-shell` | 关 | 允许 Worker 执行白名单之外的 Shell 命令（仍拒绝控制符、危险程序/git 命令与 `..` 路径参数） |
| `--keep-worktrees` | 关 | 成功后也保留 worktree（分支与补丁始终保留） |
| `--planner-model <MODEL>` | 回退到 `--model` | Planner 角色模型（M1.5） |
| `--verifier-model <MODEL>` | 回退到 `--model` | Verifier 角色模型（M1.5） |
| `--merge-strategy <none\|integration>` | `none` | `none` 不自动合并；`integration` 把成功任务分支按拓扑顺序合并到 `qihive/integration/<run-id>`（只写 `qihive/*` 分支，不修改 main/用户分支、不 push；冲突时退出码 5 并保留冲突信息与任务补丁） |
| `--plan-review` | 关 | 运行前展示计划并交互确认（y/N）；拒绝/非交互未加 `--yes` 时不创建 worktree、不执行任务，退出码 6 |
| `--yes` | 关 | 跳过启动前/计划确认（脚本使用；配合 `--plan-review` 自动确认） |
| `--print` | 关 | 输出人类可读运行摘要（含每任务校验摘要、角色模型/用量与集成合并结果） |
| `--json` | 关 | stdout 仅输出 `RunSummary` JSON |
| `--provider / --model / --base-url / --api-key / --cwd` | 沿用配置链 | 与 M0 相同的配置优先级 |

退出码：`0` 全部任务完成（含 `--verify none` 跳过校验的任务）；`1` 启动/规划/运行致命错误，或全部任务失败（含 `verification_error` 与鉴权失败）；`2` 部分任务完成（存在校验失败/执行失败或被跳过的下游）；`3` 用户取消、token 预算耗尽/90% 软限制暂停或 Run 墙钟超时（`RunStatus::BudgetExhausted`）；`4` 计划校验失败（`--plan-file` 或 `abort`）；`5` 集成合并存在冲突（任务本身可能已完成，冲突详情见 `summary.json.merge` 与 `report.md`）；`6` `--plan-review` 被拒绝或非交互场景未加 `--yes` 确认。

### 持久化恢复与 `qihive resume` / `runs` / `attach` / `clean`（M1.4）

- `run.json` 持久化 `budget`、`started_at_unix`、`verify_mode`、`no_auto_verify`、`verify_commands`、`allow_shell`、`allow_planner_commands`、`keep_worktrees`、`planner_model`、`verifier_model`、`merge_strategy`、`planner_tokens`、`verifier_tokens` 与累计 token/turns，恢复时沿用持久化配置（可用 `resume` 参数显式覆盖 agents/max-attempts/verify/角色模型/merge-strategy 等）；
- `qihive resume <RUN_ID>`（或 `qihive run --resume <RUN_ID>`）：
  - 通过 `RunStore::open_existing` 获取独占文件锁（同一 Run 并发恢复被拒绝），读取 `run.json`/`plan.json`/`task.json`/`verifications/*.json`，容忍并修复 `events.jsonl` 尾部残缺，事件序号从已有最大 `seq` 继续并追加 `RunResumed { from_seq }` 与 `RunStarted`；
  - `WorktreeManager::reconcile` 对账分支/worktree（缺失 worktree 可从保留分支自动重建，发出 `worktree_reconcile_warning` 非致命警告）；
  - 任务恢复规则：`Completed` 保持不变不重跑；`Running`/`Cancelled`（已开始尝试）提交 `attempt N (interrupted)` WIP 快照后进入返工重试（尝试耗尽则失败）；`Verifying` 若已有完整校验结果则按结果完成/返工，否则重跑本次校验且不消耗新尝试；`Reworking` 沿用上次 `VerificationResult.feedback` 生成返工提示；`Pending`/`Ready`/`Skipped` 及未开始的 `Cancelled` 按依赖重新排队；`Failed` 保持终态；
  - 预算恢复：从 `run.json`、任务快照与持久化 `BudgetUpdated`/`AgentEvent::Usage` 重建运行总量、任务用量和 70%/90% 告警标记，不因恢复清零；90% 软限制在恢复后仍保持暂停，只有显式 `--extend-budget <TOKENS>` 追加总预算才能继续；墙钟从首次启动时间跨恢复累计；
  - 终态（`Completed`/`Failed`/`PartiallyCompleted`）默认提示无需恢复并以退出码 0 结束；`--json` 输出保存的 `RunSummary`。
- `qihive runs [--json]`：列出 `<QIHIVE_HOME>/runs/*` 的 Run ID、状态、更新时间、Provider/模型、并发、token/轮次与目标；
- `qihive attach <RUN_ID> [--json]`：只读加载历史事件与任务快照；TTY 下启动只读集群 TUI 回放，非 TTY 或 `--json` 输出摘要/快照；不获取运行锁；
- `qihive clean <RUN_ID> | --all`：打开 Run 独占锁后清理残留 worktree 与失效 worktree 元数据，更新 `task.json.worktree_removed`，**始终保留分支与补丁**。

### 集群 TUI 多面板（M1.4 / M1.5）

TTY 下 `qihive run` / `qihive resume`（未指定 `--print`/`--json`）启动 `src/tui/cluster.rs` 多面板界面：

- **顶部状态栏**：Run ID、目标摘要、预算进度与 70%/90%/100% 颜色状态、墙钟累计、活跃 Worker/上限、Run 状态（规划中/运行中/取消中/完成/失败/预算耗尽）；窄终端（宽度 < 80）自动切换紧凑状态栏；
- **左侧任务 DAG 面板**：按拓扑序展示任务状态标签、尝试次数、依赖缩进、降级/校验失败/错误标记；选中失败任务时在列表内直接显示错误码与摘要，`↑/↓` 切换选中任务；
- **右上实时输出**：展示选中任务当前尝试的流式文本、工具卡片（`Enter` / `Ctrl+T` 展开或折叠结果）与任务错误；
- **右下校验与 Diff**：`v` 在「校验结果 / 补丁 Diff / 历史尝试」间切换，展示 verdict、命令检查、问题/建议、返工反馈、补丁内容与尝试历史；`PgUp/PgDn` 滚动；
- **单任务聚焦视图（M1.5）**：`Tab` 在「多面板」与「单任务视图」间切换；数字键 `1`～`4` 直接进入单任务视图并切换到「实时输出 / 校验结果 / 补丁 Diff / 历史尝试」，`v` 在四个视图间循环；单任务视图隐藏任务列表、全屏展示选中任务的输出/校验/补丁/历史，方便在窄终端查看；
- **底部事件日志与帮助栏**：滚动保留最近事件（含 ShellAudit、预算告警、返工、集成合并结果与错误）；
- **交互**：`c` 取消选中的运行中任务（通过调度器任务取消注册表，任务 `Cancelled` 且下游 `Skipped`），`C` 取消整个 Run，`Ctrl+Q`/`q` 在运行中弹出确认框（`y` 确认协作式取消 Run 并退出、`n`/`Esc` 继续），Run 结束后保持结果界面按 `q` 退出；
- **窄终端安全**：宽度 < 96 时自动改为纵向堆叠（任务列表 → 实时输出 → 校验与 Diff），高度不足时隐藏事件面板；小于 20×6 时显示尺寸提示而不 panic；
- TUI 状态只由 `ClusterEvent` 与快照更新，提供 `TestBackend` 渲染与状态机测试（含单任务视图、错误展示与窄终端场景）。

### M1.5：角色模型、集成分支、`qihive diff` 与 `--plan-review`

- **角色模型分离**：
  - `--model` 为 Worker 模型；`--planner-model` / `--verifier-model` 分别覆盖 Planner 与 Verifier 模型，未指定时回退到 `--model`；
  - 配置文件 `~/.qihive/config.toml` 支持 `planner_model` / `verifier_model`，环境变量支持 `QIHIVE_PLANNER_MODEL` / `QIHIVE_VERIFIER_MODEL`，优先级仍为 CLI > 环境变量 > 配置文件 > 回退到 `model`；
  - `qihive run` 为三个角色分别创建 Provider（同协议/地址/密钥、不同模型），`qihive plan` 使用 Planner 模型，`resume` 沿用或覆盖持久化的角色模型；
  - 预算账本按角色统计 token：`summary.json.role_usage = { planner_tokens, worker_tokens, verifier_tokens }`，`summary.json.models = { planner, worker, verifier }`，`report.md` 概览、CLI 摘要与 TUI 结束日志均展示角色模型与用量；Planner/Verifier/Worker 的错误信息会标明角色与模型名（如 `Planner 模型调用失败（模型 xxx）`）。
- **集成分支合并（`--merge-strategy integration`）**：
  - 默认 `none` 行为不变：不自动合并，仅保留任务分支与补丁；
  - `integration` 在 Run 收尾阶段（成功任务 worktree 清理后，分支仍保留）把 `Completed` 任务分支按 DAG 拓扑顺序合并到 `qihive/integration/<run-id>`；
  - 合并操作在 `<QIHIVE_HOME>/worktrees/<run-id>/integration-merge` 临时 worktree 内完成，结束后移除临时 worktree 并保留集成分支；**绝不修改 main 或用户当前分支，绝不 push**；
  - 冲突处理：某个任务分支合并冲突时执行 `git merge --abort` 中止该次合并，记录冲突任务、分支、冲突文件列表与 git 输出摘要到 `summary.json.merge.conflicts` 与 `report.md`「集成合并」章节；继续尝试其余任务分支；所有任务原有分支与 `patches/<task-id>.diff` 保持不变；存在冲突时进程退出码为 `5`；
  - 合并完成后导出集成分支相对基线的补丁到 `runs/<run-id>/integration.diff`，并记录变更统计 `merge.diff_stat`；`RunSummary.integration_branch` 与 `RunSummary.merge` 同步落盘；
  - 恢复（`resume`）沿用持久化的 `merge_strategy`（可用 `resume --merge-strategy` 覆盖），恢复收尾时重新生成集成分支与合并报告。
- **`qihive diff`**：
  - `qihive diff <RUN_ID>`：默认优先展示 `integration.diff`（存在时），否则按拓扑顺序拼接所有任务补丁；每段前显示来源标题；
  - `qihive diff <RUN_ID> --task <TASK_ID>`：仅查看指定任务补丁；任务不存在返回退出码 1；任务存在但无补丁时给出中文提示；
  - `--stat`：按文件输出新增/删除行数（`文件 | +新增 -删除`）与合计；
  - `--output <PATH>`（别名 `--export <PATH>`）：导出原始补丁到文件（自动创建父目录），输出 `已导出补丁：<path>`；导出内容可直接用于 `git apply`；
  - 只读访问 Run 目录，不获取运行锁，不影响正在恢复的 Run。
- **计划确认（`--plan-review`）**：
  - 规划完成（或加载 `--plan-file`）后、创建任何 worktree 之前，将计划摘要（任务列表、依赖、验收标准、校验命令、警告）输出到 stderr 并提示 `确认按此计划执行？[y/N]：`；
  - 交互终端仅 `y`/`yes`/`是` 继续；`n`、回车、EOF 或其他输入视为拒绝；
  - 非交互场景（stdin/stdout 非 TTY 或 `--json`）未显式指定 `--yes` 时拒绝执行并提示使用 `--yes`；
  - 拒绝/未确认时 Run 以 `RunStatus::Cancelled` 收尾（错误码 `plan_rejected`），不创建任何 worktree、不执行任何任务，进程退出码为 `6`；
  - `--yes` 自动确认计划（仍会打印计划摘要到 stderr）。

### 使用本地 mock 网关验证完整流程

仓库自带一个仅用于自测的 mock 网关（脚本：写文件 → 编辑文件 → 读文件 → 执行命令 → 最终答复；M1.3 起还会识别 `submit_verification` 请求返回独立校验结论），同时支持两种协议：

```bash
# 终端 A：启动 mock 网关
cargo run --example mock_gateway -- openai 18080
# 或
cargo run --example mock_gateway -- anthropic 18080

# 终端 B：运行 qihive --print（Windows 下二进制为 qihive.exe）
qihive --provider openai --model mock-model \
  --base-url http://127.0.0.1:18080/v1 --api-key mock-key \
  --print --yolo "请演示读写文件并执行命令"

# 也可以验证 M1.0 规划（mock 网关会自动识别 submit_plan 工具并返回演示 DAG）
qihive plan "为 Demo 添加登录功能" --provider openai --model mock-model \
  --base-url http://127.0.0.1:18080/v1 --api-key mock-key

# 验证 M1.3 多 Worker 并发 + 独立 Verifier 运行（在 git 仓库中；mock Worker 会执行演示脚本，
# 并生成按任务隔离的 qihive-demo-<task-id>.txt，避免依赖任务复用基线时无 diff）
# 如需让示例 Shell 实际执行，追加 --allow-shell（仍会拦截危险命令）
qihive run "为 Demo 添加示例功能" --agents 2 --print \
  --provider openai --model mock-model \
  --base-url http://127.0.0.1:18080/v1 --api-key mock-key

# 验证校验失败自动返工：启动 mock 网关时设置环境变量，让前 N 次 Verifier 返回 failed
MOCK_GATEWAY_VERIFY_FAIL_FIRST=1 cargo run --example mock_gateway -- openai 18080
qihive run "为 Demo 添加示例功能（返工演示）" --agents 1 --print \
  --provider openai --model mock-model \
  --base-url http://127.0.0.1:18080/v1 --api-key mock-key

# M1.5 验证角色模型：mock 网关日志（stderr 或 MOCK_GATEWAY_LOG）会记录每次请求的 role 与 model
MOCK_GATEWAY_LOG=/tmp/qihive-mock.log cargo run --example mock_gateway -- openai 18080
qihive run "为 Demo 添加示例功能" --agents 1 --print \
  --provider openai --model worker-model --planner-model planner-model --verifier-model verifier-model \
  --base-url http://127.0.0.1:18080/v1 --api-key mock-key

# M1.5 验证 integration 合并无冲突（在 git 仓库中运行；仅创建 qihive/integration/<run-id>）
qihive run "为 Demo 添加示例功能" --agents 2 --merge-strategy integration --print \
  --provider openai --model mock-model \
  --base-url http://127.0.0.1:18080/v1 --api-key mock-key

# M1.5 验证 integration 合并冲突：开启 MOCK_GATEWAY_CONFLICT=1 后所有任务写同一文件
MOCK_GATEWAY_CONFLICT=1 cargo run --example mock_gateway -- anthropic 18080
qihive run "为 Demo 添加示例功能（冲突演示）" --agents 1 --merge-strategy integration --print \
  --provider anthropic --model mock-model \
  --base-url http://127.0.0.1:18080/v1 --api-key mock-key
# 预期：退出码 5，summary.json.merge.conflicts 含冲突任务与 conflict 文件，report.md 有「集成合并」冲突详情

# M1.5 查看 / 导出补丁
qihive diff <RUN_ID> --stat
qihive diff <RUN_ID> --task t1 --output t1.patch
```

> mock 网关启动日志会记录 `[mock] role=planner|worker|verifier protocol=... model=...`（同时可通过 `MOCK_GATEWAY_LOG=<PATH>` 追加写入文件），便于核对各角色实际请求的模型；`MOCK_GATEWAY_CONFLICT=1` 时 Worker 统一写入 `qihive-conflict.txt` 且各任务内容不同，用于触发集成合并冲突。

预期：M0 `--print` 单 Agent 模式仍生成 `qihive-demo.txt`；集群 `qihive run` 为各任务创建独立 worktree 并生成 `qihive-demo-<task-id>.txt`，`qihive plan` 输出 4 个任务（t1 → t2/t3 → t4）的 DAG 摘要与拓扑分层；`qihive run` 在 `QIHIVE_HOME/runs/<run-id>/` 生成 `run.json`、`plan.json`、`events.jsonl`、任务快照、校验结果（`tasks/<id>/verifications/attempt-N.json`）、补丁、`report.md` 与 `summary.json`，保留 `qihive/<run-id>/<task-id>` 分支且不修改主工作区。若任务配置了 `verify_commands` 或仓库存在 `Cargo.toml`，`auto` 模式会依次执行命令与 LLM 审查并在 `summary.json`/报告中记录 `verifier=composite`；设置 `MOCK_GATEWAY_VERIFY_FAIL_FIRST` 时首次校验返回 `failed`，任务在同一 worktree/分支/会话内携带 feedback 返工，第二次校验通过。默认策略下示例 `run_shell` 会返回 `command_denied` 并产生 `ShellAudit` 拒绝记录，Worker 容错后仍完成任务；追加 `--allow-shell` 则示例 Shell 放行并产生 `ShellAudit` 放行记录。

---

## 四、命令行参数

| 参数 | 说明 |
| --- | --- |
| `--provider <openai\|anthropic>` | 模型服务协议；默认 `openai` |
| `--model <MODEL>` | 模型名；默认 OpenAI 为 `gpt-4.1-mini`，Anthropic 为 `claude-sonnet-4-5` |
| `--planner-model <MODEL>` | Planner 角色模型（M1.5；未指定时回退到 `--model`） |
| `--verifier-model <MODEL>` | Verifier 角色模型（M1.5；未指定时回退到 `--model`） |
| `--base-url <URL>` | 服务根地址（默认已包含 `/v1`）；OpenAI 追加 `/chat/completions`，Anthropic 追加 `/messages` |
| `--api-key <KEY>` | API Key；推荐改用环境变量或配置文件，避免出现在进程参数中 |
| `--cwd <DIR>` | 工作目录；所有文件工具限制在该目录内，默认当前目录 |
| `--resume <SESSION_ID>` | 恢复指定会话继续对话（恢复历史消息与累计用量） |
| `--print` | 非交互单轮模式；提示词来自位置参数或标准输入 |
| `--yolo` | 自动批准 `write_file` / `edit_file` / `run_shell` |
| `--max-turns <N>` | 单轮对话内最大模型调用轮数，默认 `24`（范围 1～1000） |
| `--max-tokens <TOKENS>` | 单轮对话累计 token 预算（输入 + 输出），默认 `200000` |
| `--max-output-tokens <TOKENS>` | 单次模型回复最大输出 token，默认 `4096`（Anthropic 必填，OpenAI 兼容请求不下发） |
| `--list-sessions` | 打印会话列表后退出（不要求 API Key） |
| `[PROMPT]...` | 提示词，仅用于 `--print` 模式 |
| `-h, --help` / `-V, --version` | 帮助与版本 |

### `--print` 退出码

| 退出码 | 含义 |
| --- | --- |
| `0` | 正常完成 |
| `1` | 配置、网络、模型或持久化错误 |
| `2` | 达到最大轮数或 token 预算上限，提前结束 |
| `130` | 用户按 Ctrl+C 取消 |

---

## 五、配置说明

**配置优先级：命令行参数 > 环境变量 > `~/.qihive/config.toml` > 内置默认值。**

配置文件路径：`~/.qihive/config.toml`（Windows 即 `%USERPROFILE%\.qihive\config.toml`）。
设置环境变量 `QIHIVE_HOME` 可以把配置、会话目录整体迁移到自定义目录（便于隔离测试）。

### config.toml 示例

```toml
# 所有字段均可省略；未知字段会报错以尽早发现拼写问题
provider = "openai"                     # openai | anthropic
model = "gpt-4.1-mini"                  # Worker 模型
planner_model = "gpt-4.1-mini"          # 可选；未指定时回退到 model
verifier_model = "gpt-4.1-mini"         # 可选；未指定时回退到 model
base_url = "https://api.openai.com/v1"  # 需包含 /v1 等版本前缀
api_key = "sk-..."                      # 更推荐使用环境变量
yolo = false
max_turns = 24
max_tokens = 200000
max_output_tokens = 4096
system_prompt = "你是一个专注编码任务的助手……"
```

### 环境变量

| 环境变量 | 对应配置 | 说明 |
| --- | --- | --- |
| `QIHIVE_HOME` | — | 数据根目录，默认 `~/.qihive`；配置文件与会话都在其下 |
| `QIHIVE_PROVIDER` | `provider` | `openai` / `anthropic` |
| `QIHIVE_MODEL` | `model` | Worker 模型名 |
| `QIHIVE_PLANNER_MODEL` | `planner_model` | Planner 角色模型名（未设置时回退到 `model`） |
| `QIHIVE_VERIFIER_MODEL` | `verifier_model` | Verifier 角色模型名（未设置时回退到 `model`） |
| `QIHIVE_BASE_URL` | `base_url` | 必须以 `http://` 或 `https://` 开头 |
| `QIHIVE_API_KEY` | `api_key` | 通用 API Key |
| `OPENAI_API_KEY` | `api_key` | 当 provider 为 openai 且未设置 `QIHIVE_API_KEY` 时回退读取 |
| `ANTHROPIC_API_KEY` | `api_key` | 当 provider 为 anthropic 且未设置 `QIHIVE_API_KEY` 时回退读取 |
| `QIHIVE_CWD` | — | 默认工作目录（`--cwd` 优先）；配置文件不支持该字段 |
| `QIHIVE_YOLO` | `yolo` | `true/false/1/0/yes/no/on/off` |
| `QIHIVE_MAX_TURNS` | `max_turns` | 正整数 |
| `QIHIVE_MAX_TOKENS` | `max_tokens` | 正整数 |
| `QIHIVE_MAX_OUTPUT_TOKENS` | `max_output_tokens` | 正整数 |
| `QIHIVE_SYSTEM_PROMPT` | `system_prompt` | 覆盖默认系统提示词 |

> API Key 缺失时会给出中文提示并以退出码 1 结束；日志与错误信息不会输出完整 Key。

---

## 六、TUI 使用说明

### 界面布局

- **顶部 / 主体对话区**：用户消息、模型流式文本（带闪烁光标 `▍`）、工具卡片（状态 + 折叠结果）、提示与错误；标题显示当前会话 ID。
- **底部多行输入框**：最多显示 6 行，支持自动换行与光标定位。
- **状态栏**：`qihive` 标识、`provider/model`、轮次、Token 用量（入/出/总计/预算）、权限模式（`[确认]` / `[YOLO]`）、当前工作目录、`● 生成中`。
- **确认弹窗**：对 `write_file` / `edit_file` / `run_shell` 显示工具名、请求摘要与操作选项。

### 快捷键

| 按键 | 功能 |
| --- | --- |
| `Enter` | 发送消息 |
| `Shift+Enter` | 输入框内换行（等价方案：`Alt+Enter`、`Ctrl+J`） |
| `Esc` | 生成中：取消当前生成；确认弹窗中：拒绝并取消生成 |
| `Ctrl+C` | 生成中：取消当前生成；确认弹窗中：拒绝并取消生成 |
| `Ctrl+Q` | 退出 TUI（若正在生成会先取消） |
| `PageUp` / `PageDown` | 向上 / 向下滚动对话区；滚动到底部后恢复自动跟随 |
| `Ctrl+T` | 展开 / 折叠所有工具结果（默认折叠，仅显示一行预览） |
| `←` / `→` / `Home` / `End` | 移动输入光标 |
| `Backspace` / `Delete` | 删除光标前 / 后一个字符 |
| `Ctrl+U` / `Ctrl+A` / `Ctrl+E` | 清空输入 / 光标到行首 / 光标到行尾 |
| 确认弹窗 `y` / `n` / `a` | 允许本次 / 拒绝本次 / 本会话全部允许（`a` 后不再询问） |

> 说明：部分终端/输入法不会区分 `Shift+Enter` 与普通 `Enter`，此时请使用 `Alt+Enter` 或 `Ctrl+J` 换行。粘贴多行文本时启用 Bracketed Paste，不会误触发发送。

### 权限策略

| 工具 | 只读 | 默认（TUI） | 默认（`--print`） | `--yolo` |
| --- | --- | --- | --- | --- |
| `read_file` / `list_dir` / `grep` | 是 | 直接执行 | 直接执行 | 直接执行 |
| `write_file` / `edit_file` | 否 | 弹窗确认 | 拒绝并返回结构化错误 | 自动执行 |
| `run_shell` | 否 | 弹窗确认 | 拒绝并返回结构化错误 | 自动执行 |

---

## 七、内置工具

所有文件工具只能访问 `--cwd` 指定的工作目录内部。

| 工具 | 参数 | 说明 |
| --- | --- | --- |
| `read_file` | `path`，可选 `offset`（1 起始行号）、`limit` | 读取 UTF-8/文本文件，按行切片；单次最多返回 100,000 字符；拒绝 >4MB 或二进制文件；空文件返回空字符串 |
| `write_file` | `path`、`content` | 创建或完整覆盖写入，自动创建父目录 |
| `edit_file` | `path`、`old_string`、`new_string` | 唯一字符串替换；找不到（`not_found`）或多处匹配（`tool_error`）都会返回错误；自动兼容 Windows CRLF 文件与 LF 形式的 `old_string` |
| `list_dir` | 可选 `path`（默认 `.`） | 列出直接子项（目录 / 文件大小 / 链接），最多展示 1000 项 |
| `grep` | `pattern`（正则）、可选 `path`、`ignore_case`、`max_results`（1～1000，默认 100） | 递归文本搜索，返回 `相对路径:行号: 内容`；跳过 `.git`、`target`、`node_modules`、`.qihive`、符号链接、二进制文件与 >4MB 文件 |
| `run_shell` | `command`、可选 `timeout_secs`（1～300，默认 30） | 在 `--cwd` 下执行命令；Windows 优先 `powershell.exe -NoProfile -NonInteractive -Command`（强制 UTF-8 输出，找不到时回退 `cmd.exe /C`），类 Unix 使用 `sh -c`；stdout/stderr 各最多保留 16,000 字节，超出截断并标记；超时或取消会终止 Shell 进程 |

### 结构化错误

工具失败不 panic，统一返回 `is_error = true` 与 JSON 字符串：

```json
{"ok":false,"error":{"code":"path_escape","message":"路径不允许包含 '..'：../secret.txt"}}
```

常见错误码：`invalid_args`、`path_escape`、`not_found`、`io_error`、`tool_error`、`timeout`、`cancelled`、`permission_denied`、`unknown_tool`、`budget_exceeded`。Shell 超时/取消时还会附带 `stdout`、`stderr` 与截断标记。

### 路径安全

- 拒绝空路径、绝对路径（盘符、UNC、`/` 或 `\` 开头）、任意 `..` 路径段（同时检查 `/` 与 `\`）。
- 逐段检查符号链接：链接必须能解析且目标仍在工作目录内，失效链接或指向目录外的链接一律拒绝。
- `run_shell` 不是操作系统级沙箱：命令本身可以访问工作目录之外的文件，因此默认必须经用户确认或显式 `--yolo`。

---

## 八、Provider 与错误处理

### 端点拼接

| 协议 | 默认 `base_url` | 实际请求地址 | 鉴权头 |
| --- | --- | --- | --- |
| OpenAI 兼容 | `https://api.openai.com/v1` | `{base_url}/chat/completions` | `Authorization: Bearer <api_key>` |
| Anthropic | `https://api.anthropic.com/v1` | `{base_url}/messages` | `x-api-key: <api_key>`、`anthropic-version: 2023-06-01` |

如果 `base_url` 已经以 `/chat/completions`（OpenAI）或 `/messages`（Anthropic）结尾，则不会重复追加。

### 流式解析细节

- **SSE 解析**：自实现增量解析器，按字节缓冲行，正确处理 TCP 拆包（包括 CRLF 中间、多字节 UTF-8 字符中间）、单包多事件、多行 `data:`、注释心跳与末尾无换行。
- **OpenAI**：解析 `delta.content`、`delta.tool_calls`（按 `index` 聚合 `id` / `name` / `arguments` 增量）、`finish_reason`、末尾 `usage` 与 `[DONE]`；兼容服务端直接关闭连接的结束方式。
- **Anthropic**：处理 `message_start`、`content_block_start`（`text` / `tool_use`）、`content_block_delta`（`text_delta` / `input_json_delta`）、`content_block_stop`、`message_delta`（`stop_reason` 与 `output_tokens`）、`message_stop`、`error`。
- **统一事件**：`TextDelta`、`ToolCallDelta`、`ToolCallComplete`、`Usage`、`Done`、`Error`。
- **重试一次**：网络连接失败、HTTP `408/429/5xx` 自动重试一次；`400/401/403/404` 等不重试；流式响应在尚未输出任何内容事件前中断也会重试一次；一旦已经输出过文本/工具增量则不重试，避免内容重复，并给出中文提示。
- **中文错误提示**：`401/403` 鉴权失败、`404` 地址不存在、`408/429` 限流、`400/422` 参数被拒绝、`5xx` 服务暂不可用，均附带请求地址与服务端响应摘要（截断 300 字符）。

---

## 九、会话持久化

- 位置：`${QIHIVE_HOME:-~/.qihive}/sessions/<session-id>/events.jsonl`（`--cwd` 下的 `.qihive/` 不会被写入；当前 M0 统一存放在用户目录）。
- 会话 ID 格式：`YYYYMMDD-HHMMSS-<4位十六进制>`（UTC 时间 + 短随机后缀）。
- JSONL 每条记录一行，追加写入并 `flush`：

```jsonl
{"type":"session_meta","version":1,"id":"20261221-023131-9e38","created_at":"2026-12-21T02:31:31Z","provider":"anthropic","model":"mock-claude","cwd":"D:\\work\\demo"}
{"type":"message","message":{"role":"user","content":"请演示读写文件并执行命令"}}
{"type":"message","message":{"role":"assistant","content":"我先创建演示文件。","tool_calls":[{"id":"toolu_demo_0","name":"write_file","arguments":"{\"path\":\"qihive-demo.txt\",\"content\":\"Hello, Qihive!\\n\"}"}]}}
{"type":"message","message":{"role":"tool","content":"已写入 qihive-demo.txt（15 字节，1 行）","tool_call_id":"toolu_demo_0","is_error":false}}
{"type":"usage","input_tokens":130,"output_tokens":45}
```

- `--resume <id>`：恢复历史消息、累计 token 用量并继续追加写入；TUI 会还原历史对话与工具卡片。
- `--list-sessions`：按更新时间倒序展示会话 ID、更新时间（UTC）、消息数、模型与首条用户消息摘要。
- 容错：如果进程崩溃导致最后一行 JSON 不完整，恢复时会忽略该行；中间行损坏会明确报错。

---

## 十、依赖说明

依赖保持精简，均选择成熟 crate；`Cargo.toml` 中也有逐项中文注释。

| 依赖 | 用途与引入原因 |
| --- | --- |
| `clap`（derive） | 标准命令行参数解析，自动生成帮助 |
| `tokio` | 异步运行时：网络流、子进程、信号、定时器与 channel |
| `tokio-util` | `CancellationToken`，统一取消流式输出、确认等待、工具执行 |
| `futures-util` + `async-stream` | 组合 Provider 事件流，用生成器风格编写带重试的 SSE 流状态机 |
| `reqwest`（`rustls-tls`，关闭默认特性） | 成熟 HTTP 客户端；纯 Rust TLS 避免 Windows / Linux 的 OpenSSL 差异；`stream` 支持边收边解析 |
| `serde` / `serde_json` / `toml` | 请求体、SSE 数据、JSONL 会话与 TOML 配置解析 |
| `ratatui` + `crossterm` | 终端 UI 布局与跨平台按键/终端控制 |
| `regex` | `grep` 工具的正则搜索 |
| `unicode-width` | 中文宽字符换行与光标列计算 |
| `async-trait` | 让 `Agent` / `Tool` / `Scheduler` 等 trait 支持异步方法 |
| `thiserror` | 清晰的领域错误定义 |
| `fs2` | 跨平台独占文件锁，防止同一 Run 被多个进程并发访问（M1.1 RunStore） |
| `sha2` | 计算 diff 的 SHA-256 摘要，用于 `SnapshotInfo` / `VerificationResult` 绑定校验对象 |
| `tempfile`（dev） | 测试用临时工作目录 |

---

## 十一、测试与验证

```bash
cargo fmt --check
cargo test
cargo build --release
```

当前覆盖（共 **206** 个测试，全部通过）：

| 测试文件 | 数量 | 覆盖内容 |
| --- | --- | --- |
| `src/**` 单元测试 | 91 | M0 既有测试 + M1.0 数据模型序列化、DAG 校验/环/深度/就绪/写范围冲突、调度状态机骨架、Planner Schema 校验/路径/命令策略/修复逻辑、plan 输出格式 + M1.2 预算账本（70%/90%/100% 阈值、跨尝试共享、预算追加与重置、任务隔离）+ M1.3 Verifier 输出 Schema 解析/反馈合成/命令合并去重/冲突标记检测 + M1.4 预算恢复/集群 TUI 状态机与 TestBackend 渲染 + M1.5 角色模型配置优先级/按角色用量/计划确认交互/单任务视图与窄终端安全 |
| `tests/agent_loop.rs` | 12 | 完整工具循环与事件、自动/拒绝/交互权限、`AllowSession`、流式中取消、工具调用中取消与历史修复、最大轮数、Token 预算、流式错误、非法参数、会话持久化与续聊、单轮多工具调用 |
| `tests/tools.rs` | 10 | 读写编辑列表搜索全流程、CRLF 兼容、路径越界拒绝、未知工具与非法参数、Shell 输出/非零退出/超时/取消/截断、Shell 子进程环境剔除敏感变量 |
| `tests/provider_http.rs` | 6 | 本地 mock HTTP 服务器验证 OpenAI 与 Anthropic 真实 HTTP 流式请求头/请求体/拆包解析、500 重试一次成功、503 重试后中文错误、401 不重试与中文提示、Planner 强制 `tool_choice` 请求 |
| `tests/config_priority.rs` | 2 | 命令行 > 环境变量 > 配置文件 > 默认值；无配置文件回退默认 |
| `tests/planner.rs` | 10 | 脚本化 mock Provider：强制 `submit_plan` 拆解、校验失败修复重试、两次失败单任务回退、`abort` 策略、`tool_choice` 不支持时文本 JSON 回退、鉴权错误不重试、`--plan-file` 严格校验与 metadata 兼容、git 仓库上下文收集 |
| `tests/cli_plan.rs` | 6 | `qihive plan --plan-file` 的 JSON/人类可读输出、非法计划退出码 4、校验命令警告、缺少提示词错误、帮助信息 |
| `tests/cluster_worktree.rs` | 8 | 真实 git worktree：创建/分支命名/快照提交/diff/补丁/清理策略、分支与路径冲突、单依赖基线、多依赖合并与冲突清理、祖先提交剪枝、dirty 主工作区不受影响、非法路径组件拒绝 |
| `tests/cluster_store.rs` | 5 | RunStore：run/plan/事件/任务/校验/报告/Planner 原始输出读写与覆盖、原子替换无临时残留、文件锁互斥、无效 ID 拒绝、事件尾部残缺修复与 seq 续写 |
| `tests/cluster_run.rs` | 21 | M1.2/M1.3 调度闭环：多 Worker 并发上限与依赖就绪、写范围重叠串行化与告警、失败同 worktree/会话重试、失败跳过下游、依赖合并冲突、鉴权 401 致命终止、Run 墙钟超时取消、单任务墙钟超时重试、Run token 预算 70%/90%/100% 告警与取消、90% 软暂停、单任务 token 预算耗尽不重试、Planner 用量记账、预取消、Planner 观察者原始输出与 `PlanRepairAttempt`/`PlanFallback` 事件 + M1.3 命令校验失败带反馈返工（复用 worktree/分支/会话）、尝试耗尽失败并跳过下游、校验基础设施错误重试一次、Verifier token 预算耗尽不返工 |
| `tests/cluster_resume.rs` | 7 | M1.4 恢复集成：Completed 不重跑、Running WIP 提交后返工、预算事件重建不清零、Verifying 重跑校验不耗尝试、已有通过校验直接完成、worktree 缺失从分支恢复、Reworking 沿用 feedback、90% 软限制无 extend 保持暂停与 extend 后继续 |
| `tests/cluster_verifier.rs` | 6 | M1.3 组件集成：auto 先命令后只读 LLM 审查与 `ShellAudit`、命令失败短路不调 LLM、静态检查（无 diff/文档任务/冲突标记/空白错误/`--verify none`）、LlmVerifier 文本 JSON 解析重试/模型错误/只读工具集、`commands`/`llm` 模式、探测命令与 CLI 命令合并及 `--no-auto-verify` |
| `tests/cluster_shell_policy.rs` | 6 | 集群 Shell 策略：白名单/黑名单/控制符校验、`--allow-shell` 仍拒危险命令、计划与 CLI 校验命令汇总、`GuardedShellTool` 执行放行/拒绝并广播 `ShellAudit`、`ToolRegistry` 替换 `run_shell` |
| `tests/cli_run.rs` | 5 | `qihive run --plan-file --agents 2 --json` 端到端（本地 mock HTTP Provider + 真实 git 仓库）：独立 LLM Verifier 请求与只读工具集、校验结果落盘与 token 记账、产物、分支、事件、`ShellAudit` 拒绝与 `command_denied` 回填、原仓库未改、HTTP 请求体、`--agents 0/17` 拒绝、非法 `--verify-command` 拒绝、非法计划退出码 4、帮助信息 |
| `tests/cli_cluster_ops.rs` | 3 | M1.4 CLI 端到端：`runs --json`/文本列表、`attach` 摘要与 `--json`、文件锁阻止并发 `resume`、`resume <RUN_ID>` 恢复 Verifying 任务并续写事件、终态 `resume`/`run --resume` 提示、`clean <RUN_ID>`/`--all` 清理 worktree 保留分支、缺失 Run 错误、各子命令帮助 |
| `tests/cluster_integration.rs` | 2 | M1.5 集成合并：按拓扑顺序合并任务分支、不修改 main/用户工作区、导出 `integration.diff`、冲突时保留冲突文件与信息并中止当前合并 |
| `tests/cli_m15.rs` | 6 | M1.5 CLI 端到端：角色模型与按角色用量（CLI 参数与 `config.toml`）、integration 合并成功（集成分支/`integration.diff`/报告）、合并冲突退出码 5 与补丁保留、默认 `none` 不创建集成分支、`qihive diff`（整 Run/任务/`--stat`/`--output`/`--export`）、`--plan-review` 非交互退出码 6 且不创建 worktree、`--yes` 自动确认 |

### Windows 实机验证（release 二进制 + 本地 mock 网关）

已在 Windows 10 上以 `target\release\qihive.exe` 实测：

- `qihive --help`、`qihive --version`、`qihive --list-sessions` 正常运行。
- OpenAI 兼容协议：`qihive --print --yolo` 驱动 mock 网关完成「`write_file` → `edit_file` → `read_file` → `run_shell`（PowerShell UTF-8 输出）→ 最终答复」，stdout 流式输出，stderr 打印 5 次工具调用状态，生成 `qihive-demo.txt` 内容为 `你好, Qihive!`。
- Anthropic Messages 协议：同样完成上述全流程。
- `--resume <session-id>`：恢复 10 条历史消息后继续对话，新请求包含完整上下文，会话文件追加到 12 条消息。
- 未配置 API Key 时输出中文提示并以退出码 1 结束。
- M1.0 规划：`qihive plan` 在临时 git 仓库中分别通过 OpenAI 与 Anthropic 协议的 mock 网关生成 4 任务 DAG 计划，输出任务列表、依赖与拓扑分层；`--json` 输出可被 `--plan-file` 重新严格校验。
- M1.1 运行：`qihive run --plan-file plan.json --agents 1 --print` 与 `qihive run "为 Demo 添加示例功能" --agents 1 --print` 均在临时 git 仓库中通过 mock 网关完成：Worker 在独立 worktree 执行写文件/编辑/读取/Shell（PowerShell UTF-8）脚本并最终答复，生成快照提交与 `qihive/<run-id>/<task-id>` 分支，产出 `run.json`/`plan.json`/`events.jsonl`/`tasks/...`/校验结果/补丁/`report.md`/`summary.json`；LLM 规划模式下 `planner/attempt-1.raw.txt` 落盘且事件包含 `plan_started`/`plan_created`；主工作区保持干净、worktree 成功清理、全部退出码为 0。
- M1.2 运行：`qihive run --plan-file plan.json --agents 2 --print` 与 `qihive run "为 Demo 添加示例功能" --agents 2 --print` 在临时 git 仓库中通过 mock 网关完成多 Worker 并发执行：`qihive run --agents 2` 的演示计划会并发创建独立 worktree/分支，默认 Shell 白名单拒绝演示脚本中的 `run_shell` 命令并记录 `ShellAudit`（`allowed=false`），Worker 收到 `command_denied` 后继续完成写文件/编辑/读取；追加 `--allow-shell` 时演示 Shell 放行并记录 `ShellAudit`（`allowed=true`）；`run.json`/`summary.json`/`events.jsonl`/任务快照/校验记录/补丁/`report.md` 均落盘，原主工作区保持未修改，release 二进制实机结果见本轮交付汇报。
- M1.3 运行（Windows 10 release + mock 网关，临时 git 仓库含最小 Cargo 项目，任务演示文件按任务隔离）：
  - OpenAI 协议 `qihive run "为 Demo 添加示例功能" --agents 2 --print`：4 个任务全部 `Completed`，退出码 0；`t2`/`t3` 并发、`t4` 等待依赖；每个任务校验为 `verifier=composite`、`degraded=false`，依次包含 `static:diff_present`/`static:diff_check`/`static:conflict_markers`、`command:cargo check`（t1）、`command:cargo test` 与 `llm:acceptance`；主工作区保持干净。
  - OpenAI 协议设置 `MOCK_GATEWAY_VERIFY_FAIL_FIRST=1` 并 `--agents 1 --allow-shell`：`t1` 第 1 次复合校验（命令通过、LLM 返回 failed）后进入返工，`ReworkScheduled(next_attempt=2)` 携带 feedback，第 2 次尝试复用同一 worktree/分支/Worker 会话并校验通过；最终 4 个任务全部完成、退出码 0，`tasks/t1/verifications/` 同时存在 `attempt-1.json`（failed）与 `attempt-2.json`（passed）。
  - Anthropic 协议 `qihive run "为 Demo 添加示例功能（Anthropic 协议）" --agents 2 --allow-shell --print`：4 个任务全部完成，校验 `composite` 通过，mock 网关日志确认收到 4 次 Anthropic `submit_verification` Verifier 请求，主工作区保持干净。
- M1.4 运行（Windows 10 release + mock 网关，临时仓库含最小 Cargo 项目，测后已清理）：
  - OpenAI 协议 `qihive run ... --agents 2 --print`：4 个任务全部完成；`qihive runs --json` 列出该 Run 状态/用量；`qihive attach <RUN_ID>` 非 TTY 输出任务摘要与校验结论。
  - 预算耗尽恢复：`qihive run ... --agents 1 --max-tokens-total 800 --print` 以退出码 3 结束（`budget_exhausted`，t1 已尝试 1 次并保留 WIP 快照，其余取消）；随后 `qihive resume <RUN_ID> --extend-budget 20000 --print` 恢复：t1 以 attempt 2 完成、t2/t3/t4 正常完成，最终退出码 0，`total_tokens` 从恢复前 882 累计到 6794（未重置），`events.jsonl` 追加 `run_resumed` 且 seq 单调递增。
  - Anthropic 协议 `qihive run ... --agents 2 --allow-shell --print`：4 个任务全部完成，mock 网关记录 4 次 Verifier 请求。
  - `qihive clean`：构造 `--verify-command "git grep -q NEVER_PRESENT -- README.md" --max-attempts 1` 失败 Run，失败任务保留 worktree；`qihive clean <RUN_ID>` 清理 worktree 1 个并输出「分支与补丁已保留」，对应 `qihive/<run-id>/t1` 分支仍存在，主工作区干净。
  - 集群 TUI 多面板通过 `TestBackend` 测试覆盖顶部预算、任务 DAG、实时输出、校验与 Diff、事件日志、窄终端安全与快捷键/退出确认（当前非交互 CI 环境无法人工驱动真实终端按键）。
- M1.5 运行（Windows 10 release 二进制 `target/release/qihive.exe` + `target/release/examples/mock_gateway.exe`，临时仓库位于 `target/m15-verify`）：
  - 角色模型（OpenAI 协议，LLM 规划 + `--verify llm`）：`--model mock-worker --planner-model mock-planner --verifier-model mock-verifier`，mock 网关日志记录 `role=planner model=mock-planner` ×1、`role=worker model=mock-worker` ×20、`role=verifier model=mock-verifier` ×4；`summary.json` 记录 `models={worker:mock-worker,planner:mock-planner,verifier:mock-verifier}`、`role_usage={planner_tokens:500,worker_tokens:5152,verifier_tokens:760}`、`total_tokens=6412`，4 个任务全部 `Completed`、退出码 0，主分支与工作区未修改。
  - 角色模型（Anthropic 协议）：同样 4 任务全部 `Completed`、退出码 0；mock 日志记录 `role=planner model=mock-planner` ×1、`role=worker model=mock-worker` ×20、`role=verifier model=mock-verifier` ×4；`role_usage={planner_tokens:530,worker_tokens:5328,verifier_tokens:800}`、`total_tokens=6658`。
  - integration 无冲突（OpenAI 协议，2 任务 plan-file，`--merge-strategy integration --plan-review --yes`）：退出码 0，stderr 输出计划摘要，`summary.json.merge.merged_tasks` 为 `t1`/`t2` 均 `merged`、`conflicts=[]`；`qihive/integration/<run-id>` 分支包含两个任务的 `qihive-demo-t*.txt`，`integration.diff` 与 `report.md`「集成合并」章节生成；`main` HEAD 与工作区保持不变。`qihive diff <run-id>` 输出集成分支 diff，`--task t1 --stat` 输出 `qihive-demo-t1.txt | +1 -0`，`--task t1 --output t1.patch` 导出 167 字节单文件补丁。
  - integration 冲突（Anthropic 协议，`MOCK_GATEWAY_CONFLICT=1`，2 任务均写 `qihive-conflict.txt`）：退出码 5；`summary.json.merge` 记录 `t1` 已合并、`t2` 冲突文件 `["qihive-conflict.txt"]` 与 git 冲突输出；集成分支仅包含 `t1` 内容，`main` 未修改，`patches/t1.diff` 与 `patches/t2.diff` 均保留，`report.md` 含「集成合并」冲突详情与退出码 5；`qihive diff <run-id> --stat` 可查看冲突 Run 的集成分支统计。
  - `--plan-review`：非交互场景（stdin 为空）未加 `--yes` 时退出码 6，stderr 提示 `--plan-review 需要交互式终端确认；非交互场景请显式添加 --yes 确认计划`，`run.json.status=cancelled`，未创建 `worktrees` 目录与任务目录；`--plan-review --yes` 自动确认并继续执行（见无冲突场景）。

---

## 十二、M0 / M1.0 / M1.1 / M1.2 / M1.3 / M1.4 已完成项与后续规划

### M0 已完成

- [x] Cargo 工程、单二进制 `qihive`、clap 参数、配置优先级与中文校验
- [x] 统一 `Provider` trait 与内部事件（文本增量、工具调用增量/完成、用量、结束、错误）
- [x] OpenAI 兼容 SSE 流式解析（`tool_calls` 增量聚合）与 Anthropic Messages SSE 流式解析（`tool_use` / `input_json_delta`）
- [x] 请求错误 / 网络中断 / 非 200 中文错误提示与自动重试一次
- [x] 流式 Agent 循环、工具结果回填、Ctrl+C/Esc 取消、最大轮数与 token 预算
- [x] 六个内置工具、路径安全、结构化错误、TUI 确认 / 拒绝 / 会话内全部允许、`--yolo`
- [x] JSONL 会话持久化、`--resume`、`--list-sessions`
- [x] ratatui TUI：流式渲染、工具卡片折叠/展开、多行输入、状态栏、确认弹窗、滚动与快捷键
- [x] 单元 / 集成测试、mock 网关示例、Windows `--print` 端到端实测
- [x] README 与 `docs/architecture.md`

### M1.0 已完成

- [x] 集群数据模型：`Task` / `TaskKind` / `Plan` / `PlanMetadata` / `TaskStatus` / `WorkerSpec` / `VerificationResult` / `ClusterEvent` / `RunSummary`（可序列化，为 M1.1 事件总线与持久化打底）
- [x] DAG 骨架：重复 ID、自依赖、悬空依赖、重复依赖、环路径、深度上限校验；拓扑排序与分层；`ready_tasks`；下游传播；写入范围前缀重叠检测
- [x] 调度状态机骨架：`DagSchedule` 状态迁移、就绪刷新、并发槽位选择、失败跳过下游、返工迁移、取消
- [x] Provider 强制工具调用：`ChatRequest.tool_choice` 的 OpenAI 与 Anthropic 请求编码及测试
- [x] Planner 拆解协议：`submit_plan` 工具与完整 JSON Schema；强制工具调用；网关不支持时自动回退文本 JSON；失败修复重试一次；单任务降级 / `abort`；`--plan-file` 严格校验
- [x] 本地校验：字段、ID 正则、DAG、相对路径安全、验收标准、尝试次数、优先级、校验命令白名单/黑名单、写范围冲突警告
- [x] 仓库上下文收集：git 仓库/基线/分支/dirty 检测、受限文件树、关键文件摘录、按清单文件探测测试命令
- [x] `qihive plan` CLI：`--agents`、`--max-tasks`、`--plan-file`、`--planner-fallback`、`--allow-planner-commands`、`--verify-command`、`--plan-hint`、`--json`
- [x] 单元 / 集成 / CLI / HTTP mock 测试覆盖，Windows release 二进制双协议实机验证

### M1.1 已完成

- [x] `WorktreeManager` / `GitWorktreeManager`：真实 `git worktree` 创建与清理、分支命名 `qihive/<run-id>/<task-id>`、`QIHIVE_HOME/worktrees/<run-id>/<task-id>`、快照提交（固定身份、禁用 hooks/签名、无改动不提交）、累计 diff/统计/SHA-256、补丁导出、分支/路径冲突拒绝
- [x] 依赖基线：单依赖直接基于上游 tip；多依赖在任务 worktree 内 `--no-ff` 合并并剪枝祖先提交；合并冲突不自动解决，清理半成品 worktree/分支并返回 `dependency_merge_conflict`
- [x] 清理策略：成功任务默认清理 worktree、保留分支与补丁；失败/取消任务保留 worktree；`--keep-worktrees` 保留全部；不修改用户主工作区与当前分支
- [x] `RunStore`：`runs/<run-id>/` 持久化 `run.json`、`plan.json`、`events.jsonl`、`tasks/<task-id>/task.json`、`tasks/<task-id>/verifications/`、`patches/`、`planner/attempt-N.raw.txt`、`report.md`、`summary.json`；原子替换（临时文件 + `sync_all` + rename）与 fs2 独占文件锁；事件尾部残缺修复与 seq 续写
- [x] `ClusterEventBus`：先持久化后广播（seq 单调）、`WorkerEventSink` 桥接 M0 `AgentEvent`、`BusPlannerObserver` 落盘 Planner 原始输出并发布 `PlanRepairAttempt`/`PlanFallback`
- [x] `WorkerEngine`：复用 M0 `SingleAgent`、`ToolRegistry`、`Session`、`Provider` 在独立 worktree 中执行任务，事件实时进入 EventBus/RunStore
- [x] `DagScheduler`（M1.1 单 Worker 顺序执行）：按拓扑顺序执行计划内全部任务、就绪/失败/跳过/取消状态与事件、简化 diff-only 校验记录（显式 `degraded=true`）、补丁导出、清理与失败收尾、`RunSummary`/`report.md` 汇总
- [x] `qihive run "<任务>" --agents 1 [--print|--json]`、`--plan-file`、`--keep-worktrees`、Worker 轮数/token 上限与退出码约定
- [x] 新增 worktree/store/调度闭环/CLI 端到端测试与 Windows release 实机 mock 验证

### M1.2 已完成

- [x] 多 Worker 并发调度：`--agents N`（默认 3，1～16）限制在途 Worker 上限；仅 `Ready` 任务可派发，下游等待全部依赖 `Completed`；按优先级与拓扑顺序选择候选；无依赖但 `write_scope` 重叠的任务串行化并发出 `write_scope_conflict` 非致命警告（去重）
- [x] 预算账本：`BudgetLedger` 线程安全记录 Run 总 token、单任务 token（跨尝试共享）、Planner 与 Verifier 用量；默认 Run 1,000,000 token、单任务 200,000 token、Run 墙钟 1800s、单任务单次尝试 600s、最大尝试 3、并发 3；支持 `--extend-budget` 追加总预算
- [x] 预算阈值：70%/90% 各触发一次 `BudgetWarning`，90% 暂停派发新任务并在在途任务结束后以 `BudgetExhausted` 收尾，100% 触发一次 `BudgetExhausted` 并对全部任务协作式取消（`RunStatus::BudgetExhausted`，退出码 3）；单任务预算耗尽时任务以 `worker_limit` 失败且不重试
- [x] 墙钟超时：Run 墙钟超时取消全部任务并发布 `BudgetExhausted{scope:"run_wall"}`；单任务单次尝试墙钟超时通过 `tokio::time::timeout` 终止并取消任务 token，按 `worker_limit` 可重试
- [x] 失败处理与重试矩阵：Worker 错误/达到最大轮数/token 预算耗尽/任务墙钟超时保留 WIP 快照，在同一 worktree、分支与会话（`Session::open` 复用 `session_id`）重试，提示词附带失败原因与重试说明；尝试耗尽后任务 `Failed`、下游 `Skipped`；401/403 与鉴权错误判定为致命 `auth_error`，立即取消全部任务并标记 Run `Failed`；依赖合并冲突 `dependency_merge_conflict` 与 worktree 错误不重试
- [x] 集群 Shell 权限收紧：`GuardedShellTool` 包装 `run_shell`，默认按命令白名单校验（内置只读前缀、规划探测命令、计划 `verify_commands`、CLI `--verify-command`）；`--allow-shell` 放开白名单但仍始终拒绝 shell 控制符、危险程序、危险 git 组合与含 `..` 的参数；放行/拒绝全部写入 `ClusterEvent::ShellAudit` 审计事件；Shell 子进程环境剔除 `QIHIVE_API_KEY`/`OPENAI_API_KEY`/`ANTHROPIC_API_KEY`/`GITHUB_TOKEN`/`GH_TOKEN`
- [x] Planner 用量记账：捕获流式 `StreamEvent::Usage`，通过 `PlannerObserver::on_usage` 计入预算账本并发布预算事件；`PlannerOptions.max_output_tokens` 使用预算配置的 `planner_output_tokens`
- [x] `WorkerEngine` 支持预算 hook 与取消令牌、会话复用；调度器收尾汇总任务 token/轮数、清理 worktree、输出 `report.md`/`summary.json`/`run.json`（校验仍为 `verifier=m1.2-diff-only`、`degraded=true` 简化记录）
- [x] 新增/更新单元与集成测试（预算账本、Shell 策略、Shell 环境清洗、并发/依赖/写范围串行、失败重试、鉴权终止、Run/任务墙钟、90%/100% 预算、Plan 用量记账、CLI 参数校验），并通过 Windows release + mock 网关实机验证

### M1.3 已完成

- [x] `cluster/verifier.rs`：`VerificationContext`、`Verifier` trait、`VerifyMode`/`VerifySettings`；静态检查（diff 非空/文档任务放行、`git diff --check`、冲突标记扫描）；`CommandVerifier`（命令合并去重、安全校验与 `ShellAudit`、120s 超时、输出截录、`Failed`/`Error` 区分与 feedback）；`LlmVerifier`（独立会话与只读 `read_file`/`list_dir`/`grep` + `submit_verification` 工具、严格 Schema 解析、文本 JSON 回退、解析/调用重试一次、预算 sink 记录 `BudgetScope::Verifier`）；`CompositeVerifier`（`auto`/`commands`/`llm`/`none`、静态检查先行、命令失败短路、无能力标记 `degraded`、`none` 标记 `unverified`）
- [x] 调度器异步校验与返工闭环：Worker 快照后进入 `Verifying` 异步校验；`Failed` 且未耗尽尝试时发出 `ReworkScheduled` 并在同一 worktree/分支/会话携带上轮结论、失败 checks、issues 与 feedback 返工；尝试耗尽 `Failed(verification_failed)` 并跳过下游；`Verdict::Error` 不消耗返工次数、重试校验一次后 `Failed(verification_error)`；校验期间预算耗尽/取消按全局语义收尾
- [x] 校验结果落盘与报告：`tasks/<task-id>/verifications/attempt-N.json`（完整 checks/issues/feedback/commit_sha/diff_sha256/duration）、`task.json.last_verification`、`summary.json` 与 `report.md`（任务表校验列、完整检查项输出、问题与建议、返工反馈、`degraded`/未验证说明）
- [x] CLI 与安全：新增 `--verify <auto|commands|llm|none>` 与 `--no-auto-verify`；`--verify-command` 启动前安全校验并同时进入 CommandVerifier 与 Worker Shell 白名单；`--print` 输出每任务校验摘要
- [x] 扩展 mock 网关：识别 `submit_verification` 请求返回校验结论，支持 `MOCK_GATEWAY_VERIFY_FAIL_FIRST` 演示返工，演示文件按任务 ID 隔离
- [x] 新增/更新单元与集成测试（输出 Schema 解析、静态检查、Command/Llm/Composite 校验、解析重试、降级、返工反馈进入提示词、尝试耗尽、基础设施错误重试、Verifier 预算耗尽、CLI 端到端），并通过 Windows release + mock 网关 OpenAI/Anthropic 双协议与返工实机验证

### M1.4 已完成

- [x] 持久化扩展：`RunSnapshot` 保存预算、首次启动 Unix 时间、校验/Shell/keep-worktrees 选项与累计用量；`BudgetLedger::restore` 从持久化用量恢复且不重复 70%/90% 告警；`RunStore` 增加只读任务/事件读取接口（供 `attach`）
- [x] 恢复对账：`WorktreeManager::recover_lease`/`reconcile` 对账分支与 worktree、缺失 worktree 从保留分支重建；`GitWorktreeManager::cleanup_task_worktree`/`prune_worktrees`
- [x] `DagScheduler::resume`：加载持久化任务快照并按规则恢复（Completed 不重跑、Running/Cancelled 提交 WIP 后重试、Verifying 复用完整校验结果或重跑校验、Reworking 沿用 feedback、Pending/Ready/Skipped/未开始 Cancelled 重新排队、依赖失败/跳过传播），墙钟按首次启动时间累计，恢复转换发出 `TaskStatusChanged(resume_reconciled)`
- [x] CLI：`qihive resume <RUN_ID>` / `qihive run --resume <RUN_ID>`（`--extend-budget` 显式追加、覆盖 agents/max-attempts/verify/shell/keep-worktrees、终态 Run 提示无需恢复）、`qihive runs [--json]`、`qihive attach <RUN_ID> [--json]`（只读回放/TUI 回放）、`qihive clean <RUN_ID> | --all`（保留分支与补丁）
- [x] 90% 预算软限制跨 resume 语义：无追加预算时保持暂停并取消剩余任务；`--extend-budget` 后比例下降恢复派发；恢复用量不清零
- [x] 集群 TUI 多面板（`src/tui/cluster.rs`）：顶部预算/墙钟/活跃状态栏、任务 DAG 列表、实时输出与工具卡片、校验/补丁/历史详情切换、事件日志、退出确认弹窗、`c` 单任务取消注册表与 `C` 取消 Run、RunFinished 结果保留；TTY 自动启用，`--print`/`--json` 保持非交互
- [x] 测试与实机：新增 `tests/cluster_resume.rs`（7）与 `tests/cli_cluster_ops.rs`（3），库内新增 TUI 状态/TestBackend 测试与预算恢复测试；Windows release + mock 网关完成 OpenAI/Anthropic 双协议、预算耗尽 `resume --extend-budget` 与 `clean` 实机验证

### 已知限制（M0 / M1.0 / M1.1 / M1.2 / M1.3 / M1.4 范围）

- `run_shell` 仅终止直接 Shell 进程，超时/取消时由 Shell 再派生的孙进程可能残留；它也不是 OS 级沙箱。
- `Shift+Enter` 依赖终端上报修饰键，部分终端需使用 `Alt+Enter` / `Ctrl+J` 替代。
- OpenAI 请求固定携带 `stream_options.include_usage=true`；极少数旧版兼容网关若不识别该字段需自行忽略或升级。
- Token 预算依赖 Provider 返回的 `usage`；若网关不返回用量，则仅由 `max_turns` 与墙钟兜底保护（单任务 token 预算也不会触发）。
- 会话统一存放在 `~/.qihive/sessions`，尚未按项目目录分桶；`--resume` 沿用当前启动参数中的 provider/model/cwd。
- TUI 目前面向单个 Agent；不支持图片多模态输入、上下文自动压缩与历史消息编辑。
- HTTP 客户端仅设置连接超时，没有流式空闲超时；服务端建立连接后长时间不发送数据时需用户按 Esc / Ctrl+C 取消。
- M1.0 的 `qihive plan` 只负责生成与校验计划，尚未接入 RunStore、事件总线、Worker/Worktree；需要执行任务请使用 `qihive run`。
- M1.2 的 90% 软限制在收尾时作为 `BudgetExhausted`（退出码 3）结束 Run，未实现“跨 `--resume` 继续剩余任务”；`--extend-budget` 当前仅追加本次 Run 的总预算。
- M1.3 的 `LlmVerifier` 使用与 Worker 相同的 Provider/模型配置（尚未提供独立 `--verifier-model`）；其只读工具集仅 `read_file`/`list_dir`/`grep`，不执行 Shell，命令结果由 `CommandVerifier` 提供。
- M1.3 的静态检查中“代码/测试类任务无 diff 判失败”仅对 `TaskKind::Docs` 放行无改动；纯审查（review）任务如需无改动产出可将其标为文档任务或通过 `--verify none` 显式跳过。
- M1.3 的校验基础设施错误仅在当前任务维度重试校验一次（不消耗返工次数），仍失败任务 `Failed(verification_error)`，其余独立任务继续；不会跨 Run 自动重试。
- `report.md`/`summary.json` 的校验详情展示每任务最后一次校验结果；历史尝试的完整校验结果保存在 `tasks/<task-id>/verifications/attempt-N.json`。
- 集群 `write_scope` 重叠仅在**当前在途任务**间检测并串行化；已调度完但尚未开始的依赖链仍由 DAG 依赖约束保证顺序，不构成全局锁。
- M1.4 的 `attach` 为只读快照/事件回放，不做后台守护进程或多进程实时订阅；运行中 Run 的实时观察请使用 `resume` 或原进程终端。
- M1.4 的集群 TUI 仅在交互式 TTY 下自动启动；自动化/CI 环境使用 `--print`/`--json`，TUI 交互目前通过 `TestBackend` 与状态机测试覆盖。
- M1.4 的 `resume` 不会重置预算与墙钟（设计默认从首次启动时间累计）；如需新的墙钟窗口或模型角色分离、`--merge-strategy integration` 等属于 M1.5 可选增强。
- M1.4 的 `clean` 只清理 worktree 与失效 worktree 元数据，始终保留分支和补丁，不自动删除 `qihive/<run-id>/*` 分支。
- Shell 策略是字符串级防护而非操作系统沙箱，不能替代容器/受限账户隔离；`--allow-shell` 仍可能受到复杂脚本绕过，请只在可信仓库与可信提示词下使用。

### 后续 M1 规划（详见 docs/m1-design.md）

1. **M1.5 可选增强**：`--merge-strategy integration` 集成分支、`--planner-model`/`--verifier-model` 模型角色分离、MCP 工具、更多验证命令探测、跨平台 CI。
2. **后续方向**：权限与沙箱增强、上下文自动压缩与成本管理、工具生态、按项目分桶的会话管理、后台守护进程/多进程 attach。
