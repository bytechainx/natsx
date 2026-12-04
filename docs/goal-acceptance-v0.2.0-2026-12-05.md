# natsx v0.2.0 验收记录

## 验收对象

- 验收日期为 2026-12-05。隔离分支为 `release/v0.2.0-20261205`，基线为 `6d36b65422977c71c9432746e0e1e23221e7e147`，切版冻结提交为 `8e0b1772ce4bbb561bb45b3bb5c08c59861a900c`。
- `Cargo.toml`、`Cargo.lock`、[变更记录](../CHANGELOG.md)、[API](API.md)和[标准](标准.md)同步至 `0.2.0`，MSRV 维持 Rust 1.88。应用源码与测试均与基线一致。前序证据见[上一轮验收记录](goal-acceptance-2026-12-04.md)。
- `cargo update -p pin-project-lite --precise 0.2.19 --offline` 退出 0。锁文件只变更 `natsx` 自身版本以及 `pin-project-lite` 的版本和校验和。crates.io 稀疏索引标记 `0.2.17` 已撤回，`0.2.19` 未撤回。
- 打包使用 `include` 明确纳入 `docs/API.md` 和 `docs/标准.md`。保留 README、CHANGELOG、许可证、示例、基准和测试。与 `postgresx`、`clickhousex` 一样保留 `tests/**/*`，以便使用包内测试验证公开契约。

## RUSTSEC-2026-0620 复查

2026-12-05 查询 [async-nats](https://index.crates.io/as/yn/async-nats) 和 [nkeys](https://index.crates.io/nk/ey/nkeys) 的 crates.io 稀疏索引。本地 `cargo tree --locked --offline --invert curve25519-dalek` 退出 0，确认依赖链为 `async-nats 0.50.0` → `nkeys 0.4.5` → `ed25519-dalek 2.2.0` → `curve25519-dalek 4.1.3`。

索引中 `async-nats 0.50.0` 声明 Rust 1.88.0，`0.51.0`、`0.52.0` 和最新的 `0.53.0` 声明 Rust 1.89.0。这四版都依赖 `nkeys ^0.4`。已发布的 `nkeys 0.5.0`、`0.6.0` 均依赖 `ed25519-dalek ^3.0.0`。截至复查当日，索引未发现已迁移至 `nkeys >= 0.5` 且兼容 Rust 1.88 的 `async-nats` 发布版。

[安全公告](https://rustsec.org/advisories/RUSTSEC-2026-0620.html) 将影响范围限定于 AVX-512 后端。现有稳定工具链不编译锁定版本的该后端。`deny.toml` 的书面例外仅覆盖当前 stable 构建路径。持续跟踪上游，并于 2026-12-31 前复查。上游发布迁移到 `nkeys >= 0.5` 或移除该依赖的版本时，重新核对完整依赖链、MSRV 和实际构建。

## 2026-12-03 新增范围 AIDD 人工复核提案清单

以下用例由 AI 提出，待 Owner 逐条人工复核和授权。C6 检查复核表存在，C7 检查用例数量和复核栏非空，C8 检查三类测试离线且无 `#[ignore]`。已有门禁结果仅覆盖既有表和用例。A 类验证适配器的线协议与类型边界。B 类验证真实 JetStream 服务端的状态变化。

### A 类：离线适配器契约

拟加入 `tests/aidd_boundary.rs`。用例严格满足 C8，只使用进程内回环 TCP mock，监听 `127.0.0.1:0`。用例无 `#[ignore]`，无外部 `nats-server` 依赖。

[JetStream 批量发布实现](../src/jetstream/operations.rs)先逐条等待发送调用取得 ack future。全部发送成功后，再按原顺序等待这些 future。两个阶段均在首个错误处返回。回环端点可等到全部发布到达后再回 ack。

| 候选 | 设置与断言 |
| --- | --- |
| A1 · Core 批量 `max_payload` 与独立 `flush` | 回环端点用 INFO 声明 `max_payload`。发送三条合法 subject 消息，仅第二条超限。断言批量调用返回拒绝错误，再用独立的后续 `flush` 建立观察屏障，确认第一条只到达一次，第二、第三条均未到达。另以合法载荷触发批量末尾的 `flush` 超时，核对返回错误和屏障前已观察到的发布。 |
| A2 · JetStream 批量发送与 ack 失败 | 发送阶段令第二条发送调用返回客户端错误。不给第一条回 ack，断言立即返回发送错误（`kind_name() == "backend"`），第三条未发送，也未进入 ack 阶段。ack 阶段让三条合法发布均到达回环端点，第一条回成功 ack，第二条分别回服务端错误或保持无响应，第三条保持无响应。断言第二条出错后立即返回，无需等待第三条 ack 或其超时。服务端错误对应 `kind_name() == "backend"`，适配器的等待截止时间先到对应 `kind_name() == "timeout"`。断言范围限于线协议、错误归类和返回时机。 |
| A3 · `purge_stream_prefix` 请求 | 回环端点先回复 stream 查询，再检查 purge 请求 JSON。分别使用 `orders.*.created`、`orders.>` 与零值、正数截点，确认请求保留完整的 `filter` 和 `seq` 字段，含 `"seq": 0`，参数通过适配器的本地校验。 |
| A4 · 序列类型边界 | 回环端点在 `publish_with_sequence` 的 ack 及 stream info 响应中分别构造 `u32::MAX + 1` 和 `u64::MAX`，确认发布返回值及 `StreamInfo` 的 `first_sequence`、`last_sequence` 原样保留，无截断或溢出。 |

### B 类：真连 JetStream 服务端契约

拟加入 `tests/tdd_live_contracts.rs` 或 `tests/live_nats.rs`。两项均依赖真实 JetStream 服务端状态机，归入真连门禁。

| 候选 | 设置与断言 |
| --- | --- |
| B1 · `purge_stream_prefix` 服务端状态 | 依序写入 `orders.eu.created`、`orders.us.cancelled`、`orders.ap.created` 和 `orders.eu.created`。使用 `orders.*.created`，以第三条全局序列为截点，确认只删除匹配且序列小于截点的第一条，不匹配的 subject 和截点及其后的消息均保留。用两条初始状态等价的独立 stream 对照 `orders.>` 与 `seq=0`，分别调用适配器和直接提交相同的 purge JSON，核对删除数和留存消息集合。 |
| B2 · 空 stream、序列间隙与发布 ack | 新建 stream，核对空态的消息数、`first_sequence` 和 `last_sequence`。跨两个 subject 发布三条，逐次对照 `publish_with_sequence` 的 ack 和服务端序列。清除中间消息，确认序列 1 和 3 保留且间隙仍在。再发布一条，核对 ack 与 `last_sequence` 均为 4，`first_sequence` 仍为 1，消息数为 3。 |

## 门禁实测

默认工具链为 Rust 1.99.0，公开面提取使用 nightly。离线 Cargo 门禁和两项公开面核对设置 `CARGO_NET_OFFLINE=true`。真连测试从 `$WORKSPACE/.config/natsx.env` 加载凭据。命令从隔离树执行，公开面核对用 `--target-dir "$PWD/target/public"` 隔离产物。

| 检查命令 | 冻结提交结果 |
| --- | --- |
| `cargo fmt --all -- --check` | 退出 0 |
| `cargo clippy --all-targets --all-features --locked -- -D warnings` | 退出 0 |
| `cargo +1.88.0 clippy --all-targets --all-features --locked -- -D warnings` | 退出 0 |
| `cargo +1.88.0 check --all-targets --all-features --locked` | 退出 0 |
| `cargo test --all-targets --locked` | 退出 0，106 通过、0 失败、15 忽略，含 `tdd_contracts` 12 通过 |
| `cargo test --doc --locked` | 退出 0，2 通过 |
| `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked` | 退出 0 |
| `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --document-private-items --locked` | 退出 0 |
| `cargo package --no-verify --locked` | 退出 0，41 个文件，`pin-project-lite` yanked 告警 0 条 |
| `cargo package --list --locked` | 退出 0，`docs/` 仅包含 API 和标准，`tests/` 保留 10 个文件 |
| `cargo deny check` | 退出 0，四项策略检查通过，`pin-project-lite` yanked 告警 0 条。另有 6 条重复依赖版本、2 条未匹配许可证告警 |
| `cargo deny --locked --offline check` | 退出 0，用本地公告库和依赖缓存复现 |
| `cargo bench --bench hot_path --locked -- --quick` | 退出 0，快速模式 1,000 次，单次 2.689 µs，用于冒烟 |
| `cargo test --test tdd_live_contracts --locked -- --ignored --test-threads=1` | 退出 0，3/3 通过 |
| `cargo test --test live_nats --locked -- --ignored --test-threads=1` | 退出 0，11/11 通过 |
| `cargo test --test e2e_nats --locked -- --include-ignored --test-threads=1` | 退出 0，2/2 通过，含 1 条真连旅程和 1 条离线失败路径 |
| `node "$WORKSPACE/scripts/verify-e2e-coverage.mjs" natsx --crate-dir "$PWD" --target-dir "$PWD/target/public" --no-coverage` | 退出 0，公开条目 228/228 |
| `node "$WORKSPACE/scripts/verify-e2e-coverage.mjs" natsx --crate-dir "$PWD" --target-dir "$PWD/target/public" --json` | 退出 0，公开条目 228/228，公开函数命中 112/112 |
| `node "$WORKSPACE/scripts/check-compliance-score.mjs" --crate natsx --crate-dir "natsx=$PWD"` | 退出 0，C1–C8 全部通过，C2 契约登记覆盖 15/15。静态总分 72/100，blocking 失败 0 项，可发布状态为未证实 |

## 最终 HEAD 复测与验收边界

本记录继承切版冻结提交。前序 `step1-log.txt` 和 `step1-coverage.json` 保留各自对应的提交。本轮 `step1b-log.txt` 记录最终 HEAD 的完整 SHA、复测命令和退出码。元仓的 Documentation Harness 不覆盖实现仓隔离树，本文另行核对 UTF-8、LF、相对链接和证据读数。

| 最终 HEAD 复测命令 | 结果 |
| --- | --- |
| `cargo fmt --all -- --check` | 退出 0 |
| `cargo clippy --all-targets --all-features --locked --offline -- -D warnings` | 退出 0 |
| `cargo package --locked --offline` | 退出 0，打包 41 个文件，解包后编译通过 |
| `cargo package --list --locked` | 退出 0，含 41 个文件，未打包验收过程文档 |
| `cargo deny check` | 退出 0 |
| `node "$WORKSPACE/scripts/check-compliance-score.mjs" --crate natsx --crate-dir "natsx=$PWD"` | 退出 0 |

本验收记录覆盖事项 #41 第 1 步，不构成整仓 GO、生产发布授权、package stable 判定、`cargo publish` 授权或合入权。本轮不向 crates.io 发布。新版 scoped `INTERNAL_PRODUCTION_RELEASED` 须由元仓授权记录与 Owner 签署独立落盘。AIDD 新提案仍待 Owner 人工复核，跨家族二审和元仓同步由后续步骤执行。
