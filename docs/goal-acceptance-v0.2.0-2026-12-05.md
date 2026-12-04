# natsx v0.2.0 验收记录

## 验收对象

- 验收日期为 2026-12-05。隔离分支为 `release/v0.2.0-20261205`，基线为 `6d36b65422977c71c9432746e0e1e23221e7e147`，切版冻结提交为 `8e0b1772ce4bbb561bb45b3bb5c08c59861a900c`。
- `Cargo.toml`、`Cargo.lock`、[变更记录](../CHANGELOG.md)、[API](API.md)和[标准](标准.md)同步至 `0.2.0`，MSRV 维持 Rust 1.88。应用源码与测试均与基线一致。前序证据见[上一轮验收记录](goal-acceptance-2026-12-04.md)。
- `cargo update -p pin-project-lite --precise 0.2.19 --offline` 退出 0。锁文件只变更 `natsx` 自身版本以及 `pin-project-lite` 的版本和校验和。crates.io 稀疏索引标记 `0.2.17` 已撤回，`0.2.19` 未撤回。
- 打包使用 `include` 明确纳入 `docs/API.md` 和 `docs/标准.md`。保留 README、CHANGELOG、许可证、示例、基准和测试。与 `postgresx`、`clickhousex` 一样保留 `tests/**/*`，以便使用包内测试验证公开契约。

## RUSTSEC-2026-0620 复查

2026-12-05 查询 [async-nats](https://index.crates.io/as/yn/async-nats) 和 [nkeys](https://index.crates.io/nk/ey/nkeys) 的 crates.io 稀疏索引。本地 `cargo tree --locked --offline --invert curve25519-dalek` 退出 0，确认依赖链为 `async-nats 0.50.0` → `nkeys 0.4.5` → `ed25519-dalek 2.2.0` → `curve25519-dalek 4.1.3`。

索引中 `async-nats 0.50.0` 声明 Rust 1.88.0，`0.51.0`、`0.52.0` 和最新的 `0.53.0` 声明 Rust 1.89.0。这四版都依赖 `nkeys ^0.4`。已发布的 `nkeys 0.5.0`、`0.6.0` 均依赖 `ed25519-dalek ^3.0.0`。截至复查当日，索引未发现已迁移至 `nkeys >= 0.5` 且兼容 Rust 1.88 的 `async-nats` 发布版。

[安全公告](https://rustsec.org/advisories/RUSTSEC-2026-0620.html) 将影响范围限定于 AVX-512 后端。现有稳定工具链不编译锁定版本的该后端。继续按 `deny.toml` 的书面例外处理。复查期限为 2026-12-31。上游发布迁移到 `nkeys >= 0.5` 或移除该依赖的版本时，重新核对完整依赖链、MSRV 和实际构建。

## 2026-12-03 新增范围 AIDD 人工复核提案清单

以下用例由 AI 提出，待 Owner 逐条核对并决定是否授权落入 `tests/aidd_boundary.rs`。C6 检查复核表存在，C7 检查用例数量和复核栏非空，C8 检查三类测试离线且无 `#[ignore]`。通过这些检查只覆盖既有表和用例。新增用例采用本机回环协议脚本或可用的本地临时 broker，以便断言协议边界并满足离线门禁。

| 候选 | 设置与断言 | 核对依据 |
| --- | --- | --- |
| Core 批量发送在第二条返回错误 | 回环端点在 INFO 中给出固定 `max_payload`。用合法 subject 发送三条不同载荷，仅第二条超出限制。等待端点读到第一条，再用独立的后续 `flush` 建立观察屏障。断言批量调用返回错误，端点收到第一条一次，未收到第二、第三条。单独让最后的 `flush` 超时，确认返回错误时端点仍能看到已收到的发布。 | [API 批量读写](API.md#批量读写)，已发送前缀保留，flush 失败不能证明消息未送达。 |
| JetStream 发送失败与 ack 失败 | 先用三条消息、第二条客户端可判定的过大载荷，断言只观察到第一条发布。再用三条合法载荷，让端点先见到全部发布，第一条返回成功 ack，第二条返回服务端错误 ack，第三条已入库但延迟 ack。断言批量返回错误，第一条和第三条仍可读取，第二条拒绝时未入库。对第二条无响应另做超时断言。 | [标准 §4](标准.md#4-连接与消费)，发送失败与等待 ack 失败有不同的可观察边界。 |
| 通配 filter、正数截点和零截点 | 依序写入 `orders.eu.created`、`orders.us.cancelled`、`orders.ap.created` 和 `orders.eu.created`。以第三条的全局序列为截点，使用 `orders.*.created`，断言仅删除第一条。另用独立 stream 测 `orders.>` 与 `seq=0`，断言适配器将零值按上游协议传递并返回服务端报告的删除数。用等价 stream 直接提交相同的 purge JSON（含 `"seq": 0`）作对照，断言删除数和留存消息集合一致，并验证不匹配 subject 保留。 | [标准 §4](标准.md#4-连接与消费)，正数截点为严格小于。零值由服务端解释，调用方不能拿它当空前缀操作。 |
| 空 stream、序列间隙与 u64 边界 | 新建无历史 stream，断言消息数为 0。首次发布后核对 ack 与服务端 `first_sequence` 和 `last_sequence`。跨两个 subject 写到序列 3，清除序列 2 并保留序列 1 和 3。再次发布后要求 ack 等于 4 且等于服务端 `last_sequence`，并核对保留消息数为 3。再用回环 ack 响应给出 `u32::MAX + 1` 和 `u64::MAX`，断言返回值原样保留。 | [标准 §4](标准.md#4-连接与消费)，空 stream 的边界取服务端读数，消息数与 subject 计数均不能替代全局序列。 |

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
| `node "$WORKSPACE/scripts/verify-e2e-coverage.mjs" natsx --crate-dir "$PWD" --no-coverage` | 退出 0，公开条目 228/228 |
| `node "$WORKSPACE/scripts/verify-e2e-coverage.mjs" natsx --crate-dir "$PWD" --json` | 退出 0，公开条目 228/228，公开函数命中 112/112 |
| `node "$WORKSPACE/scripts/check-compliance-score.mjs" --crate natsx --crate-dir "natsx=$PWD"` | 退出 0，C1–C8 全部通过，C2 契约登记覆盖 15/15。静态总分 72/100，blocking 失败 0 项，可发布状态为未证实 |

## 最终 HEAD 复测与验收边界

本记录单独提交，继承切版冻结提交。送审包的 `step1-log.txt` 记录文档提交的完整 SHA、复测命令和退出码。`step1-coverage.json` 中的 `head_sha` 标识覆盖率对应的提交。验收记录属于仓内证据，包内交付文件由 `cargo package --list --locked` 实测确认。元仓的 Documentation Harness 不覆盖实现仓隔离树，本文另行检查了 UTF-8、LF、相对链接和证据读数。

四组 AIDD 新提案待 Owner 人工复核。历史验收及人工签名保持原样。本记录仅覆盖事项 #41 第 1 步。跨家族盲审、元仓同步及 scoped 签署由后续步骤执行。
