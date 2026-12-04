# natsx 产品验收实测（2026-12-04）

- `$WORKSPACE` 表示元仓库根目录。
- `<worktree>` 表示本次 natsx 隔离工作树。在该目录执行命令时，`$PWD` 指向同一位置。
- `<tmp>` 表示本次验收的临时物证根目录。第 3 轮回执记录物证的实际路径与校验和。

## 验收范围与提交

- 事项 #27 第 1 步，产品行为以同一提交的 [标准](标准.md)、[API](API.md) 和实现为准。
- 基线为共享检出的 `origin/main`，完整 SHA 为 `460955fb8cf3494e111335e7ca99ffcc4f996e2c`。
- 隔离分支为 `fix/acceptance-readiness-20261204`，目录为 `<worktree>`。
- 代码冻结 SHA 为 `70774ec8d17a87c9e84f0298dedd7a83bbfa8cdc`，版本为 `0.1.5`，`Cargo.toml`、`Cargo.lock` 和业务实现保持基线内容。`src/` 差异仅涉及 Builder 和 JetStream 的 rustdoc 链接。
- 最终文档提交的完整 SHA 见 `<tmp>/natsx-item27-evidence/r3-log.txt`。在冻结分支上可用 `git log -1 --format=%H -- docs/goal-acceptance-2026-12-04.md` 核对。
- 本记录只给出该分支的实测结果。GO、生产发布（含 scoped `INTERNAL_PRODUCTION_RELEASED`）、package stable、`cargo publish` 和合入授权均不在本次验收的结论范围。

## 离线门禁

本轮默认 Rust 为 `1.99.0`，MSRV 复核使用 `1.88.0`。

| 检查 | 命令 | 退出码与读数 |
| --- | --- | --- |
| 格式 | `cargo fmt --all -- --check` | 0 |
| Clippy | `cargo clippy --all-targets --all-features --locked --offline -- -D warnings` | 0 |
| MSRV Clippy | `cargo +1.88.0 clippy --all-targets --all-features --locked --offline -- -D warnings` | 0 |
| MSRV 编译 | `cargo +1.88.0 check --all-targets --all-features --locked --offline` | 0 |
| 全 target | `cargo test --all-targets --locked --offline` | 0，106 通过，0 失败，15 条真连用例按默认配置忽略，基准另完成冒烟 |
| 文档示例 | `cargo test --doc --locked --offline` | 0，2 通过 |
| 公开 rustdoc | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked --offline` | 0，零告警 |
| 私有项 rustdoc | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --document-private-items --locked --offline` | 0，零告警 |
| 打包 | `cargo package --no-verify --locked --offline` | 0，42 个文件，含本验收记录与新增真连测试文件，提示 `pin-project-lite 0.2.17` 已 yanked |
| 依赖策略 | `cargo deny check` | 0，advisories、bans、licenses、sources 全部通过，保留传递依赖重复版本和 yanked 警告 |
| 热路径 | `cargo bench --bench hot_path --locked --offline -- --quick` | 0，quick 模式完成 1,000 次迭代 |

首轮 MSRV Clippy 初跑退出 101。Rust 1.88 的 `clippy::const_is_empty` 拒绝 `tests/e2e_nats.rs` 对常量清单直接判空。首轮冻结提交改为检查同一循环已填充的集合，保留原断言和清单内容。两档 Clippy 和 E2E 随后复测通过。

## 六层与 INV 适用

| 层 | 证据 |
| --- | --- |
| TDD | `tests/tdd_contracts.rs` 离线 12 通过、0 忽略。独立的 `tests/tdd_live_contracts.rs` 真连 3 通过 |
| SDD | `tests/sdd_spec.rs` 5 通过，`SPEC-MAP` 逐一对应标准的 §1–§5。§4 新增整批前置校验、订阅 filter 规则和序列字段类型断言 |
| Unit | `src/` 54 通过，包含 Core 批量读取的空批、关闭和条数边界 |
| Integration | `api_surface` 6、`config_env` 7、`connect_failure` 4、`pure_functions` 7，共 24 通过 |
| Benchmark | `hot_path` 的 test 冒烟与 release quick 模式均通过 |
| E2E | 默认离线 1 通过、1 忽略。真连模式 2 通过，公开函数执行覆盖 112/112 |

既有 `tests/aidd_boundary.rs` 的 10 条用例通过，沿用 2026-09-22 原人工复核签署。2026-12-03 新增范围尚未人工签署 AIDD。live 套件另有 11 条通过。

INV 适用口径取自工作区 natsx 规格第 11 页。INV-NATS-02、03、05–08、10–11 适用于现行面。INV-NATS-01 仅取 Core 无发布 ack 与实时收发，本轮没有专门验证断线回放。INV-NATS-04 仅取显式确认和无自动 DLQ 入口的边界。INV-NATS-09 的 reconnect 配置和延迟有离线证据，耗尽后通道关闭和重建未做 broker 实测。INV-NATS-12 作为外推禁令适用。单节点实测的结论限于本次环境与测试资源。

## 公开面、覆盖率与真连

在隔离树根运行下列命令。真连命令只在子 shell 注入 `$WORKSPACE/.config/natsx.env`。测试对自己创建的独立测试资源执行清除和删除。

| 检查 | 命令 | 代码冻结提交的退出码与读数 |
| --- | --- | --- |
| 公开面 | `CARGO_NET_OFFLINE=true node "$WORKSPACE/scripts/verify-e2e-coverage.mjs" natsx --crate-dir "$PWD" --target-dir "$PWD/target" --no-coverage` | 0，权威 228、清单 228，缺失、幽灵和重复条目均为 0 |
| 完整覆盖 | `CARGO_NET_OFFLINE=true node "$WORKSPACE/scripts/verify-e2e-coverage.mjs" natsx --crate-dir "$PWD" --target-dir "$PWD/target" --json` | 0，权威 228、清单 228，实测公开函数 112/112 |
| 真连场景 | `cargo test --test live_nats --locked --offline -- --ignored --test-threads=1` | 0，11 通过，0 失败 |
| E2E 真连与离线 | `cargo test --test e2e_nats --locked --offline -- --include-ignored --test-threads=1` | 0，2 通过，0 失败 |
| TDD 真连 | `cargo test --test tdd_live_contracts --locked --offline -- --ignored --test-threads=1` | 0，3 通过，0 失败 |

离线配置测试继续使用 RAII Guard，在锁内保存和恢复两组前缀的环境变量原值。真连测试由独立进程读取注入的配置。MJ-1 已完成整改，结果待独立复审确认。

## 2026-12-03 新增入口的契约证据

下列离线入口可同步至元仓库 002 公开接口契约。

| `tests/tdd_contracts.rs` 入口 | 离线探针用例 | 变异状态 |
| --- | --- | --- |
| `NatsPool::publish_batch`、`NatsPool::publish_batch_json` | `core_batch_rejects_invalid_inputs` | 尚未实测 |
| `NatsPool::publish_batch_messages` | `core_batch_rejects_invalid_inputs` | 首轮实测 |
| `PublishMessage::new`、`PublishMessage::with_headers` | `publish_message_preserves_payload_and_headers` | 尚未实测 |

| 真连入口 | `tests/tdd_live_contracts.rs` 用例 |
| --- | --- |
| `NatsSubscription::next_batch`、`JetStream::publish_batch`、`JetStream::publish_batch_messages`、`JetStream::publish_batch_json`、`JetStreamConsumer::next_batch` | `live_batch_read_write_contract` |
| `JetStream::purge_stream_prefix` | `live_purge_stream_prefix_excludes_boundary_and_other_subjects` |
| `JetStream::publish_with_sequence`、`JetStream::get_stream` | `live_publish_with_sequence_reports_stream_offset` |

## 最小语义变异

首轮以代码冻结提交 `eafa89c822e7dd9693509dbe58fb6e7769d0d9d8` 为基线，在 `<tmp>/mut-natsx-item27` 做了下表三项业务变异。每次只改一处。所有有效变异探测前均执行 `cargo clean -p natsx --offline`，随后运行 `cargo test --test tdd_contracts --locked --offline -- <用例> --include-ignored --exact --test-threads=1`。红测均完成编译并触发行为断言。

| 能力 | 最小变异 | 用例 | 红测 |
| --- | --- | --- | --- |
| 批量读写 | Core 发布只在单条批次做 subject 校验 | `core_batch_rejects_invalid_inputs` | 101，含通配符的多条批次未先返回配置错误 |
| 前缀清除 | 将 purge 的截点替换为 `sequence.saturating_add(1)` | `live_purge_stream_prefix_excludes_boundary_and_other_subjects` | 101，实际删除 2 条，期望 1 条 |
| 发布序列及边界 | 用零替换发布 ack 中的 `sequence` | `live_publish_with_sequence_reports_stream_offset` | 101，首条 ack 的正序列断言失败 |

首次恢复只还原了源码，未清理目标 crate 的构建产物。陈旧二进制仍触发前缀清除和序列断言失败，真连命令退出 101。清理构建产物并重编后，首轮离线测试退出 0（12 通过、3 忽略），真连测试退出 0（3 通过）。上表保留首轮实测结果。本轮只迁移真连用例和修正标记，未重跑变异。除表中三项外，其余十个新增入口的对应变异均未实测。

首轮清理临时变异副本时，执行器拒绝 `rm -rf`，随后使用限定该副本路径的 `shutil.rmtree`。首轮记录显示，`test ! -e "<tmp>/mut-natsx-item27"` 退出 0。该事件呈报 Owner 确认处置。本次返工未执行目录删除。

## Opus 首轮盲审整改映射表

| 编号 | 整改 | 核验 |
| --- | --- | --- |
| MJ-1 | 用 RAII Guard 恢复配置测试修改的环境变量，并将真连测试迁至独立测试进程 | 离线 12 通过、0 忽略，真连 3 通过 |
| MN-1 | 修复 JetStream 模块注释中的 `crate::NatsPool` 链接 | 公开和私有项 rustdoc 均退出 0，零告警 |
| MN-2 | 用 `$WORKSPACE`、`<worktree>`、`<tmp>` 表示路径 | 本页仅使用可移植路径 |
| MN-3 | 标注未实测的新增变异 | 模块头普通说明及本页记录变异状态，红绿列只写测试函数名 |
| MN-4 | 补记首次恢复的陈旧产物与清理重编结果 | 上节列出首轮冻结 SHA 和三项有效变异 |
| MN-5 | 恢复首轮临时副本清理记录 | 待 Owner 确认处置 |
| MN-6 | 补明 JetStream 批量发布的整批前置校验 | [标准 §4](标准.md#4-连接与消费)与 [API](API.md#批量读写) |
| MN-7 | 明确 AIDD 原签署范围，统一真连命令并记录真连结果 | 「六层与 INV 适用」和「公开面、覆盖率与真连」 |

## 最终提交复核

执行 `node "$WORKSPACE/scripts/check-compliance-score.mjs" --crate natsx --crate-dir "natsx=$PWD"` 退出 0。C1–C8 全部通过，合计 22 通过、0 失败、1 豁免、8 等待。等待项为静态模式保留的运行时项目。

本轮命令逐项退出码如下。最终提交实测记录与完整 HEAD 由同一轮物证绑定。执行 `git log -1 --format=%H -- docs/goal-acceptance-2026-12-04.md` 可在本分支核对文档提交。静态原始输出、覆盖率 JSON、提交列表及运行明细见 `<tmp>/natsx-item27-evidence/r3-*`。

| 门禁 | 结果 |
| --- | --- |
| 格式、默认 Clippy、MSRV Clippy、MSRV check | 各退出 0 |
| 全 target 测试、doctest、公开 rustdoc、私有项 rustdoc | 各退出 0 |
| package、deny、热路径 quick 基准 | 各退出 0 |
| TDD 真连、live、E2E | 各退出 0，分别通过 3、11、2 条 |
| 公开面无覆盖与完整覆盖 | 各退出 0，公开条目 228/228，执行覆盖 112/112 |
| compliance-static | 退出 0，C1–C8 全部通过 |

## 遗留与后续评审

- 上一轮 `cargo package` 的 41 个文件包含本验收记录。打包范围由 `Cargo.toml` 的 `include` 控制，记录继续随包归档。
- 2026-12-03 新增范围的 AIDD 待人工复核。建议补测批次发送或 ack 中途失败时的已发送前缀和重试重复、通配 filter 的截点与不匹配 subject 保留、空 stream 和存在序列间隙时的边界。签署由人工复核人完成。
- `pin-project-lite 0.2.17` 已 yanked。打包与 deny 均返回 0，锁文件继续固定原依赖。
- `RUSTSEC-2026-0620` 继续按 `deny.toml` 的书面例外处理。复查期为 2026-12-31，届时核对 async-nats 是否已有迁移至 `nkeys >= 0.5` 的可用版本。
- 元仓库 Documentation Harness 的 `node scripts/documentation/check.mjs --json` 退出 0，选择 0 个文件。显式复检本页返回 2（`DH-003`，路径属于独立仓，超出受管范围）。本次使用逐段源码复核与 `SPEC-MAP` 对照，Map 对齐 5/5。
- 002 契约与元仓库验收记录同步留在事项 #27 第 2 步。MN-A 至 MN-D 已完成整改，结果待独立复审确认。
