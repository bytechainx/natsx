# natsx 产品验收实测（2026-12-04）

## 验收范围与提交

- 事项 #27 第 1 步，产品行为以同一提交的 [标准](标准.md)、[API](API.md) 和实现为准。
- 基线为共享检出的 `origin/main`，完整 SHA 为 `460955fb8cf3494e111335e7ca99ffcc4f996e2c`。
- 隔离分支为 `fix/acceptance-readiness-20261204`，目录为 `<worktree>`。
- 代码冻结 SHA 为 `b1174072a417fbbe43997b04aea0dbd2723cc95f`，版本为 `0.1.5`，`Cargo.toml`、`Cargo.lock` 和业务实现保持基线内容。`src/` 差异仅涉及 Builder 和 JetStream 的 rustdoc 链接。
- 最终文档提交的完整 SHA 见 `<tmp>/natsx-item27-evidence/r2-log.txt`。在冻结分支上可用 `git log -1 --format=%H -- docs/goal-acceptance-2026-12-04.md` 核对。
- 本记录只给出该分支的实测结果。GO、生产发布（含 scoped `INTERNAL_PRODUCTION_RELEASED`）、package stable、`cargo publish` 和合入授权均不在本次验收的结论范围。

## 离线门禁

以下读数来自代码冻结提交。默认 Rust 为 `1.99.0`。额外的 MSRV 复核使用 `1.88.0` 和隔离 target。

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
| 打包 | `cargo package --no-verify --locked --offline` | 0，41 个文件，414.1 KiB，压缩后 108.7 KiB，提示 `pin-project-lite 0.2.17` 已 yanked |
| 依赖策略 | `cargo deny check` | 0，advisories、bans、licenses、sources 全部通过，保留传递依赖重复版本和 yanked 警告 |
| 热路径 | `cargo bench --bench hot_path --locked --offline -- --quick` | 0，1,000 次，合计 3.449756 ms，每次 3.449 μs |

## 六层与 INV 适用

| 层 | 证据 |
| --- | --- |
| TDD | `tests/tdd_contracts.rs` 离线 12 通过，另有 3 条真连测试通过。实测变异见下节 |
| SDD | `tests/sdd_spec.rs` 5 通过，`SPEC-MAP` 逐一对应标准的 §1–§5。§4 新增整批前置校验、订阅 filter 规则和序列字段类型断言 |
| Unit | `src/` 54 通过，包含 Core 批量读取的空批、关闭和条数边界 |
| Integration | `api_surface` 6、`config_env` 7、`connect_failure` 4、`pure_functions` 7，共 24 通过 |
| Benchmark | `hot_path` 的 test 冒烟与 release quick 模式均通过 |
| E2E | 默认离线 1 通过、1 忽略。真连模式 2 通过，公开函数执行覆盖 112/112 |

既有 `tests/aidd_boundary.rs` 的 10 条用例通过，沿用 2026-09-22 原人工复核签署。2026-12-03 新增范围尚未人工签署 AIDD。live 套件另有 11 条通过。

INV 适用口径取自工作区 natsx 规格第 11 页。INV-NATS-02、03、05–08、10–11 适用于现行面。INV-NATS-01 仅取 Core 无发布 ack 与实时收发，本轮没有专门验证断线回放。INV-NATS-04 仅取显式确认和无自动 DLQ 入口的边界。INV-NATS-09 的 reconnect 配置和延迟有离线证据，耗尽后通道关闭和重建未做 broker 实测。INV-NATS-12 作为外推禁令适用。单节点实测的结论限于本次环境与测试资源。

## 公开面、覆盖率与真连

在隔离树根运行下列命令。`$PWD` 为隔离树路径，`$WORKSPACE` 为元仓库根。真连命令只在子 shell 注入 `$WORKSPACE/.config/natsx.env`。测试对自己创建的独立测试资源执行清除和删除。

| 检查 | 命令 | 代码冻结提交的退出码与读数 |
| --- | --- | --- |
| 公开面 | `CARGO_NET_OFFLINE=true node "$WORKSPACE/scripts/verify-e2e-coverage.mjs" natsx --crate-dir "$PWD" --target-dir "$PWD/target" --no-coverage` | 0，权威 228、清单 228，缺失、幽灵和重复条目均为 0 |
| 完整覆盖 | `CARGO_NET_OFFLINE=true node "$WORKSPACE/scripts/verify-e2e-coverage.mjs" natsx --crate-dir "$PWD" --target-dir "$PWD/target" --json` | 0，权威 228、清单 228，实测公开函数 112/112 |
| 真连场景 | `cargo test --test live_nats --locked --offline -- --ignored --test-threads=1` | 0，11 通过，0 失败 |
| E2E 真连与离线 | `cargo test --test e2e_nats --locked --offline -- --include-ignored --test-threads=1` | 0，2 通过，0 失败 |
| TDD 真连与离线 | `cargo test --test tdd_contracts --locked --offline -- --include-ignored --test-threads=1` | 0，15 通过，0 失败 |
| TDD 并发复核 | `cargo test --test tdd_contracts --locked --offline -- --include-ignored --test-threads=4` | 0，15 通过，0 失败 |

本次以 RAII Guard 保存并恢复两组前缀的环境变量原值。配置测试持锁直至恢复完成，真连用例持同一把锁读取配置。MJ-1 已闭合，原来的混跑认证失败未再复现。

## 最小语义变异

首轮以代码冻结提交 `eafa89c822e7dd9693509dbe58fb6e7769d0d9d8` 为基线，在 `<tmp>/mut-natsx-item27` 做了下表三项业务变异。每次只改一处。所有有效变异探测前均执行 `cargo clean -p natsx --offline`，随后运行 `cargo test --test tdd_contracts --locked --offline -- <用例> --include-ignored --exact --test-threads=1`。红测均完成编译并触发行为断言。

| 能力 | 最小变异 | 用例 | 红测 |
| --- | --- | --- | --- |
| 批量读写 | Core 发布只在单条批次做 subject 校验 | `core_batch_rejects_invalid_inputs` | 101，含通配符的多条批次未先返回配置错误 |
| 前缀清除 | 将 purge 的截点替换为 `sequence.saturating_add(1)` | `live_purge_stream_prefix_excludes_boundary_and_other_subjects` | 101，实际删除 2 条，期望 1 条 |
| 发布序列及边界 | 用零替换发布 ack 中的 `sequence` | `live_publish_with_sequence_reports_stream_offset` | 101，首条 ack 的正序列断言失败 |

首次恢复只还原了源码，未清理目标 crate 的构建产物。陈旧二进制仍触发前缀清除和序列断言失败，真连命令退出 101。清理构建产物并重编后，首轮离线测试退出 0（12 通过、3 忽略），真连测试退出 0（3 通过）。此次增量只涉及测试、文档及一处 rustdoc 注释，因此沿用上表的首轮业务变异结果。其余 10 条新增 `TDD-PROBE` 标记为未执行实测变异。

## Opus 首轮盲审整改映射表

| 编号 | 整改 | 核验 |
| --- | --- | --- |
| MJ-1 | 用 RAII Guard 恢复配置测试修改的环境变量，并串行化配置测试与真连配置读取 | `tests/tdd_contracts.rs` 单线程与四线程混跑各 15 通过 |
| MN-1 | 修复 JetStream 模块注释中的 `crate::NatsPool` 链接 | 公开和私有项 rustdoc 均退出 0，零告警 |
| MN-2 | 用 `$WORKSPACE`、`<worktree>`、`<tmp>` 表示路径 | 本页仅使用可移植路径 |
| MN-3 | 标注未实测的新增变异 | `tests/tdd_contracts.rs` 中 10 条新增标记带「未执行实测变异」 |
| MN-4 | 补记首次恢复的陈旧产物与清理重编结果 | 上节列出首轮冻结 SHA 和三项有效变异 |
| MN-6 | 补明 JetStream 批量发布的整批前置校验 | [标准 §4](标准.md#4-连接与消费)与 [API](API.md#批量读写) |
| MN-7 | 明确 AIDD 原签署范围，统一真连命令并记录混跑结果 | 「六层与 INV 适用」和「公开面、覆盖率与真连」 |

## 最终提交复核

代码冻结后更新本页。对最终文档提交复跑上述门禁。逐项退出码见 `<tmp>/natsx-item27-evidence/r2-final-*.rc`，覆盖率报告及最终 HEAD 见同目录的 `r2-coverage.json` 与 `r2-log.txt`。

## 遗留与后续评审

- 2026-12-03 新增范围的 AIDD 待人工复核。建议补测批次发送或 ack 中途失败时的已发送前缀和重试重复、通配 filter 的截点与不匹配 subject 保留、空 stream 和存在序列间隙时的边界。签署由人工复核人完成。
- `pin-project-lite 0.2.17` 已 yanked。打包与 deny 均返回 0，锁文件继续固定原依赖。
- `RUSTSEC-2026-0620` 继续按 `deny.toml` 的书面例外处理。复查期为 2026-12-31，届时核对 async-nats 是否已有迁移至 `nkeys >= 0.5` 的可用版本。
- 元仓库 Documentation Harness 的 `node scripts/documentation/check.mjs --json` 退出 0，选择 0 个文件。用三个隔离树 Markdown 路径显式复检返回 2（`DH-003`，路径属于独立仓，超出受管范围）。本次使用逐段源码复核与 `SPEC-MAP` 对照，Map 对齐 5/5。
- 002 契约与元仓库验收记录同步留在事项 #27 第 2 步。事项 #27 第 1 步仍待 Opus 二审。
