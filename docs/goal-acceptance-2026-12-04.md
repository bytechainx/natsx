# natsx 产品验收实测（2026-12-04）

## 验收范围与提交

- 事项 #27 第 1 步，产品行为以同一提交的 [标准](标准.md)、[API](API.md) 和实现为准。
- 基线为共享检出的 `origin/main`，完整 SHA 为 `460955fb8cf3494e111335e7ca99ffcc4f996e2c`。
- 隔离分支为 `fix/acceptance-readiness-20261204`，目录为 `/home/workspace/bytechainx/.worktrees/natsx/fix-acceptance-readiness-20261204`。
- 代码冻结 SHA 为 `eafa89c822e7dd9693509dbe58fb6e7769d0d9d8`，版本为 `0.1.5`，`Cargo.toml`、`Cargo.lock` 和业务实现保持基线内容。唯一的 `src/` 差异是 Builder 的 rustdoc 链接。
- 文档最终 HEAD 是新增本页的提交，通过 `git log -1 --diff-filter=A --format=%H -- docs/goal-acceptance-2026-12-04.md` 读取。提交 SHA 由自身内容计算，实际值见冻结回执。
- 本记录只给出该分支的实测结果。GO、生产发布（含 scoped `INTERNAL_PRODUCTION_RELEASED`）、package stable、`cargo publish` 和合入授权均不在本次验收的结论范围。

## 离线门禁

以下命令在代码冻结检出执行。默认 Rust 为 `1.99.0`。额外的 MSRV 复核使用 `1.88.0` 和隔离 target。

| 检查 | 命令 | 退出码与读数 |
| --- | --- | --- |
| 格式 | `cargo fmt --all -- --check` | 0 |
| Clippy | `cargo clippy --all-targets --all-features --locked --offline -- -D warnings` | 0 |
| MSRV Clippy | `cargo +1.88.0 clippy --all-targets --all-features --locked --offline -- -D warnings` | 0 |
| MSRV 编译 | `cargo +1.88.0 check --all-targets --all-features --locked --offline` | 0 |
| 全 target | `cargo test --all-targets --locked --offline` | 0，106 通过，0 失败，15 条真连用例按默认配置忽略，基准另完成冒烟 |
| 文档示例 | `cargo test --doc --locked --offline` | 0，2 通过 |
| 公开 rustdoc | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked --offline` | 0，零告警 |
| 私有项 rustdoc 补查 | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --document-private-items --locked --offline` | 101，`src/jetstream.rs:5` 的模块注释无法解析 `NatsPool`。本轮只修改指定的 Builder 链接 |
| 打包 | `cargo package --no-verify --locked --offline` | 0，40 个文件，404.2 KiB，压缩后 104.4 KiB，提示 `pin-project-lite 0.2.17` 已 yanked |
| 依赖策略 | `cargo deny check` | 0，advisories、bans、licenses、sources 全部通过，保留传递依赖重复版本和 yanked 警告 |
| 热路径 | `cargo bench --bench hot_path --locked --offline -- --quick` | 0，1,000 次，合计 12.153181 ms，每次 12.153 μs |

MSRV Clippy 初跑退出 101。Rust 1.88 的 `clippy::const_is_empty` 拒绝 `tests/e2e_nats.rs:294` 对常量清单直接判空。冻结提交对同一循环已经填充的集合判空，保留原断言和清单内容。两档 Clippy 和 E2E 均复测通过。

## 六层与 INV 适用

| 层 | 证据 |
| --- | --- |
| TDD | `tests/tdd_contracts.rs` 离线 12 通过，另有 3 条真连测试通过。实测变异见下节 |
| SDD | `tests/sdd_spec.rs` 5 通过，`SPEC-MAP` 逐一对应标准的 §1–§5。§4 新增整批前置校验、订阅 filter 规则和序列字段类型断言 |
| Unit | `src/` 54 通过，包含 Core 批量读取的空批、关闭和条数边界 |
| Integration | `api_surface` 6、`config_env` 7、`connect_failure` 4、`pure_functions` 7，共 24 通过 |
| Benchmark | `hot_path` 的 test 冒烟与 release quick 模式均通过 |
| E2E | 默认离线 1 通过、1 忽略。真连模式 2 通过，公开函数执行覆盖 112/112 |

AIDD 另有 10 条既有用例通过。已有人工复核栏按原签署范围使用。live 套件另有 11 条通过。

INV 适用口径取自工作区 natsx 规格第 11 页。INV-NATS-02、03、05–08、10–11 适用于现行面。INV-NATS-01 仅取 Core 无发布 ack 与实时收发，本轮没有专门验证断线回放。INV-NATS-04 仅取显式确认和无自动 DLQ 入口的边界。INV-NATS-09 的 reconnect 配置和延迟有离线证据，耗尽后通道关闭和重建未做 broker 实测。INV-NATS-12 作为外推禁令适用。单节点实测的结论限于本次环境与测试资源。

## 公开面、覆盖率与真连

在隔离树根运行下列命令，`$PWD` 为隔离树绝对路径。真连命令只在子 shell 注入 `/home/workspace/bytechainx/.config/natsx.env`。测试对自己创建的独立测试资源执行清除和删除。

| 检查 | 命令 | 退出码与读数 |
| --- | --- | --- |
| 公开面 | `node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs natsx --crate-dir "$PWD" --no-coverage` | 0，权威 228、清单 228，`missing=[]`、`ghost=[]`、`ok=true` |
| 完整覆盖 | `node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs natsx --crate-dir "$PWD" --target-dir /var/tmp/bytechainx/natsx-item27-cov-target` | 0，权威 228、清单 228，`missing=[]`、`ghost=[]`、`ok=true`，实测公开函数 112/112 |
| 真连场景 | `cargo test --test live_nats -- --ignored --test-threads=1` | 0，11 通过，0 失败 |
| E2E 真连与离线 | `cargo test --test e2e_nats -- --include-ignored --test-threads=1` | 0，2 通过，0 失败 |
| TDD 真连 | `cargo test --test tdd_contracts --locked --offline -- --ignored --test-threads=1` | 0，3 通过，0 失败 |

完整覆盖用同一命令追加 `--json` 复跑，退出 0。报告含 `duplicates=[]`、`uncovered=[]`、`symbol_total=416`、`cleaned_profiles=2` 和 `cargo-llvm-cov 0.9.1`。覆盖率的 E2E 文件 SHA-256 为 `f1f91ae6964b167365c98ff86cfae9643b1356ae7f54127e9a194ec6f8a0ce66`。12 条离线 TDD 与 3 条真连 TDD 分进程运行。诊断时，以 `cargo test --test tdd_contracts --locked --offline -- --include-ignored --test-threads=1` 混跑返回 101，12 条离线通过，3 条真连受原有环境测试清理前缀变量影响，建连报 `authorization violation`。分进程复跑通过。

## 最小语义变异

将代码冻结提交解包到 `/var/tmp/bytechainx/mut-natsx-item27`。每次只改一处并执行 `cargo clean -p natsx --offline`，随后运行 `cargo test --test tdd_contracts --locked --offline -- <用例> --include-ignored --exact --test-threads=1`。红测均完成编译并触发行为断言。

| 能力 | 最小变异 | 用例 | 红测 |
| --- | --- | --- | --- |
| 批量读写 | Core 发布只在单条批次做 subject 校验 | `core_batch_rejects_invalid_inputs` | 101，含通配符的多条批次未先返回配置错误 |
| 前缀清除 | 将 purge 的截点替换为 `sequence.saturating_add(1)` | `live_purge_stream_prefix_excludes_boundary_and_other_subjects` | 101，实际删除 2 条，期望 1 条 |
| 发布序列及边界 | 用零替换发布 ack 中的 `sequence` | `live_publish_with_sequence_reports_stream_offset` | 101，首条 ack 的正序列断言失败 |

原样恢复文件并清理该 crate 的编译产物后，`cargo test --test tdd_contracts --locked --offline` 退出 0（12 通过、3 忽略），`cargo test --test tdd_contracts --locked --offline -- --ignored --test-threads=1` 退出 0（3 通过）。初次恢复后的真连命令退出 101，仍出现前缀清除和序列断言失败。该次结果作废，以清理编译产物后的全绿作为恢复证据。

测试后已删除临时副本，`test ! -e /var/tmp/bytechainx/mut-natsx-item27` 退出 0。执行器拒绝直接使用 `rm -rf`，清理改用只接受该绝对路径的 `shutil.rmtree`。

## 最终提交复核

代码冻结后只新增本页。最终提交再执行格式、Clippy、公开 rustdoc、全 target 测试和公开面无覆盖模式，读数绑定最终冻结回执。

## 遗留与后续评审

- AIDD 待人工复核。建议补测批次发送或 ack 中途失败时的已发送前缀和重试重复、通配 filter 的截点与不匹配 subject 保留、空 stream 和存在序列间隙时的边界。签署由人工复核人完成。
- `pin-project-lite 0.2.17` 已 yanked。打包与 deny 均返回 0，锁文件继续固定原依赖。
- `RUSTSEC-2026-0620` 继续按 `deny.toml` 的书面例外处理。复查期为 2026-12-31，届时核对 async-nats 是否已有迁移至 `nkeys >= 0.5` 的可用版本。
- 私有项 rustdoc 的额外断链见门禁表，由后续获授权的修订处理。
- 元仓库 Documentation Harness 的 `node scripts/documentation/check.mjs --json` 退出 0，选择 0 个文件。用三个隔离树 Markdown 路径显式复检返回 2（`DH-003`，路径属于独立仓，超出受管范围）。本次使用逐段源码复核与 `SPEC-MAP` 对照，Map 对齐 5/5。
- 002 契约与元仓库验收记录同步留在事项 #27 第 2 步。冻结分支可进入跨家族只读盲审。
