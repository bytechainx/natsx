# natsx 公开 API

**版本 / 角色**：`natsx 0.2.0` · NATS 适配器（Core NATS 发布/订阅 + JetStream 持久消费 + TLS 策略 + 连接池化 + 健康报告）

## 公开消费面

| 入口 | 说明 |
| --- | --- |
| `NatsConfig` / `NatsConfigBuilder` | 配置：`from_env` / `from_toml` / `validate` / `builder`；`SCHEMA_VERSION = 1` |
| `TlsPolicy` / `url_is_loopback` | TLS 策略（`Prefer` / `Require` 等）与 loopback 地址判定 |
| `NatsPool` | `connect` / `connect_from_env` / `new` / `publish` / `publish_json` / `publish_with_headers` / `publish_batch` / `publish_batch_messages` / `publish_batch_json` / `subscribe` / `request` / `ping` / `flush` / `health_check` / `stats` / `close` / `drain`；可克隆 |
| `NatsSubscription` / `NatsMessage` | 订阅流（`next()` / `next_batch()` 或 `Stream`）与消息 |
| `PublishMessage` | 批量发布元素：`subject` / `payload` / `headers` + `new` / `with_headers` |
| `NatsHealth` / `NatsPoolStats` | 结构化健康与统计 |
| `JetStream` | `publish` / `publish_with_sequence` / `publish_json` / `publish_batch` / `publish_batch_messages` / `publish_batch_json` / stream 管理（含 `purge_stream_prefix`）/ `consumer` |
| `JetStreamConsumer` / `JetStreamDelivery` / `JetStreamDeliveryMetadata` | 有限拉取消费与 `ack` / `nak` / `progress` / `term` |
| `JetStreamConsumerConfig` / `PullConsumerConfig` / `StreamConfig` / `StreamInfo` | JetStream 配置与流信息，含 `StreamInfo.first_sequence` / `last_sequence` |
| `NatsError` / `NatsResult` | 统一错误与结果别名 |
| `validation` 纯函数 | `validate_subject` / `validate_publish_subject` / `validate_stream_name` / `validate_consumer_name` / `validate_operation_timeout` |
| `config::ENV_*` 常量 | 环境变量键（前缀 `FOUNDATIONX_NATSX_*`，兼容 `FOUNDATIONX_NATS_*`，前者优先） |

## 最小用法

```rust,no_run
use natsx::{NatsConfig, NatsPool, NatsResult};

# async fn run() -> NatsResult<()> {
let pool = NatsPool::connect(NatsConfig::default()).await?;
let mut subscription = pool.subscribe("demo.subject").await?;
pool.publish("demo.subject", "hello nats").await?;
if let Some(message) = subscription.next().await {
    println!("收到 {} 字节", message.payload.len());
}
println!("rtt = {:?}", pool.ping().await?);
pool.drain(std::time::Duration::from_secs(5)).await?;
# Ok(())
# }
```

## 批量读写

- **Core NATS 写**：`publish_batch(subject, payloads)` 同 subject 批量、`publish_batch_messages(&[PublishMessage])` 混合 subject/headers、`publish_batch_json(subject, &[T])` 批量 JSON；全部发送后**一次** `flush`，发送前一次性校验全部 subject。批量发布**不保证原子性**——中途失败已发消息不回滚。
- **Core NATS 读**：`NatsSubscription::next_batch(max_messages, timeout)` 最多等 `timeout` 取首条，随后排空通道缓冲；返回 `Ok(Some(vec))`（空 vec = 窗口内无消息）、`Ok(None)`（通道关闭）。不保证凑满，短批属正常。
- **JetStream 写**：`publish_batch` / `publish_batch_messages` / `publish_batch_json` 在发出任何元素前检查批次是否为空，并检查整批的 subject 是否为空或全空白。空批或任一 subject 未通过该检查时，JetStream 拒绝整批，且不发送或持久化任何消息。通过检查后，集中发出全部 publish 并等待**每条** ack。批量发布不保证原子性。已持久化的消息不会回滚，未收到 ack 不能证明消息未持久化。
- **JetStream 读**：`JetStreamConsumer::next_batch(timeout, max_messages)` 服务端 fetch 批量拉取，确认由调用方显式执行。

## Stream 序列与前缀清除

- `JetStream::publish_with_sequence(subject, payload)` 等待发布 ack 并返回其中的 stream 全局序列号（`u64`）。
- `JetStream::purge_stream_prefix(stream, filter, sequence)` 返回服务端报告的删除条数（`u64`）。传入正数截点时，仅删除 subject 匹配 filter 且序列严格小于截点的消息。filter 支持合法的订阅通配符。
- `JetStream::get_stream(stream)` 返回的 `StreamInfo.first_sequence` / `last_sequence` 为服务端报告的 `u64` 序列边界。批量读写的错误规则、序列不变量与零截点边界见[标准 §4](标准.md#4-连接与消费)。

## TLS 策略

- loopback（`127.0.0.1` / `localhost` / `::1`）默认 `TlsPolicy::Prefer`：允许明文，服务端要求时才升级 TLS；
- 非 loopback 默认 `TlsPolicy::Require`：`ConnectOptions::require_tls(true)`，握手失败即连接失败；
- 显式 `NatsConfig::tls_policy` 优先，其次 `tls` 布尔开关；
- `validate()` 拒绝「非 loopback + 非 Require」组合（fail-closed）；
- 自定义 CA 经 `add_root_certificates` 注入（不扫平台根）；仅配置 mTLS 证书时使用 `add_client_certificate`（保留系统根证书）。

## 安全约定

- `password` / `token` / `nkey_seed` / `jwt` 不进入 `Debug`（渲染为 `***`），URL 内嵌 userinfo 同样脱敏；
- 敏感字段禁止出现在 TOML，只能经环境变量或 `NatsConfigBuilder` 注入；
- `slow_consumer_timeout` 可选，缺省回退 `operation_timeout`；零值 `validate` 拒绝。
- 生产代码不含 `unwrap` / `expect` / `panic`，错误一律经 `NatsError` 返回。

## 能力边界

本 crate 提供 NATS 客户端适配（Core + JetStream 拉取消费）；**不提供**NATS 服务端、K/V·Object Store 高层封装、请求路由框架或消息总线语义（topic 层级治理由调用方负责）。所有公开类型 `Send + Sync`。
