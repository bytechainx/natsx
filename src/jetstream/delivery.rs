//! `JetStream` 投递：稳定元数据与显式确认面（`ack` / `nak` / `progress` / `term`）。
//!
//! [`JetStreamDelivery`] 由底层投递消息转换而来，每个终结动作都受调用侧
//! `command_timeout` 约束；`term` **不是** DLQ，只终止重投。

use std::time::Duration;

use bytes::Bytes;

use super::run_bounded_command;
use crate::error::{NatsError, NatsResult};

/// 一次 `JetStream` 投递的稳定元数据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JetStreamDeliveryMetadata {
    /// stream 名。
    pub stream: String,
    /// consumer 名。
    pub consumer: String,
    /// stream 内序号；重投时保持不变。
    pub stream_sequence: u64,
    /// consumer 投递序号。
    pub consumer_sequence: u64,
    /// 当前消息已投递次数。
    pub delivery_attempts: u64,
    /// 服务端报告的待投递数。
    pub pending: u64,
    /// 服务端记录的消息发布时间（Unix 纳秒）；超出 `i64` 范围时为 `None`。
    pub published_unix_ns: Option<i64>,
}

/// 一次可显式确认的 `JetStream` 投递。
///
/// `Debug` 不输出 payload，避免业务数据进入日志。
pub struct JetStreamDelivery {
    subject: String,
    payload: Bytes,
    metadata: JetStreamDeliveryMetadata,
    raw: async_nats::jetstream::Message,
    command_timeout: Duration,
}

impl std::fmt::Debug for JetStreamDelivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JetStreamDelivery")
            .field("subject", &self.subject)
            .field("payload_len", &self.payload.len())
            .field("metadata", &self.metadata)
            .finish_non_exhaustive()
    }
}

impl JetStreamDelivery {
    pub(super) fn from_raw(
        raw: async_nats::jetstream::Message,
        command_timeout: Duration,
    ) -> NatsResult<Self> {
        let info = raw.info().map_err(|error| {
            NatsError::backend(format!(
                "jetstream: 投递缺少合法的 JetStream 元数据: {error}"
            ))
        })?;
        let metadata = metadata_from_info(&info)?;
        Ok(Self {
            subject: raw.subject.to_string(),
            payload: raw.payload.clone(),
            metadata,
            raw,
            command_timeout,
        })
    }

    /// subject。
    #[must_use]
    pub fn subject(&self) -> &str {
        &self.subject
    }

    /// 消息 payload。
    #[must_use]
    pub fn payload(&self) -> &Bytes {
        &self.payload
    }

    /// 稳定、已复制的投递元数据。
    #[must_use]
    pub fn metadata(&self) -> &JetStreamDeliveryMetadata {
        &self.metadata
    }

    /// 发送确认；消费 `self`，避免同一句柄重复终结。
    ///
    /// # Errors
    ///
    /// broker 不可用或确认发送失败返回 [`NatsError::Connection`]；
    /// 超过配置的 `command_timeout` 返回 [`NatsError::Timeout`]。
    pub async fn ack(self) -> NatsResult<()> {
        let timeout = self.command_timeout;
        run_bounded_command(timeout, "ack", async move {
            self.raw
                .ack()
                .await
                .map_err(|error| NatsError::connection(format!("jetstream: ack 发送失败: {error}")))
        })
        .await
    }

    /// 发送确认并等待服务端确认（dual-ack）；消费 `self`。
    ///
    /// # Errors
    ///
    /// 同 [`JetStreamDelivery::ack`]。
    pub async fn double_ack(self) -> NatsResult<()> {
        let timeout = self.command_timeout;
        run_bounded_command(timeout, "double_ack", async move {
            self.raw.double_ack().await.map_err(|error| {
                NatsError::connection(format!("jetstream: double_ack 失败: {error}"))
            })
        })
        .await
    }

    /// 请求重投（可带延迟）；消费 `self`。
    ///
    /// # Errors
    ///
    /// 同 [`JetStreamDelivery::ack`]。
    pub async fn nak(self, delay: Option<Duration>) -> NatsResult<()> {
        let timeout = self.command_timeout;
        run_bounded_command(timeout, "nak", async move {
            self.raw
                .ack_with(async_nats::jetstream::AckKind::Nak(delay))
                .await
                .map_err(|error| NatsError::connection(format!("jetstream: nak 发送失败: {error}")))
        })
        .await
    }

    /// 通知服务端处理仍在进行，延长 ack wait。
    ///
    /// # Errors
    ///
    /// 同 [`JetStreamDelivery::ack`]。
    pub async fn progress(&self) -> NatsResult<()> {
        run_bounded_command(self.command_timeout, "progress", async {
            self.raw
                .ack_with(async_nats::jetstream::AckKind::Progress)
                .await
                .map_err(|error| {
                    NatsError::connection(format!("jetstream: progress 发送失败: {error}"))
                })
        })
        .await
    }

    /// 终止该消息后续重投；消费 `self`。
    ///
    /// `term` **不是 DLQ**：不会自动把 payload 发布到隔离 subject。
    ///
    /// # Errors
    ///
    /// 同 [`JetStreamDelivery::ack`]。
    pub async fn term(self) -> NatsResult<()> {
        let timeout = self.command_timeout;
        run_bounded_command(timeout, "term", async move {
            self.raw
                .ack_with(async_nats::jetstream::AckKind::Term)
                .await
                .map_err(|error| {
                    NatsError::connection(format!("jetstream: term 发送失败: {error}"))
                })
        })
        .await
    }
}

/// 从 `async_nats` 投递元信息安全提取稳定元数据（含发布纳秒时间戳）。
fn metadata_from_info(
    info: &async_nats::jetstream::message::Info<'_>,
) -> NatsResult<JetStreamDeliveryMetadata> {
    let delivery_attempts = u64::try_from(info.delivered)
        .map_err(|_| NatsError::backend("jetstream: delivery attempts 不能为负"))?;
    let published_unix_ns = i64::try_from(info.published.unix_timestamp_nanos()).ok();
    Ok(JetStreamDeliveryMetadata {
        stream: info.stream.to_string(),
        consumer: info.consumer.to_string(),
        stream_sequence: info.stream_sequence,
        consumer_sequence: info.consumer_sequence,
        delivery_attempts,
        pending: info.pending,
        published_unix_ns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_info(
        published_nanos: i128,
        delivered: i64,
    ) -> async_nats::jetstream::message::Info<'static> {
        async_nats::jetstream::message::Info {
            domain: None,
            acc_hash: None,
            stream: "ORDERS",
            consumer: "worker",
            stream_sequence: 42,
            consumer_sequence: 7,
            delivered,
            pending: 3,
            published: async_nats::datetime::from_nanos(published_nanos)
                .expect("测试时间戳必须在 DateTime 合法范围内"),
            token: None,
        }
    }

    #[test]
    fn metadata_from_info_extracts_exact_published_unix_ns() {
        for nanos in [
            0_i128,
            1_700_000_000_123_456_789,
            -1_000_000_001,
            i128::from(i64::MAX),
            i128::from(i64::MIN),
        ] {
            let info = sample_info(nanos, 2);
            let meta = metadata_from_info(&info).expect("合法元信息应提取成功");
            assert_eq!(meta.stream, "ORDERS");
            assert_eq!(meta.consumer, "worker");
            assert_eq!(meta.stream_sequence, 42);
            assert_eq!(meta.consumer_sequence, 7);
            assert_eq!(meta.delivery_attempts, 2);
            assert_eq!(meta.pending, 3);
            assert_eq!(
                meta.published_unix_ns,
                Some(i64::try_from(nanos).expect("测试样例均在 i64 范围内"))
            );
        }
    }

    #[test]
    fn metadata_from_info_returns_none_when_published_ns_overflows_i64() {
        let too_large = sample_info(i128::from(i64::MAX) + 1, 1);
        let meta_large =
            metadata_from_info(&too_large).expect("越界时间戳应降级为 None 而非 panic");
        assert_eq!(meta_large.published_unix_ns, None);

        let too_small = sample_info(i128::from(i64::MIN) - 1, 1);
        let meta_small =
            metadata_from_info(&too_small).expect("负向越界时间戳应降级为 None 而非 panic");
        assert_eq!(meta_small.published_unix_ns, None);
    }

    #[test]
    fn metadata_from_info_rejects_negative_delivery_attempts() {
        let info = sample_info(1_700_000_000_000_000_000, -1);
        let err = metadata_from_info(&info).expect_err("负数投递次数必须报错");
        assert!(matches!(err, NatsError::Backend(_)));
    }
}
