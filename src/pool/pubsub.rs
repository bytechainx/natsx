//! `NatsPool` 的数据面：发布 / 订阅 / 请求-应答。
//!
//! 从 `src/pool.rs` 下沉而来：`publish*` 族、`subscribe`（含转发任务与慢消费者计数）、
//! `request`，以及两条驱动错误映射。`NatsPool` 的定义与门面仍在 `src/pool.rs`；
//! 本模块是它的子模块，故可直接调用门面上的私有辅助（`ready_client` / `register_task`）。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use tokio::sync::mpsc;

use crate::error::{NatsError, NatsResult};
use crate::validation::{validate_publish_subject, validate_queue_group, validate_subject};

use super::{NatsMessage, NatsPool, NatsSubscription, PublishMessage, SubscriptionTask};

impl NatsPool {
    /// 发布消息（Fire-and-Forget + flush，**非**持久化）。
    ///
    /// # Errors
    ///
    /// subject 非法、池未连接/已关闭、发布或 flush 超时、驱动返回错误时返回错误。
    pub async fn publish(&self, subject: &str, payload: impl Into<Bytes>) -> NatsResult<()> {
        self.publish_inner(subject, payload.into(), None).await
    }

    /// 带 headers 发布消息。
    ///
    /// # Errors
    ///
    /// 同 [`NatsPool::publish`]。
    pub async fn publish_with_headers(
        &self,
        subject: &str,
        headers: async_nats::HeaderMap,
        payload: impl Into<Bytes>,
    ) -> NatsResult<()> {
        self.publish_inner(subject, payload.into(), Some(headers))
            .await
    }

    /// 以 JSON 序列化后发布消息。
    ///
    /// # Errors
    ///
    /// 序列化失败返回 [`NatsError::Serialization`]；其余同 [`NatsPool::publish`]。
    pub async fn publish_json<T: serde::Serialize + ?Sized>(
        &self,
        subject: &str,
        value: &T,
    ) -> NatsResult<()> {
        let payload = serde_json::to_vec(value)
            .map_err(|error| NatsError::serialization(format!("JSON 序列化失败: {error}")))?;
        self.publish(subject, payload).await
    }

    /// 同一 subject 批量发布（Fire-and-Forget + **一次** flush）。
    ///
    /// 全部 subject 在发送前一次性校验；序列化/校验失败不会发出任何消息，
    /// 但发送阶段中途失败时已发出的消息**不会回滚**（Core NATS 无 ack，
    /// 批量发布不保证原子性）。
    ///
    /// # Errors
    ///
    /// subject 非法、消息列表为空、池未连接/已关闭、发布或 flush 超时、
    /// 驱动返回错误时返回错误。
    pub async fn publish_batch(
        &self,
        subject: &str,
        payloads: impl IntoIterator<Item = impl Into<Bytes>>,
    ) -> NatsResult<()> {
        let messages: Vec<PublishMessage> = payloads
            .into_iter()
            .map(|payload| PublishMessage::new(subject, payload))
            .collect();
        self.publish_batch_messages(&messages).await
    }

    /// 混合 subject 批量发布：每条消息可有独立 subject 与 headers，
    /// 全部发送完成后**一次** flush。
    ///
    /// 语义同 [`NatsPool::publish_batch`]：发送前校验全部 subject，
    /// 中途失败不回滚已发消息。
    ///
    /// # Errors
    ///
    /// 任一 subject 非法、消息列表为空、池未连接/已关闭、发布或 flush
    /// 超时、驱动返回错误时返回错误。
    pub async fn publish_batch_messages(&self, messages: &[PublishMessage]) -> NatsResult<()> {
        if messages.is_empty() {
            return Err(NatsError::config(
                "publish_batch_messages: 消息列表不能为空",
            ));
        }
        for message in messages {
            validate_publish_subject(&message.subject)?;
        }
        let client = self.ready_client()?.clone();
        let timeout = self.inner.config.operation_timeout;

        for message in messages {
            let publish = async {
                match &message.headers {
                    Some(headers) => {
                        client
                            .publish_with_headers(
                                message.subject.clone(),
                                headers.clone(),
                                message.payload.clone(),
                            )
                            .await
                    }
                    None => {
                        client
                            .publish(message.subject.clone(), message.payload.clone())
                            .await
                    }
                }
            };
            if let Err(error) = tokio::time::timeout(timeout, publish).await.map_err(|_| {
                NatsError::timeout(format!("publish 超时（{}ms）", timeout.as_millis()))
            })? {
                self.inner.publish_failed.fetch_add(1, Ordering::Relaxed);
                return Err(map_publish_error(&error));
            }
        }

        if let Err(error) = tokio::time::timeout(timeout, client.flush())
            .await
            .map_err(|_| {
                NatsError::timeout(format!("publish flush 超时（{}ms）", timeout.as_millis()))
            })?
        {
            self.inner.publish_failed.fetch_add(1, Ordering::Relaxed);
            return Err(NatsError::connection(format!(
                "publish 后 flush 失败: {error}"
            )));
        }
        self.inner.published.fetch_add(
            u64::try_from(messages.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        Ok(())
    }

    /// 同一 subject 批量 JSON 发布：先全部序列化成功再统一发送，
    /// 序列化失败不会发出任何消息。
    ///
    /// # Errors
    ///
    /// 任一元素序列化失败返回 [`NatsError::Serialization`]；其余同
    /// [`NatsPool::publish_batch`]。
    pub async fn publish_batch_json<T: serde::Serialize>(
        &self,
        subject: &str,
        values: &[T],
    ) -> NatsResult<()> {
        let mut messages = Vec::with_capacity(values.len());
        for value in values {
            let payload = serde_json::to_vec(value)
                .map_err(|error| NatsError::serialization(format!("JSON 序列化失败: {error}")))?;
            messages.push(PublishMessage::new(subject, payload));
        }
        self.publish_batch_messages(&messages).await
    }

    async fn publish_inner(
        &self,
        subject: &str,
        payload: Bytes,
        headers: Option<async_nats::HeaderMap>,
    ) -> NatsResult<()> {
        validate_publish_subject(subject)?;
        let client = self.ready_client()?.clone();
        let timeout = self.inner.config.operation_timeout;

        let publish = async {
            match headers {
                Some(headers) => {
                    client
                        .publish_with_headers(subject.to_string(), headers, payload)
                        .await
                }
                None => client.publish(subject.to_string(), payload).await,
            }
        };
        if let Err(error) = tokio::time::timeout(timeout, publish)
            .await
            .map_err(|_| NatsError::timeout(format!("publish 超时（{}ms）", timeout.as_millis())))?
        {
            self.inner.publish_failed.fetch_add(1, Ordering::Relaxed);
            return Err(map_publish_error(&error));
        }

        if let Err(error) = tokio::time::timeout(timeout, client.flush())
            .await
            .map_err(|_| {
                NatsError::timeout(format!("publish flush 超时（{}ms）", timeout.as_millis()))
            })?
        {
            self.inner.publish_failed.fetch_add(1, Ordering::Relaxed);
            return Err(NatsError::connection(format!(
                "publish 后 flush 失败: {error}"
            )));
        }
        self.inner.published.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// 订阅 subject（实时流；无历史回放）。
    ///
    /// # Errors
    ///
    /// subject 非法、池未连接/已关闭、订阅或内部任务注册失败时返回错误。
    pub async fn subscribe(&self, subject: &str) -> NatsResult<NatsSubscription> {
        validate_subject(subject)?;
        let client = self.ready_client()?.clone();
        let timeout = self.inner.config.operation_timeout;

        let subscriber = tokio::time::timeout(timeout, client.subscribe(subject.to_string()))
            .await
            .map_err(|_| {
                NatsError::timeout(format!("subscribe 超时（{}ms）", timeout.as_millis()))
            })?
            .map_err(|error| NatsError::backend(format!("subscribe 被驱动拒绝: {error}")))?;

        self.spawn_subscription(subscriber)
    }

    /// 以 queue group 方式订阅 subject（同组内负载均衡消费；实时流，无历史回放）。
    ///
    /// # Errors
    ///
    /// `subject` 或 `queue_group` 非法、池未连接/已关闭、订阅或内部任务注册失败时返回错误。
    pub async fn queue_subscribe(
        &self,
        subject: &str,
        queue_group: &str,
    ) -> NatsResult<NatsSubscription> {
        validate_subject(subject)?;
        validate_queue_group(queue_group)?;
        let client = self.ready_client()?.clone();
        let timeout = self.inner.config.operation_timeout;

        let subscriber = tokio::time::timeout(
            timeout,
            client.queue_subscribe(subject.to_string(), queue_group.to_string()),
        )
        .await
        .map_err(|_| {
            NatsError::timeout(format!("queue_subscribe 超时（{}ms）", timeout.as_millis()))
        })?
        .map_err(|error| NatsError::backend(format!("queue_subscribe 被驱动拒绝: {error}")))?;

        self.spawn_subscription(subscriber)
    }

    fn spawn_subscription(
        &self,
        mut subscriber: async_nats::Subscriber,
    ) -> NatsResult<NatsSubscription> {
        // 慢消费者判定走独立超时（未配置时回退 operation_timeout）：channel 满时
        // 转发任务的等待不应与服务端操作截止时间耦合，否则检测会被拖到 5~30s
        let slow_timeout = self.inner.config.effective_slow_consumer_timeout();
        let (tx, rx) = mpsc::channel(self.inner.config.subscription_capacity);
        let seq_base = self.inner.sub_seq.fetch_add(1, Ordering::Relaxed) << 32;
        let counter = Arc::new(AtomicU64::new(0));
        let slow_consumers = Arc::clone(&self.inner.slow_consumers);

        let task = tokio::spawn(async move {
            while let Some(message) = subscriber.next().await {
                let seq = counter.fetch_add(1, Ordering::Relaxed);
                let out = NatsMessage {
                    subject: message.subject.to_string(),
                    payload: message.payload,
                    reply: message.reply.map(|reply| reply.to_string()),
                    seq: seq_base | seq,
                    headers: message.headers,
                };
                match tokio::time::timeout(slow_timeout, tx.send(out)).await {
                    Ok(Ok(())) => {}
                    // 接收端已丢弃：正常结束转发任务
                    Ok(Err(_)) => break,
                    // 超过 slow_consumer_timeout 下游仍未接收：计一次慢消费者
                    // 并结束转发，避免无界堆积
                    Err(_) => {
                        slow_consumers.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                }
            }
        });

        let abort_handle = task.abort_handle();
        self.register_task(task)?;
        Ok(NatsSubscription {
            rx,
            task: Some(SubscriptionTask(abort_handle)),
        })
    }

    /// 发送 Core NATS request 并等待至多一条 reply（请求-应答模式）。
    ///
    /// # Errors
    ///
    /// subject 非法、`deadline` 为零、池未连接/已关闭、等待超时或无响应时返回错误。
    pub async fn request(
        &self,
        subject: &str,
        payload: impl Into<Bytes>,
        deadline: Duration,
    ) -> NatsResult<NatsMessage> {
        validate_subject(subject)?;
        if deadline.is_zero() {
            return Err(NatsError::config("request deadline 必须大于零"));
        }
        let client = self.ready_client()?.clone();
        let response = tokio::time::timeout(
            deadline,
            client.request(subject.to_string(), payload.into()),
        )
        .await
        .map_err(|_| NatsError::timeout(format!("request 超时（{}ms）", deadline.as_millis())))?
        .map_err(|error| map_request_error(&error))?;
        Ok(NatsMessage {
            subject: response.subject.to_string(),
            payload: response.payload,
            reply: None,
            seq: self.inner.sub_seq.fetch_add(1, Ordering::Relaxed) << 32,
            headers: response.headers,
        })
    }
}

/// 把 `async-nats` 的发布错误映射为 [`NatsError`]。
fn map_publish_error(error: &async_nats::client::PublishError) -> NatsError {
    use async_nats::PublishErrorKind as Kind;

    match error.kind() {
        Kind::InvalidSubject | Kind::MaxPayloadExceeded => {
            NatsError::config(format!("publish 请求被本地拒绝: {error}"))
        }
        Kind::Send => NatsError::connection(format!("publish 发送失败: {error}")),
    }
}

/// 把 `async-nats` 的 request-reply 错误映射为 [`NatsError`]。
fn map_request_error(error: &async_nats::RequestError) -> NatsError {
    use async_nats::RequestErrorKind as Kind;

    match error.kind() {
        Kind::NoResponders => NatsError::backend(format!("request 无响应者: {error}")),
        Kind::TimedOut => NatsError::timeout(format!("request 等待应答超时: {error}")),
        Kind::InvalidSubject | Kind::MaxPayloadExceeded => {
            NatsError::config(format!("request 请求被本地拒绝: {error}"))
        }
        Kind::Other => NatsError::connection(format!("request 失败: {error}")),
    }
}
