#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::panic_in_result_fn,
    reason = "live 集成测试返回 NatsResult 以配合 ? 语法，同时允许使用断言与 panic 辅助宏"
)]
//! 用独立测试进程验证需要真实 NATS 与 `JetStream` 的行为契约。

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use natsx::{
    JetStream, JetStreamConsumerConfig, NatsConfig, NatsError, NatsPool, NatsResult,
    PublishMessage, StreamConfig,
};

async fn live_stream() -> NatsResult<(NatsPool, JetStream, String, String)> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("系统时间")
        .as_nanos();
    let name = format!("natsx-tdd-{}-{nanos}", std::process::id());
    let subject = format!("natsx.tdd.{}.{nanos}", std::process::id());
    let pool = NatsPool::connect(NatsConfig::from_env()?).await?;
    let js = JetStream::from_pool(&pool)?;
    js.create_stream(StreamConfig::new(&name, format!("{subject}.*")))
        .await?;
    Ok((pool, js, name, subject))
}

#[tokio::test]
#[ignore = "需要真实 NATS 与 JetStream"]
async fn live_batch_read_write_contract() -> NatsResult<()> {
    let (pool, js, stream, prefix) = live_stream().await?;
    let subject = format!("{prefix}.batch");
    let result = async {
        let mut sub = pool.subscribe(&subject).await?;
        pool.flush().await?;
        let core_zero = sub.next_batch(0, Duration::ZERO).await;
        let core_empty = sub.next_batch(1, Duration::from_millis(20)).await?;
        pool.publish_batch(&subject, ["core"]).await?;
        let core = sub.next_batch(2, Duration::from_secs(2)).await?;
        let invalid = js
            .publish_batch_messages(&[
                PublishMessage::new(&subject, "应拒绝整批"),
                PublishMessage::new(" ", "非法 subject"),
            ])
            .await;
        let messages_after_invalid = js.get_stream(&stream).await?.messages;
        js.publish_batch(&subject, ["batch"]).await?;
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("X-Probe", "one");
        js.publish_batch_messages(
            &[PublishMessage::new(&subject, "headers").with_headers(headers)],
        )
        .await?;
        js.publish_batch_json(&subject, &[42]).await?;
        let consumer = js
            .consumer(&stream, JetStreamConsumerConfig::ephemeral())
            .await?;
        let js_zero = consumer.next_batch(Duration::ZERO, 1).await.err();
        let batch = consumer.next_batch(Duration::from_secs(2), 4).await?;
        let payloads: Vec<_> = batch
            .iter()
            .map(|delivery| delivery.payload().clone())
            .collect();
        Ok::<_, NatsError>((
            core_zero,
            core_empty,
            core,
            invalid,
            messages_after_invalid,
            js_zero,
            payloads,
        ))
    }
    .await;
    js.delete_stream(&stream).await?;
    let (core_zero, core_empty, core, invalid, messages_after_invalid, js_zero, payloads) = result?;
    assert!(matches!(core_zero, Err(NatsError::Config(_))));
    assert!(core_empty.expect("通道仍打开").is_empty());
    let core = core.expect("通道仍打开");
    assert_eq!(core.len(), 1);
    assert_eq!(core[0].payload.as_ref(), b"core");
    assert!(matches!(invalid, Err(NatsError::Config(_))));
    assert_eq!(messages_after_invalid, 1, "非法批次不应持久化任何元素");
    assert!(matches!(js_zero, Some(NatsError::Config(_))));
    assert_eq!(
        payloads.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
        [b"core".as_slice(), b"batch", b"headers", b"42"]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "需要真实 NATS 与 JetStream，清除仅作用于该用例新建的 stream"]
async fn live_purge_stream_prefix_excludes_boundary_and_other_subjects() -> NatsResult<()> {
    let (_pool, js, stream, prefix) = live_stream().await?;
    let selected = format!("{prefix}.selected");
    let other = format!("{prefix}.other");
    let result = async {
        let invalid_stream = js.purge_stream_prefix("bad.name", &selected, 1).await;
        let invalid_filter = js.purge_stream_prefix(&stream, "has space", 1).await;
        js.publish(&other, "other").await?;
        js.publish(&selected, "remove").await?;
        let boundary = js.publish_with_sequence(&selected, "keep").await?;
        let purged = js.purge_stream_prefix(&stream, &selected, boundary).await?;
        let info = js.get_stream(&stream).await?;
        Ok::<_, NatsError>((invalid_stream, invalid_filter, purged, info, boundary))
    }
    .await;
    js.delete_stream(&stream).await?;
    let (invalid_stream, invalid_filter, purged, info, boundary) = result?;
    assert!(matches!(invalid_stream, Err(NatsError::Config(_))));
    assert!(matches!(invalid_filter, Err(NatsError::Config(_))));
    assert_eq!(purged, 1, "截点消息和其他 subject 不应被清除");
    assert_eq!(info.messages, 2);
    assert_eq!(info.first_sequence, 1);
    assert_eq!(info.last_sequence, boundary);
    Ok(())
}

#[tokio::test]
#[ignore = "需要真实 NATS 与 JetStream"]
async fn live_publish_with_sequence_reports_stream_offset() -> NatsResult<()> {
    let (_pool, js, stream, prefix) = live_stream().await?;
    let first_subject = format!("{prefix}.first");
    let second_subject = format!("{prefix}.second");
    let result = async {
        let invalid = js.publish_with_sequence(" ", "invalid").await;
        let first = js.publish_with_sequence(&first_subject, "first").await?;
        let second = js.publish_with_sequence(&second_subject, "second").await?;
        let before = js.get_stream(&stream).await?;
        js.purge_stream(&stream).await?;
        let after = js.get_stream(&stream).await?;
        let next = js.publish_with_sequence(&second_subject, "next").await?;
        let current = js.get_stream(&stream).await?;
        Ok::<_, NatsError>((invalid, first, second, before, after, next, current))
    }
    .await;
    js.delete_stream(&stream).await?;
    let (invalid, first, second, before, after, next, current) = result?;
    assert!(matches!(invalid, Err(NatsError::Config(_))));
    assert!(first > 0, "发布 ack 必须给出正序列");
    assert_eq!(second, first + 1, "不同 subject 共享 stream 序列");
    assert_eq!(
        (before.first_sequence, before.last_sequence),
        (first, second)
    );
    assert_eq!((after.messages, after.last_sequence), (0, second));
    assert_eq!(next, second + 1);
    assert_eq!(
        (
            current.first_sequence,
            current.last_sequence,
            current.messages
        ),
        (next, next, 1)
    );
    Ok(())
}
