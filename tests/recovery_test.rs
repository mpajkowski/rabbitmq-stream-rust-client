use std::{collections::HashMap, sync::Arc, time::Duration};

#[path = "./common.rs"]
mod common;

use common::*;

use fake::{Fake, Faker};
use futures::StreamExt;
use rabbitmq_stream_client::{
    types::{
        HashRoutingMurmurStrategy, Message, OffsetSpecification, RoutingStrategy,
        SuperStreamConsumer,
    },
    Environment,
};
use std::sync::atomic::{AtomicU32, Ordering};
use tokio::{
    sync::mpsc::channel,
    time::{sleep, timeout},
};

const TIMEOUT: Duration = Duration::from_secs(30);

fn hash_strategy_value_extractor(message: &Message) -> String {
    String::from_utf8(Vec::from(message.data().unwrap())).expect("Found invalid UTF-8")
}

async fn publish(env: &TestEnvironment, partition: &str, message_count: usize) {
    let producer = env.env.producer().build(partition).await.unwrap();
    let messages = (0..message_count)
        .map(|n| Message::builder().body(format!("message{}", n)).build())
        .collect();
    producer.batch_send_with_confirm(messages).await.unwrap();
    producer.close().await.unwrap();
}

/// Partition and offset of the next message.
async fn next_message(consumer: &mut SuperStreamConsumer) -> (String, u64) {
    let delivery = timeout(TIMEOUT, consumer.next())
        .await
        .expect("No message received")
        .expect("Consumer ended")
        .unwrap();
    (delivery.stream().clone(), delivery.offset())
}

#[tokio::test(flavor = "multi_thread")]
async fn super_stream_consumer_recovers_after_leader_change() {
    let env = TestEnvironment::create_super_stream().await;
    let partition = &env.partitions[0];
    let other_partition = &env.partitions[1];
    publish(&env, partition, 3).await;

    let mut super_stream_consumer = env
        .env
        .super_stream_consumer()
        .offset(OffsetSpecification::First)
        .build(&env.super_stream)
        .await
        .unwrap();
    for offset in 0..3 {
        let message = next_message(&mut super_stream_consumer).await;
        assert_eq!(message, (partition.clone(), offset));
    }

    restart_stream(partition).await;
    // Let the client notice the lost subscription.
    sleep(Duration::from_millis(500)).await;

    // It continues after the last message, without duplicates.
    publish(&env, partition, 2).await;
    for offset in 3..5 {
        let message = next_message(&mut super_stream_consumer).await;
        assert_eq!(message, (partition.clone(), offset));
    }

    publish(&env, other_partition, 1).await;
    let message = next_message(&mut super_stream_consumer).await;
    assert_eq!(message, (other_partition.clone(), 0));

    super_stream_consumer.handle().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn super_stream_consumer_recovers_after_connection_loss() {
    let env = TestEnvironment::create_super_stream().await;
    let partition = &env.partitions[0];
    let client_provided_name: String = Faker.fake();
    publish(&env, partition, 3).await;

    let mut super_stream_consumer = env
        .env
        .super_stream_consumer()
        .offset(OffsetSpecification::First)
        .client_provided_name(&client_provided_name)
        .build(&env.super_stream)
        .await
        .unwrap();
    for offset in 0..3 {
        let message = next_message(&mut super_stream_consumer).await;
        assert_eq!(message, (partition.clone(), offset));
    }

    let connections = wait_for_named_connections(&client_provided_name, env.partitions.len()).await;
    for connection in connections {
        drop_connection(connection).await;
    }

    publish(&env, partition, 2).await;
    for offset in 3..5 {
        let message = next_message(&mut super_stream_consumer).await;
        assert_eq!(message, (partition.clone(), offset));
    }

    super_stream_consumer.handle().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn super_stream_consumer_retries_while_partition_is_unavailable() {
    let env = TestEnvironment::create_super_stream().await;
    let partition = &env.partitions[0];
    let client_provided_name: String = Faker.fake();

    let mut super_stream_consumer = env
        .env
        .super_stream_consumer()
        .offset(OffsetSpecification::First)
        .client_provided_name(&client_provided_name)
        .build(&env.super_stream)
        .await
        .unwrap();
    wait_for_named_connections(&client_provided_name, env.partitions.len()).await;

    env.env.delete_stream(partition).await.unwrap();
    // Several attempts fail in the meantime, and each has to close its connection.
    sleep(Duration::from_secs(4)).await;
    wait_for_named_connections(&client_provided_name, env.partitions.len() - 1).await;

    let client = super_stream_consumer.client();
    let response = client
        .create_stream(partition, HashMap::new())
        .await
        .unwrap();
    assert!(response.is_ok());
    publish(&env, partition, 1).await;

    let message = next_message(&mut super_stream_consumer).await;
    assert_eq!(message, (partition.clone(), 0));

    super_stream_consumer.handle().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn super_stream_consumer_replaces_lost_client() {
    let env = TestEnvironment::create_super_stream().await;
    let partition = &env.partitions[0];
    let reference: String = Faker.fake();
    // The partitions have their own name, so only the shared client has this one.
    let client_provided_name: String = Faker.fake();

    let super_stream_consumer = Environment::builder()
        .client_provided_name(&client_provided_name)
        .build()
        .await
        .unwrap()
        .super_stream_consumer()
        .build(&env.super_stream)
        .await
        .unwrap();

    let lost = wait_for_named_connections(&client_provided_name, 1)
        .await
        .remove(0);
    let lost_name = lost.name.clone();
    drop_connection(lost).await;
    // Let the client notice the connection is gone.
    sleep(Duration::from_secs(1)).await;

    let client = super_stream_consumer.client();
    client.store_offset(&reference, partition, 7).await.unwrap();
    let offset = timeout(TIMEOUT, client.query_offset(reference, partition))
        .await
        .unwrap();
    assert_eq!(offset.unwrap(), 7);

    let connections = wait_for_named_connections(&client_provided_name, 1).await;
    assert_ne!(connections[0].name, lost_name);

    super_stream_consumer.handle().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn super_stream_single_active_consumer_recovers_after_leader_change() {
    let env = TestEnvironment::create_super_stream().await;
    let partition = &env.partitions[0];
    let consumer_name: String = Faker.fake();
    publish(&env, partition, 2).await;

    let activations = Arc::new(AtomicU32::new(0));
    let activations_outer = activations.clone();
    let restarted_partition = partition.clone();

    let mut super_stream_consumer = env
        .env
        .super_stream_consumer()
        .name(&consumer_name)
        .enable_single_active_consumer(true)
        .offset(OffsetSpecification::Next)
        .consumer_update(move |active, message_context| {
            if active == 1 && message_context.stream() == restarted_partition {
                activations_outer.fetch_add(1, Ordering::Relaxed);
            }
            // Behind the messages that are already delivered.
            async move { OffsetSpecification::Offset(0) }
        })
        .build(&env.super_stream)
        .await
        .unwrap();
    for offset in 0..2 {
        let message = next_message(&mut super_stream_consumer).await;
        assert_eq!(message, (partition.clone(), offset));
    }

    restart_stream(partition).await;
    // Let the client notice the lost subscription.
    sleep(Duration::from_millis(500)).await;

    publish(&env, partition, 1).await;
    let message = next_message(&mut super_stream_consumer).await;
    assert_eq!(message, (partition.clone(), 2));
    assert_eq!(activations.load(Ordering::Relaxed), 2);

    super_stream_consumer.handle().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn super_stream_consumer_close_during_recovery() {
    let env = TestEnvironment::create_super_stream().await;
    let client_provided_name: String = Faker.fake();

    let mut super_stream_consumer = env
        .env
        .super_stream_consumer()
        .client_provided_name(&client_provided_name)
        .build(&env.super_stream)
        .await
        .unwrap();
    wait_for_named_connections(&client_provided_name, env.partitions.len()).await;

    env.env.delete_stream(&env.partitions[0]).await.unwrap();
    sleep(Duration::from_millis(500)).await;

    timeout(TIMEOUT, super_stream_consumer.handle().close())
        .await
        .expect("Close is blocked")
        .unwrap();

    let next = timeout(TIMEOUT, super_stream_consumer.next()).await;
    assert!(next.expect("Stream does not end").is_none());
    wait_for_named_connections(&client_provided_name, 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn super_stream_consumer_drop_closes_connections() {
    let env = TestEnvironment::create_super_stream().await;
    let client_provided_name: String = Faker.fake();

    // The same name for the shared client and for the partitions.
    let super_stream_consumer = Environment::builder()
        .client_provided_name(&client_provided_name)
        .build()
        .await
        .unwrap()
        .super_stream_consumer()
        .client_provided_name(&client_provided_name)
        .build(&env.super_stream)
        .await
        .unwrap();
    wait_for_named_connections(&client_provided_name, env.partitions.len() + 1).await;

    drop(super_stream_consumer);

    wait_for_named_connections(&client_provided_name, 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn super_stream_consumer_close_with_unread_messages() {
    let env = TestEnvironment::create_super_stream().await;
    // More than the buffers of the partition and of the super stream consumer hold together.
    publish(&env, &env.partitions[0], 30_000).await;

    let mut super_stream_consumer = env
        .env
        .super_stream_consumer()
        .offset(OffsetSpecification::First)
        .build(&env.super_stream)
        .await
        .unwrap();
    // Let the buffers fill up.
    sleep(Duration::from_secs(1)).await;

    timeout(TIMEOUT, super_stream_consumer.handle().close())
        .await
        .expect("Close is blocked")
        .unwrap();

    // Buffered messages stay readable, then the stream ends.
    let mut unread_messages = 0;
    while let Some(delivery) = timeout(TIMEOUT, super_stream_consumer.next())
        .await
        .expect("Stream does not end")
    {
        delivery.unwrap();
        unread_messages += 1;
    }
    assert!(unread_messages > 0);
    assert!(unread_messages < 30_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn super_stream_producer_recovers_after_leader_change() {
    let env = TestEnvironment::create_super_stream().await;

    let mut super_stream_producer = env
        .env
        .super_stream_producer(RoutingStrategy::HashRoutingStrategy(
            HashRoutingMurmurStrategy {
                routing_extractor: &hash_strategy_value_extractor,
            },
        ))
        .build(&env.super_stream)
        .await
        .unwrap();

    let (tx, mut rx) = channel(1);
    let confirm = move |confirm_result| {
        let inner_tx = tx.clone();
        async move {
            let _ = inner_tx.send(confirm_result).await;
        }
    };

    super_stream_producer
        .send(
            Message::builder().body(b"message".to_vec()).build(),
            confirm.clone(),
        )
        .await
        .unwrap();
    let result = timeout(TIMEOUT, rx.recv()).await.unwrap().unwrap();
    assert!(result.unwrap().confirmed());

    for partition in &env.partitions {
        restart_stream(partition).await;
    }
    // Let the client notice the lost publisher.
    sleep(Duration::from_secs(1)).await;

    super_stream_producer
        .send(
            Message::builder().body(b"message".to_vec()).build(),
            confirm,
        )
        .await
        .unwrap();

    // Without recovery the confirmation never comes.
    let result = timeout(TIMEOUT, rx.recv()).await.unwrap().unwrap();
    assert!(result.unwrap().confirmed());

    super_stream_producer.close().await.unwrap();
}
