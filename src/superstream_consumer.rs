use crate::client::Client;
use crate::client::MessageResult;
use crate::consumer::{Consumer, ConsumerUpdateListener, Delivery};
use crate::error::{ConsumerCloseError, ConsumerDeliveryError};
use crate::superstream::DefaultSuperStreamMetadata;
use crate::{error::ConsumerCreateError, Environment, FilterConfiguration, MessageContext};
use futures::FutureExt;
use futures::Stream;
use futures::StreamExt;
use rabbitmq_stream_protocol::commands::subscribe::OffsetSpecification;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::sync::{oneshot, watch, Notify};
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{info, warn};

const RECOVERY_MIN_DELAY: Duration = Duration::from_millis(100);
const RECOVERY_MAX_DELAY: Duration = Duration::from_secs(5);
/// After this time the consumer reports [`ConsumerDeliveryError::PartitionLost`].
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(120);

/// API for consuming RabbitMQ stream messages
pub struct SuperStreamConsumer {
    receiver: Receiver<Result<Delivery, ConsumerDeliveryError>>,
    client: watch::Receiver<Client>,
    handle: SuperStreamConsumerHandle,
    /// Stops the tasks when the consumer is dropped without a `close`.
    _cancel_on_drop: DropGuard,
}

/// Builder for [`Consumer`]
pub struct SuperStreamConsumerBuilder {
    pub(crate) super_stream_consumer_name: Option<String>,
    pub(crate) environment: Environment,
    pub(crate) offset_specification: OffsetSpecification,
    pub(crate) filter_configuration: Option<FilterConfiguration>,
    pub(crate) consumer_update_listener: Option<ConsumerUpdateListener>,
    pub(crate) client_provided_name: String,
    pub(crate) is_single_active_consumer: bool,
    pub(crate) properties: HashMap<String, String>,
}

impl SuperStreamConsumerBuilder {
    pub async fn build(
        &mut self,
        super_stream: &str,
    ) -> Result<SuperStreamConsumer, ConsumerCreateError> {
        // Connect to the user specified node first, then look for a random replica to connect to instead.
        // This is recommended for load balancing purposes.
        if (self.is_single_active_consumer
            || self.properties.contains_key("single-active-consumer"))
            && self.super_stream_consumer_name.is_none()
        {
            return Err(ConsumerCreateError::SingleActiveConsumerNotSupported);
        }

        let client = self.environment.create_client().await?;
        let (tx, rx) = channel(10000);

        let mut super_stream_metadata = DefaultSuperStreamMetadata {
            super_stream: super_stream.to_string(),
            client: client.clone(),
            partitions: Vec::new(),
            routes: HashMap::new(),
        };
        let partitions = super_stream_metadata.partitions().await?;

        if self.is_single_active_consumer {
            self.properties
                .insert("super-stream".to_string(), super_stream.to_string());
        }

        let cancel = CancellationToken::new();
        let mut tasks = JoinSet::new();

        let client_lost = watch_client(&client).await;
        let (client_tx, client_rx) = watch::channel(client);
        tasks.spawn(keep_client(
            self.environment.clone(),
            client_tx,
            client_lost,
            cancel.clone(),
        ));

        for partition in partitions {
            let consumer = PartitionConsumer {
                environment: self.environment.clone(),
                partition,
                name: self.super_stream_consumer_name.clone(),
                offset_specification: self.offset_specification.clone(),
                filter_configuration: self.filter_configuration.clone(),
                consumer_update_listener: self.consumer_update_listener.clone(),
                client_provided_name: self.client_provided_name.clone(),
                is_single_active_consumer: self.is_single_active_consumer,
                properties: self.properties.clone(),
                sender: tx.clone(),
                cancel: cancel.clone(),
            };

            match consumer.subscribe(None).await {
                Ok(subscription) => {
                    tasks.spawn(consumer.run(subscription));
                }
                Err(err) => {
                    // Do not leave the partitions opened so far without an owner.
                    cancel.cancel();
                    let _ = join_all(tasks).await;
                    return Err(err);
                }
            }
        }

        let (close_tx, close_rx) = channel(1);
        tokio::spawn(supervise(tasks, close_rx, cancel.clone()));

        Ok(SuperStreamConsumer {
            receiver: rx,
            client: client_rx,
            handle: SuperStreamConsumerHandle {
                close: close_tx,
                cancel: cancel.clone(),
            },
            _cancel_on_drop: cancel.drop_guard(),
        })
    }

    pub fn offset(mut self, offset_specification: OffsetSpecification) -> Self {
        self.offset_specification = offset_specification;
        self
    }

    pub fn name(mut self, consumer_name: &str) -> Self {
        self.super_stream_consumer_name = Some(String::from(consumer_name));
        self
    }

    pub fn enable_single_active_consumer(mut self, is_single_active_consumer: bool) -> Self {
        self.is_single_active_consumer = is_single_active_consumer;
        self
    }

    pub fn filter_input(mut self, filter_configuration: Option<FilterConfiguration>) -> Self {
        self.filter_configuration = filter_configuration;
        self
    }
    pub fn consumer_update<Fut>(
        mut self,
        consumer_update_listener: impl Fn(u8, MessageContext) -> Fut + Send + Sync + 'static,
    ) -> Self
    where
        Fut: Future<Output = OffsetSpecification> + Send + Sync + 'static,
    {
        let f = Arc::new(move |a, b| consumer_update_listener(a, b).boxed());
        self.consumer_update_listener = Some(f);
        self
    }

    pub fn client_provided_name(mut self, name: &str) -> Self {
        self.client_provided_name = String::from(name);
        self
    }

    pub fn properties(mut self, properties: HashMap<String, String>) -> Self {
        self.properties = properties;
        self
    }
}

/// Reads one partition and subscribes to it again when the subscription is lost.
struct PartitionConsumer {
    environment: Environment,
    partition: String,
    name: Option<String>,
    offset_specification: OffsetSpecification,
    filter_configuration: Option<FilterConfiguration>,
    consumer_update_listener: Option<ConsumerUpdateListener>,
    client_provided_name: String,
    is_single_active_consumer: bool,
    properties: HashMap<String, String>,
    sender: Sender<Result<Delivery, ConsumerDeliveryError>>,
    cancel: CancellationToken,
}

impl PartitionConsumer {
    async fn subscribe(&self, resume_from: Option<u64>) -> Result<Consumer, ConsumerCreateError> {
        let offset = match resume_from {
            // The broker takes the offset of a single active consumer from the consumer update.
            Some(offset) if !self.is_single_active_consumer => OffsetSpecification::Offset(offset),
            _ => self.offset_specification.clone(),
        };

        self.environment
            .consumer()
            .name_optional(self.name.clone())
            .offset(offset)
            .client_provided_name(self.client_provided_name.as_str())
            .filter_input(self.filter_configuration.clone())
            .consumer_update_arc(self.consumer_update_listener.clone())
            .properties(self.properties.clone())
            .enable_single_active_consumer(self.is_single_active_consumer)
            .build(self.partition.as_str())
            .await
    }

    async fn run(self, mut consumer: Consumer) -> Result<(), ConsumerCloseError> {
        let mut next_offset = None;

        loop {
            // A new subscription can start before the last delivered message.
            let mut skip_below = next_offset;

            let reading = self.read(&mut consumer, &mut next_offset, &mut skip_below);
            if self.cancel.run_until_cancelled(reading).await.is_none() {
                let result = consumer.handle().close().await;
                if result.is_err() {
                    consumer.drain().await;
                }

                return match result {
                    Err(ConsumerCloseError::AlreadyClosed) => Ok(()),
                    result => result,
                };
            }

            let rest = consumer.drain().await;
            let forwarding = async {
                for delivery in rest {
                    self.forward(delivery, &mut next_offset, &mut skip_below)
                        .await;
                }
            };

            if self.cancel.run_until_cancelled(forwarding).await.is_none() {
                return Ok(());
            }

            warn!(partition = %self.partition, "Partition subscription lost, subscribing again");
            match self.recover(next_offset).await {
                Ok(Some(recovered)) => consumer = recovered,
                Ok(None) => return Ok(()),
                Err(source) => {
                    let stream = self.partition.clone();
                    let error = ConsumerDeliveryError::PartitionLost { stream, source };
                    let reporting = self.sender.send(Err(error));
                    let _ = self.cancel.run_until_cancelled(reporting).await;
                    return Ok(());
                }
            }
            info!(partition = %self.partition, ?next_offset, "Partition subscribed again");
        }
    }

    async fn read(
        &self,
        consumer: &mut Consumer,
        next_offset: &mut Option<u64>,
        skip_below: &mut Option<u64>,
    ) {
        while let Some(item) = consumer.next().await {
            match item {
                Ok(delivery) => self.forward(delivery, next_offset, skip_below).await,
                Err(err) => {
                    warn!(partition = %self.partition, %err, "Partition consumer failed");
                    return;
                }
            }
        }
    }

    async fn forward(
        &self,
        delivery: Delivery,
        next_offset: &mut Option<u64>,
        skip_below: &mut Option<u64>,
    ) {
        let offset = delivery.offset();
        if skip_below.is_some_and(|first| offset < first) {
            return;
        }
        // Past the resume point. A later consumer update may move the offset back on purpose.
        *skip_below = None;
        *next_offset = Some(offset + 1);
        let _ = self.sender.send(Ok(delivery)).await;
    }

    /// Returns `None` if the super stream consumer was closed in the meantime.
    async fn recover(
        &self,
        next_offset: Option<u64>,
    ) -> Result<Option<Consumer>, ConsumerCreateError> {
        let started = Instant::now();
        let mut delay = RECOVERY_MIN_DELAY;

        loop {
            if self
                .cancel
                .run_until_cancelled(tokio::time::sleep(delay))
                .await
                .is_none()
            {
                return Ok(None);
            }

            // Not cancelled halfway: that could leave a connection open. `run` closes the new
            // subscription if the super stream consumer was closed in the meantime.
            match self.subscribe(next_offset).await {
                Ok(consumer) => return Ok(Some(consumer)),
                // Every error can be temporary while the broker elects a new leader.
                Err(err) if started.elapsed() < RECOVERY_TIMEOUT => {
                    warn!(partition = %self.partition, %err, "Cannot subscribe again yet");
                }
                Err(err) => return Err(err),
            }
            delay = (delay * 2).min(RECOVERY_MAX_DELAY);
        }
    }
}

/// Returns a signal for the end of the connection of `client`.
///
/// Every client has its own signal: one connection can report its end more than once, and that
/// must not count against the client that replaced it.
async fn watch_client(client: &Client) -> Arc<Notify> {
    let lost = Arc::new(Notify::new());
    let notify = lost.clone();
    client
        .set_handler(move |item: MessageResult| async move {
            if !matches!(item, Some(Ok(_))) {
                notify.notify_one();
            }
            Ok(())
        })
        .await;
    lost
}

/// Owns the shared client and replaces it when its connection is lost.
async fn keep_client(
    environment: Environment,
    current: watch::Sender<Client>,
    mut lost: Arc<Notify>,
    cancel: CancellationToken,
) -> Result<(), ConsumerCloseError> {
    while cancel.run_until_cancelled(lost.notified()).await.is_some() {
        let mut delay = RECOVERY_MIN_DELAY;
        let client = loop {
            match environment.create_client().await {
                Ok(client) => break client,
                Err(err) => warn!(%err, "Cannot reconnect the super stream consumer client yet"),
            }
            if cancel.run_until_cancelled(sleep(delay)).await.is_none() {
                let lost_client = current.borrow().clone();
                let _ = lost_client.close().await;
                return Ok(());
            }
            delay = (delay * 2).min(RECOVERY_MAX_DELAY);
        };

        lost = watch_client(&client).await;
        let old = current.send_replace(client);
        let _ = old.close().await;
    }

    let client = current.borrow().clone();
    Ok(client.close().await?)
}

/// Waits until the consumer is closed or dropped, then stops the tasks.
async fn supervise(
    tasks: JoinSet<Result<(), ConsumerCloseError>>,
    mut close: Receiver<oneshot::Sender<Result<(), ConsumerCloseError>>>,
    cancel: CancellationToken,
) {
    let reply = tokio::select! {
        reply = close.recv() => reply,
        _ = cancel.cancelled() => None,
    };
    cancel.cancel();

    let result = join_all(tasks).await;
    if let Some(reply) = reply {
        let _ = reply.send(result);
    }
}

async fn join_all(
    mut tasks: JoinSet<Result<(), ConsumerCloseError>>,
) -> Result<(), ConsumerCloseError> {
    let mut result = Ok(());
    while let Some(task) = tasks.join_next().await {
        match task {
            Ok(closed) => result = result.and(closed),
            Err(err) => warn!(%err, "Super stream consumer task failed"),
        }
    }
    result
}

impl Stream for SuperStreamConsumer {
    type Item = Result<Delivery, ConsumerDeliveryError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Ends when all partition tasks have dropped their senders.
        self.receiver.poll_recv(cx)
    }
}

impl SuperStreamConsumer {
    /// Check if the consumer is closed
    pub fn is_closed(&self) -> bool {
        self.handle.cancel.is_cancelled()
    }

    pub fn handle(&self) -> SuperStreamConsumerHandle {
        self.handle.clone()
    }

    /// Client for commands of this consumer, such as storing offsets.
    ///
    /// The client is replaced after a lost connection, so do not keep it.
    pub fn client(&self) -> Client {
        self.client.borrow().clone()
    }
}

#[derive(Clone)]
pub struct SuperStreamConsumerHandle {
    close: Sender<oneshot::Sender<Result<(), ConsumerCloseError>>>,
    cancel: CancellationToken,
}

impl SuperStreamConsumerHandle {
    /// Close the [`SuperStreamConsumer`] associated to this handle
    ///
    /// Returns [`ConsumerCloseError::AlreadyClosed`] if it was closed or dropped before.
    pub async fn close(self) -> Result<(), ConsumerCloseError> {
        let (reply, closed) = oneshot::channel();
        // The supervisor takes one request and drops any other when it ends.
        if self.close.send(reply).await.is_err() {
            return Err(ConsumerCloseError::AlreadyClosed);
        }
        closed
            .await
            .unwrap_or(Err(ConsumerCloseError::AlreadyClosed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<SuperStreamConsumer>();
    }
}
