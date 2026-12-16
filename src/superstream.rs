use crate::client::Client;
use crate::error::ClientError;

use murmur3::murmur3_32;
use rabbitmq_stream_protocol::message::Message;
use std::collections::HashMap;
use std::io::Cursor;

#[derive(Clone)]
pub struct DefaultSuperStreamMetadata {
    pub super_stream: String,
    pub client: Client,
    pub partitions: Vec<String>,
    pub routes: HashMap<String, Vec<String>>,
}

impl DefaultSuperStreamMetadata {
    pub async fn partitions(&mut self) -> Result<Vec<String>, ClientError> {
        if self.partitions.is_empty() {
            let response = self.client.partitions(self.super_stream.clone()).await?;

            self.partitions = response.streams;
        }

        Ok(self.partitions.clone())
    }

    pub async fn routes(&mut self, routing_key: String) -> Result<Vec<String>, ClientError> {
        if !self.routes.contains_key(&routing_key) {
            let response = self
                .client
                .route(routing_key.clone(), self.super_stream.clone())
                .await?;

            self.routes.insert(routing_key.clone(), response.streams);
        }

        Ok(self.routes.get(routing_key.as_str()).unwrap().clone())
    }
}

type RoutingExtractor = dyn Fn(&Message) -> String + 'static + Sync + Send;

#[derive(Clone)]
pub struct RoutingKeyRoutingStrategy {
    pub routing_extractor: &'static RoutingExtractor,
}

impl RoutingKeyRoutingStrategy {
    pub async fn routes(
        &self,
        message: &Message,
        metadata: &mut DefaultSuperStreamMetadata,
    ) -> Result<Vec<String>, ClientError> {
        let key = (self.routing_extractor)(message);

        metadata.routes(key).await
    }
}

#[derive(Clone)]
pub struct HashRoutingMurmurStrategy {
    pub routing_extractor: &'static RoutingExtractor,
}

impl HashRoutingMurmurStrategy {
    pub async fn routes(
        &self,
        message: &Message,
        metadata: &mut DefaultSuperStreamMetadata,
    ) -> Result<Vec<String>, ClientError> {
        let key = (self.routing_extractor)(message);
        let hash_result = murmur3_32(&mut Cursor::new(key), 104729)?;

        let partitions = metadata.partitions().await?;
        let number_of_partitions = partitions.len();

        // unknown super stream: no partitions to route to.
        if number_of_partitions == 0 {
            return Ok(Vec::new());
        }

        let route_idx = hash_result % number_of_partitions as u32;

        let streams = partitions
            .into_iter()
            .nth(route_idx as usize)
            .into_iter()
            .collect();

        Ok(streams)
    }
}

#[derive(Clone)]
pub enum RoutingStrategy {
    HashRoutingStrategy(HashRoutingMurmurStrategy),
    RoutingKeyStrategy(RoutingKeyRoutingStrategy),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<RoutingStrategy>();
        assert_send_sync::<HashRoutingMurmurStrategy>();
        assert_send_sync::<RoutingKeyRoutingStrategy>();
    }
}
