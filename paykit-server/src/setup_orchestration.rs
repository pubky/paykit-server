//! What Bitkit posts to the relay next to a seller's approval.

use std::time::Duration;

use async_trait::async_trait;
use pubky::{EncryptedHttpRelayInboxChannel, HttpRelayInboxChannel, PubkyHttpClient};

use crate::bitkit_claim::{AuthRequest, derive_channel_id};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompanionRelayError {
    InvalidRequest,
    Transport,
}

#[async_trait]
pub trait CompanionRelay: Send + Sync {
    async fn receive(
        &self,
        request: &AuthRequest,
        deadline: Duration,
    ) -> Result<Option<Vec<u8>>, CompanionRelayError>;
    /// Called only once what was read is stored.
    async fn acknowledge(&self, request: &AuthRequest) -> Result<(), CompanionRelayError>;
    /// Waits for the Pubky grant, which Bitkit posts last.
    async fn receive_grant(&self, request: &AuthRequest) -> Result<Vec<u8>, CompanionRelayError>;
    /// Called only once the grant is stored.
    async fn acknowledge_grant(&self, request: &AuthRequest) -> Result<(), CompanionRelayError>;
}

/// The production relay boundary uses Pubky's public raw inbox channel for the
/// account, not `EncryptedHttpRelayInboxChannel`: Bitkit's channel derivation
/// is distinct from its XSalsa20 key. The grant comes as Pubky defines it.
#[derive(Clone)]
pub struct PubkyCompanionRelay {
    client: PubkyHttpClient,
}

impl PubkyCompanionRelay {
    pub fn new(client: PubkyHttpClient) -> Self {
        Self { client }
    }
    fn channel(&self, request: &AuthRequest) -> Result<HttpRelayInboxChannel, CompanionRelayError> {
        HttpRelayInboxChannel::new(request.relay().clone(), derive_channel_id(request))
            .map_err(|_| CompanionRelayError::InvalidRequest)
    }
    fn grant_channel(
        &self,
        request: &AuthRequest,
    ) -> Result<EncryptedHttpRelayInboxChannel, CompanionRelayError> {
        EncryptedHttpRelayInboxChannel::new(request.relay().clone(), *request.secret())
            .map_err(|_| CompanionRelayError::InvalidRequest)
    }
}

#[async_trait]
impl CompanionRelay for PubkyCompanionRelay {
    async fn receive(
        &self,
        request: &AuthRequest,
        deadline: Duration,
    ) -> Result<Option<Vec<u8>>, CompanionRelayError> {
        self.channel(request)?
            .poll(&self.client, Some(deadline))
            .await
            .map_err(|_| CompanionRelayError::Transport)
    }
    async fn acknowledge(&self, request: &AuthRequest) -> Result<(), CompanionRelayError> {
        self.channel(request)?
            .ack(&self.client)
            .await
            .map(|_| ())
            .map_err(|_| CompanionRelayError::Transport)
    }
    async fn receive_grant(&self, request: &AuthRequest) -> Result<Vec<u8>, CompanionRelayError> {
        let grant = self.grant_channel(request)?.poll(&self.client, None).await;
        grant.ok().flatten().ok_or(CompanionRelayError::Transport)
    }
    async fn acknowledge_grant(&self, request: &AuthRequest) -> Result<(), CompanionRelayError> {
        self.grant_channel(request)?
            .ack(&self.client)
            .await
            .map(|_| ())
            .map_err(|_| CompanionRelayError::Transport)
    }
}
