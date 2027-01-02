//! How far an invoice's request has come to its reader, in the words that Locks knows.

use std::sync::Arc;

use async_trait::async_trait;
use serde::Serialize;

use crate::{
    application::create_invoice::{SessionValidationError, SessionValidator},
    domain::locks::{BundleId, CreatorPubky},
    persistence::{InvoiceStore, PersistenceError},
};

/// Locks takes no other word.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PaykitConnectionState {
    /// The request hasn't gone out yet.
    None,
    /// The request has gone out, but it hasn't reached the reader's Dispatch. That can wait for
    /// the reader to allow the creator.
    Handshake,
    /// The reader's Dispatch has the request.
    Connected,
    /// The request goes no further until the creator has connected this server again.
    RecoveryRequired,
}

/// Where the request of an invoice is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestDelivery {
    Unsent,
    Sent,
    Delivered,
}

#[async_trait]
pub trait RequestDeliveries: Send + Sync {
    /// Returns nothing for an unknown invoice.
    async fn delivery(
        &self,
        creator: &CreatorPubky,
        bundle_id: &BundleId,
    ) -> Result<Option<RequestDelivery>, PersistenceError>;
}

#[async_trait]
impl RequestDeliveries for InvoiceStore {
    async fn delivery(
        &self,
        creator: &CreatorPubky,
        bundle_id: &BundleId,
    ) -> Result<Option<RequestDelivery>, PersistenceError> {
        self.request_delivery(creator, bundle_id).await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionStatusError {
    NotFound,
    Unavailable,
}

/// Answers from the server's own records. Never use this display state to authorize payments.
pub struct ConnectionStatusService {
    requests: Arc<dyn RequestDeliveries>,
    creators: Arc<dyn SessionValidator>,
}

impl ConnectionStatusService {
    pub fn new(requests: Arc<dyn RequestDeliveries>, creators: Arc<dyn SessionValidator>) -> Self {
        Self { requests, creators }
    }

    pub async fn status(
        &self,
        creator: &CreatorPubky,
        bundle_id: &BundleId,
    ) -> Result<PaykitConnectionState, ConnectionStatusError> {
        let delivery = self.requests.delivery(creator, bundle_id).await;
        let delivery = delivery.map_err(|error| {
            crate::diagnostics::failure(
                "connection_status",
                "request_delivery_load",
                error.diagnostic_label(),
            );
            ConnectionStatusError::Unavailable
        })?;
        let delivery = delivery.ok_or(ConnectionStatusError::NotFound)?;
        if delivery == RequestDelivery::Delivered {
            return Ok(PaykitConnectionState::Connected);
        }
        match self.creators.validate(creator).await {
            Err(SessionValidationError::Invalid | SessionValidationError::ReconnectRequired) => {
                Ok(PaykitConnectionState::RecoveryRequired)
            }
            Ok(()) | Err(SessionValidationError::Unavailable) => Ok(match delivery {
                RequestDelivery::Unsent => PaykitConnectionState::None,
                _ => PaykitConnectionState::Handshake,
            }),
        }
    }
}
