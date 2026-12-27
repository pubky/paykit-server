//! Keeping the sellers' finished payments on their own Homeservers.

use pubky_dispatch_client::{
    app::HistoryHomeserver,
    transport::{BoxFuture, TransportError},
};

use crate::persistence::HomeserverGrant;

/// Opens the sellers' own Homeservers with the grants that the sellers have given.
pub trait SellerHomeservers: Send + Sync {
    /// The Homeserver that the seller has now. [`TransportError::Refused`] if it doesn't take the grant
    /// any more.
    fn open(
        &self,
        seller: [u8; 32],
        grant: HomeserverGrant,
    ) -> BoxFuture<'_, Result<Box<dyn HistoryHomeserver>, TransportError>>;
}
