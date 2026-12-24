//! Which address of a seller's Bitcoin account their next order gets, once the database was put back
//! to an earlier copy.
//!
//! The address counter goes back with the database, and an address must never belong to two orders:
//! a payment for the one would pay the other. An address leaves the server only in a request, and
//! the seller's app still knows every request that went out.

use std::collections::HashSet;

use paykit_sdk_v02::{PayeeActivity, RequestDestination};

use crate::{
    application::create_invoice::derive_bip84_p2wpkh_address,
    bitcoin::ObservationTarget,
    bitcoin_proof::is_bitcoin,
    config::BitcoinNetwork,
    domain::receiving::BitcoinAccount,
    persistence::PersistenceError,
    workers::observer::{ElectrumPort, ObserverError},
};

/// How many addresses after the last used one a seller's wallet looks for payments.
const WALLET_GAP: i64 = 1_000;
/// How many more addresses new orders leave out after a restore. A lost order whose request never
/// went out can have had one of them, and one whose request did can still be paid.
pub(crate) const MARGIN: i64 = 20;

/// The next address of an account.
pub(crate) struct NextAddress<'a> {
    account: BitcoinAccount,
    network: &'a BitcoinNetwork,
    index: i64,
}

impl<'a> NextAddress<'a> {
    pub const fn new(account: BitcoinAccount, network: &'a BitcoinNetwork, index: i64) -> Self {
        Self {
            account,
            network,
            index,
        }
    }

    pub const fn index(&self) -> i64 {
        self.index
    }

    /// Moves past the last address that one of these requests names.
    pub fn skip_asked(&mut self, sales: &[PayeeActivity]) -> Result<(), PersistenceError> {
        let endpoints = sales.iter().filter_map(|sale| match &sale.destination {
            Some(RequestDestination::Endpoints(endpoints)) => Some(endpoints),
            _ => None,
        });
        let asked: HashSet<_> = endpoints
            .flatten()
            .filter(|(endpoint, _)| is_bitcoin(endpoint))
            .map(|(_, address)| address.as_str())
            .collect();
        let mut index = self.index;
        while index < self.index + WALLET_GAP {
            if asked.contains(self.address(index)?.as_str()) {
                self.index = index + 1;
            }
            index += 1;
        }
        Ok(())
    }

    /// Moves past the last address that somebody has paid to. Between two of those can be many that
    /// orders had which nobody paid.
    pub async fn skip_paid(&mut self, chain: &dyn ElectrumPort) -> Result<(), ObserverError> {
        let mut looked = self.index;
        while looked < self.index + WALLET_GAP {
            let indexes = looked..self.index + WALLET_GAP;
            looked = indexes.end;
            let next = indexes
                .clone()
                .map(|index| Ok(ObservationTarget::new(self.address(index)?, None)))
                .collect::<Result<Vec<_>, PersistenceError>>()
                .map_err(|_| ObserverError::InvalidObservation)?;
            let paid = chain.paid(&next).await?;
            let paid = indexes
                .zip(&next)
                .filter(|(_, next)| paid.contains(next.address()));
            if let Some((index, _)) = paid.last() {
                self.index = index + 1;
            }
        }
        Ok(())
    }

    fn address(&self, index: i64) -> Result<String, PersistenceError> {
        let (xpub, account) = (&self.account.xpub, self.account.account_index);
        derive_bip84_p2wpkh_address(xpub, account, self.network, index)
            .map_err(|_| PersistenceError::CorruptOrMissing)
    }
}
