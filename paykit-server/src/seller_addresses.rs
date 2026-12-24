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
/// How many addresses in a row have to be unpaid. After a restore, new orders also leave out this
/// many: a lost order whose request never went out can have had one of them.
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

    /// Moves past the last address that somebody has paid to.
    pub async fn skip_paid(&mut self, chain: &dyn ElectrumPort) -> Result<(), ObserverError> {
        loop {
            let next = (self.index..self.index + MARGIN)
                .map(|index| Ok(ObservationTarget::new(self.address(index)?, None)))
                .collect::<Result<Vec<_>, PersistenceError>>()
                .map_err(|_| ObserverError::InvalidObservation)?;
            let outputs = chain.observations(&next).await?;
            let is_paid = |target: &ObservationTarget| {
                let mut outputs = outputs.iter();
                outputs.any(|output| output.address == target.address())
            };
            let Some(last) = (self.index..)
                .zip(&next)
                .filter(|(_, next)| is_paid(next))
                .last()
            else {
                return Ok(());
            };
            self.index = last.0 + 1;
        }
    }

    fn address(&self, index: i64) -> Result<String, PersistenceError> {
        let (xpub, account) = (&self.account.xpub, self.account.account_index);
        derive_bip84_p2wpkh_address(xpub, account, self.network, index)
            .map_err(|_| PersistenceError::CorruptOrMissing)
    }
}
