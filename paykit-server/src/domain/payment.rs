//! The time a payment has to start, and the Bitcoin outpoint that pays an invoice.

use std::{fmt, time::Duration};

use bitcoin::OutPoint;
use thiserror::Error;

/// How long a payment can take from its start until the server first sees it. An order of the Shop
/// counts as paid by that moment, so a payment started later than this before the deadline would
/// come too late: the buyer's money would be gone without an order.
const SEEN_WITHIN: Duration = Duration::from_secs(60);

/// How long a buyer can start to pay an order of the Shop that has this long to be paid. An order
/// with less than two minutes keeps half of them.
pub fn time_to_start(window: Duration) -> Duration {
    window - SEEN_WITHIN.min(window / 2)
}

/// A Bitcoin transaction output identity used by direct observation.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct BitcoinOutpoint {
    txid: String,
    vout: u32,
}

impl fmt::Debug for BitcoinOutpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BitcoinOutpoint(<redacted>)")
    }
}

impl BitcoinOutpoint {
    /// Validates a lowercase 64-character ASCII-hex transaction ID and output index.
    pub fn new(txid: &str, vout: u32) -> Result<Self, BitcoinOutpointError> {
        if txid.len() != 64
            || !txid
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        {
            return Err(BitcoinOutpointError::InvalidTxid);
        }

        Ok(Self {
            txid: txid.to_owned(),
            vout,
        })
    }

    /// Returns the validated lowercase transaction ID.
    pub fn txid(&self) -> &str {
        &self.txid
    }

    /// Returns the transaction output index.
    pub fn vout(&self) -> u32 {
        self.vout
    }

    /// Canonicalizes an outpoint already parsed by the Bitcoin provider.
    pub fn from_bitcoin(outpoint: OutPoint) -> Self {
        Self {
            txid: outpoint.txid.to_string(),
            vout: outpoint.vout,
        }
    }

    pub(crate) fn canonical_text(&self) -> String {
        format!("{}:{}", self.txid, self.vout)
    }
}

/// Error returned while parsing an observed-payment outpoint.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum BitcoinOutpointError {
    /// The transaction ID was not exactly 64 lowercase ASCII-hex characters.
    #[error("txid must be 64 lowercase ASCII hex characters")]
    InvalidTxid,
}
