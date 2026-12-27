//! Direct Arbitrum USDT0 receipts and Paykit ERC-20 account attestations.

use std::{
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};

use alloy_primitives::{Address, B256, U256};
use alloy_sol_types::{SolStruct, eip712_domain, sol};
use secp256k1::{
    Message, Secp256k1,
    ecdsa::{RecoverableSignature, RecoveryId},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use time::OffsetDateTime;
use tokio::sync::Mutex;

use crate::domain::receiving::{USDT_CHAIN_ID, USDT_TOKEN, UsdtAddress};

sol! {
    struct RequestBinding {
        string payer;
        string payee;
        string paymentAppId;
        string paymentRequestId;
        string paymentReference;
        string paymentEndpointIdentifier;
        string periodStartsAt;
        string periodEndsAt;
        string conversionQuoteId;
    }
    struct Erc20Payment {
        bytes32 transactionHash;
        uint256 receiptLogIndex;
        RequestBinding request;
    }
}

/// Unknown members are ignored.
#[derive(Deserialize)]
struct Proof {
    #[serde(rename = "type")]
    kind: String,
    chain_id: String,
    transaction_hash: String,
    receipt_log_index: String,
    signature: String,
}

/// Only this module can construct verified receipt facts.
pub struct VerifiedTransfer {
    pub(crate) identity: String,
    pub amount: u64,
    pub timestamp: OffsetDateTime,
    pub(crate) confirmations: u32,
    pub(crate) finalized: bool,
    pub(crate) sender: [u8; 20],
}

/// How long before its request the block with a payment can be dated: its clock isn't the server's.
/// Paykit is told the same, for all of the seller's apps.
pub const EARLY_BLOCK: time::Duration = time::Duration::hours(2);

/// What an order asks of the transfer that pays it.
pub struct OrderTerms {
    pub amount: u64,
    pub requested_at: OffsetDateTime,
    pub deadline: OffsetDateTime,
}

/// What a transfer to the address of an order means for the order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fit {
    /// It is more than [`EARLY_BLOCK`] older than the request, so it paid something else. All orders
    /// of a seller share one address, which also takes ordinary transfers.
    Older,
    /// Too small or too late to pay the order.
    Fails,
    /// It can pay the order alone.
    Pays,
}

impl VerifiedTransfer {
    /// The one place that decides whether a transfer can pay an order.
    pub fn fit(&self, order: &OrderTerms) -> Fit {
        if self.timestamp < order.requested_at - EARLY_BLOCK {
            Fit::Older
        } else if self.amount == 0 || self.amount < order.amount || self.timestamp > order.deadline
        {
            Fit::Fails
        } else {
            Fit::Pays
        }
    }
}

/// The transfer that a proof names, and the account that signed the proof. Whether there is such
/// a transfer, and whether that account made it, only the chain can tell.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedTransfer {
    pub(crate) identity: String,
    pub(crate) sender: [u8; 20],
}

/// What a buyer's proof says about a request.
#[derive(Clone, Debug)]
pub struct ProvenTransfer {
    pub signed: SignedTransfer,
    /// When the seller's app made the request. Paykit goes by this time too.
    pub requested_at: OffsetDateTime,
    /// Whether Paykit has credited it to the request.
    pub credited: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerificationError {
    InvalidProof,
    Unavailable,
}

#[derive(Clone)]
pub struct ArbitrumVerifier {
    client: reqwest::Client,
    url: url::Url,
    chain_tip: Arc<Mutex<Option<(Instant, ChainTip)>>>,
}

const CHAIN_TIP_TTL: Duration = Duration::from_secs(5);

/// How much earlier than the server's proposal record time a transfer's block
/// timestamp can be and still pay the request. Arbitrum allows block timestamps
/// up to 24 hours behind the current time
/// (<https://docs.arbitrum.io/build-decentralized-apps/arbitrum-vs-ethereum/block-numbers-and-time>);
/// five more minutes cover this server's clock skew.
pub const PROPOSAL_TIME_TOLERANCE: time::Duration = time::Duration::minutes(24 * 60 + 5);

/// The earliest block time that pays a Payment Request: `window_start`, or the
/// server's earliest record of its proposal less [`PROPOSAL_TIME_TOLERANCE`]
/// when that is later. Chain time has whole-second resolution, so the result is
/// too. `None` until the proposal time is recorded, as for a lifecycle row from
/// before the server kept it: no evidence pays the request until then, though
/// its receipts are still kept.
pub fn payment_window_start(
    window_start: OffsetDateTime,
    proposal_recorded_at: Option<OffsetDateTime>,
) -> Option<OffsetDateTime> {
    let bound = proposal_recorded_at?.checked_sub(PROPOSAL_TIME_TOLERANCE)?;
    window_start.max(bound).replace_nanosecond(0).ok()
}

#[derive(Clone, Copy)]
struct ChainTip {
    head: u64,
    finalized: Option<u64>,
}

#[derive(Clone)]
pub(crate) struct PaymentCandidate {
    pub(crate) identity: String,
    hash: B256,
    index: usize,
    sender: Option<Address>,
}

impl PaymentCandidate {
    /// `sender` is the account that signed the proof. Without it, any account may have sent the
    /// transfer.
    pub(crate) fn from_observation(
        identity: &str,
        sender: Option<[u8; 20]>,
    ) -> Result<Self, VerificationError> {
        let mut parts = identity.split(':');
        let (Some(chain), Some(hash), Some(index), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(VerificationError::InvalidProof);
        };
        if chain != USDT_CHAIN_ID {
            return Err(VerificationError::InvalidProof);
        }
        let hash = B256::from_str(canonical_hex(hash, 32)?)
            .map_err(|_| VerificationError::InvalidProof)?;
        let index = index
            .parse::<usize>()
            .map_err(|_| VerificationError::InvalidProof)?;
        if identity != transfer_identity(hash, index) {
            return Err(VerificationError::InvalidProof);
        }
        Ok(Self {
            identity: identity.to_owned(),
            hash,
            index,
            sender: sender.map(Address::from),
        })
    }
}

impl ArbitrumVerifier {
    pub fn new(url: url::Url) -> Result<Self, VerificationError> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| VerificationError::Unavailable)?;
        Ok(Self {
            client,
            url,
            chain_tip: Arc::new(Mutex::new(None)),
        })
    }

    async fn chain_tip(&self, minimum_block: u64) -> Result<ChainTip, VerificationError> {
        // Share one bounded snapshot across creators and coalesce concurrent refreshes.
        let mut cached = self.chain_tip.lock().await;
        if let Some((read_at, tip)) = *cached
            && read_at.elapsed() < CHAIN_TIP_TTL
            && tip.head >= minimum_block
        {
            return Ok(tip);
        }
        *cached = None;
        let read_at = Instant::now();
        if quantity(&self.call("eth_chainId", json!([])).await?)? != 42161 {
            return Err(VerificationError::Unavailable);
        }
        let finalized = self
            .call("eth_getBlockByNumber", json!(["finalized", false]))
            .await?;
        let finalized = if finalized.is_null() {
            None
        } else {
            Some(quantity(&finalized["number"])?)
        };
        let head = quantity(&self.call("eth_blockNumber", json!([])).await?)?;
        if head < minimum_block || finalized.is_some_and(|block| block > head) {
            return Err(VerificationError::Unavailable);
        }
        let tip = ChainTip { head, finalized };
        *cached = Some((read_at, tip));
        Ok(tip)
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, VerificationError> {
        let mut response = self
            .client
            .post(self.url.clone())
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .await
            .map_err(|_| VerificationError::Unavailable)?
            .error_for_status()
            .map_err(|_| VerificationError::Unavailable)?;
        let mut bytes = Vec::new();
        // Oversized receipts remain retryable; no truncated evidence is accepted.
        const RESPONSE_LIMIT: usize = 8 * 1024 * 1024;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| VerificationError::Unavailable)?
        {
            if bytes.len().saturating_add(chunk.len()) > RESPONSE_LIMIT {
                return Err(VerificationError::Unavailable);
            }
            bytes.extend_from_slice(&chunk);
        }
        let value: Value =
            serde_json::from_slice(&bytes).map_err(|_| VerificationError::Unavailable)?;
        if value["id"] != 1 || value["jsonrpc"] != "2.0" || value.get("error").is_some() {
            return Err(VerificationError::Unavailable);
        }
        value
            .get("result")
            .cloned()
            .ok_or(VerificationError::Unavailable)
    }

    /// `None`: the transfer isn't in the chain, or not any more. It can still come.
    pub async fn verify_signed(
        &self,
        recipient: &UsdtAddress,
        signed: &SignedTransfer,
    ) -> Result<Option<VerifiedTransfer>, VerificationError> {
        let candidate = PaymentCandidate::from_observation(&signed.identity, Some(signed.sender))?;
        self.verify_candidate(recipient, &candidate).await
    }

    pub(crate) async fn verify_candidate(
        &self,
        recipient: &UsdtAddress,
        candidate: &PaymentCandidate,
    ) -> Result<Option<VerifiedTransfer>, VerificationError> {
        let hash = candidate.hash;
        let index = candidate.index;
        let mut tip = self.chain_tip(0).await?;
        let receipt = self
            .call("eth_getTransactionReceipt", json!([hash]))
            .await?;
        if receipt.is_null() {
            return Ok(None);
        }
        if parse_hash(&receipt["transactionHash"])? != hash {
            return Err(VerificationError::Unavailable);
        }
        let number = quantity(&receipt["blockNumber"])?;
        if tip.head < number {
            tip = self.chain_tip(number).await?;
        }
        let block = self
            .call(
                "eth_getBlockByNumber",
                json!([format!("0x{number:x}"), false]),
            )
            .await?;
        if block.is_null() || parse_hash(&receipt["blockHash"])? != parse_hash(&block["hash"])? {
            return Ok(None);
        }
        if quantity(&block["number"])? != number {
            return Err(VerificationError::Unavailable);
        }
        if quantity(&receipt["status"])? != 1 {
            return Err(VerificationError::InvalidProof);
        }
        let timestamp = i64::try_from(quantity(&block["timestamp"])?)
            .ok()
            .and_then(|value| OffsetDateTime::from_unix_timestamp(value).ok())
            .ok_or(VerificationError::Unavailable)?;
        let logs = receipt["logs"]
            .as_array()
            .ok_or(VerificationError::Unavailable)?;
        let log = logs.get(index).ok_or(VerificationError::InvalidProof)?;
        if log["removed"] == true
            || log["transactionHash"] != format!("{hash:#x}")
            || log["blockHash"] != receipt["blockHash"]
        {
            return Ok(None);
        }
        let (sender, paid_to, amount) = transfer_event(log)?;
        if candidate.sender.is_some_and(|known| known != sender)
            || paid_to != recipient.address()
            || amount == 0
        {
            return Err(VerificationError::InvalidProof);
        }
        let confirmations = tip
            .head
            .checked_sub(number)
            .and_then(|n| n.checked_add(1))
            .and_then(|n| u32::try_from(n).ok())
            .ok_or(VerificationError::Unavailable)?;
        let finalized = tip.finalized.is_some_and(|block| block >= number);
        Ok(Some(VerifiedTransfer {
            identity: candidate.identity.clone(),
            amount,
            timestamp,
            confirmations,
            finalized,
            sender: sender.into_array(),
        }))
    }
}

fn transfer_identity(hash: B256, index: usize) -> String {
    format!("{USDT_CHAIN_ID}:{hash:#x}:{index}")
}

/// The transfer a proof names, before its signature is checked.
struct NamedTransfer {
    hash: B256,
    index: usize,
    signature: Vec<u8>,
}

/// The identity of the transfer a proof names, without checking its signature or the chain.
pub(crate) fn named_identity(proof: &Map<String, Value>) -> Result<String, VerificationError> {
    let transfer = named_transfer(proof)?;
    Ok(transfer_identity(transfer.hash, transfer.index))
}

fn named_transfer(proof: &Map<String, Value>) -> Result<NamedTransfer, VerificationError> {
    let invalid = VerificationError::InvalidProof;
    let proof: Proof = serde_json::from_value(Value::Object(proof.clone())).map_err(|_| invalid)?;
    if proof.kind != "erc20-transfer-eip712" || proof.chain_id != USDT_CHAIN_ID {
        return Err(invalid);
    }
    let hash: B256 = canonical_hex(&proof.transaction_hash, 32)?
        .parse()
        .map_err(|_| invalid)?;
    let index_text = &proof.receipt_log_index;
    if index_text.is_empty()
        || (index_text.len() > 1 && index_text.starts_with('0'))
        || !index_text.bytes().all(|c| c.is_ascii_digit())
    {
        return Err(invalid);
    }
    let index = index_text
        .parse::<u32>()
        .ok()
        .and_then(|index| usize::try_from(index).ok())
        .ok_or(invalid)?;
    let signature =
        alloy_primitives::hex::decode(canonical_hex(&proof.signature, 65)?).map_err(|_| invalid)?;
    Ok(NamedTransfer {
        hash,
        index,
        signature,
    })
}

/// The transfer a proof names, with the account that signed it for `request`.
pub(crate) fn signed_transfer(
    proof: &Map<String, Value>,
    request: RequestBinding,
) -> Result<SignedTransfer, VerificationError> {
    let invalid = VerificationError::InvalidProof;
    let NamedTransfer {
        hash,
        index,
        signature,
    } = named_transfer(proof)?;
    let digest = Erc20Payment {
        transactionHash: hash,
        receiptLogIndex: U256::from(index),
        request,
    }
    .eip712_signing_hash(
        &eip712_domain! { name: "Paykit ERC20 Payment", version: "1", chain_id: 42161, },
    );
    let recovery = match signature[64] {
        27 => 0,
        28 => 1,
        _ => return Err(invalid),
    };
    let signature = RecoverableSignature::from_compact(
        &signature[..64],
        RecoveryId::from_i32(recovery).map_err(|_| invalid)?,
    )
    .map_err(|_| invalid)?;
    let standard = signature.to_standard();
    let mut normalized = standard;
    normalized.normalize_s();
    if standard != normalized {
        return Err(invalid);
    }
    let public = Secp256k1::verification_only()
        .recover_ecdsa(&Message::from_digest(digest.0), &signature)
        .map_err(|_| invalid)?;
    let sender = Address::from_slice(
        &alloy_primitives::keccak256(&public.serialize_uncompressed()[1..])[12..],
    );
    Ok(SignedTransfer {
        identity: transfer_identity(hash, index),
        sender: sender.into_array(),
    })
}

/// The sender, the recipient and the amount of a USDT `Transfer` event.
fn transfer_event(log: &Value) -> Result<(Address, Address, u64), VerificationError> {
    let invalid = VerificationError::InvalidProof;
    let topics = log["topics"]
        .as_array()
        .filter(|topics| topics.len() == 3)
        .ok_or(invalid)?;
    if Address::from_str(log["address"].as_str().ok_or(invalid)?).map_err(|_| invalid)?
        != Address::from_str(USDT_TOKEN).map_err(|_| invalid)?
        || parse_hash(&topics[0])?
            != alloy_primitives::keccak256("Transfer(address,address,uint256)")
    {
        return Err(invalid);
    }
    let data = log["data"].as_str().ok_or(invalid)?;
    let amount = U256::from_be_bytes(
        B256::from_str(canonical_hex(data, 32)?)
            .map_err(|_| invalid)?
            .0,
    );
    let account = |topic| {
        let word = parse_hash(topic)?;
        let account = Address::from_word(word);
        (account.into_word() == word)
            .then_some(account)
            .ok_or(invalid)
    };
    Ok((
        account(&topics[1])?,
        account(&topics[2])?,
        u64::try_from(amount).map_err(|_| invalid)?,
    ))
}

fn canonical_hex(value: &str, bytes: usize) -> Result<&str, VerificationError> {
    if value.len() != 2 + bytes * 2
        || !value.starts_with("0x")
        || !value[2..]
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err(VerificationError::InvalidProof);
    }
    Ok(value)
}

fn parse_hash(value: &Value) -> Result<B256, VerificationError> {
    value
        .as_str()
        .and_then(|v| B256::from_str(v).ok())
        .ok_or(VerificationError::Unavailable)
}

fn quantity(value: &Value) -> Result<u64, VerificationError> {
    value
        .as_str()
        .and_then(|v| v.strip_prefix("0x"))
        .and_then(|v| u64::from_str_radix(v, 16).ok())
        .ok_or(VerificationError::Unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An address in a topic of an event is padded with zeros.
    #[test]
    fn a_transfer_between_anything_but_two_addresses_is_none() {
        let address = |first: &str| format!("0x{first}{}{}", "0".repeat(22), "11".repeat(20));
        let transfer = |from: &str, to: &str| {
            let kind = alloy_primitives::keccak256("Transfer(address,address,uint256)");
            transfer_event(&json!({
                "address": USDT_TOKEN,
                "topics": [format!("{kind:#x}"), address(from), address(to)],
                "data": format!("0x{:064x}", 5),
            }))
        };
        let account = Address::repeat_byte(0x11);
        assert_eq!(transfer("00", "00"), Ok((account, account, 5)));
        for (from, to) in [("01", "00"), ("00", "80")] {
            assert_eq!(transfer(from, to), Err(VerificationError::InvalidProof));
        }
    }

    /// The parts of a second count, as for Paykit, although the chain gives none.
    #[test]
    fn a_transfer_can_be_two_hours_older_than_the_request_and_not_newer_than_its_deadline() {
        let requested_at = OffsetDateTime::from_unix_timestamp(1_797_854_400).unwrap();
        let order = OrderTerms {
            amount: 5,
            requested_at: requested_at + time::Duration::milliseconds(999),
            deadline: requested_at + time::Duration::hours(1),
        };
        let fit = |amount, seconds| {
            let transfer = VerifiedTransfer {
                identity: String::new(),
                amount,
                timestamp: requested_at + time::Duration::seconds(seconds),
                confirmations: 1,
                finalized: false,
                sender: [0; 20],
            };
            transfer.fit(&order)
        };
        assert_eq!(fit(5, -7_200), Fit::Older);
        assert_eq!(fit(5, -7_199), Fit::Pays);
        assert_eq!(fit(5, 3_600), Fit::Pays);
        assert_eq!(fit(5, 3_601), Fit::Fails);
        assert_eq!(fit(4, 0), Fit::Fails);
        assert_eq!(fit(6, 0), Fit::Pays);
    }

    #[test]
    fn the_payment_window_opens_no_earlier_than_the_proposal_less_tolerance() {
        let start = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap()
            + time::Duration::milliseconds(400);
        let floored = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        // No recorded proposal: nothing pays the request yet.
        assert_eq!(payment_window_start(start, None), None);
        // A proposal recorded within the tolerance leaves the window as it was.
        assert_eq!(
            payment_window_start(start, Some(start + time::Duration::hours(1))),
            Some(floored)
        );
        // A proposal recorded later moves it to that time less the tolerance.
        let late = start + time::Duration::days(2);
        assert_eq!(
            payment_window_start(start, Some(late)),
            Some(
                (late - PROPOSAL_TIME_TOLERANCE)
                    .replace_nanosecond(0)
                    .unwrap()
            )
        );
    }
}
