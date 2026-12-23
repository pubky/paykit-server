//! Direct Arbitrum USDT0 receipts and Paykit ERC-20 account attestations.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};

use alloy_primitives::{Address, B256, U256};
use alloy_sol_types::{SolStruct, eip712_domain, sol};
use paykit_sdk::PaymentProofRecord;
use secp256k1::{
    Message, Secp256k1,
    ecdsa::{RecoverableSignature, RecoveryId},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use time::OffsetDateTime;
use tokio::sync::Mutex;

use crate::domain::receiving::{USDT_CHAIN_ID, USDT_ENDPOINT, USDT_TOKEN, UsdtAddress};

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

/// Context resolved from the authenticated request and persisted invoice.
pub struct PaymentContext<'a> {
    pub payer: &'a str,
    pub payee: &'a str,
    pub request_id: &'a str,
    pub reference: &'a str,
    pub recipient: &'a UsdtAddress,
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
    pub(crate) signed: SignedTransfer,
    /// When the seller's app made the request. Paykit goes by this time too.
    pub(crate) requested_at: OffsetDateTime,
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
    scans: Arc<Mutex<ScanCache>>,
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

const MAX_REQUEST_PROOFS: usize = 128;
pub(crate) const MAX_SCAN_CANDIDATES: usize = 8;
const MAX_SCAN_REQUESTS: usize = 1024;
const UNMATCHED_RETRY_DELAY: Duration = Duration::from_secs(15);
const SCAN_IDLE_TTL: Duration = Duration::from_secs(5 * 60);

struct ScanState {
    fingerprint: blake3::Hash,
    // None reserves a slot whose first scan has not run.
    cursor: Option<usize>,
    sweep_complete: bool,
    retry_at: Instant,
    last_used: Instant,
}

#[derive(Default)]
struct ScanCache {
    requests: HashMap<blake3::Hash, ScanState>,
    waiting: Option<(blake3::Hash, blake3::Hash)>,
    last_admitted: Option<blake3::Hash>,
}

impl ScanCache {
    fn oldest_ready(&self, now: Instant, current: blake3::Hash) -> Option<blake3::Hash> {
        self.requests
            .iter()
            .filter(|(key, state)| {
                **key != current
                    && state.retry_at <= now
                    && (state.cursor.is_none()
                        || state.sweep_complete
                        || now.duration_since(state.last_used) >= SCAN_IDLE_TTL)
            })
            .min_by_key(|(_, state)| state.last_used)
            .map(|(key, _)| *key)
    }

    fn defer(&mut self, key: blake3::Hash, fingerprint: blake3::Hash) {
        // Circular key order prevents a stable reconciliation order from starving later requests.
        let rank = |key: blake3::Hash| {
            (
                self.last_admitted
                    .is_some_and(|last| key.as_bytes() <= last.as_bytes()),
                *key.as_bytes(),
            )
        };
        if self
            .waiting
            .is_none_or(|(waiting, _)| rank(key) <= rank(waiting))
        {
            self.waiting = Some((key, fingerprint));
        }
    }
}

#[derive(Clone)]
pub(crate) struct PaymentCandidate {
    pub(crate) identity: String,
    hash: B256,
    index: usize,
    senders: BTreeSet<Address>,
}

impl PaymentCandidate {
    pub(crate) fn from_proofs(
        context: &PaymentContext<'_>,
        proofs: &[PaymentProofRecord],
    ) -> Option<BTreeMap<String, Self>> {
        if proofs.len() > MAX_REQUEST_PROOFS {
            return None;
        }
        let mut candidates = BTreeMap::<String, PaymentCandidate>::new();
        for record in proofs {
            if let Ok(candidate) = parse_proof(context, record) {
                candidates
                    .entry(candidate.identity.clone())
                    .and_modify(|known| known.senders.extend(&candidate.senders))
                    .or_insert(candidate);
            }
        }
        Some(candidates)
    }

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
            senders: sender.map(Address::from).into_iter().collect(),
        })
    }
}

pub(crate) struct PaymentScan {
    key: blake3::Hash,
    fingerprint: blake3::Hash,
    pub(crate) candidates: Vec<PaymentCandidate>,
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
            scans: Arc::new(Mutex::new(ScanCache::default())),
        })
    }

    pub(crate) async fn payment_scan(
        &self,
        context: &PaymentContext<'_>,
        proofs: &[PaymentProofRecord],
    ) -> Option<PaymentScan> {
        self.payment_scan_at(context, proofs, Instant::now()).await
    }

    async fn payment_scan_at(
        &self,
        context: &PaymentContext<'_>,
        proofs: &[PaymentProofRecord],
        now: Instant,
    ) -> Option<PaymentScan> {
        // Keep all attestations for an event together; partial sets can hide its valid signer.
        if proofs.len() > MAX_REQUEST_PROOFS {
            return None;
        }
        let key = blake3::hash(
            &serde_json::to_vec(&(
                context.payer,
                context.payee,
                context.request_id,
                context.reference,
                context.recipient,
            ))
            .expect("payment context is serializable"),
        );
        let fingerprint = proof_fingerprint(proofs);
        let mut scan = PaymentScan {
            key,
            fingerprint,
            candidates: Vec::new(),
        };
        if proofs.is_empty() {
            return Some(scan);
        }
        let mut cache = self.scans.lock().await;
        if cache
            .requests
            .get(&key)
            .is_none_or(|state| state.cursor.is_some())
            && let Some((waiting, fingerprint)) = cache.waiting
            && let Some(oldest) = cache.oldest_ready(now, key)
        {
            cache.requests.remove(&oldest);
            cache.requests.insert(
                waiting,
                ScanState {
                    fingerprint,
                    cursor: None,
                    sweep_complete: false,
                    retry_at: now + UNMATCHED_RETRY_DELAY,
                    last_used: now,
                },
            );
            cache.waiting = None;
            cache.last_admitted = Some(waiting);
        }
        if !cache.requests.contains_key(&key) && cache.requests.len() >= MAX_SCAN_REQUESTS {
            let Some(oldest) = cache.oldest_ready(now, key) else {
                cache.defer(key, fingerprint);
                return Some(scan);
            };
            cache.requests.remove(&oldest);
        }
        let state = cache.requests.entry(key).or_insert(ScanState {
            fingerprint,
            cursor: None,
            sweep_complete: false,
            retry_at: now,
            last_used: now,
        });
        if state.fingerprint != fingerprint {
            state.fingerprint = fingerprint;
            state.retry_at = now;
            state.cursor = None;
            state.sweep_complete = false;
        }
        state.last_used = now;
        if state.retry_at > now && state.cursor.is_some() {
            return Some(scan);
        }
        let cursor = state.cursor.unwrap_or(0);
        // Proof count bounds a full sweep even when several proofs share one event.
        state.sweep_complete |= cursor.saturating_add(MAX_SCAN_CANDIDATES) >= proofs.len();
        state.cursor = Some(cursor.wrapping_add(MAX_SCAN_CANDIDATES));
        state.retry_at = now + UNMATCHED_RETRY_DELAY;
        drop(cache);

        let candidates = PaymentCandidate::from_proofs(context, proofs)?;
        let candidates: Vec<_> = candidates.into_values().collect();
        if !candidates.is_empty() {
            let cursor = cursor % candidates.len();
            scan.candidates = (0..candidates.len().min(MAX_SCAN_CANDIDATES))
                .map(|offset| candidates[(cursor + offset) % candidates.len()].clone())
                .collect();
        }
        Some(scan)
    }

    pub(crate) async fn finish_payment_scan(&self, scan: &PaymentScan, all_observed: bool) {
        if all_observed
            && !scan.candidates.is_empty()
            && let Some(state) = self.scans.lock().await.requests.get_mut(&scan.key)
            && state.fingerprint == scan.fingerprint
        {
            state.retry_at = Instant::now();
        }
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

    /// Missing receipts and reorgs are pending observations, never payment failures.
    pub async fn verify(
        &self,
        context: &PaymentContext<'_>,
        record: &PaymentProofRecord,
    ) -> Result<Option<VerifiedTransfer>, VerificationError> {
        self.verify_candidate(context.recipient, &parse_proof(context, record)?)
            .await
    }

    /// As [`Self::verify`], for a proof whose signature was checked before.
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
        if !(candidate.senders.is_empty() || candidate.senders.contains(&sender))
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

fn proof_fingerprint(proofs: &[PaymentProofRecord]) -> blake3::Hash {
    let bindings: Vec<_> = proofs
        .iter()
        .map(|proof| {
            (
                &proof.payment_app_id,
                &proof.payment_endpoint_identifier,
                &proof.payment_reference,
                &proof.billing_period,
                &proof.conversion_quote_id,
                &proof.proof,
            )
        })
        .collect();
    blake3::hash(&serde_json::to_vec(&bindings).expect("payment proofs are serializable"))
}

/// Validates account attestation before looking up a durable observation.
pub fn payment_identity(
    context: &PaymentContext<'_>,
    record: &PaymentProofRecord,
) -> Result<String, VerificationError> {
    Ok(parse_proof(context, record)?.identity)
}

fn transfer_identity(hash: B256, index: usize) -> String {
    format!("{USDT_CHAIN_ID}:{hash:#x}:{index}")
}

fn parse_proof(
    context: &PaymentContext<'_>,
    record: &PaymentProofRecord,
) -> Result<PaymentCandidate, VerificationError> {
    let invalid = VerificationError::InvalidProof;
    if record.payment_app_id.as_str() != crate::config::PAYKIT_APP_ID
        || record.payment_endpoint_identifier != USDT_ENDPOINT
        || record.payment_reference != context.reference
        || record.billing_period.is_some()
        || record.conversion_quote_id.is_some()
    {
        return Err(invalid);
    }
    let signed = signed_transfer(
        &record.proof,
        RequestBinding {
            payer: context.payer.into(),
            payee: context.payee.into(),
            paymentAppId: crate::config::PAYKIT_APP_ID.into(),
            paymentRequestId: context.request_id.into(),
            paymentReference: context.reference.into(),
            paymentEndpointIdentifier: USDT_ENDPOINT.into(),
            periodStartsAt: String::new(),
            periodEndsAt: String::new(),
            conversionQuoteId: String::new(),
        },
    )?;
    PaymentCandidate::from_observation(&signed.identity, Some(signed.sender))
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

    /// Byte length of the largest Payment Proof a reader's wallet can send for
    /// this server's USDT method, as `submit_payment_proof` would queue it.
    /// Variable fields take their longest values: the reader's App ID, the
    /// Allowance ID an automatic payment may add, the transaction hash and
    /// signature lengths of the ERC-20 profile, and the 78 digits of the
    /// largest uint256 receipt log index.
    fn largest_usdt_payment_proof_len(payment_reference: &str) -> usize {
        let proof = json!({
            "type": "erc20-transfer-eip712",
            "chain_id": USDT_CHAIN_ID,
            "transaction_hash": format!("0x{}", "f".repeat(64)),
            "receipt_log_index": U256::MAX.to_string(),
            "signature": format!("0x{}", "f".repeat(130)),
        });
        let Value::Object(proof) = proof else {
            unreachable!("the proof is a JSON object")
        };
        paykit_sdk::payment_proof_event_len(
            &paykit_lib::PaykitAppId::new("a".repeat(64)).unwrap(),
            &paykit_lib::PaymentReference::new(payment_reference.to_owned()).unwrap(),
            paykit_sdk::PaymentProofSubmission {
                billing_period: None,
                payment_app_id: paykit_lib::PaykitAppId::new(crate::config::PAYKIT_APP_ID).unwrap(),
                payment_endpoint_identifier: paykit_lib::PaymentEndpointIdentifier::new(
                    USDT_ENDPOINT,
                )
                .unwrap(),
                conversion_quote_id: None,
                proof,
                allowance_id: Some(paykit_lib::AllowanceId::new_v4()),
            },
        )
        .unwrap()
    }

    #[test]
    fn the_largest_usdt_payment_proof_fits_one_private_message() {
        // The server's Payment References are hyphenated UUIDs.
        let reference = uuid::Uuid::new_v4().hyphenated().to_string();
        let len = largest_usdt_payment_proof_len(&reference);
        assert!(
            len <= paykit_lib::pubky_noise::snow_crypto::PUBKY_NOISE_MSG_LEN,
            "{len} bytes"
        );
        assert_eq!(U256::MAX.to_string().len(), 78);
    }

    #[test]
    fn the_usdt_payment_proof_budget_catches_a_proof_that_does_not_fit() {
        let longest_reference = "r".repeat(paykit_lib::PAYMENT_REFERENCE_MAX_LEN);
        let len = largest_usdt_payment_proof_len(&longest_reference);
        assert!(
            len > paykit_lib::pubky_noise::snow_crypto::PUBKY_NOISE_MSG_LEN,
            "{len} bytes"
        );
    }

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

    fn recoverable_proof() -> PaymentProofRecord {
        let signature = Secp256k1::new().sign_ecdsa_recoverable(
            &Message::from_digest([1; 32]),
            &secp256k1::SecretKey::from_slice(&[1; 32]).unwrap(),
        );
        let (recovery, compact) = signature.serialize_compact();
        let mut signature = compact.to_vec();
        signature.push(27 + recovery.to_i32() as u8);
        serde_json::from_value(json!({
            "event_id": "00000000-0000-4000-8000-000000000001", "stream_item_id": 1,
            "payment_reference": "payment", "payment_app_id": "paykit-server",
            "payment_endpoint_identifier": USDT_ENDPOINT,
            "recorded_at": "2026-10-07T00:00:00Z",
            "proof": {
                "type": "erc20-transfer-eip712", "chain_id": USDT_CHAIN_ID,
                "transaction_hash": format!("0x{}", "11".repeat(32)),
                "receipt_log_index": "0",
                "signature": format!("0x{}", alloy_primitives::hex::encode(signature)),
            }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn scan_capacity_preserves_active_retry_delays() {
        let verifier = ArbitrumVerifier::new("http://127.0.0.1:1".parse().unwrap()).unwrap();
        let recipient =
            UsdtAddress::try_from("0x2222222222222222222222222222222222222222".to_owned()).unwrap();
        let context = PaymentContext {
            payer: "payer",
            payee: "payee",
            request_id: "0",
            reference: "payment",
            recipient: &recipient,
        };
        let proofs = [recoverable_proof()];
        let mut admitted = Vec::new();
        for _ in 0..2 {
            let mut candidates = 0;
            for index in 0..=MAX_SCAN_REQUESTS {
                let request_id = index.to_string();
                let scan = verifier
                    .payment_scan(
                        &PaymentContext {
                            request_id: &request_id,
                            ..context
                        },
                        &proofs,
                    )
                    .await
                    .unwrap();
                candidates += scan.candidates.len();
                verifier.finish_payment_scan(&scan, false).await;
            }
            admitted.push(candidates);
        }
        assert_eq!(admitted, [MAX_SCAN_REQUESTS, 0]);
        assert_eq!(
            verifier.scans.lock().await.requests.len(),
            MAX_SCAN_REQUESTS
        );

        // A retained request keeps its slot even when it is the only eligible victim.
        let retained = verifier.payment_scan(&context, &proofs).await.unwrap();
        verifier
            .scans
            .lock()
            .await
            .requests
            .get_mut(&retained.key)
            .unwrap()
            .retry_at = Instant::now();
        let mut corrected = proofs.clone();
        corrected[0]
            .proof
            .insert("receipt_log_index".into(), json!("1"));
        let corrected_scan = verifier.payment_scan(&context, &corrected).await.unwrap();
        assert_eq!(corrected_scan.candidates.len(), 1);
        verifier.finish_payment_scan(&corrected_scan, true).await;

        // A completed scan releases its slot without evicting any active cooldown.
        let pending_id = MAX_SCAN_REQUESTS.to_string();
        let pending = PaymentContext {
            request_id: &pending_id,
            ..context
        };
        let scan = verifier.payment_scan(&pending, &proofs).await.unwrap();
        assert_eq!(scan.candidates.len(), 1);
        assert_eq!(
            verifier.scans.lock().await.requests.len(),
            MAX_SCAN_REQUESTS
        );
        assert!(
            verifier
                .payment_scan(&pending, &proofs)
                .await
                .unwrap()
                .candidates
                .is_empty()
        );

        // Once its delay expires, an unchanged request can retry normally.
        verifier
            .scans
            .lock()
            .await
            .requests
            .get_mut(&scan.key)
            .unwrap()
            .retry_at = Instant::now();
        assert_eq!(
            verifier
                .payment_scan(&pending, &proofs)
                .await
                .unwrap()
                .candidates
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn deferred_requests_progress_in_stable_reconciliation_order() {
        let verifier = ArbitrumVerifier::new("http://127.0.0.1:1".parse().unwrap()).unwrap();
        let recipient =
            UsdtAddress::try_from("0x2222222222222222222222222222222222222222".to_owned()).unwrap();
        let proof = recoverable_proof();
        let proofs: Vec<_> = (0..MAX_SCAN_CANDIDATES + 1)
            .map(|index| {
                let mut proof = proof.clone();
                proof
                    .proof
                    .insert("receipt_log_index".into(), json!(index.to_string()));
                proof
            })
            .collect();
        let mut seen = vec![BTreeSet::new(); MAX_SCAN_REQUESTS + 3];
        let mut now = Instant::now();
        for _ in 0..16 {
            now += UNMATCHED_RETRY_DELAY + Duration::from_secs(1);
            let mut admitted = 0;
            for (index, candidates) in seen.iter_mut().enumerate() {
                let request_id = index.to_string();
                let context = PaymentContext {
                    payer: "payer",
                    payee: "payee",
                    request_id: &request_id,
                    reference: "payment",
                    recipient: &recipient,
                };
                let scan = verifier
                    .payment_scan_at(&context, &proofs, now + Duration::from_nanos(index as u64))
                    .await
                    .unwrap();
                if !scan.candidates.is_empty() {
                    candidates.extend(scan.candidates.iter().map(|candidate| candidate.index));
                    admitted += 1;
                }
                verifier.finish_payment_scan(&scan, false).await;
            }
            assert!(admitted <= MAX_SCAN_REQUESTS);
            assert!(verifier.scans.lock().await.requests.len() <= MAX_SCAN_REQUESTS);
            if seen
                .iter()
                .all(|candidates| candidates.len() == proofs.len())
            {
                break;
            }
        }
        for (index, candidates) in seen.iter().enumerate() {
            assert_eq!(candidates.len(), proofs.len(), "request {index}");
        }
    }

    #[tokio::test]
    async fn inactive_partial_scans_release_capacity() {
        let verifier = ArbitrumVerifier::new("http://127.0.0.1:1".parse().unwrap()).unwrap();
        let recipient =
            UsdtAddress::try_from("0x2222222222222222222222222222222222222222".to_owned()).unwrap();
        let context = PaymentContext {
            payer: "payer",
            payee: "payee",
            request_id: "pending",
            reference: "payment",
            recipient: &recipient,
        };
        let proofs = vec![recoverable_proof(); MAX_SCAN_CANDIDATES + 1];
        let now = Instant::now();
        for index in 0..MAX_SCAN_REQUESTS {
            verifier.scans.lock().await.requests.insert(
                blake3::hash(&index.to_le_bytes()),
                ScanState {
                    fingerprint: proof_fingerprint(&proofs),
                    cursor: Some(MAX_SCAN_CANDIDATES),
                    sweep_complete: false,
                    retry_at: now,
                    last_used: now,
                },
            );
        }
        assert!(
            verifier
                .payment_scan_at(&context, &proofs, now)
                .await
                .unwrap()
                .candidates
                .is_empty()
        );
        let scan = verifier
            .payment_scan_at(&context, &proofs, now + SCAN_IDLE_TTL)
            .await
            .unwrap();
        assert_eq!(scan.candidates.len(), 1);
        assert_eq!(
            verifier.scans.lock().await.requests.len(),
            MAX_SCAN_REQUESTS
        );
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
