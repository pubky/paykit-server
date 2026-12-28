use std::str::FromStr;

use locks_core::ids::{BundleId as RawBundleId, PubkyLockResource as RawPubkyLockResource};
use paykit_server::domain::{
    invoice::{CriterionAmount, CriterionAsset},
    locks::{
        CreatorPubky, LocksIdentifierParseError, PubkyLockResource, ReaderPubky,
        parse_addressed_lock_resource, parse_bundle_id, parse_creator, parse_reader,
    },
    payment::BitcoinOutpoint,
    provider_v2::{ProviderV2Payment, ProviderV2Sample, ProviderV2SampleStatus},
};

const CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const READER: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const BUNDLE: &str = "000G40R40M30E209185GR38E1W";
const LOCK_ID: &str = "000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RFG";

fn lock_resource() -> PubkyLockResource {
    parse_addressed_lock_resource(&format!("{CREATOR}/pub/app.locks/{LOCK_ID}.json"))
        .expect("valid canonical lock resource")
}

fn another_creator() -> CreatorPubky {
    for replacement in "ybndrfg8ejkmcpqxot1uwisza345h769".chars() {
        let mut candidate = CREATOR.to_owned();
        candidate.replace_range(5..6, &replacement.to_string());
        if let Ok(creator) = parse_creator(&candidate)
            && creator.to_string() != CREATOR
        {
            return creator;
        }
    }

    panic!("the canonical identifier provider did not yield a second valid fixture");
}

#[test]
fn domain_canonical_locks_identifiers_parse_at_the_boundary_and_creator_derives_from_resource() {
    let creator = parse_creator(CREATOR).expect("valid creator");
    let reader = parse_reader(READER).expect("valid reader");
    let bundle = parse_bundle_id(BUNDLE).expect("valid bundle");
    let resource = lock_resource();

    assert_eq!(resource.creator(), &creator);
    assert_eq!(
        resource.to_string(),
        format!("{CREATOR}/pub/app.locks/{LOCK_ID}.json")
    );
    assert_eq!(reader.to_string(), READER);
    assert_eq!(bundle.to_string(), BUNDLE);

    assert!(parse_creator("not-a-pubky").is_err());
    assert!(parse_reader("pubky/invalid").is_err());
    assert!(parse_bundle_id("not-a-bundle").is_err());
    assert!(
        parse_addressed_lock_resource(&format!("pubky://{CREATOR}/pub/app.locks/{LOCK_ID}.json"))
            .is_err()
    );
}

#[test]
fn domain_identifier_boundaries_reject_locks_core_normalizations() {
    let noncanonical_bundle = BUNDLE.to_ascii_lowercase();
    let normalized_bundle = RawBundleId::from_str(&noncanonical_bundle)
        .expect("locks-core accepts lowercase BundleId")
        .to_string();
    assert_eq!(normalized_bundle, BUNDLE);
    assert_eq!(
        parse_bundle_id(&noncanonical_bundle),
        Err(LocksIdentifierParseError::NonCanonical { kind: "bundle" })
    );

    let noncanonical_resource = format!(
        "{CREATOR}/pub/app.locks/{}.json",
        LOCK_ID.to_ascii_lowercase()
    );
    let normalized_resource = RawPubkyLockResource::from_str(&noncanonical_resource)
        .expect("locks-core accepts lowercase lock-resource component")
        .to_string();
    assert_eq!(
        normalized_resource,
        format!("{CREATOR}/pub/app.locks/{LOCK_ID}.json")
    );
    assert_eq!(
        parse_addressed_lock_resource(&noncanonical_resource),
        Err(LocksIdentifierParseError::NonCanonical {
            kind: "addressed lock resource"
        })
    );

    // The last character of a lock ID holds a single bit of it. `locks-core` doesn't look at the
    // others, so several spellings read as the same lock, and only one of them is its address.
    let lock_id = LOCK_ID.strip_suffix('G').unwrap();
    let misspelled = format!("{CREATOR}/pub/app.locks/{lock_id}H.json");
    let read_as = RawPubkyLockResource::from_str(&misspelled).unwrap();
    assert_eq!(read_as.to_string(), normalized_resource);
    assert_eq!(
        parse_addressed_lock_resource(&misspelled),
        Err(LocksIdentifierParseError::NonCanonical {
            kind: "addressed lock resource"
        })
    );

    assert_eq!(parse_creator(CREATOR).unwrap().to_string(), CREATOR);
    assert_eq!(parse_reader(READER).unwrap().to_string(), READER);
    assert_eq!(parse_bundle_id(BUNDLE).unwrap().to_string(), BUNDLE);
    assert_eq!(
        parse_addressed_lock_resource(&format!("{CREATOR}/pub/app.locks/{LOCK_ID}.json"))
            .unwrap()
            .to_string(),
        format!("{CREATOR}/pub/app.locks/{LOCK_ID}.json")
    );
}

#[test]
fn domain_bundle_id_debug_redacts_bearer_secret() {
    let bundle = parse_bundle_id(BUNDLE).expect("valid canonical bundle");
    let debug_output = format!("{bundle:?}");

    assert!(!debug_output.contains(BUNDLE));
    assert!(debug_output.contains("<redacted>"));
}

#[test]
fn domain_bitcoin_outpoint_debug_redacts_canonical_outpoint() {
    let txid = "ab".repeat(32);
    let outpoint = BitcoinOutpoint::new(&txid, 7).expect("valid outpoint");
    let debug_output = format!("{outpoint:?}");

    assert!(!debug_output.contains(&txid));
    assert!(debug_output.contains("<redacted>"));
}

#[test]
fn domain_creator_pubky_debug_redacts_canonical_identity() {
    let creator = parse_creator(CREATOR).expect("valid canonical creator");
    let debug_output = format!("{creator:?}");

    assert!(!debug_output.contains(CREATOR));
    assert!(debug_output.contains("<redacted>"));
}

#[test]
fn domain_reader_pubky_debug_redacts_canonical_identity() {
    let reader: ReaderPubky = parse_reader(READER).expect("valid canonical reader");
    let debug_output = format!("{reader:?}");

    assert!(!debug_output.contains(READER));
    assert!(debug_output.contains("<redacted>"));
}

#[test]
fn domain_pubky_lock_resource_debug_redacts_canonical_resource() {
    let resource = lock_resource();
    let canonical_resource = resource.to_string();
    let debug_output = format!("{resource:?}");

    assert!(!debug_output.contains(&canonical_resource));
    assert!(debug_output.contains("<redacted>"));
}

#[test]
fn domain_criterion_accepts_supported_assets_and_positive_decimal_u64_satoshis() {
    assert_eq!(CriterionAsset::parse("BTC").unwrap().as_str(), "BTC");
    for invalid in ["btc", "BTC ", " BTC", "ETH", ""] {
        assert!(
            CriterionAsset::parse(invalid).is_err(),
            "{invalid:?} must fail"
        );
    }

    assert_eq!(CriterionAmount::parse("1").unwrap().units(), 1);
    assert_eq!(
        CriterionAmount::parse("18446744073709551615")
            .unwrap()
            .units(),
        u64::MAX
    );
    for invalid in [
        "0",
        "+1",
        "-1",
        "1.0",
        " 1",
        "1 ",
        "1_000",
        "abc",
        "18446744073709551616",
    ] {
        assert!(
            CriterionAmount::parse(invalid).is_err(),
            "{invalid:?} must fail"
        );
    }
}

#[test]
fn provider_v2_payment_preserves_amount_lexeme_and_bounds_threshold() {
    let creator = parse_creator(CREATOR).unwrap();
    let payment = ProviderV2Payment::parse(CREATOR, "0001", "BTC", 6, &creator).unwrap();

    assert_eq!(payment.amount_lexeme(), "0001");
    assert_eq!(payment.amount_units(), 1);
    assert_eq!(payment.minimum_confirmations(), 6);

    for (recipient, amount, asset, threshold) in [
        (CREATOR, "0", "BTC", 0),
        (CREATOR, "1", "btc", 0),
        (CREATOR, "1", "BTC", 7),
    ] {
        assert!(ProviderV2Payment::parse(recipient, amount, asset, threshold, &creator).is_err());
    }
    assert!(
        ProviderV2Payment::parse(&another_creator().to_string(), "1", "BTC", 0, &creator).is_err()
    );
}

#[test]
fn provider_v2_threshold_zero_still_requires_detected_matched_output() {
    let deadline = time::OffsetDateTime::UNIX_EPOCH;
    let outpoint = BitcoinOutpoint::new(&"a".repeat(64), 0).unwrap();
    let undetected =
        ProviderV2Sample::new(deadline, ProviderV2SampleStatus::Undetected, None, 0, false)
            .unwrap();
    let underpaid = ProviderV2Sample::new(
        deadline,
        ProviderV2SampleStatus::Detected,
        Some(outpoint.clone()),
        0,
        false,
    )
    .unwrap();
    let matched = ProviderV2Sample::new(
        deadline,
        ProviderV2SampleStatus::Detected,
        Some(outpoint),
        0,
        true,
    )
    .unwrap();

    assert!(!undetected.qualifies(0, deadline));
    assert!(!underpaid.qualifies(0, deadline));
    assert!(matched.qualifies(0, deadline));
}

#[test]
fn provider_v2_threshold_evidence_is_inclusive_at_deadline_and_bounded_to_six() {
    let deadline = time::OffsetDateTime::UNIX_EPOCH;
    let outpoint = BitcoinOutpoint::new(&"b".repeat(64), 1).unwrap();
    let exact = ProviderV2Sample::new(
        deadline,
        ProviderV2SampleStatus::Confirmed,
        Some(outpoint.clone()),
        6,
        true,
    )
    .unwrap();
    let late = ProviderV2Sample::new(
        deadline + time::Duration::microseconds(1),
        ProviderV2SampleStatus::Confirmed,
        Some(outpoint),
        6,
        true,
    )
    .unwrap();

    assert!(exact.qualifies(6, deadline));
    assert!(!late.qualifies(6, deadline));
    assert!(
        ProviderV2Sample::new(deadline, ProviderV2SampleStatus::Confirmed, None, 7, true,).is_err()
    );
}

#[test]
fn domain_bitcoin_outpoint_requires_lowercase_hex_txid_and_u32_vout() {
    let txid = "ab".repeat(32);
    let outpoint = BitcoinOutpoint::new(&txid, u32::MAX).expect("valid outpoint");

    assert_eq!(outpoint.txid(), txid);
    assert_eq!(outpoint.vout(), u32::MAX);
    assert!(BitcoinOutpoint::new(&"AB".repeat(32), 0).is_err());
    assert!(BitcoinOutpoint::new(&"a".repeat(63), 0).is_err());
    assert!(BitcoinOutpoint::new(&format!("{}g", "a".repeat(63)), 0).is_err());
}
