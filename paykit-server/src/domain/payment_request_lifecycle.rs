//! How far the buyer of a request has come.

/// The states as the database and the HTTP API spell them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaymentRequestLifecycleState {
    Proposed,
    ProposalExpired,
    Accepted,
    Rejected,
    Canceled,
    ProofSubmitted,
    ActiveRecurring,
    RecoveryRequired,
    InvalidConflict,
}

impl PaymentRequestLifecycleState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Proposed => "proposed",
            Self::ProposalExpired => "proposal_expired",
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
            Self::Canceled => "canceled",
            Self::ProofSubmitted => "proof_submitted",
            Self::ActiveRecurring => "active_recurring",
            Self::RecoveryRequired => "recovery_required",
            Self::InvalidConflict => "invalid_conflict",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "proposed" => Some(Self::Proposed),
            "proposal_expired" => Some(Self::ProposalExpired),
            "accepted" => Some(Self::Accepted),
            "rejected" => Some(Self::Rejected),
            "canceled" => Some(Self::Canceled),
            "proof_submitted" => Some(Self::ProofSubmitted),
            "active_recurring" => Some(Self::ActiveRecurring),
            "recovery_required" => Some(Self::RecoveryRequired),
            "invalid_conflict" => Some(Self::InvalidConflict),
            _ => None,
        }
    }
}
