#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SetupStage {
    LinkCreate,
    SellerConnect,
}

impl SetupStage {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::LinkCreate => "link_create",
            Self::SellerConnect => "seller_connect",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SetupOutcome {
    Succeeded,
    Failed,
}

impl SetupOutcome {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SetupFailureClass {
    None,
    InvalidIdentity,
    Transport,
    InvalidPayload,
    Authentication,
    Policy,
    AccountMismatch,
    Conflict,
    StillConnected,
    Expired,
}

impl SetupFailureClass {
    const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::InvalidIdentity => "invalid_identity",
            Self::Transport => "transport",
            Self::InvalidPayload => "invalid_payload",
            Self::Authentication => "authentication",
            Self::Policy => "policy",
            Self::AccountMismatch => "account_mismatch",
            Self::Conflict => "conflict",
            Self::StillConnected => "still_connected",
            Self::Expired => "expired",
        }
    }
}

pub(crate) fn emit_setup_stage(stage: SetupStage, outcome: SetupOutcome, class: SetupFailureClass) {
    let stage = stage.as_str();
    let outcome = outcome.as_str();
    let class = class.as_str();
    match outcome {
        "failed" => tracing::warn!(
            event = "paykit_setup_completion",
            stage,
            outcome,
            class,
            "Paykit setup completion stage"
        ),
        _ => tracing::info!(
            event = "paykit_setup_completion",
            stage,
            outcome,
            class,
            "Paykit setup completion stage"
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tracing::{Event, Subscriber};
    use tracing_subscriber::{Layer, layer::Context, prelude::*};

    use super::*;

    type CapturedEvents = Vec<Vec<(String, String)>>;

    #[derive(Clone, Default)]
    struct EventCapture(Arc<Mutex<CapturedEvents>>);

    impl<S> Layer<S> for EventCapture
    where
        S: Subscriber,
    {
        fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
            let mut fields = Vec::new();
            event.record(&mut FieldVisitor(&mut fields));
            self.0.lock().unwrap().push(fields);
        }
    }

    struct FieldVisitor<'a>(&'a mut Vec<(String, String)>);

    impl tracing::field::Visit for FieldVisitor<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn core::fmt::Debug) {
            self.0.push((field.name().to_owned(), format!("{value:?}")));
        }
    }

    #[test]
    fn emits_only_closed_secret_free_fields() {
        let capture = EventCapture::default();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        tracing::subscriber::with_default(subscriber, || {
            emit_setup_stage(
                SetupStage::SellerConnect,
                SetupOutcome::Failed,
                SetupFailureClass::Authentication,
            );
        });

        let events = capture.0.lock().unwrap();
        assert_eq!(events.len(), 1);
        let fields = &events[0];
        for name in ["event", "stage", "outcome", "class", "message"] {
            assert!(fields.iter().any(|(field, _)| field == name));
        }
        for forbidden in [
            "flow_id",
            "creator",
            "authorization_url",
            "relay",
            "secret",
            "session",
            "xpub",
            "payload",
            "error",
        ] {
            assert!(fields.iter().all(|(name, _)| name != forbidden));
        }
    }

    #[test]
    fn vocabulary_is_stable() {
        assert_eq!(SetupStage::LinkCreate.as_str(), "link_create");
        assert_eq!(SetupStage::SellerConnect.as_str(), "seller_connect");
    }
}
