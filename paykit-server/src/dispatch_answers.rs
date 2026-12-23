//! Whether the seller's Dispatch has answered what Paykit asked it.
//!
//! Paykit refuses to credit a payment with [`Refusal::MaybeCredited`] if it can't rule out that it
//! was credited before. It says the same while it can't reach the Dispatch to find that out. The
//! server gives a payment up only after refusals of the first kind, so it looks at the answers
//! itself.
//!
//! [`Refusal::MaybeCredited`]: paykit_sdk_v02::Refusal::MaybeCredited

use std::{cell::Cell, future::Future, sync::Arc};

use pubky_dispatch_client::{
    error::TransportError,
    transport::{BoxFuture, FirstSend, Request, Response, Transport},
};
use pubky_dispatch_core::http::{ErrorCode, Retry, header::SERVICE_SIGNATURE, not_hosted_current};
use serde_json::Value;

tokio::task_local! {
    static ALL_ANSWERED: Cell<bool>;
}

/// Runs `call`, and tells whether each request that it made through an [`Observed`] got an answer.
pub(crate) async fn observe<T>(call: impl Future<Output = T>) -> (T, bool) {
    let observed = async {
        let output = call.await;
        (output, ALL_ANSWERED.with(Cell::get))
    };
    ALL_ANSWERED.scope(Cell::new(true), observed).await
}

/// The way to the Dispatches, for [`observe`].
pub(crate) struct Observed(pub(crate) Arc<dyn Transport>);

impl Transport for Observed {
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Response, TransportError>> {
        Box::pin(async move { note(self.0.send(request).await) })
    }

    fn send_before<'a>(
        &'a self,
        request: Request,
        first: &'a FirstSend,
    ) -> BoxFuture<'a, Result<Response, TransportError>> {
        Box::pin(async move { note(self.0.send_before(request, first).await) })
    }
}

fn note(response: Result<Response, TransportError>) -> Result<Response, TransportError> {
    if !response.as_ref().is_ok_and(is_answer) {
        // Outside of `observe` nobody asks.
        let _ = ALL_ANSWERED.try_with(|answered| answered.set(false));
    }
    response
}

/// Whether the Dispatch says this itself, and not only for now. Paykit's client takes any other
/// response for a Dispatch that it can't reach, also one from a proxy, which has no signature.
fn is_answer(response: &Response) -> bool {
    if response.header(SERVICE_SIGNATURE).is_none() {
        return false;
    }
    if (200..300).contains(&response.status) {
        return true;
    }
    let error: Value = serde_json::from_slice(&response.body).unwrap_or_default();
    let code = error["code"].as_str().and_then(ErrorCode::parse);
    code.is_some_and(|code| code.retry() == Retry::No) && error["current"] != not_hosted_current()
}

#[cfg(test)]
mod tests {
    use pubky_dispatch_client::transport::Header;
    use serde_json::json;

    use super::*;

    fn response(signed: bool, status: u16, body: &Value) -> Response {
        let signature = signed.then(|| Header::new(SERVICE_SIGNATURE, "signature"));
        Response {
            status,
            headers: signature.into_iter().collect(),
            body: body.to_string().into_bytes(),
        }
    }

    #[test]
    fn only_what_the_dispatch_says_for_good_is_an_answer() {
        let error = |code: &str| json!({ "code": code, "message": "" });
        let not_hosted = json!({ "code": "not_found", "current": { "hosted": false } });
        for (signed, status, body, expected) in [
            (true, 200, json!({}), true),
            (false, 200, json!({}), false),
            (true, 404, error("not_found"), true),
            (false, 404, error("not_found"), false),
            (true, 404, not_hosted, false),
            (true, 413, error("too_large"), true),
            (true, 429, error("rate_limited"), false),
            (true, 503, error("unavailable"), false),
            (true, 503, error("recovery_required"), false),
            (true, 502, json!("no error of the Dispatch"), false),
        ] {
            let response = response(signed, status, &body);
            assert_eq!(is_answer(&response), expected, "{signed} {status} {body}");
        }
    }

    #[tokio::test]
    async fn one_request_without_an_answer_counts() {
        let answer = || Ok(response(true, 200, &json!({})));
        let failure = || Err(TransportError::Connect("down".into()));
        let ask = async |responses: Vec<Result<Response, TransportError>>| {
            let call = async {
                responses
                    .into_iter()
                    .filter_map(|one| note(one).ok())
                    .count()
            };
            observe(call).await
        };
        assert_eq!(ask(vec![]).await, (0, true));
        assert_eq!(ask(vec![answer(), answer()]).await, (2, true));
        assert_eq!(ask(vec![answer(), failure(), answer()]).await, (2, false));
    }
}
