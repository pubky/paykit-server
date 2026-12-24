//! Sending what the sellers' apps have queued.
//!
//! Before a message goes out, its buyer may have to be looked up on their Homeserver, which takes up to
//! half a minute if that can't be reached. So each of these buyers has a task of their own, which uses
//! the app only to send. Everybody else can use it meanwhile.

use std::sync::Arc;

use paykit_sdk_v02::SendStep;
use tokio::sync::Semaphore;

use crate::{domain::locks::CreatorPubky, runtime::TaskRegistry, seller_feeds::SellerFeeds};

/// How many buyers are looked up at the same time, and how many of those who couldn't be reached the
/// last time. So nobody else waits for those.
const AT_ONCE: usize = 64;

pub(crate) struct Sendings {
    reached: Semaphore,
    unreached: Semaphore,
    tasks: Arc<TaskRegistry>,
}

impl Sendings {
    pub(crate) fn new() -> Self {
        Self {
            reached: Semaphore::new(AT_ONCE),
            unreached: Semaphore::new(AT_ONCE),
            tasks: Arc::default(),
        }
    }

    /// Goes on after a first `step` in a task of its own, unless that was all. If the task ends before
    /// it is done, the messages stay queued in the app and go out at a later try. `unreached`: whether
    /// the buyer couldn't be reached the last time.
    pub(crate) fn go_on(
        &self,
        feeds: &Arc<SellerFeeds>,
        creator: &CreatorPubky,
        unreached: bool,
        step: SendStep,
    ) {
        if matches!(step, SendStep::Done) {
            return;
        }
        let (feeds, creator) = (Arc::clone(feeds), creator.clone());
        let (id, under_way) = self.tasks.reserve();
        let task = tokio::spawn(async move {
            let _under_way = under_way;
            let sendings = feeds.sendings();
            let places = if unreached {
                &sendings.unreached
            } else {
                &sendings.reached
            };
            send(&feeds, &creator, places, step).await;
        });
        self.tasks.attach(id, task.abort_handle());
    }

    /// Ends all of them, for good. A step under way on an app still goes on to its end.
    pub(crate) fn stop(&self) {
        self.tasks.abort_all();
    }

    #[cfg(feature = "test-utils")]
    pub(crate) async fn wait_until_done(&self) {
        self.tasks.wait_until_empty().await;
    }
}

async fn send(
    feeds: &Arc<SellerFeeds>,
    creator: &CreatorPubky,
    places: &Semaphore,
    mut step: SendStep,
) {
    loop {
        let sending = match step {
            SendStep::Ask(ask) => {
                let _place = places.acquire().await;
                ask.ask().await
            }
            SendStep::Again(sending) => sending,
            SendStep::Done => return,
        };
        let Ok(next) = feeds.send_step(creator, sending).await else {
            return;
        };
        step = next;
    }
}
