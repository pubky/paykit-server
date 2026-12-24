//! Asking the servers of those who buy from the sellers: to send them what the sellers' apps have
//! queued, and to look up who has written to the apps.
//!
//! That takes up to half a minute if such a server can't be reached. So each of these people has a task
//! of their own, which uses the app only between two requests. Everybody else can use it meanwhile.

use std::sync::Arc;

use paykit_sdk_v02::{PeerWork, StepAsk};
use tokio::sync::Semaphore;

use crate::{domain::locks::CreatorPubky, runtime::TaskRegistry, seller_feeds::SellerFeeds};

/// How many people's servers are asked at the same time, and how many of those that couldn't be reached
/// the last time. So nobody else waits for those.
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

    /// Goes on with `work` in a task of its own, from its first request on. If the task ends before it
    /// is done, the messages stay queued in the app and go out at a later try.
    pub(crate) fn go_on(
        &self,
        feeds: &Arc<SellerFeeds>,
        creator: &CreatorPubky,
        work: PeerWork,
        ask: StepAsk,
    ) {
        let (feeds, creator) = (Arc::clone(feeds), creator.clone());
        let (id, under_way) = self.tasks.reserve();
        let task = tokio::spawn(async move {
            let _under_way = under_way;
            let sendings = feeds.sendings();
            let places = if work.unreached() {
                &sendings.unreached
            } else {
                &sendings.reached
            };
            let mut next = Some(ask);
            while let Some(ask) = next {
                let answer = {
                    let _place = places.acquire().await;
                    ask.ask().await
                };
                let step = feeds.peer_step(&creator, work.clone(), answer).await;
                next = step.unwrap_or_default();
            }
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
