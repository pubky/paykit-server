//! Asking the servers of those who buy from the sellers: to send them what the sellers' apps have
//! queued, and to look up who has written to the apps.
//!
//! That takes up to half a minute if such a server can't be reached. So each of these people has a task
//! of their own, which uses the app only between two requests. Everybody else can use it meanwhile.
//! There is no limit to the tasks, or enough people who can't be reached would hold up all others.
//!
//! What an app has kept because the seller's own Dispatch didn't answer has such a task as well.

use std::sync::Arc;

use paykit_sdk_v02::{PeerWork, StepAsk};

use crate::{domain::locks::CreatorPubky, runtime::TaskRegistry, seller_feeds::SellerFeeds};

#[derive(Default)]
pub(crate) struct Sendings {
    tasks: Arc<TaskRegistry>,
}

impl Sendings {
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
        self.begin(async move {
            let mut next = Some(ask);
            while let Some(ask) = next {
                let answer = ask.ask().await;
                let step = feeds.peer_step(&creator, work.clone(), answer).await;
                next = step.unwrap_or_default();
            }
        });
    }

    /// Sends what the seller's app has kept, as [`SellerFeeds::send_kept`] says.
    pub(crate) fn send_kept(&self, feeds: &Arc<SellerFeeds>, creator: &CreatorPubky) {
        let (feeds, creator) = (Arc::clone(feeds), creator.clone());
        self.begin(async move { feeds.send_kept(&creator).await });
    }

    fn begin(&self, sending: impl Future<Output = ()> + Send + 'static) {
        let (id, under_way) = self.tasks.reserve();
        let task = tokio::spawn(async move {
            let _under_way = under_way;
            sending.await;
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
