use std::{env, fs, time::Duration};

use paykit_server::{
    Server,
    config::{Config, ConfigEnvironment, DATABASE_RESTORED_AT, OPEN_USDT_ORDERS},
    persistence::ProcessLockTiming,
    startup::{acquire_process_lock, initialize_database_holding_process_lock_with_owner},
};
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const APPLICATION_LOG_TARGET: &str = "paykit_server";
/// Covers a previous process draining after its supervisor stopped it.
const PROCESS_LOCK_WAIT: Duration = Duration::from_secs(60);
/// With `shutdown.drain_timeout >= 5s`, a process cut off from PostgreSQL closes
/// admission within 10 s (two check intervals), stops retaking the lock within 30 s,
/// and completes lock-loss termination (including active settling work) within 35 s
/// (`10s + 20s + min(drain_timeout, 5s)`). Its durable ownership lease expires at
/// 40 s (`+ 5s` safety margin), before PostgreSQL ends an unreachable holder's
/// session after about 50 s of keepalives.
const PROCESS_LOCK_TIMING: ProcessLockTiming = ProcessLockTiming {
    check_interval: Duration::from_secs(5),
    reacquire_within: Duration::from_secs(20),
    retry_interval: Duration::from_secs(1),
};

fn production_log_filter() -> EnvFilter {
    EnvFilter::new(format!("off,{APPLICATION_LOG_TARGET}=info"))
}

/// Paykit's calls nest deep: in a debug build they need about 2 MiB of a thread's stack
/// alone, all that a worker thread has by default.
const THREAD_STACK_BYTES: usize = 8 << 20;

/// The server keeps one connection for each buyer whom it has asked in the last three minutes, beside up
/// to 64 that are being asked.
const OPEN_FILES: u64 = 4_096;

fn main() -> anyhow::Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(THREAD_STACK_BYTES)
        .build()?
        .block_on(run())
}

/// Lets the server open [`OPEN_FILES`] at once, or as many as it may allow itself.
fn raise_open_files_limit() {
    let Rlimit { current, maximum } = getrlimit(Resource::Nofile);
    let wanted = maximum.map_or(OPEN_FILES, |maximum| maximum.min(OPEN_FILES));
    if current.is_some_and(|current| current < wanted) {
        let current = Some(wanted);
        // What comes of it is read below.
        let _ = setrlimit(Resource::Nofile, Rlimit { current, maximum });
    }
    let limit = getrlimit(Resource::Nofile).current;
    if limit.is_some_and(|limit| limit < OPEN_FILES) {
        tracing::warn!(
            event = "paykit_server_open_files",
            limit,
            "The server can need {OPEN_FILES} open files, and the system allows it fewer"
        );
    } else {
        tracing::info!(
            event = "paykit_server_open_files",
            limit,
            "How many files the server can have open"
        );
    }
}

async fn run() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(production_log_filter())
        .with_current_span(false)
        .with_span_list(false)
        .init();
    let check_config = match env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [] => false,
        [argument] if argument == "--check-config" => true,
        _ => return Err(anyhow::anyhow!("usage: paykit-server [--check-config]")),
    };
    let config_path =
        env::var("PAYKIT_CONFIG").map_err(|_| anyhow::anyhow!("PAYKIT_CONFIG is required"))?;
    let source = fs::read_to_string(config_path)
        .map_err(|_| anyhow::anyhow!("configuration could not be read"))?;
    let mut config = Config::from_toml_and_environment(
        &source,
        ConfigEnvironment {
            database_url: env::var("PAYKIT_DATABASE_URL").ok(),
            master_key: env::var("PAYKIT_MASTER_KEY").ok(),
        },
    )?;
    config.open_usdt_orders = env::var(OPEN_USDT_ORDERS).ok();
    if let Some(value) = env::var_os(DATABASE_RESTORED_AT) {
        config.set_database_restored_at(&value.to_string_lossy())?;
    }
    if check_config {
        println!("configuration valid");
        return Ok(());
    }
    raise_open_files_limit();
    for key in &config.unused_keys {
        tracing::warn!("{key} has no effect any more");
    }
    let shutdown = paykit_server::runtime::ShutdownSignal::install();
    let mut process_lock = {
        let acquire = acquire_process_lock(&config, PROCESS_LOCK_WAIT);
        tokio::pin!(acquire);
        tokio::select! {
            biased;
            () = shutdown.triggered() => return Ok(()),
            result = &mut acquire => result?,
        }
    };
    let owner_id = Uuid::new_v4();
    let pool = {
        let outcome = {
            let init = initialize_database_holding_process_lock_with_owner(
                &config,
                &mut process_lock,
                owner_id,
                PROCESS_LOCK_TIMING,
            );
            tokio::pin!(init);
            tokio::select! {
                biased;
                () = shutdown.triggered() => None,
                result = &mut init => Some(result),
            }
        };
        match outcome {
            Some(result) => result?,
            None => {
                let _ = process_lock.clear_owner_with_fallback(owner_id, None).await;
                let _ = process_lock.release().await;
                return Ok(());
            }
        }
    };
    let listen_addr = config.http.listen_addr();
    let cleanup_pool = pool.clone();
    let (server, listener) = {
        let outcome = {
            let build = process_lock.run_while_renewing_claimed(PROCESS_LOCK_TIMING, async move {
                let server = Server::build(config, pool).await?;
                let listener = tokio::net::TcpListener::bind(listen_addr).await?;
                Ok::<_, anyhow::Error>((server, listener))
            });
            tokio::pin!(build);
            tokio::select! {
                biased;
                () = shutdown.triggered() => None,
                result = &mut build => Some(result),
            }
        };
        match outcome {
            None => {
                let _ = process_lock
                    .clear_owner_with_fallback(owner_id, Some(&cleanup_pool))
                    .await;
                let _ = process_lock.release().await;
                return Ok(());
            }
            Some(Err(loss)) => {
                return Err(paykit_server::server::RunError::ProcessLockLost(loss).into());
            }
            Some(Ok(Err(error))) => {
                let _ = process_lock
                    .clear_owner_with_fallback(owner_id, Some(&cleanup_pool))
                    .await;
                let _ = process_lock.release().await;
                return Err(error);
            }
            Some(Ok(Ok(built))) => built,
        }
    };
    server
        .run_holding_process_lock_with_shutdown(
            listener,
            process_lock,
            PROCESS_LOCK_TIMING,
            async move {
                shutdown.triggered().await;
            },
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tracing::{Event, Subscriber};
    use tracing_subscriber::{Layer, layer::Context, prelude::*};

    use super::*;

    #[derive(Clone, Default)]
    struct CountEvents(Arc<Mutex<usize>>);

    impl<S> Layer<S> for CountEvents
    where
        S: Subscriber,
    {
        fn on_event(&self, _: &Event<'_>, _: Context<'_, S>) {
            *self.0.lock().unwrap() += 1;
        }
    }

    #[test]
    fn production_filter_allows_application_events_only() {
        let capture = CountEvents::default();
        let subscriber = tracing_subscriber::registry()
            .with(production_log_filter())
            .with(capture.clone());
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                target: "pubky::actors::auth::relay::auth_relay_listener",
                "URL-bearing dependency event"
            );
            tracing::error!(
                target: "pubky::actors::auth::relay::auth_relay_listener",
                "URL-bearing dependency error"
            );
            tracing::error!(
                target: "pubky::actors::auth::relay::http_relay_inbox_channel",
                "URL-bearing dependency error"
            );
            tracing::error!(
                target: "pubky::actors::auth::relay::http_relay_link_channel",
                "URL-bearing dependency error"
            );
            tracing::info!(
                target: "pubky::actors::auth::grant::grant_exchange",
                "identity-bearing dependency event"
            );
            tracing::info!(
                target: "pubky::actors::pkdns",
                "identity-bearing dependency event"
            );
            tracing::warn!(target: "pkarr::client", "identity-bearing dependency event");
            tracing::error!(
                target: "paykit_lib::pubky_routing",
                "raw dependency transport error"
            );
            tracing::warn!(
                target: "pubky::actors::auth::relay::auth_relay_listener",
                "coarse dependency warning"
            );
            tracing::info!(
                target: "paykit_server::diagnostics",
                event = "paykit_task_timing",
                operation = "invoice_create",
                stage = "invoice_preflight",
                outcome = "completed",
                elapsed_ms = 1_u64,
                "Paykit task timing"
            );
            tracing::debug!(
                target: "paykit_server::diagnostics",
                "debug application event"
            );
            tracing::info!(target: "paykit_server", "application event");
        });
        assert_eq!(*capture.0.lock().unwrap(), 2);
    }
}
