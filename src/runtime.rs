use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use tracing::{error, info};
use uuid::Uuid;

use crate::app::{self, PersistenceSinks};
use crate::database::models::StoredArbitrageProfile;
use crate::database::{PgClient, RedisStateClient};

#[derive(Clone)]
pub struct UserBotManager {
    pg: PgClient,
    redis: RedisStateClient,
    handles: Arc<Mutex<HashMap<Uuid, RunningProfile>>>,
    // Per-profile serialization lock. Without this, two concurrent
    // sync_profile/stop_profile calls for the same profile_id could both
    // pass the stop step (because the handle lock is released between
    // remove and join), each spawn a fresh task, and the last insert would
    // overwrite the prior handle — leaking a running profile worker that
    // would in turn open its own set of exchange sockets and contribute
    // to FD exhaustion.
    sync_locks: Arc<Mutex<HashMap<Uuid, Arc<Mutex<()>>>>>,
}

struct RunningProfile {
    shutdown_tx: watch::Sender<bool>,
    join_handle: JoinHandle<()>,
}

impl UserBotManager {
    pub fn new(pg: PgClient, redis: RedisStateClient) -> Self {
        Self {
            pg,
            redis,
            handles: Arc::new(Mutex::new(HashMap::new())),
            sync_locks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn start_active_profiles(&self) -> Result<()> {
        // Stagger bulk profile starts so they don't all hit the same
        // exchange hosts within microseconds of each other. With N profiles
        // all syncing simultaneously each one fans out per-(venue,symbol)
        // tasks for filter fetches, balance snapshots, WS connects, and
        // REST polls — easily ~70 concurrent connects on a small handful
        // of exchange domains, which trips the 500ms connect_timeout for
        // many of them and produces the post-restart error burst (venue
        // filter / snapshot balances / REST poll all timing out at once).
        const START_STAGGER: std::time::Duration = std::time::Duration::from_millis(500);
        let profiles = self.pg.load_all_active_profiles().await?;
        for (idx, profile) in profiles.into_iter().enumerate() {
            if idx > 0 {
                tokio::time::sleep(START_STAGGER).await;
            }
            self.sync_profile(profile).await?;
        }
        Ok(())
    }

    pub async fn sync_profile_by_id(&self, user_id: &str, profile_id: Uuid) -> Result<()> {
        let profile = self
            .pg
            .get_arbitrage_profile(user_id, profile_id)
            .await?
            .ok_or_else(|| anyhow!("profile not found"))?;
        self.sync_profile(profile).await
    }

    pub async fn sync_profile(&self, profile: StoredArbitrageProfile) -> Result<()> {
        let lock = self.profile_lock(profile.profile_id).await;
        let _guard = lock.lock().await;
        self.stop_profile_inner(profile.profile_id).await?;

        if !profile.is_active {
            return Ok(());
        }

        let pg = self.pg.clone();
        let redis = self.redis.clone();
        let profile_id = profile.profile_id;
        let user_id = profile.user_id.clone();
        let log_user_id = user_id.clone();
        let name = profile.name.clone();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let error_redis = self.redis.clone();
        let join_handle = tokio::spawn(async move {
            if let Err(error) = run_profile_task(pg, redis, profile, shutdown_rx).await {
                error!(%profile_id, %user_id, ?error, "profile runtime stopped with error");
                // A bot that dies here - most often because `to_bot_config`
                // rejected its stored settings - produces no quotes, no
                // opportunities and no near-misses, which from the dashboard is
                // indistinguishable from a healthy bot the market never
                // favoured. The operator would have no way to tell those apart,
                // so put the reason where they are already looking. Best-effort:
                // if this write fails too, the tracing line above is all we have.
                let _ = error_redis
                    .record_log(
                        &user_id,
                        Some(&profile_id.to_string()),
                        "error",
                        &format!("bot stopped and is not trading: {error:#}"),
                    )
                    .await;
            } else {
                info!(%profile_id, %user_id, "profile runtime stopped");
            }
        });

        // Defensive: if some path inserted a handle between our stop and
        // here (shouldn't happen while we hold the per-profile lock, but
        // belt-and-braces), don't silently leak it.
        let displaced = self.handles.lock().await.insert(
            profile_id,
            RunningProfile {
                shutdown_tx,
                join_handle,
            },
        );
        if let Some(displaced) = displaced {
            error!(%profile_id, "displaced an already-running profile handle during sync; aborting old worker");
            let _ = displaced.shutdown_tx.send(true);
            displaced.join_handle.abort();
        }
        info!(%profile_id, user_id = %log_user_id, profile_name = %name, "profile runtime started");
        Ok(())
    }

    pub async fn stop_profile(&self, profile_id: Uuid) -> Result<()> {
        let lock = self.profile_lock(profile_id).await;
        let _guard = lock.lock().await;
        self.stop_profile_inner(profile_id).await
    }

    /// Caller must hold the per-profile sync lock.
    async fn stop_profile_inner(&self, profile_id: Uuid) -> Result<()> {
        let existing = self.handles.lock().await.remove(&profile_id);
        if let Some(existing) = existing {
            let _ = existing.shutdown_tx.send(true);
            // Bound the graceful-shutdown wait. If the worker ignores or
            // is slow to react to the shutdown signal, we abort rather
            // than blocking the sync indefinitely — a leaked-but-aborting
            // task is strictly better than the caller deadlocking here.
            // Hold the AbortHandle so we can still kill the task after
            // tokio::time::timeout consumes (and on timeout, drops, i.e.
            // detaches) the JoinHandle.
            let abort_handle = existing.join_handle.abort_handle();
            if tokio::time::timeout(std::time::Duration::from_secs(10), existing.join_handle)
                .await
                .is_err()
            {
                abort_handle.abort();
                error!(%profile_id, "profile worker did not shut down within 10s; aborted");
            }
        }
        Ok(())
    }

    async fn profile_lock(&self, profile_id: Uuid) -> Arc<Mutex<()>> {
        let mut map = self.sync_locks.lock().await;
        map.entry(profile_id)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

async fn run_profile_task(
    pg: PgClient,
    redis: RedisStateClient,
    profile: StoredArbitrageProfile,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let stored_accounts = pg.list_exchange_accounts(&profile.user_id).await?;
    let accounts = stored_accounts
        .into_iter()
        .map(|account| account.decrypt())
        .collect::<Result<Vec<_>>>()?;
    let config = profile.to_bot_config(&accounts)?;
    let sinks = PersistenceSinks {
        pg: Some(pg),
        redis: Some(redis),
    };
    app::run_with_shutdown(config, shutdown_rx, sinks).await
}
