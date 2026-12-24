//! Per-room delivery queues: one bounded queue and worker per Matrix room, so a
//! stalled room only delays its own messages and each room keeps message order.

use futures::future::BoxFuture;
use log::{error, info, warn};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::task::JoinHandle;
use tokio::time::{timeout, Duration};

use crate::gotify::GotifyMessage;
use crate::health::HealthReporter;
use crate::matrix::{is_auth_error, is_transient_send_error};
use crate::router::Router;
use crate::template::TemplateEngine;

/// Messages waiting per room; beyond this, new messages for that room are dropped.
const ROOM_QUEUE_SIZE: usize = 100;
/// Limit for one Matrix send, so a hung request cannot stall a room forever.
const SEND_TIMEOUT: Duration = Duration::from_secs(30);

/// Sends rendered Markdown to a room reference (`!id` or `#alias`).
pub type SendFn = Arc<dyn Fn(String, String) -> BoxFuture<'static, anyhow::Result<()>> + Send + Sync>;

struct Job {
    msg: Arc<GotifyMessage>,
    template: Option<PathBuf>,
}

pub struct Dispatcher {
    router: Router,
    queues: HashMap<String, mpsc::Sender<Job>>,
    supervisors: Vec<JoinHandle<()>>,
    health: HealthReporter,
}

impl Dispatcher {
    /// Starts one worker per room in `rooms` (every room the router can return).
    pub fn new(
        router: Router,
        templates: TemplateEngine,
        rooms: &[String],
        send: SendFn,
        health: HealthReporter,
    ) -> Self {
        let mut queues = HashMap::new();
        let mut supervisors = Vec::new();
        for room in rooms {
            if queues.contains_key(room) {
                continue;
            }
            let (tx, rx) = mpsc::channel(ROOM_QUEUE_SIZE);
            let worker = tokio::spawn(room_worker(
                room.clone(),
                rx,
                templates.clone(),
                send.clone(),
                health.clone(),
            ));
            supervisors.push(tokio::spawn(supervise(room.clone(), worker, health.clone())));
            queues.insert(room.clone(), tx);
        }
        Self { router, queues, supervisors, health }
    }

    /// Queues `msg` for every routed room without waiting on Matrix.
    pub fn dispatch(&self, msg: GotifyMessage) {
        let routes = self.router.routes_for(msg.app_id);
        if routes.is_empty() {
            info!("No routes for app {}, dropping message {}", msg.app_id, msg.id);
            return;
        }
        let msg = Arc::new(msg);
        for route in routes {
            let Some(queue) = self.queues.get(&route.room_id) else {
                warn!("No delivery queue for room {}, dropping message {}", route.room_id, msg.id);
                continue;
            };
            let job = Job { msg: msg.clone(), template: route.template };
            match queue.try_send(job) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => warn!(
                    "Delivery queue for {} is full, dropping message {}",
                    route.room_id, msg.id
                ),
                Err(TrySendError::Closed(_)) => {
                    error!(
                        "Delivery worker for {} has stopped, dropping message {}",
                        route.room_id, msg.id
                    );
                    self.health.set_delivery_worker_healthy(false);
                }
            }
        }
    }

    /// Stops accepting messages and waits up to `limit` for queued ones to be sent.
    pub async fn shutdown(self, limit: Duration) {
        drop(self.queues);
        if timeout(limit, futures::future::join_all(self.supervisors)).await.is_err() {
            warn!(
                "Delivery queues not drained within {}s, dropping remaining messages",
                limit.as_secs()
            );
        }
    }
}

async fn room_worker(
    room: String,
    mut rx: mpsc::Receiver<Job>,
    templates: TemplateEngine,
    send: SendFn,
    health: HealthReporter,
) {
    while let Some(job) = rx.recv().await {
        let text = match templates.render(&job.msg, job.template.as_deref()) {
            Ok(text) => text,
            Err(err) => {
                warn!("Skipping message {} for {}: {:#}", job.msg.id, room, err);
                continue;
            }
        };
        match timeout(SEND_TIMEOUT, send(room.clone(), text)).await {
            Ok(Ok(())) => health.mark_matrix_send_ok(),
            Ok(Err(err)) => {
                warn!("Failed to send to {}: {:#}", room, err);
                health.mark_matrix_send_failure(is_auth_error(&err), is_transient_send_error(&err));
            }
            Err(_) => {
                warn!("Sending to {} timed out after {}s", room, SEND_TIMEOUT.as_secs());
                health.mark_matrix_send_failure(false, true);
            }
        }
    }
}

/// A worker returns normally only after its queue closes at shutdown, so any
/// other end (a panic) leaves the room without delivery.
async fn supervise(room: String, worker: JoinHandle<()>, health: HealthReporter) {
    if let Err(err) = worker.await {
        error!("Delivery worker for {} stopped: {}", room, err);
        health.set_delivery_worker_healthy(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::StreamSection;
    use crate::matrix::tests::http_error;
    use futures::FutureExt;
    use std::sync::Mutex;

    struct Fixture {
        dir: PathBuf,
        health: HealthReporter,
        sent: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!("mgb-delivery-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("t.md"), "[MESSAGE]").unwrap();
            let health = HealthReporter::new(&dir.join("config.yaml").to_string_lossy());
            Self { dir, health, sent: Default::default() }
        }

        /// Routes app 1 to `rooms`; `send` decides per room how a send behaves.
        fn dispatcher<F>(&self, rooms: &[&str], send: F) -> Dispatcher
        where
            F: Fn(&str) -> BoxFuture<'static, anyhow::Result<()>> + Send + Sync + 'static,
        {
            let rooms: Vec<String> = rooms.iter().map(|r| r.to_string()).collect();
            let router = Router::new(
                vec![StreamSection { name: None, apps: vec![1], rooms: rooms.clone(), template_path: None }],
                None,
            );
            let sent = self.sent.clone();
            let send: SendFn = Arc::new(move |room: String, text: String| {
                let behaviour = send(&room);
                let sent = sent.clone();
                async move {
                    behaviour.await?;
                    sent.lock().unwrap().push((room, text));
                    Ok(())
                }
                .boxed()
            });
            Dispatcher::new(
                router,
                TemplateEngine::new(self.dir.join("t.md")),
                &rooms,
                send,
                self.health.clone(),
            )
        }

        fn sent(&self) -> Vec<(String, String)> {
            self.sent.lock().unwrap().clone()
        }

        async fn wait_for(&self, what: &str, done: impl Fn(&Self) -> bool) {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while !done(self) {
                assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {what}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn msg(id: i64) -> GotifyMessage {
        GotifyMessage {
            app_id: 1,
            id,
            title: None,
            message: Some(format!("m{id}")),
            priority: 0,
            extras: serde_json::Value::Null,
            raw: serde_json::Value::Null,
        }
    }

    #[tokio::test]
    async fn slow_room_does_not_block_other_rooms() {
        let fx = Fixture::new();
        let dispatcher = fx.dispatcher(&["!slow:x", "!fast:x"], |room| {
            if room == "!slow:x" {
                futures::future::pending().boxed()
            } else {
                async { Ok(()) }.boxed()
            }
        });
        for id in 1..=3 {
            dispatcher.dispatch(msg(id));
        }
        fx.wait_for("fast room", |fx| fx.sent().len() == 3).await;
        let expected: Vec<_> = (1..=3).map(|id| ("!fast:x".to_string(), format!("m{id}"))).collect();
        assert_eq!(fx.sent(), expected);
        assert!(fx.health.delivery_worker_healthy());
    }

    #[tokio::test]
    async fn panicking_worker_marks_delivery_unhealthy() {
        let fx = Fixture::new();
        let dispatcher = fx.dispatcher(&["!bad:x", "!good:x"], |room| {
            if room == "!bad:x" {
                panic!("worker bug");
            }
            async { Ok(()) }.boxed()
        });
        dispatcher.dispatch(msg(1));
        fx.wait_for("unhealthy flag", |fx| !fx.health.delivery_worker_healthy()).await;
        fx.wait_for("good room", |fx| fx.sent().len() == 1).await;

        // Later messages for the dead room hit a closed queue and keep the flag set.
        fx.health.set_delivery_worker_healthy(true);
        dispatcher.dispatch(msg(2));
        assert!(!fx.health.delivery_worker_healthy());
    }

    #[tokio::test]
    async fn send_failures_are_counted_and_reset() {
        let fx = Fixture::new();
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let flag = fail.clone();
        let dispatcher = fx.dispatcher(&["!a:x"], move |_| {
            let fail = flag.load(std::sync::atomic::Ordering::SeqCst);
            async move { if fail { anyhow::bail!("boom") } else { Ok(()) } }.boxed()
        });
        dispatcher.dispatch(msg(1));
        dispatcher.dispatch(msg(2));
        fx.wait_for("two failures", |fx| fx.health.matrix_consecutive_send_failures() == 2).await;
        fail.store(false, std::sync::atomic::Ordering::SeqCst);
        dispatcher.dispatch(msg(3));
        fx.wait_for("reset", |fx| fx.health.matrix_consecutive_send_failures() == 0).await;
    }

    #[tokio::test]
    async fn sync_clears_only_transient_api_failures() {
        for (status, after_sync) in [(522, 0), (403, 1)] {
            let fx = Fixture::new();
            let dispatcher = fx.dispatcher(&["!a:x"], move |_| {
                async move { Err(matrix_sdk::Error::from(http_error(status)).into()) }.boxed()
            });
            dispatcher.dispatch(msg(1));
            dispatcher.shutdown(Duration::from_secs(5)).await;
            assert_eq!(fx.health.matrix_consecutive_send_failures(), 1, "{status}");

            fx.health.mark_matrix_sync_ok();
            assert_eq!(fx.health.matrix_consecutive_send_failures(), after_sync, "{status}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn send_timeout_is_a_transient_failure() {
        let fx = Fixture::new();
        let dispatcher = fx.dispatcher(&["!a:x"], |_| futures::future::pending().boxed());
        dispatcher.dispatch(msg(1));
        dispatcher.shutdown(SEND_TIMEOUT * 2).await;
        assert_eq!(fx.health.matrix_consecutive_send_failures(), 1);

        fx.health.mark_matrix_sync_ok();
        assert_eq!(fx.health.matrix_consecutive_send_failures(), 0);
    }

    #[tokio::test]
    async fn unreadable_template_skips_the_route() {
        let fx = Fixture::new();
        let dispatcher = fx.dispatcher(&["!a:x"], |_| async { Ok(()) }.boxed());
        std::fs::remove_file(fx.dir.join("t.md")).unwrap();
        dispatcher.dispatch(msg(1));
        dispatcher.shutdown(Duration::from_secs(5)).await;
        assert!(fx.sent().is_empty());
        assert_eq!(fx.health.matrix_consecutive_send_failures(), 0);
    }

    #[tokio::test]
    async fn shutdown_drains_queued_messages_in_order() {
        let fx = Fixture::new();
        let dispatcher = fx.dispatcher(&["!a:x", "!b:x"], |_| {
            tokio::time::sleep(Duration::from_millis(20)).boxed().map(Ok).boxed()
        });
        for id in 1..=5 {
            dispatcher.dispatch(msg(id));
        }
        dispatcher.shutdown(Duration::from_secs(5)).await;

        let sent = fx.sent();
        for room in ["!a:x", "!b:x"] {
            let texts: Vec<_> = sent.iter().filter(|(r, _)| r == room).map(|(_, t)| t.clone()).collect();
            assert_eq!(texts, ["m1", "m2", "m3", "m4", "m5"]);
        }
    }

    #[tokio::test]
    async fn shutdown_gives_up_after_the_limit() {
        let fx = Fixture::new();
        let dispatcher = fx.dispatcher(&["!stuck:x"], |_| futures::future::pending().boxed());
        dispatcher.dispatch(msg(1));
        let started = tokio::time::Instant::now();
        dispatcher.shutdown(Duration::from_millis(100)).await;
        assert!(started.elapsed() < Duration::from_secs(2));
    }
}
