/*
 * Copyright 2026 Roberto Leinardi.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! The `Run` tests of `daemon_test.go` and `timeout_test.go`, on the paused clock against the
//! fake Docker of `test_support` and a real processor that inspects through it (Go's
//! `recordingInspector`: a container without a running state, which reconciles without touching
//! a cgroup).

use std::future::Future;
use std::sync::{Arc, Mutex};

use jiff::Timestamp;
use service_kit::tokio_util::sync::CancellationToken;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::coordinator::testing::{WITHIN, base};
use super::{DOCKER_CALL_TIMEOUT, OnSubscribed, Options, Readiness, run_with};
use crate::config::{Runtime, new_store};
use crate::docker::CallContext;
use crate::docker::types::{Actor, Event};
use crate::hotplug::{OnFallback, OnHotplug, OnWatching};
use crate::metrics::Recorder;
use crate::metrics::testing::Scrape;
use crate::policy::Global;
use crate::processor::{self, Processor};
use crate::systemd::OnReload;
use crate::test_support::fake_docker::{Call, FakeDocker};
use crate::test_support::{Logs, capture_logs, eventually};
use clock::{Clock, TokioClock};
use tracing::level_filters::LevelFilter;

/// A running daemon over the fake Docker.
struct Daemon {
    docker: Arc<FakeDocker>,
    metrics: Recorder,
    readiness: Readiness,
    logs: Logs,
    context: CallContext,
    task: JoinHandle<()>,
}

impl Daemon {
    /// Go's `run` with `start_watcher` as the reload watcher and no `/dev` watcher.
    fn start<W, F>(docker: FakeDocker, start_watcher: W) -> Self
    where
        W: FnOnce(CancellationToken, OnReload, OnSubscribed) -> F + Send + 'static,
        F: Future<Output = ()> + Send + 'static,
    {
        Self::start_with(docker, start_watcher, true, noop_dev_watcher)
    }

    /// [`Daemon::start`] with `--watch-devices` set to `watch_devices` and
    /// `start_dev_watcher` as the `/dev` watcher.
    fn start_with<W, F, H, G>(
        docker: FakeDocker,
        start_watcher: W,
        watch_devices: bool,
        start_dev_watcher: H,
    ) -> Self
    where
        W: FnOnce(CancellationToken, OnReload, OnSubscribed) -> F + Send + 'static,
        F: Future<Output = ()> + Send + 'static,
        H: FnOnce(CancellationToken, OnHotplug, OnWatching, OnFallback) -> G + Send + 'static,
        G: Future<Output = ()> + Send + 'static,
    {
        let clock: Arc<dyn Clock> = Arc::new(TokioClock::new(base()));
        let docker = Arc::new(FakeDocker {
            clock: Some(Arc::clone(&clock)),
            ..docker
        });
        let logs = capture_logs(LevelFilter::DEBUG);
        let (store, publisher) = new_store(Runtime {
            dry_run: false,
            policy: Global::new("all", None, None).unwrap(),
        });
        let processor = Processor::new(processor::Settings {
            inspector: Arc::clone(&docker),
            store,
            publisher,
            metrics: Recorder::noop(),
            host_root: "/host".to_owned(),
            proc_root: "/".to_owned(),
            call_timeout: Some(DOCKER_CALL_TIMEOUT),
            clock: Arc::clone(&clock),
        });
        let metrics = Recorder::new();
        let readiness = Readiness::default();
        let options = Options {
            docker: Arc::clone(&docker),
            processor,
            metrics: metrics.clone(),
            readiness: readiness.clone(),
            call_timeout: DOCKER_CALL_TIMEOUT,
            clock,
            watch_devices,
        };
        let context = CallContext::new();
        let running = context.clone();
        let task = tokio::spawn(async move {
            run_with(&running, options, start_watcher, start_dev_watcher).await;
        });
        Self {
            docker,
            metrics,
            readiness,
            logs,
            context,
            task,
        }
    }

    /// Cancels the daemon and waits for run to return.
    async fn stop(self) -> Arc<FakeDocker> {
        self.context.cancel();
        self.task.await.unwrap();
        self.docker
    }
}

/// Go's `noopWatcher`.
async fn noop_watcher(
    _cancel: CancellationToken,
    _on_reload: OnReload,
    _on_subscribed: OnSubscribed,
) {
}

/// A `/dev` watcher that does nothing.
async fn noop_dev_watcher(
    _cancel: CancellationToken,
    _on_hotplug: OnHotplug,
    _on_watching: OnWatching,
    _on_fallback: OnFallback,
) {
}

/// The `/dev` watcher's callbacks, handed to the test once the daemon starts the watcher.
struct DevCallbacks {
    hotplug: OnHotplug,
    watching: OnWatching,
    fallback: OnFallback,
}

/// A `/dev` watcher that hands its callbacks to the test (calling `on_watching` at once when
/// `immediately` is set) and then waits for cancellation.
fn handing_dev_watcher(
    sender: oneshot::Sender<DevCallbacks>,
    immediately: bool,
) -> impl FnOnce(
    CancellationToken,
    OnHotplug,
    OnWatching,
    OnFallback,
) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>>
+ Send
+ 'static {
    move |cancel, on_hotplug, mut on_watching, on_fallback| {
        Box::pin(async move {
            if immediately {
                on_watching(5);
            }
            let _ = sender.send(DevCallbacks {
                hotplug: on_hotplug,
                watching: on_watching,
                fallback: on_fallback,
            });
            cancel.cancelled().await;
        })
    }
}

/// An event with only an actor and a time, as the Go tests send them.
fn message(container_id: &str, at: Timestamp) -> Event {
    Event {
        actor: Actor {
            id: container_id.to_owned(),
            ..Actor::default()
        },
        time_nano: i64::try_from(at.as_nanosecond()).unwrap(),
        ..Event::default()
    }
}

/// Go: `TestRun_SubscribesBeforeEnumerating`. The event stream is opened (with a `since` not
/// after the list time) before containers are listed, and an event for a container started
/// during the enumeration is applied.
#[tokio::test(start_paused = true)]
async fn run_subscribes_before_enumerating() {
    let mut docker = FakeDocker::listing(&["listed"]);
    let sender = docker.first_stream();
    let clock = TokioClock::new(base());
    docker.on_list = Some(Box::new(move || {
        sender.send(Ok(message("unlisted", clock.now()))).unwrap();
    }));
    let daemon = Daemon::start(docker, noop_watcher);

    let docker = Arc::clone(&daemon.docker);
    eventually("the unlisted container", WITHIN, || {
        docker.inspected().iter().any(|id| id == "unlisted")
    })
    .await;
    let docker = daemon.stop().await;

    let order: Vec<Call> = docker
        .calls()
        .into_iter()
        .filter(|call| matches!(call, Call::Events(_) | Call::List))
        .take(2)
        .collect();
    assert!(
        matches!(order.as_slice(), [Call::Events(_), Call::List]),
        "calls = {order:?}, want events before list"
    );
    assert!(
        docker.sinces()[0] <= docker.list_times()[0],
        "since is after the list"
    );
    assert_eq!(docker.inspected(), ["listed", "unlisted"]);
}

/// Go: `TestRun_WatcherRunsBesideStartupAndEvents`. The reload watcher cannot hold up the startup
/// pass or the event loop (it blocks here for the whole run, like a wedged system bus), and each
/// subscription it reports requests a pass, covering a reload it could not have seen.
#[tokio::test(start_paused = true)]
async fn run_watcher_runs_beside_startup_and_events() {
    let mut docker = FakeDocker::listing(&["listed"]);
    let sender = docker.first_stream();
    let (subscribed_sender, subscribed) = oneshot::channel::<OnSubscribed>();
    let blocking_watcher = move |cancel: CancellationToken, _on_reload, on_subscribed| async move {
        let _ = subscribed_sender.send(on_subscribed);
        cancel.cancelled().await;
    };
    let daemon = Daemon::start(docker, blocking_watcher);
    let docker = Arc::clone(&daemon.docker);

    sender.send(Ok(message("started", base()))).unwrap();
    eventually("the started container", WITHIN, || {
        docker.inspected().iter().any(|id| id == "started")
    })
    .await;

    let before = docker.list_calls();
    let mut on_subscribed = subscribed.await.unwrap();
    on_subscribed();
    eventually("the pass", WITHIN, || docker.list_calls() > before).await;
    assert!(daemon.readiness.is_ready());
    daemon.stop().await;
}

/// A completed systemd reload counts a re-apply and requests a pass.
#[tokio::test(start_paused = true)]
async fn run_reapplies_on_a_completed_reload() {
    let (reload_sender, reloaded) = oneshot::channel::<OnReload>();
    let watcher = move |cancel: CancellationToken, on_reload, _on_subscribed| async move {
        let _ = reload_sender.send(on_reload);
        cancel.cancelled().await;
    };
    let daemon = Daemon::start(FakeDocker::listing(&["listed"]), watcher);
    let docker = Arc::clone(&daemon.docker);
    eventually("the startup pass", WITHIN, || docker.list_calls() == 1).await;

    let on_reload = reloaded.await.unwrap();
    on_reload();
    eventually("the re-apply pass", WITHIN, || docker.list_calls() == 2).await;
    let reapplies = Scrape::of(&daemon.metrics).value("sda_reload_reapplies_total", &[]);
    assert_eq!(reapplies, Some(1.0));
    daemon.stop().await;
}

/// Go: `TestRun_InitialEventsHangStillEnumeratesAndResubscribes`. A hung initial subscription
/// blocks neither the startup enumeration nor the event loop, which resubscribes from the
/// original `since`.
#[tokio::test(start_paused = true)]
async fn run_initial_events_hang_still_enumerates_and_resubscribes() {
    let docker = FakeDocker {
        events_block: [1].into(),
        ..FakeDocker::listing(&["listed"])
    };
    let daemon = Daemon::start(docker, noop_watcher);
    let docker = Arc::clone(&daemon.docker);

    eventually("the enumeration and the re-subscription", WITHIN, || {
        docker.events_calls().0 >= 2 && docker.inspected().iter().any(|id| id == "listed")
    })
    .await;
    let logs = daemon.logs.contents();
    let docker = daemon.stop().await;

    let sinces = docker.sinces();
    assert_eq!(
        sinces[1], sinces[0],
        "the re-subscription's since is not the initial one"
    );
    let (started, returned) = docker.events_calls();
    assert_eq!(started, returned, "an attempt leaked after shutdown");
    assert!(logs.contains(
        "level=WARN could not subscribe to docker events; will retry \
         error=docker event stream not established before timeout"
    ));
}

/// Run returns only once the reload watcher it started has ended.
#[tokio::test(start_paused = true)]
async fn run_waits_for_its_background_tasks() {
    let ended = Arc::new(Mutex::new(false));
    let watcher_ended = Arc::clone(&ended);
    let watcher = move |cancel: CancellationToken, _on_reload, _on_subscribed| async move {
        cancel.cancelled().await;
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        *watcher_ended.lock().unwrap() = true;
    };
    let daemon = Daemon::start(FakeDocker::default(), watcher);
    let docker = Arc::clone(&daemon.docker);
    eventually("the startup pass", WITHIN, || docker.list_calls() == 1).await;

    daemon.stop().await;
    assert!(
        *ended.lock().unwrap(),
        "run returned before the watcher ended"
    );
}
/// A debounced change counts a hot-plug pass and lists every container; an establish requests a
/// catch-up pass without counting one, and logs its sequence; a fallback requests a pass too.
#[tokio::test(start_paused = true)]
async fn run_reconciles_on_device_hotplug() {
    let (sender, handed) = oneshot::channel();
    let daemon = Daemon::start_with(
        FakeDocker::listing(&["listed"]),
        noop_watcher,
        true,
        handing_dev_watcher(sender, false),
    );
    let docker = Arc::clone(&daemon.docker);
    eventually("the startup pass", WITHIN, || docker.list_calls() == 1).await;
    let DevCallbacks {
        hotplug: on_hotplug,
        watching: mut on_watching,
        fallback: on_fallback,
    } = handed.await.unwrap();

    on_watching(7);
    eventually("the catch-up pass", WITHIN, || docker.list_calls() == 2).await;
    let hotplug_passes = || Scrape::of(&daemon.metrics).value("sda_hotplug_passes_total", &[]);
    assert_eq!(hotplug_passes(), Some(0.0), "a catch-up is not counted");
    eventually("the catch-up marker", WITHIN, || {
        daemon
            .logs
            .contents()
            .contains("device hot-plug pass complete reasons=catchup seq=1")
    })
    .await;
    assert!(
        daemon
            .logs
            .contents()
            .contains("level=INFO watching /dev for device hot-plug seq=1 watches=7"),
        "{}",
        daemon.logs.contents()
    );

    on_hotplug();
    eventually("the hot-plug pass", WITHIN, || docker.list_calls() == 3).await;
    assert_eq!(hotplug_passes(), Some(1.0));

    on_fallback();
    eventually("the fallback pass", WITHIN, || docker.list_calls() == 4).await;
    assert_eq!(hotplug_passes(), Some(1.0), "a fallback is not counted");
    assert!(
        !daemon
            .logs
            .contents()
            .contains("config reload complete generation=1 epoch=2"),
        "a hot-plug pass announced a reload"
    );
    daemon.stop().await;
}

/// The `/dev` watcher starts only once the startup pass has ended, so a watcher that establishes
/// at once (calling `on_watching` before it returns its future) cannot run a pass that releases the
/// event loop before the startup pass. The startup pass here takes the whole inspect timeout.
#[tokio::test(start_paused = true)]
async fn the_dev_watcher_starts_after_the_startup_pass() {
    let docker = FakeDocker {
        inspect_blocks: true,
        ..FakeDocker::listing(&["listed"])
    };
    let seen = Arc::new(Mutex::new(None));
    let record = Arc::clone(&seen);
    let daemon_docker: Arc<Mutex<Option<Arc<FakeDocker>>>> = Arc::new(Mutex::new(None));
    let handle = Arc::clone(&daemon_docker);
    let watcher = move |cancel: CancellationToken,
                        _on_hotplug: OnHotplug,
                        mut on_watching: OnWatching,
                        _on_fallback: OnFallback| {
        // Synchronously, as the seam is called: what the startup pass had done by then.
        let docker = handle.lock().unwrap().clone().unwrap();
        *record.lock().unwrap() = Some((docker.list_calls(), docker.inspects_ended().len()));
        on_watching(1);
        async move { cancel.cancelled().await }
    };
    let daemon = Daemon::start_with(docker, noop_watcher, true, watcher);
    *daemon_docker.lock().unwrap() = Some(Arc::clone(&daemon.docker));
    let docker = Arc::clone(&daemon.docker);
    eventually("the watcher", WITHIN, || seen.lock().unwrap().is_some()).await;
    assert_eq!(
        *seen.lock().unwrap(),
        Some((1, 1)),
        "the watcher started before the startup pass ended"
    );
    eventually("the catch-up pass", WITHIN, || docker.list_calls() >= 2).await;
    daemon.stop().await;
}

/// With `--watch-devices=false` the `/dev` watcher is never started.
#[tokio::test(start_paused = true)]
async fn run_without_watch_devices_starts_no_dev_watcher() {
    let started = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&started);
    let watcher = move |_cancel: CancellationToken,
                        _on_hotplug: OnHotplug,
                        _on_watching: OnWatching,
                        _on_fallback: OnFallback| {
        *flag.lock().unwrap() = true;
        async {}
    };
    let daemon = Daemon::start_with(
        FakeDocker::listing(&["listed"]),
        noop_watcher,
        false,
        watcher,
    );
    let docker = Arc::clone(&daemon.docker);
    eventually("the startup pass", WITHIN, || docker.list_calls() == 1).await;
    daemon.stop().await;
    assert!(!*started.lock().unwrap());
}

/// A `/dev` watcher that never ends on its own still ends with the daemon: run waits for it, and
/// it ends on cancellation.
#[tokio::test(start_paused = true)]
async fn a_never_ending_dev_watcher_does_not_block_shutdown() {
    let ended = Arc::new(Mutex::new(false));
    let watcher_ended = Arc::clone(&ended);
    let watcher = move |cancel: CancellationToken,
                        _on_hotplug: OnHotplug,
                        _on_watching: OnWatching,
                        _on_fallback: OnFallback| async move {
        cancel.cancelled().await;
        *watcher_ended.lock().unwrap() = true;
    };
    let daemon = Daemon::start_with(
        FakeDocker::listing(&["listed"]),
        noop_watcher,
        true,
        watcher,
    );
    let docker = Arc::clone(&daemon.docker);
    eventually("the startup pass", WITHIN, || docker.list_calls() == 1).await;
    tokio::time::timeout(std::time::Duration::from_secs(5), daemon.stop())
        .await
        .expect("shutdown");
    assert!(*ended.lock().unwrap());
}
