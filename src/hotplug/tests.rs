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
//! The hot-plug watcher: the debouncer and the supervisor on the paused clock with fake
//! workers, the tree on temporary directories with real inotify, and the real worker end to end.

use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;

use tracing::level_filters::LevelFilter;

use super::*;
use crate::test_support::{TempDir, capture_logs, eventually};

const WITHIN: Duration = Duration::from_secs(600);

fn no_cancel() -> AtomicBool {
    AtomicBool::new(false)
}

fn notify() -> OwnedFd {
    inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC).unwrap()
}

fn tree_at(root: &Path, seams: Seams) -> Tree {
    Tree::open(root.to_str().unwrap(), notify(), seams).unwrap()
}

fn mkdirs(root: &Path, dirs: &[&str]) {
    for dir in dirs {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
}

fn counter() -> (Arc<AtomicUsize>, OnHotplug) {
    let count = Arc::new(AtomicUsize::new(0));
    let hook = Arc::clone(&count);
    (
        count,
        Arc::new(move || {
            hook.fetch_add(1, Ordering::SeqCst);
        }),
    )
}

fn fallback_counter() -> (Arc<AtomicUsize>, OnFallback) {
    counter()
}

fn watching_counter() -> (Arc<AtomicUsize>, OnWatching) {
    let count = Arc::new(AtomicUsize::new(0));
    let hook = Arc::clone(&count);
    (
        count,
        Box::new(move |_watches| {
            hook.fetch_add(1, Ordering::SeqCst);
        }),
    )
}

fn get(count: &AtomicUsize) -> usize {
    count.load(Ordering::SeqCst)
}

fn event(wd: i32, mask: ReadFlags, name: &str) -> RawEvent {
    RawEvent {
        wd,
        mask,
        name: name.as_bytes().to_vec(),
    }
}

// ---------------------------------------------------------------------------------------------
// The debouncer and the async side, on the paused clock.

#[tokio::test(start_paused = true)]
async fn debouncer_waits_for_quiet_up_to_the_ceiling() {
    let mut debounce = Debouncer::new(QUIET, MAX_DELAY);
    assert_eq!(debounce.deadline(), None);
    let start = Instant::now();
    debounce.record(start);
    assert_eq!(debounce.deadline(), Some(start + QUIET));
    debounce.record(start + Duration::from_millis(100));
    assert_eq!(
        debounce.deadline(),
        Some(start + Duration::from_millis(600))
    );
    debounce.record(start + Duration::from_millis(1_900));
    assert_eq!(debounce.deadline(), Some(start + MAX_DELAY));
    debounce.clear();
    assert_eq!(debounce.deadline(), None);
}

/// A fake worker on the paused clock: it reports `coverage` and the watch count, sends a hint
/// every `every` (if any), and returns `Ok(())` once told to stop.
fn chatty_worker(
    coverage: Coverage,
    every: Option<Duration>,
) -> impl Fn(WorkerIo) -> JoinHandle<Result<(), Error>> {
    move |io: WorkerIo| {
        tokio::spawn(async move {
            coverage.store(&io.coverage);
            let _ = io.ready.send(3);
            loop {
                if io.cancel.load(Ordering::SeqCst) {
                    return Ok(());
                }
                if every.is_some() {
                    let _ = io.hints.try_send(());
                }
                tokio::time::sleep(every.unwrap_or(Duration::from_millis(10))).await;
            }
        })
    }
}

fn timing() -> Timing {
    Timing::default()
}

/// The change is reported by the ceiling even while hints keep arriving every 100ms.
#[tokio::test(start_paused = true)]
async fn deadline_fires_while_hints_keep_arriving() {
    let (hotplugs, on_hotplug) = counter();
    let (_, on_watching) = watching_counter();
    let (_, on_fallback) = fallback_counter();
    let cancel = CancellationToken::new();
    let supervisor = Supervisor {
        spawn: chatty_worker(Coverage::Full, Some(Duration::from_millis(100))),
        timing: timing(),
    };
    let start = Instant::now();
    let run = {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            supervisor
                .run(&cancel, &on_hotplug, on_watching, &on_fallback)
                .await;
        })
    };
    eventually("the first report", WITHIN, || get(&hotplugs) > 0).await;
    assert!(start.elapsed() <= MAX_DELAY + Duration::from_millis(50));
    eventually("the second report", WITHIN, || get(&hotplugs) > 1).await;
    assert!(start.elapsed() <= MAX_DELAY * 2 + Duration::from_millis(150));
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("cancellation returns while hints keep arriving")
        .unwrap();
}

/// A worker that fills the hint slot and ends with an error just as the supervisor is cancelled:
/// the supervisor reads its result from the handle and returns, never waiting on the channel.
#[tokio::test(start_paused = true)]
async fn shutdown_with_a_queued_hint_while_the_worker_exits() {
    let (_, on_hotplug) = counter();
    let (watching, on_watching) = watching_counter();
    let (_, on_fallback) = fallback_counter();
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    let supervisor = Supervisor {
        spawn: move |io: WorkerIo| {
            let trigger = trigger.clone();
            tokio::spawn(async move {
                let _ = io.ready.send(1);
                let _ = io.hints.try_send(());
                let _ = io.hints.try_send(());
                trigger.cancel();
                Err(Error::Rebuild)
            })
        },
        timing: timing(),
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        supervisor.run(&cancel, &on_hotplug, on_watching, &on_fallback),
    )
    .await
    .expect("no deadlock at shutdown");
    assert!(get(&watching) <= 1);
}

/// Failures back off from the minimum, doubling; the first is a warning, the rest debug.
#[tokio::test(start_paused = true)]
async fn supervisor_backs_off_and_warns_once() {
    let logs = capture_logs(LevelFilter::DEBUG);
    let spawns = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&spawns);
    let start = Instant::now();
    let supervisor = Supervisor {
        spawn: move |_io: WorkerIo| {
            recorded.lock().unwrap().push(start.elapsed());
            tokio::spawn(async { Err(Error::Init(Errno::MFILE)) })
        },
        timing: timing(),
    };
    let (_, on_hotplug) = counter();
    let (watching, on_watching) = watching_counter();
    let (_, on_fallback) = fallback_counter();
    let cancel = CancellationToken::new();
    let run = {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            supervisor
                .run(&cancel, &on_hotplug, on_watching, &on_fallback)
                .await;
        })
    };
    eventually("five attempts", WITHIN, || {
        spawns.lock().unwrap().len() >= 5
    })
    .await;
    cancel.cancel();
    run.await.unwrap();

    let secs: Vec<u64> = spawns
        .lock()
        .unwrap()
        .iter()
        .take(5)
        .map(Duration::as_secs)
        .collect();
    assert_eq!(secs, [0, 1, 3, 7, 15]);
    assert_eq!(get(&watching), 0);
    let contents = logs.contents();
    assert_eq!(
        contents
            .matches("level=WARN device hot-plug watch unavailable; retrying in the background")
            .count(),
        1,
        "{contents}"
    );
    assert!(
        contents.contains("error=inotify init: Too many open files"),
        "{contents}"
    );
    assert!(
        contents.contains("level=DEBUG device hot-plug watch still unavailable"),
        "{contents}"
    );
}

/// `on_watching` runs after every establish, rebuilds included, and the recovery is logged.
#[tokio::test(start_paused = true)]
async fn on_watching_runs_after_each_establish() {
    let logs = capture_logs(LevelFilter::DEBUG);
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    let supervisor = Supervisor {
        spawn: move |io: WorkerIo| {
            let attempt = counted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                Coverage::Full.store(&io.coverage);
                let _ = io.ready.send(2);
                if attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    return Err(Error::Rebuild);
                }
                while !io.cancel.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(())
            })
        },
        timing: timing(),
    };
    let (_, on_hotplug) = counter();
    let (watching, on_watching) = watching_counter();
    let (_, on_fallback) = fallback_counter();
    let cancel = CancellationToken::new();
    let run = {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            supervisor
                .run(&cancel, &on_hotplug, on_watching, &on_fallback)
                .await;
        })
    };
    eventually("three establishes", WITHIN, || get(&watching) == 3).await;
    cancel.cancel();
    run.await.unwrap();
    assert_eq!(get(&attempts), 3);
    let contents = logs.contents();
    assert!(
        contents.contains("error=inotify event queue overflowed"),
        "{contents}"
    );
    assert!(
        contents.contains("level=INFO device hot-plug watch available again"),
        "{contents}"
    );
}

/// Cancellation during the backoff returns at once.
#[tokio::test(start_paused = true)]
async fn cancel_during_the_backoff_returns() {
    let supervisor = Supervisor {
        spawn: |_io: WorkerIo| tokio::spawn(async { Err(Error::RootGone) }),
        timing: timing(),
    };
    let (_, on_hotplug) = counter();
    let (_, on_watching) = watching_counter();
    let (_, on_fallback) = fallback_counter();
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        trigger.cancel();
    });
    let start = Instant::now();
    supervisor
        .run(&cancel, &on_hotplug, on_watching, &on_fallback)
        .await;
    assert_eq!(start.elapsed(), Duration::from_millis(500));
}

/// Runs a supervisor over `spawn` for `span` and returns how many fallbacks it requested and
/// whether a resync was asked of the worker.
async fn fallbacks_over<Spawn>(worker: Spawn, total: Duration) -> (usize, Arc<AtomicBool>)
where
    Spawn: Fn(WorkerIo) -> JoinHandle<Result<(), Error>> + Send + Sync + 'static,
{
    let resynced = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&resynced);
    let supervisor = Supervisor {
        spawn: move |io: WorkerIo| {
            let watched = Arc::clone(&io.resync);
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                // Report a resync request whenever one is pending.
                loop {
                    if watched.swap(false, Ordering::SeqCst) {
                        seen.store(true, Ordering::SeqCst);
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
            worker(io)
        },
        timing: timing(),
    };
    let (_, on_hotplug) = counter();
    let (_, on_watching) = watching_counter();
    let (fallbacks, on_fallback) = fallback_counter();
    let cancel = CancellationToken::new();
    let run = {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            supervisor
                .run(&cancel, &on_hotplug, on_watching, &on_fallback)
                .await;
        })
    };
    tokio::time::sleep(Duration::from_secs(59)).await;
    assert_eq!(get(&fallbacks), 0, "a fallback before the first interval");
    tokio::time::sleep(total.checked_sub(Duration::from_secs(59)).unwrap()).await;
    cancel.cancel();
    run.await.unwrap();
    (get(&fallbacks), resynced)
}

#[tokio::test(start_paused = true)]
async fn fallback_while_init_keeps_failing() {
    let (fallbacks, resynced) = fallbacks_over(
        |_io: WorkerIo| tokio::spawn(async { Err(Error::Init(Errno::MFILE)) }),
        Duration::from_secs(185),
    )
    .await;
    assert_eq!(fallbacks, 3);
    assert!(!resynced.load(Ordering::SeqCst), "no worker to resync");
}

#[tokio::test(start_paused = true)]
async fn fallback_while_degraded_asks_for_a_resync() {
    let (fallbacks, resynced) = fallbacks_over(
        chatty_worker(Coverage::Degraded, None),
        Duration::from_secs(125),
    )
    .await;
    assert_eq!(fallbacks, 2);
    assert!(resynced.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn fallback_across_repeated_rebuilds() {
    let (fallbacks, _) = fallbacks_over(
        |io: WorkerIo| {
            tokio::spawn(async move {
                Coverage::Full.store(&io.coverage);
                let _ = io.ready.send(1);
                tokio::time::sleep(Duration::from_millis(1)).await;
                Err(Error::Rebuild)
            })
        },
        Duration::from_secs(185),
    )
    .await;
    assert_eq!(fallbacks, 3);
}

#[tokio::test(start_paused = true)]
async fn no_fallback_while_full() {
    let (fallbacks, resynced) = fallbacks_over(
        chatty_worker(Coverage::Full, None),
        Duration::from_secs(300),
    )
    .await;
    assert_eq!(fallbacks, 0);
    assert!(!resynced.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------------------------------------
// The tree, on temporary directories with real inotify.

#[test]
fn nested_directories_are_watched() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a/b/c", "d"]);
    fs::write(dir.path().join("a/node"), b"").unwrap();
    let mut tree = tree_at(dir.path(), Seams::default());
    assert_eq!(tree.resync(&no_cancel()).unwrap(), Walk::Done);
    assert_eq!(tree.watched_dirs(), ["", "a", "a/b", "a/b/c", "d"]);
    assert!(!tree.degraded());
}

#[test]
fn symlinked_directories_are_skipped() {
    let dir = TempDir::new("sda-hotplug");
    let outside = TempDir::new("sda-hotplug-outside");
    mkdirs(dir.path(), &["a"]);
    mkdirs(outside.path(), &["x"]);
    symlink(dir.path().join("a"), dir.path().join("inside-link")).unwrap();
    symlink(outside.path(), dir.path().join("outside-link")).unwrap();
    let mut tree = tree_at(dir.path(), Seams::default());
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watched_dirs(), ["", "a"]);
    assert!(!tree.degraded());
}

#[test]
fn another_filesystem_is_out_of_scope() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a/b", "c"]);
    let seams = Seams {
        dev_of: Arc::new(|rel, dev| if rel == "a" { dev + 1 } else { dev }),
        ..Seams::default()
    };
    let mut tree = tree_at(dir.path(), seams);
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watched_dirs(), ["", "c"]);
    assert!(!tree.degraded(), "another filesystem is not a gap");
}

#[test]
fn the_cap_degrades_and_warns_once() {
    let logs = capture_logs(LevelFilter::DEBUG);
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a", "b", "c"]);
    let mut tree = tree_at(
        dir.path(),
        Seams {
            max_watches: 2,
            ..Seams::default()
        },
    );
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watch_count(), 2);
    assert!(tree.degraded());

    let coverage = AtomicU8::new(0);
    let mut warned = false;
    tree.report(&coverage, &mut warned);
    tree.resync(&no_cancel()).unwrap();
    tree.report(&coverage, &mut warned);
    assert_eq!(Coverage::load(&coverage), Coverage::Degraded);
    assert_eq!(
        logs.contents()
            .matches("level=WARN device hot-plug watch incomplete")
            .count(),
        1,
        "{}",
        logs.contents()
    );

    // Back to full, then degraded again: a new transition warns again.
    tree.seams.max_watches = 10;
    tree.resync(&no_cancel()).unwrap();
    tree.report(&coverage, &mut warned);
    assert_eq!(Coverage::load(&coverage), Coverage::Full);
    mkdirs(dir.path(), &["d", "e", "f", "g", "h", "i", "j"]);
    tree.resync(&no_cancel()).unwrap();
    tree.report(&coverage, &mut warned);
    assert_eq!(
        logs.contents()
            .matches("level=WARN device hot-plug watch incomplete")
            .count(),
        2,
        "{}",
        logs.contents()
    );
}

#[test]
fn a_degraded_tree_reinstalls_missing_watches() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a", "b", "c"]);
    let mut tree = tree_at(
        dir.path(),
        Seams {
            max_watches: 3,
            ..Seams::default()
        },
    );
    tree.resync(&no_cancel()).unwrap();
    assert!(tree.degraded());
    tree.seams.max_watches = 4;
    tree.resync(&no_cancel()).unwrap();
    assert!(!tree.degraded());
    assert_eq!(tree.watched_dirs(), ["", "a", "b", "c"]);
}

#[test]
fn the_depth_limit_degrades() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a/b/c"]);
    let mut tree = tree_at(
        dir.path(),
        Seams {
            max_depth: 2,
            ..Seams::default()
        },
    );
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watched_dirs(), ["", "a", "a/b"]);
    assert!(tree.degraded());
}

/// An ancestor replaced by a symlink to a directory outside, between the listing and the open of
/// its child: the child is never watched.
#[test]
fn an_ancestor_replaced_by_a_symlink_is_not_followed() {
    let dir = TempDir::new("sda-hotplug");
    let outside = TempDir::new("sda-hotplug-outside");
    mkdirs(dir.path(), &["a/b"]);
    mkdirs(outside.path(), &["b"]);
    let root = dir.path().to_owned();
    let target = outside.path().to_owned();
    let seams = Seams {
        before_open: Some(Arc::new(move |rel| {
            if rel == "a/b" {
                fs::rename(root.join("a"), root.join("old-a")).unwrap();
                symlink(&target, root.join("a")).unwrap();
            }
        })),
        ..Seams::default()
    };
    let mut tree = tree_at(dir.path(), seams);
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watched_dirs(), ["", "a"]);
    assert!(!tree.degraded(), "a symlink is out of scope");
}

/// A rename during the walk leaves no watch outside the root, and the next resync maps the new
/// name.
#[test]
fn a_rename_during_the_walk_is_caught_up() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a/b"]);
    let root = dir.path().to_owned();
    let renamed = Arc::new(AtomicBool::new(false));
    let once = Arc::clone(&renamed);
    let seams = Seams {
        before_open: Some(Arc::new(move |rel| {
            if rel == "a/b" && !once.swap(true, Ordering::SeqCst) {
                fs::rename(root.join("a"), root.join("z")).unwrap();
            }
        })),
        ..Seams::default()
    };
    let mut tree = tree_at(dir.path(), seams);
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(
        tree.watched_dirs(),
        ["", "a"],
        "a/b is gone; z is the old a"
    );
    let wd = tree.wd("a").unwrap();
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watched_dirs(), ["", "z", "z/b"]);
    assert_eq!(tree.wd("z"), Some(wd), "the same inode, renamed");
}

/// A watched directory renamed while the tree is at its cap keeps its watch under the new name.
#[test]
fn a_rename_at_the_cap_keeps_the_watch() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a"]);
    let mut tree = tree_at(
        dir.path(),
        Seams {
            max_watches: 2,
            ..Seams::default()
        },
    );
    tree.resync(&no_cancel()).unwrap();
    assert!(!tree.degraded());
    let wd = tree.wd("a").unwrap();
    fs::rename(dir.path().join("a"), dir.path().join("b")).unwrap();
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watched_dirs(), ["", "b"]);
    assert_eq!(tree.wd("b"), Some(wd), "the same inode, renamed");
    assert!(!tree.degraded());

    // A new directory at the cap is still refused, and its watch taken back.
    mkdirs(dir.path(), &["c"]);
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watched_dirs(), ["", "b"]);
    assert!(tree.degraded());
}

/// A new directory under the old name of a renamed one is a new watch: refused at the cap. The
/// hook makes the order certain: the walk opens the new `a` before the old one, moved to `a/b`.
#[test]
fn a_new_directory_under_a_renamed_name_respects_the_cap() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a"]);
    let root = dir.path().to_owned();
    let armed = Arc::new(AtomicBool::new(false));
    let fire = Arc::clone(&armed);
    let seams = Seams {
        max_watches: 2,
        before_open: Some(Arc::new(move |rel| {
            if rel == "a" && fire.swap(false, Ordering::SeqCst) {
                fs::rename(root.join("a"), root.join("old")).unwrap();
                fs::create_dir(root.join("a")).unwrap();
                fs::rename(root.join("old"), root.join("a/b")).unwrap();
            }
        })),
        ..Seams::default()
    };
    let mut tree = tree_at(dir.path(), seams);
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watched_dirs(), ["", "a"]);
    armed.store(true, Ordering::SeqCst);
    tree.resync(&no_cancel()).unwrap();
    assert!(
        tree.watch_count() <= 2,
        "past the cap: {:?}",
        tree.watched_dirs()
    );
    assert!(tree.degraded());
}

/// The cancel flag stops a walk before it opens the next directory.
#[test]
fn cancellation_stops_a_walk_between_directories() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a", "b", "c"]);
    let cancel = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&cancel);
    let opened = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&opened);
    let seams = Seams {
        before_open: Some(Arc::new(move |rel| {
            log.lock().unwrap().push(rel.to_owned());
            if !rel.is_empty() {
                flag.store(true, Ordering::SeqCst);
            }
        })),
        ..Seams::default()
    };
    let mut tree = tree_at(dir.path(), seams);
    assert_eq!(tree.resync(&cancel).unwrap(), Walk::Cancelled);
    assert_eq!(opened.lock().unwrap().len(), 2, "the root and one child");
    assert_eq!(tree.watch_count(), 2);
}

/// The cancel flag is checked for every entry read, so a wide directory is interruptible.
#[test]
fn cancellation_stops_inside_a_wide_directory() {
    let dir = TempDir::new("sda-hotplug");
    for index in 0..20_000 {
        fs::write(dir.path().join(format!("n{index}")), b"").unwrap();
    }
    let cancel = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&cancel);
    let entries = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&entries);
    let seams = Seams {
        on_entry: Some(Arc::new(move |_rel| {
            if seen.fetch_add(1, Ordering::SeqCst) + 1 == 100 {
                flag.store(true, Ordering::SeqCst);
            }
        })),
        ..Seams::default()
    };
    let mut tree = tree_at(dir.path(), seams);
    assert_eq!(tree.resync(&cancel).unwrap(), Walk::Cancelled);
    assert!(get(&entries) < 200, "{} entries read", get(&entries));
}

#[test]
fn several_moved_directories_resync_once() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a", "b", "c"]);
    let mut tree = tree_at(dir.path(), Seams::default());
    tree.resync(&no_cancel()).unwrap();
    let root = tree.wd("").unwrap();
    let moved = ReadFlags::MOVED_FROM | ReadFlags::ISDIR;
    let batch = [
        event(root, moved, "a"),
        event(root, moved, "b"),
        event(root, moved, "c"),
    ];
    let walks = tree.walks;
    assert_eq!(tree.apply(&batch, &no_cancel()).unwrap(), Applied::Hint);
    assert_eq!(tree.walks, walks + 1);
}

/// At the cap, a batch drops a removed watch before its resync, which installs a new directory
/// into the freed slot.
#[test]
fn a_mixed_batch_at_the_cap() {
    let dir = TempDir::new("sda-hotplug");
    let outside = TempDir::new("sda-hotplug-outside");
    mkdirs(dir.path(), &["a", "b"]);
    let mut tree = tree_at(
        dir.path(),
        Seams {
            max_watches: 3,
            ..Seams::default()
        },
    );
    tree.resync(&no_cancel()).unwrap();
    assert_eq!(tree.watch_count(), 3);
    let (root, dir_a) = (tree.wd("").unwrap(), tree.wd("a").unwrap());

    fs::remove_dir(dir.path().join("a")).unwrap();
    fs::rename(dir.path().join("b"), outside.path().join("b")).unwrap();
    mkdirs(dir.path(), &["c"]);
    let batch = [
        event(dir_a, ReadFlags::IGNORED, ""),
        event(root, ReadFlags::MOVED_FROM | ReadFlags::ISDIR, "b"),
        event(root, ReadFlags::CREATE | ReadFlags::ISDIR, "c"),
    ];
    assert_eq!(tree.apply(&batch, &no_cancel()).unwrap(), Applied::Hint);
    assert_eq!(tree.watched_dirs(), ["", "c"]);
    assert_eq!(tree.watch_count(), 2, "no dead descriptor");
    assert!(!tree.degraded());
}

#[test]
fn a_new_directory_is_added_with_its_children() {
    let dir = TempDir::new("sda-hotplug");
    let mut tree = tree_at(dir.path(), Seams::default());
    tree.resync(&no_cancel()).unwrap();
    let root = tree.wd("").unwrap();
    mkdirs(dir.path(), &["a/b/c"]);
    let batch = [event(root, ReadFlags::CREATE | ReadFlags::ISDIR, "a")];
    let walks = tree.walks;
    assert_eq!(tree.apply(&batch, &no_cancel()).unwrap(), Applied::Hint);
    assert_eq!(tree.watched_dirs(), ["", "a", "a/b", "a/b/c"]);
    assert_eq!(tree.walks, walks, "no full walk");
}

#[test]
fn bookkeeping_alone_is_no_hint() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a"]);
    let mut tree = tree_at(dir.path(), Seams::default());
    tree.resync(&no_cancel()).unwrap();
    let dir_a = tree.wd("a").unwrap();
    let batch = [event(dir_a, ReadFlags::IGNORED, "")];
    assert_eq!(tree.apply(&batch, &no_cancel()).unwrap(), Applied::Nothing);
    assert!(!tree.watched("a"));
    // An event for a descriptor no longer known is a hint.
    let batch = [event(dir_a, ReadFlags::CREATE, "x")];
    assert_eq!(tree.apply(&batch, &no_cancel()).unwrap(), Applied::Hint);
}

#[test]
fn an_overflow_rebuilds_and_a_lost_root_ends_the_watch() {
    let dir = TempDir::new("sda-hotplug");
    let mut tree = tree_at(dir.path(), Seams::default());
    tree.resync(&no_cancel()).unwrap();
    let root = tree.wd("").unwrap();
    let overflow = [event(-1, ReadFlags::QUEUE_OVERFLOW, "")];
    assert!(matches!(
        tree.apply(&overflow, &no_cancel()),
        Err(Error::Rebuild)
    ));
    for mask in [
        ReadFlags::IGNORED,
        ReadFlags::DELETE_SELF,
        ReadFlags::MOVE_SELF,
        ReadFlags::UNMOUNT,
    ] {
        assert!(
            matches!(
                tree.apply(&[event(root, mask, "")], &no_cancel()),
                Err(Error::RootGone)
            ),
            "{mask:?}"
        );
    }
}

#[test]
fn errors_are_classified() {
    for (errno, open, watch, list) in [
        (Errno::NOENT, false, false, false),
        (Errno::NOTDIR, false, false, true),
        (Errno::LOOP, false, true, true),
        (Errno::XDEV, false, true, true),
        (Errno::ACCESS, true, true, true),
        (Errno::NOSPC, true, true, true),
    ] {
        assert_eq!(open_degrades(errno), open, "open {errno:?}");
        assert_eq!(watch_degrades(errno), watch, "watch {errno:?}");
        assert_eq!(list_degrades(errno), list, "list {errno:?}");
    }
}

/// Injected failures of `openat2` and `inotify_add_watch` degrade the coverage or skip the
/// directory, as classified; on `/dev` itself they fail the watch.
#[test]
fn injected_failures_degrade_or_skip() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a", "b"]);
    for (failing, errno, degraded) in [
        ("a", Errno::ACCESS, true),
        ("a", Errno::LOOP, false),
        ("a", Errno::NOENT, false),
    ] {
        let seams = Seams {
            openat2: Arc::new(move |fd, path, flags, mode, resolve| {
                if path == failing {
                    Err(errno)
                } else {
                    sys_openat2(fd, path, flags, mode, resolve)
                }
            }),
            ..Seams::default()
        };
        let mut tree = tree_at(dir.path(), seams);
        tree.resync(&no_cancel()).unwrap();
        assert_eq!(tree.degraded(), degraded, "openat2 {errno:?}");
        assert_eq!(tree.watched_dirs(), ["", "b"]);
    }
    for (errno, degraded) in [(Errno::NOSPC, true), (Errno::NOENT, false)] {
        let seams = Seams {
            add_watch: Arc::new(move |notify, path, rel, mask| {
                if rel == "a" {
                    Err(errno)
                } else {
                    inotify::add_watch(notify, path, mask)
                }
            }),
            ..Seams::default()
        };
        let mut tree = tree_at(dir.path(), seams);
        tree.resync(&no_cancel()).unwrap();
        assert_eq!(tree.degraded(), degraded, "add_watch {errno:?}");
        assert_eq!(tree.watched_dirs(), ["", "b"]);
    }
    let seams = Seams {
        add_watch: Arc::new(|_notify, _path, _rel, _mask| Err(Errno::NOSPC)),
        ..Seams::default()
    };
    let mut tree = tree_at(dir.path(), seams);
    assert!(matches!(
        tree.resync(&no_cancel()),
        Err(Error::Watch(Errno::NOSPC))
    ));
}

#[test]
fn events_are_parsed_and_a_truncated_record_ends_them() {
    let mut buffer = Vec::new();
    for (wd, mask, name) in [(1_i32, 0x100_u32, &b"sda     "[..]), (2, 0x8000, &b""[..])] {
        buffer.extend_from_slice(&wd.to_ne_bytes());
        buffer.extend_from_slice(&mask.to_ne_bytes());
        buffer.extend_from_slice(&0_u32.to_ne_bytes());
        buffer.extend_from_slice(&u32::try_from(name.len()).unwrap().to_ne_bytes());
        buffer.extend_from_slice(name);
    }
    let events = parse_events(&buffer);
    assert_eq!(
        events,
        [
            event(1, ReadFlags::CREATE, "sda"),
            event(2, ReadFlags::IGNORED, "")
        ]
    );
    assert_eq!(
        parse_events(&buffer[..buffer.len() - 1]),
        [event(1, ReadFlags::CREATE, "sda")],
        "the second record's head is cut"
    );
    assert_eq!(parse_events(&buffer[..20]).len(), 0);
}

#[test]
fn error_texts() {
    assert_eq!(
        Error::Init(Errno::MFILE).to_string(),
        "inotify init: Too many open files (os error 24)"
    );
    assert_eq!(
        Error::Watch(Errno::ACCESS).to_string(),
        "watch /dev: Permission denied (os error 13)"
    );
    assert_eq!(
        Error::Read(Errno::BADF).to_string(),
        "read inotify events: Bad file descriptor (os error 9)"
    );
    assert_eq!(Error::RootGone.to_string(), "/dev was removed or unmounted");
    assert_eq!(Error::Rebuild.to_string(), "inotify event queue overflowed");
}

// ---------------------------------------------------------------------------------------------
// The real worker, end to end, in real time with short timings.

fn short_timing() -> Timing {
    Timing {
        quiet: Duration::from_millis(100),
        max_delay: Duration::from_millis(400),
        min_retry: Duration::from_millis(100),
        max_retry: Duration::from_secs(1),
        fallback: Duration::from_secs(3_600),
    }
}

struct Live {
    cancel: CancellationToken,
    hotplugs: Arc<AtomicUsize>,
    watching: Arc<AtomicUsize>,
    run: JoinHandle<()>,
}

fn live(root: &Path) -> Live {
    let root = root.to_str().unwrap().to_owned();
    let supervisor = Supervisor {
        spawn: move |io: WorkerIo| {
            let root = root.clone();
            tokio::task::spawn_blocking(move || run_worker(io, &root, Seams::default()))
        },
        timing: short_timing(),
    };
    let (hotplugs, on_hotplug) = counter();
    let (watching, on_watching) = watching_counter();
    let (_, on_fallback) = fallback_counter();
    let cancel = CancellationToken::new();
    let run = {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            supervisor
                .run(&cancel, &on_hotplug, on_watching, &on_fallback)
                .await;
        })
    };
    Live {
        cancel,
        hotplugs,
        watching,
        run,
    }
}

impl Live {
    async fn established(&self) {
        eventually("the watch", Duration::from_secs(10), || {
            get(&self.watching) > 0
        })
        .await;
    }

    /// Waits for the count to pass `before`, then for things to settle.
    async fn fired_after(&self, before: usize) -> usize {
        eventually("a hot-plug report", Duration::from_secs(10), || {
            get(&self.hotplugs) > before
        })
        .await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        get(&self.hotplugs)
    }

    async fn stop(self) {
        self.cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), self.run)
            .await
            .expect("the supervisor stops")
            .unwrap();
    }
}

#[tokio::test]
async fn real_changes_fire() {
    let dir = TempDir::new("sda-hotplug");
    let live = live(dir.path());
    live.established().await;

    // A create.
    fs::write(dir.path().join("node"), b"").unwrap();
    let count = live.fired_after(0).await;
    assert_eq!(count, 1);

    // A burst of 100 fires once.
    for index in 0..100 {
        fs::write(dir.path().join(format!("burst{index}")), b"").unwrap();
    }
    let count = live.fired_after(1).await;
    assert_eq!(count, 2, "the burst fired more than once");

    // A nested directory made at once, then a node in its deepest level.
    mkdirs(dir.path(), &["a/b/c"]);
    let count = live.fired_after(count).await;
    fs::write(dir.path().join("a/b/c/node"), b"").unwrap();
    let count = live.fired_after(count).await;

    // A delete.
    fs::remove_file(dir.path().join("a/b/c/node")).unwrap();
    live.fired_after(count).await;
    live.stop().await;
}

#[tokio::test]
/// `/dev` moved away ends the worker. (A removal is reported only once the last reference to
/// the directory is gone, and the worker holds one; an unmount is reported at once.)
async fn moving_the_root_ends_the_worker() {
    let parent = TempDir::new("sda-hotplug");
    let root = parent.path().join("dev");
    mkdirs(&root, &[""]);
    let (hints, _hint_receiver) = mpsc::channel(1);
    let (ready, ready_receiver) = oneshot::channel();
    let io = WorkerIo {
        cancel: Arc::new(AtomicBool::new(false)),
        resync: Arc::new(AtomicBool::new(false)),
        coverage: Arc::new(AtomicU8::new(2)),
        hints,
        ready,
    };
    let stop = Arc::clone(&io.cancel);
    let path = root.to_str().unwrap().to_owned();
    let mut worker = tokio::task::spawn_blocking(move || run_worker(io, &path, Seams::default()));
    assert_eq!(ready_receiver.await.unwrap(), 1);
    fs::rename(&root, parent.path().join("moved")).unwrap();
    let Ok(joined) = tokio::time::timeout(Duration::from_secs(5), &mut worker).await else {
        // A blocking task cannot be aborted: stop it, so the runtime's drop does not wait on it.
        stop.store(true, Ordering::SeqCst);
        let _ = worker.await;
        panic!("the worker did not end after its root moved");
    };
    let result = joined.unwrap();
    assert!(matches!(result, Err(Error::RootGone)), "{result:?}");
}

#[tokio::test]
/// A resync that restores full coverage sends one hint: a node made in a directory before its
/// watch was installed, after the fallback pass visited it, is reconciled by that one pass.
async fn a_resync_that_restores_full_coverage_hints() {
    let dir = TempDir::new("sda-hotplug");
    mkdirs(dir.path(), &["a"]);
    let blocked = Arc::new(AtomicBool::new(true));
    let block = Arc::clone(&blocked);
    let seams = Seams {
        openat2: Arc::new(move |fd, path, flags, mode, resolve| {
            if path == "a" && block.load(Ordering::SeqCst) {
                Err(Errno::ACCESS)
            } else {
                sys_openat2(fd, path, flags, mode, resolve)
            }
        }),
        ..Seams::default()
    };
    let (hints, mut hint_receiver) = mpsc::channel(1);
    let (ready, ready_receiver) = oneshot::channel();
    let io = WorkerIo {
        cancel: Arc::new(AtomicBool::new(false)),
        resync: Arc::new(AtomicBool::new(false)),
        coverage: Arc::new(AtomicU8::new(0)),
        hints,
        ready,
    };
    let (stop, resync, coverage) = (
        Arc::clone(&io.cancel),
        Arc::clone(&io.resync),
        Arc::clone(&io.coverage),
    );
    let path = dir.path().to_str().unwrap().to_owned();
    let worker = tokio::task::spawn_blocking(move || run_worker(io, &path, seams));
    assert_eq!(ready_receiver.await.unwrap(), 1, "a is not watched");
    assert_eq!(Coverage::load(&coverage), Coverage::Degraded);

    // A resync that is still degraded hints nothing.
    resync.store(true, Ordering::SeqCst);
    eventually("the resync taken", Duration::from_secs(5), || {
        !resync.load(Ordering::SeqCst)
    })
    .await;
    let quiet = tokio::time::timeout(Duration::from_millis(300), hint_receiver.recv()).await;
    assert!(quiet.is_err(), "a degraded resync hinted");

    blocked.store(false, Ordering::SeqCst);
    resync.store(true, Ordering::SeqCst);
    let hint = tokio::time::timeout(Duration::from_secs(5), hint_receiver.recv()).await;
    stop.store(true, Ordering::SeqCst);
    worker.await.unwrap().unwrap();
    assert_eq!(hint, Ok(Some(())), "no hint once coverage was full again");
    assert_eq!(Coverage::load(&coverage), Coverage::Full);
}

#[tokio::test]
/// A worker whose supervisor is gone (the hint channel closed) ends without its stop flag.
async fn a_closed_hint_channel_ends_the_worker() {
    let dir = TempDir::new("sda-hotplug");
    let (hints, hint_receiver) = mpsc::channel(1);
    let (ready, ready_receiver) = oneshot::channel();
    let io = WorkerIo {
        cancel: Arc::new(AtomicBool::new(false)),
        resync: Arc::new(AtomicBool::new(false)),
        coverage: Arc::new(AtomicU8::new(0)),
        hints,
        ready,
    };
    let stop = Arc::clone(&io.cancel);
    let path = dir.path().to_str().unwrap().to_owned();
    let mut worker = tokio::task::spawn_blocking(move || run_worker(io, &path, Seams::default()));
    assert_eq!(ready_receiver.await.unwrap(), 1);
    drop(hint_receiver);
    let Ok(joined) = tokio::time::timeout(Duration::from_secs(5), &mut worker).await else {
        stop.store(true, Ordering::SeqCst);
        let _ = worker.await;
        panic!("the worker outlived its supervisor");
    };
    assert!(joined.unwrap().is_ok());
}
