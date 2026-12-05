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
//! Watches the host's devtmpfs (`/dev`, bind-mounted into the daemon) for device nodes added or
//! removed, and asks for a reconciliation pass after each debounced change, so a device plugged
//! in, or re-enumerated, under a `/dev` bind mount is granted (or revoked) without a container
//! restart.
//!
//! An event is only a hint: the pass it asks for reconciles every container through the one
//! reconcile path, where the policy, the globs, `openat2` and the fail-closed rules decide
//! access as always. No name read from an event ever becomes a rule, and none is logged.
//!
//! Coverage: every directory on the devtmpfs reachable from `/dev` without crossing a mount or
//! following a symlink, up to [`MAX_DEPTH`] levels and [`MAX_WATCHES`] watches. Other
//! filesystems mounted under `/dev` (devpts, `/dev/shm`, mqueue, hugetlbfs) are not watched.
//! While the watch is unavailable or incomplete, a fallback timer asks for a pass every
//! [`FALLBACK_INTERVAL`].
//!
//! Every directory is opened by its path relative to `/dev` from one pinned `/dev`
//! descriptor, with `openat2` under `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS |
//! RESOLVE_NO_MAGICLINKS | RESOLVE_NO_XDEV`, and must be on `/dev`'s device; the watch is then
//! added on the opened inode through `/proc/self/fd`, so a path swapped after the check cannot
//! redirect it.
//!
//! All inotify I/O and directory walks run on one blocking worker thread. The worker never waits
//! for the async side: hints go through a one-slot channel with `try_send`, the watch count once
//! through a oneshot, and its result is its return value, read from its `JoinHandle`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec};
use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use rustix::fs::{Dir, FileType, Mode, OFlags, ResolveFlags};
use rustix::io::Errno;
use service_kit::tokio_util::sync::CancellationToken;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{Instant, MissedTickBehavior};
use tracing::{debug, info, warn};

use crate::logging;
use crate::processor::devfs::{DEV_ROOT, openat2_retrying, sys_openat2};
use crate::text::errno_string;

/// How deep below `/dev` directories are watched.
pub const MAX_DEPTH: usize = 16;
/// How many directories are watched at most.
pub const MAX_WATCHES: usize = 1024;
/// How often a pass is requested while the watch is unavailable or incomplete.
pub const FALLBACK_INTERVAL: Duration = Duration::from_mins(1);

/// How long the worker waits for events before it checks for cancellation again.
const POLL_TICK: Duration = Duration::from_millis(250);
/// One read of the inotify descriptor.
const READ_BUFFER: usize = 8 * 1024;
/// A change is reported once no hint came for this long...
const QUIET: Duration = Duration::from_millis(500);
/// ...or this long after the first hint, whichever is earlier.
const MAX_DELAY: Duration = Duration::from_secs(2);
/// The bounds of the pause between two attempts to watch.
const MIN_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_mins(5);

/// What every directory watch reports.
const MASK: WatchFlags = WatchFlags::CREATE
    .union(WatchFlags::DELETE)
    .union(WatchFlags::MOVED_FROM)
    .union(WatchFlags::MOVED_TO)
    .union(WatchFlags::DELETE_SELF)
    .union(WatchFlags::MOVE_SELF)
    .union(WatchFlags::ONLYDIR)
    .union(WatchFlags::EXCL_UNLINK);

/// Runs after a debounced change under `/dev`; it must not block.
pub type OnHotplug = Arc<dyn Fn() + Send + Sync>;
/// Runs each time a watch is established, the first and every rebuild, with the watch count:
/// changes made while nothing watched were missed, so the caller reconciles everything once.
pub type OnWatching = Box<dyn FnMut(usize) + Send>;
/// Runs on every fallback tick while the watch is unavailable or incomplete; it must not block.
pub type OnFallback = Arc<dyn Fn() + Send + Sync>;

/// Keeps `/dev` watched until `cancel` fires (see the module comment). Run it on its own task:
/// it never returns before `cancel`, and it is never fatal: a failure is retried with backoff
/// from one second to five minutes.
pub async fn supervise(
    cancel: CancellationToken,
    on_hotplug: OnHotplug,
    on_watching: OnWatching,
    on_fallback: OnFallback,
) {
    let supervisor = Supervisor {
        spawn: |io: WorkerIo| {
            tokio::task::spawn_blocking(logging::inherit(move || {
                run_worker(io, DEV_ROOT, Seams::default())
            }))
        },
        timing: Timing::default(),
    };
    supervisor
        .run(&cancel, &on_hotplug, on_watching, &on_fallback)
        .await;
}

/// How complete the watch is: one value the worker writes and the supervisor reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Coverage {
    /// Every directory in scope is watched.
    Full,
    /// Some directory in scope is not watched.
    Degraded,
    /// Nothing is watched: before the first walk, or while the watch is rebuilt or retried.
    Unavailable,
}

impl Coverage {
    pub(crate) fn load(cell: &AtomicU8) -> Self {
        match cell.load(Ordering::SeqCst) {
            0 => Self::Full,
            1 => Self::Degraded,
            _ => Self::Unavailable,
        }
    }

    pub(crate) fn store(self, cell: &AtomicU8) {
        let value = match self {
            Self::Full => 0,
            Self::Degraded => 1,
            Self::Unavailable => 2,
        };
        cell.store(value, Ordering::SeqCst);
    }
}

/// The supervisor's timings; tests shorten them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Timing {
    pub(crate) quiet: Duration,
    pub(crate) max_delay: Duration,
    pub(crate) min_retry: Duration,
    pub(crate) max_retry: Duration,
    pub(crate) fallback: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            quiet: QUIET,
            max_delay: MAX_DELAY,
            min_retry: MIN_RETRY,
            max_retry: MAX_RETRY,
            fallback: FALLBACK_INTERVAL,
        }
    }
}

/// What the supervisor hands a worker.
pub(crate) struct WorkerIo {
    /// Set when the worker must end; it then returns `Ok(())`.
    pub(crate) cancel: Arc<AtomicBool>,
    /// Set by the fallback timer while the coverage is degraded: walk everything again.
    pub(crate) resync: Arc<AtomicBool>,
    pub(crate) coverage: Arc<AtomicU8>,
    /// A one-slot channel: a full one already holds a hint.
    pub(crate) hints: mpsc::Sender<()>,
    /// The watch count, sent once after the first walk.
    pub(crate) ready: oneshot::Sender<usize>,
}

/// [`supervise`] with its seams: tests replace the worker and shorten the timings.
pub(crate) struct Supervisor<Spawn> {
    pub(crate) spawn: Spawn,
    pub(crate) timing: Timing,
}

impl<Spawn> Supervisor<Spawn>
where
    Spawn: Fn(WorkerIo) -> JoinHandle<Result<(), Error>>,
{
    pub(crate) async fn run(
        &self,
        cancel: &CancellationToken,
        on_hotplug: &OnHotplug,
        mut on_watching: OnWatching,
        on_fallback: &OnFallback,
    ) {
        let coverage = Arc::new(AtomicU8::new(0));
        Coverage::Unavailable.store(&coverage);
        let resync = Arc::new(AtomicBool::new(false));
        // The first tick is a whole interval away (an interval's first tick is immediate), and
        // the timer runs through every attempt and backoff.
        let mut fallback =
            tokio::time::interval_at(Instant::now() + self.timing.fallback, self.timing.fallback);
        fallback.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let fallback_tick = || match Coverage::load(&coverage) {
            Coverage::Full => {}
            Coverage::Degraded => {
                resync.store(true, Ordering::SeqCst);
                on_fallback();
            }
            Coverage::Unavailable => on_fallback(),
        };

        let mut retry = self.timing.min_retry;
        let mut failures = 0_u32;
        loop {
            let (held, outcome) = {
                let attempt = self.attempt(
                    cancel,
                    on_hotplug,
                    &mut on_watching,
                    &coverage,
                    &resync,
                    &mut failures,
                );
                tokio::pin!(attempt);
                loop {
                    tokio::select! {
                        outcome = &mut attempt => break outcome,
                        _ = fallback.tick() => fallback_tick(),
                    }
                }
            };
            Coverage::Unavailable.store(&coverage);
            if cancel.is_cancelled() {
                return;
            }
            let Err(error) = outcome else {
                // A worker ends without an error only when it is cancelled.
                return;
            };
            // A watch that held for a while starts the backoff over; one that keeps failing
            // right away backs off, so a flapping watch does not request a pass every second.
            if held >= self.timing.max_retry {
                retry = self.timing.min_retry;
            }
            if failures == 0 {
                warn!(error = %error, retry_in = ?retry, "device hot-plug watch unavailable; retrying in the background");
            } else {
                debug!(error = %error, retry_in = ?retry, "device hot-plug watch still unavailable");
            }
            failures = failures.saturating_add(1);

            let sleep = tokio::time::sleep(retry);
            tokio::pin!(sleep);
            loop {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    () = &mut sleep => break,
                    _ = fallback.tick() => fallback_tick(),
                }
            }
            retry = retry.saturating_mul(2).min(self.timing.max_retry);
        }
    }

    /// Starts a worker and serves it until it ends or `cancel` fires; returns how long it ran
    /// and its result. On cancellation it tells the worker to end and waits for it, so attempts
    /// never overlap.
    async fn attempt(
        &self,
        cancel: &CancellationToken,
        on_hotplug: &OnHotplug,
        on_watching: &mut OnWatching,
        coverage: &Arc<AtomicU8>,
        resync: &Arc<AtomicBool>,
        failures: &mut u32,
    ) -> (Duration, Result<(), Error>) {
        let stop = Arc::new(AtomicBool::new(false));
        let (hints_sender, mut hints) = mpsc::channel(1);
        let (ready_sender, mut ready) = oneshot::channel();
        let mut worker = (self.spawn)(WorkerIo {
            cancel: Arc::clone(&stop),
            resync: Arc::clone(resync),
            coverage: Arc::clone(coverage),
            hints: hints_sender,
            ready: ready_sender,
        });
        let started = Instant::now();
        let mut ready_done = false;
        let mut debounce = Debouncer::new(self.timing.quiet, self.timing.max_delay);

        let result = loop {
            tokio::select! {
                () = cancel.cancelled() => {
                    stop.store(true, Ordering::SeqCst);
                    // Hints still queued are dropped with the receiver.
                    break joined((&mut worker).await);
                }
                () = sleep_until(debounce.deadline()) => {
                    debounce.clear();
                    on_hotplug();
                }
                Some(()) = hints.recv() => debounce.record(Instant::now()),
                count = &mut ready, if !ready_done => {
                    ready_done = true;
                    if let Ok(count) = count {
                        if *failures > 0 {
                            info!("device hot-plug watch available again");
                        }
                        *failures = 0;
                        on_watching(count);
                    }
                }
                result = &mut worker => break joined(result),
            }
        };
        (started.elapsed(), result)
    }
}

/// A worker's result from its `JoinHandle`: a panic is resumed, as the process would crash; a
/// worker the runtime dropped at shutdown ended without an error.
fn joined(result: Result<Result<(), Error>, JoinError>) -> Result<(), Error> {
    match result {
        Ok(result) => result,
        Err(join_error) if join_error.is_panic() => {
            std::panic::resume_unwind(join_error.into_panic())
        }
        Err(_) => Ok(()),
    }
}

/// Sleeps until `deadline`, or forever without one.
async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// Collapses hints into one change: reported once no hint came for `quiet`, and at the latest
/// `max_delay` after the first one, so a steady stream of hints still reports.
#[derive(Debug)]
pub(crate) struct Debouncer {
    quiet: Duration,
    max_delay: Duration,
    first: Option<Instant>,
    last: Option<Instant>,
}

impl Debouncer {
    pub(crate) const fn new(quiet: Duration, max_delay: Duration) -> Self {
        Self {
            quiet,
            max_delay,
            first: None,
            last: None,
        }
    }

    pub(crate) fn record(&mut self, now: Instant) {
        self.first.get_or_insert(now);
        self.last = Some(now);
    }

    /// When the change is due, if a hint is pending.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        let first = self.first?;
        let last = self.last.unwrap_or(first);
        Some((last + self.quiet).min(first + self.max_delay))
    }

    pub(crate) fn clear(&mut self) {
        self.first = None;
        self.last = None;
    }
}

/// The worker: watches the tree under `root` until `io.cancel` is set (`Ok(())`) or the watch
/// is lost (an error the supervisor retries).
pub(crate) fn run_worker(io: WorkerIo, root: &str, seams: Seams) -> Result<(), Error> {
    let WorkerIo {
        cancel,
        resync,
        coverage,
        hints,
        ready,
    } = io;
    let notify =
        inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC).map_err(Error::Init)?;
    let mut tree = Tree::open(root, notify, seams)?;
    let mut warned = false;
    if tree.resync(&cancel)? == Walk::Cancelled {
        return Ok(());
    }
    tree.report(&coverage, &mut warned);
    // The supervisor may be gone already; then the cancel flag ends this loop.
    let _ = ready.send(tree.watch_count());

    let mut buffer = vec![0_u8; READ_BUFFER];
    loop {
        // A closed hint channel is a supervisor that is gone without setting the flag (its
        // task aborted): a blocking task cannot be aborted, so the worker ends on its own.
        if cancel.load(Ordering::SeqCst) || hints.is_closed() {
            return Ok(());
        }
        if resync.swap(false, Ordering::SeqCst) {
            let was_degraded = tree.degraded;
            if tree.resync(&cancel)? == Walk::Cancelled {
                return Ok(());
            }
            tree.report(&coverage, &mut warned);
            // The watches this walk installed see only what changes from now on: a node added
            // in such a directory before its watch, after the fallback pass visited it, needs
            // one more pass, and no fallback follows while coverage is full.
            if was_degraded && !tree.degraded {
                let _ = hints.try_send(());
            }
        }
        if !readable(tree.notify.as_fd())? {
            continue;
        }
        let read = match rustix::io::read(&tree.notify, &mut buffer[..]) {
            Ok(read) => read,
            Err(Errno::AGAIN | Errno::INTR) => continue,
            Err(errno) => return Err(Error::Read(errno)),
        };
        let events = parse_events(buffer.get(..read).unwrap_or_default());
        match tree.apply(&events, &cancel)? {
            Applied::Nothing => {}
            Applied::Cancelled => return Ok(()),
            Applied::Hint => {
                tree.report(&coverage, &mut warned);
                // A full channel already holds a hint: nothing is lost.
                let _ = hints.try_send(());
            }
        }
    }
}

/// Whether the descriptor has events, after waiting at most one [`POLL_TICK`].
fn readable(fd: BorrowedFd<'_>) -> Result<bool, Error> {
    let mut fds = [PollFd::from_borrowed_fd(fd, PollFlags::IN)];
    let timeout = Timespec {
        tv_sec: 0,
        tv_nsec: i64::try_from(POLL_TICK.as_nanos()).unwrap_or(0),
    };
    match rustix::event::poll(&mut fds, Some(&timeout)) {
        Ok(ready) => Ok(ready > 0),
        Err(Errno::INTR) => Ok(false),
        Err(errno) => Err(Error::Read(errno)),
    }
}

/// One inotify event as the worker reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RawEvent {
    pub(crate) wd: i32,
    pub(crate) mask: ReadFlags,
    /// The name in the watched directory, without its padding; empty for the directory itself.
    pub(crate) name: Vec<u8>,
}

/// The events of one read: `struct inotify_event` records, each a 16-byte head (`wd`,
/// `mask`, `cookie`, `len`) and `len` bytes of NUL-padded name. A truncated record ends
/// the list.
pub(crate) fn parse_events(buffer: &[u8]) -> Vec<RawEvent> {
    let mut events = Vec::new();
    let mut rest = buffer;
    while let Some((head, tail)) = rest.split_first_chunk::<16>() {
        let word = |index: usize| {
            let mut bytes = [0_u8; 4];
            bytes.copy_from_slice(&head[index * 4..index * 4 + 4]);
            bytes
        };
        let wd = i32::from_ne_bytes(word(0));
        let mask = ReadFlags::from_bits_retain(u32::from_ne_bytes(word(1)));
        let len = usize::try_from(u32::from_ne_bytes(word(3))).unwrap_or(usize::MAX);
        let Some(name) = tail.get(..len) else {
            break;
        };
        let end = name
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(name.len());
        events.push(RawEvent {
            wd,
            mask,
            name: name.get(..end).unwrap_or_default().to_vec(),
        });
        rest = tail.get(len..).unwrap_or_default();
    }
    events
}

/// The `openat2` seam of the walks.
pub(crate) type OpenAt = Arc<
    dyn Fn(BorrowedFd<'_>, &str, OFlags, Mode, ResolveFlags) -> Result<OwnedFd, Errno>
        + Send
        + Sync,
>;
/// The `inotify_add_watch` seam: the inotify descriptor, the `/proc/self/fd` path, the
/// directory's path relative to `/dev` (for tests to aim at) and the mask.
pub(crate) type AddWatch =
    Arc<dyn Fn(BorrowedFd<'_>, &str, &str, WatchFlags) -> Result<i32, Errno> + Send + Sync>;
/// Maps a directory's path relative to `/dev` and its real `st_dev` to the one the walk
/// compares with `/dev`'s.
pub(crate) type DevOf = Arc<dyn Fn(&str, u64) -> u64 + Send + Sync>;
/// Runs with a directory's path relative to `/dev`.
pub(crate) type Hook = Arc<dyn Fn(&str) + Send + Sync>;

/// The worker's seams; the default is production's.
#[derive(Clone)]
pub(crate) struct Seams {
    pub(crate) max_watches: usize,
    pub(crate) max_depth: usize,
    pub(crate) openat2: OpenAt,
    pub(crate) add_watch: AddWatch,
    pub(crate) dev_of: DevOf,
    /// Runs before each directory is opened.
    pub(crate) before_open: Option<Hook>,
    /// Runs for each entry read from a directory, with the directory's path.
    pub(crate) on_entry: Option<Hook>,
}

impl Default for Seams {
    fn default() -> Self {
        Self {
            max_watches: MAX_WATCHES,
            max_depth: MAX_DEPTH,
            openat2: Arc::new(sys_openat2),
            add_watch: Arc::new(|notify, path, _rel, mask| inotify::add_watch(notify, path, mask)),
            dev_of: Arc::new(|_rel, dev| dev),
            before_open: None,
            on_entry: None,
        }
    }
}

/// How a walk ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Walk {
    Done,
    /// The cancel flag was set: the walk stopped before its next system call.
    Cancelled,
}

/// What one batch of events led to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    /// Only bookkeeping: no hint.
    Nothing,
    Hint,
    Cancelled,
}

/// The watched tree: the pinned `/dev` descriptor, the inotify instance and the watches.
pub(crate) struct Tree {
    root: OwnedFd,
    root_dev: u64,
    notify: OwnedFd,
    root_wd: Option<i32>,
    /// Each watch's directory, relative to `/dev` (`""` for `/dev` itself).
    watches: BTreeMap<i32, String>,
    by_rel: BTreeMap<String, i32>,
    /// Some directory in scope was left unwatched since the last full walk began.
    degraded: bool,
    /// How many full walks ran.
    pub(crate) walks: usize,
    pub(crate) seams: Seams,
}

impl Tree {
    /// Pins `root` and its device.
    pub(crate) fn open(root: &str, notify: OwnedFd, seams: Seams) -> Result<Self, Error> {
        let root_fd = rustix::fs::open(
            root,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(Error::Watch)?;
        let root_dev = rustix::fs::fstat(&root_fd).map_err(Error::Watch)?.st_dev;
        Ok(Self {
            root: root_fd,
            root_dev,
            notify,
            root_wd: None,
            watches: BTreeMap::new(),
            by_rel: BTreeMap::new(),
            degraded: false,
            walks: 0,
            seams,
        })
    }

    pub(crate) fn watch_count(&self) -> usize {
        self.watches.len()
    }

    #[cfg(test)]
    pub(crate) const fn degraded(&self) -> bool {
        self.degraded
    }

    /// Whether `rel` is watched.
    #[cfg(test)]
    pub(crate) fn watched(&self, rel: &str) -> bool {
        self.by_rel.contains_key(rel)
    }

    /// The watched directories, relative to `/dev`.
    #[cfg(test)]
    pub(crate) fn watched_dirs(&self) -> Vec<String> {
        self.by_rel.keys().cloned().collect()
    }

    /// The descriptor of a watch, for tests to aim events at.
    #[cfg(test)]
    pub(crate) fn wd(&self, rel: &str) -> Option<i32> {
        self.by_rel.get(rel).copied()
    }

    /// Publishes the coverage and warns once per transition into `Degraded`.
    pub(crate) fn report(&self, coverage: &AtomicU8, warned: &mut bool) {
        if self.degraded {
            Coverage::Degraded.store(coverage);
            if !*warned {
                warn!(
                    watches = self.watches.len(),
                    "device hot-plug watch incomplete: part of /dev is not watched; requesting passes periodically"
                );
            }
        } else {
            Coverage::Full.store(coverage);
        }
        *warned = self.degraded;
    }

    /// Walks the whole tree: watches every directory in scope, and drops the watches of the
    /// directories it no longer finds there. Only a full walk can clear `degraded`.
    pub(crate) fn resync(&mut self, cancel: &AtomicBool) -> Result<Walk, Error> {
        self.walks += 1;
        self.degraded = false;
        let mut seen = BTreeSet::new();
        if self.walk("", 0, Some(&mut seen), cancel)? == Walk::Cancelled {
            return Ok(Walk::Cancelled);
        }
        let stale: Vec<i32> = self
            .watches
            .keys()
            .filter(|wd| !seen.contains(*wd))
            .copied()
            .collect();
        for wd in stale {
            // EINVAL: the kernel dropped it already (its IGNORED is still queued).
            if let Err(errno) = inotify::remove_watch(&self.notify, wd)
                && errno != Errno::INVAL
            {
                debug!(error = %errno_string(errno.raw_os_error()), "remove a stale /dev watch");
            }
            self.forget(wd);
        }
        Ok(Walk::Done)
    }

    /// Watches the directory `rel` and everything in scope beneath it. Its listing catches the
    /// directories created in it before the watch was added.
    pub(crate) fn add_subtree(&mut self, rel: &str, cancel: &AtomicBool) -> Result<Walk, Error> {
        let depth = rel.split('/').count();
        self.walk(rel, depth, None, cancel)
    }

    /// Applies one batch: the bookkeeping of every event, in order, then at most one scan, the
    /// widest the batch asks for: a lost root or an overflow ends the worker, a moved directory
    /// walks everything again, new directories are added, anything else is a hint.
    pub(crate) fn apply(
        &mut self,
        events: &[RawEvent],
        cancel: &AtomicBool,
    ) -> Result<Applied, Error> {
        let mut gone = false;
        let mut overflow = false;
        let mut resync = false;
        let mut hint = false;
        let mut subtrees = Vec::new();
        for event in events {
            let mask = event.mask;
            if mask.contains(ReadFlags::QUEUE_OVERFLOW) {
                overflow = true;
                continue;
            }
            let root = self.root_wd == Some(event.wd);
            if mask.contains(ReadFlags::UNMOUNT)
                || (root
                    && mask.intersects(
                        ReadFlags::IGNORED | ReadFlags::DELETE_SELF | ReadFlags::MOVE_SELF,
                    ))
            {
                gone = true;
                continue;
            }
            if mask.contains(ReadFlags::IGNORED) {
                self.forget(event.wd);
                continue;
            }
            hint = true;
            let Some(parent) = self.watches.get(&event.wd) else {
                continue;
            };
            if !mask.contains(ReadFlags::ISDIR) {
                continue;
            }
            if mask.contains(ReadFlags::MOVED_FROM) {
                resync = true;
            } else if mask.intersects(ReadFlags::CREATE | ReadFlags::MOVED_TO) {
                match std::str::from_utf8(&event.name) {
                    Ok(name) if !name.is_empty() => subtrees.push(join(parent, name)),
                    _ => self.degraded = true,
                }
            }
        }
        if overflow {
            return Err(Error::Rebuild);
        }
        if gone {
            return Err(Error::RootGone);
        }
        let walk = if resync {
            self.resync(cancel)?
        } else {
            let mut walk = Walk::Done;
            for rel in subtrees {
                walk = self.add_subtree(&rel, cancel)?;
                if walk == Walk::Cancelled {
                    break;
                }
            }
            walk
        };
        Ok(match (walk, hint) {
            (Walk::Cancelled, _) => Applied::Cancelled,
            (Walk::Done, true) => Applied::Hint,
            (Walk::Done, false) => Applied::Nothing,
        })
    }

    /// Walks from `start` (at `depth` below `/dev`), watching every directory in scope;
    /// `seen` collects the watches it found. Only a failure on `/dev` itself is an error.
    fn walk(
        &mut self,
        start: &str,
        depth: usize,
        mut seen: Option<&mut BTreeSet<i32>>,
        cancel: &AtomicBool,
    ) -> Result<Walk, Error> {
        let mut stack = vec![(start.to_owned(), depth)];
        while let Some((rel, depth)) = stack.pop() {
            if cancel.load(Ordering::SeqCst) {
                return Ok(Walk::Cancelled);
            }
            if depth > self.seams.max_depth {
                self.degraded = true;
                continue;
            }
            if let Some(hook) = &self.seams.before_open {
                hook(&rel);
            }
            let is_root = rel.is_empty();
            let fd = match self.open_dir(&rel) {
                Ok(fd) => fd,
                Err(errno) if is_root => return Err(Error::Watch(errno)),
                Err(errno) => {
                    self.degraded |= open_degrades(errno);
                    continue;
                }
            };
            if !is_root {
                match rustix::fs::fstat(&fd) {
                    Ok(node) if (self.seams.dev_of)(&rel, node.st_dev) == self.root_dev => {}
                    // Another filesystem: out of scope.
                    Ok(_) => continue,
                    Err(errno) => {
                        self.degraded |= open_degrades(errno);
                        continue;
                    }
                }
            }
            let wd = match self.install(&rel, &fd) {
                Ok(Some(wd)) => wd,
                Ok(None) => {
                    self.degraded = true;
                    continue;
                }
                Err(errno) if is_root => return Err(Error::Watch(errno)),
                Err(errno) => {
                    self.degraded |= watch_degrades(errno);
                    continue;
                }
            };
            if let Some(seen) = seen.as_deref_mut() {
                seen.insert(wd);
            }
            let entries = match Dir::new(fd) {
                Ok(entries) => entries,
                Err(errno) => {
                    self.degraded |= list_degrades(errno);
                    continue;
                }
            };
            for entry in entries {
                // Every entry, not every directory: a wide directory is interruptible too.
                if cancel.load(Ordering::SeqCst) {
                    return Ok(Walk::Cancelled);
                }
                if let Some(hook) = &self.seams.on_entry {
                    hook(&rel);
                }
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(errno) => {
                        self.degraded |= list_degrades(errno);
                        break;
                    }
                };
                if !matches!(entry.file_type(), FileType::Directory | FileType::Unknown) {
                    continue;
                }
                let name = entry.file_name().to_bytes();
                if name == b"." || name == b".." {
                    continue;
                }
                match std::str::from_utf8(name) {
                    Ok(name) => stack.push((join(&rel, name), depth + 1)),
                    // A name the watch map cannot hold: that directory stays unwatched.
                    Err(_) => self.degraded = true,
                }
            }
        }
        Ok(Walk::Done)
    }

    /// Opens the directory `rel` from the pinned `/dev` descriptor: beneath it, through no
    /// symlink, magic link or mount.
    fn open_dir(&self, rel: &str) -> Result<OwnedFd, Errno> {
        let path = if rel.is_empty() { "." } else { rel };
        openat2_retrying(
            &*self.seams.openat2,
            self.root.as_fd(),
            path,
            OFlags::DIRECTORY | OFlags::RDONLY | OFlags::CLOEXEC,
            ResolveFlags::BENEATH
                | ResolveFlags::NO_SYMLINKS
                | ResolveFlags::NO_MAGICLINKS
                | ResolveFlags::NO_XDEV,
        )
    }

    /// Watches the opened directory under `rel`; `None` when a new watch would pass the cap.
    /// A watched inode under a new name (a renamed directory) keeps its watch at the cap: the
    /// kernel hands back the watch it has, so the count does not grow.
    fn install(&mut self, rel: &str, fd: &OwnedFd) -> Result<Option<i32>, Errno> {
        // Whatever the name: a new inode under a name a renamed directory left in `by_rel`
        // would be a new watch all the same.
        let at_cap = self.watches.len() >= self.seams.max_watches;
        // The magic link names the inode the descriptor holds, whatever the path names now.
        let path = format!("/proc/self/fd/{}", fd.as_raw_fd());
        let wd = (self.seams.add_watch)(self.notify.as_fd(), &path, rel, MASK)?;
        if at_cap && !self.watches.contains_key(&wd) {
            // A new watch past the cap: take it back. EINVAL: the kernel dropped it already.
            if let Err(errno) = inotify::remove_watch(&self.notify, wd)
                && errno != Errno::INVAL
            {
                debug!(error = %errno_string(errno.raw_os_error()), "remove a /dev watch past the cap");
            }
            return Ok(None);
        }
        // The same inode under a new name (a rename the walk caught up with).
        if let Some(previous) = self.watches.insert(wd, rel.to_owned())
            && previous != rel
            && self.by_rel.get(&previous) == Some(&wd)
        {
            self.by_rel.remove(&previous);
        }
        self.by_rel.insert(rel.to_owned(), wd);
        if rel.is_empty() {
            self.root_wd = Some(wd);
        }
        Ok(Some(wd))
    }

    /// Drops a watch the kernel removed, or the walk found stale.
    fn forget(&mut self, wd: i32) {
        if let Some(rel) = self.watches.remove(&wd)
            && self.by_rel.get(&rel) == Some(&wd)
        {
            self.by_rel.remove(&rel);
        }
        if self.root_wd == Some(wd) {
            self.root_wd = None;
        }
    }
}

/// Whether failing to open a directory leaves part of the scope unwatched: a directory gone
/// meanwhile (`ENOENT`, `ENOTDIR`) or one reached through a symlink or another mount (`ELOOP`,
/// `EXDEV`) is not in scope.
pub(crate) fn open_degrades(errno: Errno) -> bool {
    !matches!(
        errno,
        Errno::NOENT | Errno::NOTDIR | Errno::LOOP | Errno::XDEV
    )
}

/// Whether failing to watch a directory leaves part of the scope unwatched (`ENOSPC`,
/// `EACCES`, ...), not a directory gone meanwhile.
pub(crate) fn watch_degrades(errno: Errno) -> bool {
    !matches!(errno, Errno::NOENT | Errno::NOTDIR)
}

/// Whether failing to list a directory leaves part of the scope unwatched, not a directory
/// removed meanwhile.
pub(crate) fn list_degrades(errno: Errno) -> bool {
    errno != Errno::NOENT
}

/// `name` under the directory `rel`.
fn join(rel: &str, name: &str) -> String {
    if rel.is_empty() {
        name.to_owned()
    } else {
        format!("{rel}/{name}")
    }
}

/// Why a watch ended or could not be established.
#[derive(Debug)]
pub enum Error {
    /// `inotify_init1` failed (`fs.inotify.max_user_instances`, say).
    Init(Errno),
    /// `/dev` itself could not be opened or watched.
    Watch(Errno),
    /// Waiting for or reading the events failed.
    Read(Errno),
    /// `/dev` was removed, moved or unmounted.
    RootGone,
    /// The event queue overflowed, so events (removals of watches included) were lost.
    Rebuild,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Init(errno) => write!(
                formatter,
                "inotify init: {}",
                errno_string(errno.raw_os_error())
            ),
            Self::Watch(errno) => write!(
                formatter,
                "watch {DEV_ROOT}: {}",
                errno_string(errno.raw_os_error())
            ),
            Self::Read(errno) => write!(
                formatter,
                "read inotify events: {}",
                errno_string(errno.raw_os_error())
            ),
            Self::RootGone => write!(formatter, "{DEV_ROOT} was removed or unmounted"),
            Self::Rebuild => formatter.write_str("inotify event queue overflowed"),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
mod tests;
