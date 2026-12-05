# Architecture

## What it does

`swarm-device-access` is a privileged Linux daemon that fills a gap in Docker Swarm: Swarm services
silently ignore `devices:` and `device_cgroup_rules:` in compose specs, yet the kernel still
enforces cgroup device controls. A container that bind-mounts `/dev/nvidia0` can _see_ the device
file but cannot open it (`EPERM`).

The daemon watches Docker for container events and, for every running container that bind-mounts
something under `/dev/`, makes the device grants in the container's cgroup equal exactly what the
current policy allows it: on cgroup v2 by wrapping the runtime's `BPF_CGROUP_DEVICE` filter, on
cgroup v1 through `devices.allow` and `devices.deny`.

## High-level flow

```mermaid
flowchart TD
    docker[("Docker daemon")]

    entry["<b>src/main.rs, src/run.rs</b><br>flags + config file → config::Store<br>SIGHUP → Reloader<br>processor::Processor, daemon::run"]

    subgraph daemon["src/daemon: run"]
        subscribe["subscribe (events, since=now)<br>before the listing"]
        coord["<b>Coordinator::run</b> (one task)<br>passes: list running containers, reconcile each<br>(startup, SIGHUP via publish_and_reconcile, systemd reload)<br>retries with backoff, lifecycle sweep"]
        systemd["<b>systemd::supervise</b> (D-Bus, own task)<br>requests a pass per subscription and per reload"]
        hotplug["<b>hotplug::supervise</b> (inotify on /dev, blocking worker)<br>requests a pass per debounced change, establish and fallback tick"]
        listen["listen_events → consume_events<br>(reconnect loop)"]
        handle["Coordinator::handle_event"]
        subscribe --> listen --> handle
        systemd -. pass request .-> coord
        hotplug -. hot-plug pass request .-> coord
    end

    subgraph processor["src/processor"]
        inspect["<b>Processor::reconcile(id)</b><br>container_inspect: labels, State, Mounts"]
        desired["<b>compute_desired</b><br>Global::enabled, collect_mount_rules per /dev mount<br>(openat2 beneath /dev → fstat → sysfs DEVNAME →<br>deny/allow on every name), aggregate per device"]
        apply["<b>apply_pinned</b><br>pidfd → /proc/#lt;pid#gt;/cgroup → CgroupHandle →<br>re-verify → cgroup::Interface::set_device_rules"]
        terminate["<b>Processor::terminate</b><br>revoke in the cgroup last verified"]
        inspect --> desired --> apply
    end

    subgraph cgroup["src/cgroup: Interface::set_device_rules"]
        direction LR
        v1["<b>cgroup v1</b><br>devices.allow / devices.deny<br>(v1.rs, v1set.rs, ledger.rs)"]
        v2["<b>cgroup v2</b><br>owned wrapper around the runtime's BPF_CGROUP_DEVICE filter<br>(v2.rs, v2plan.rs, v2ops.rs, owned.rs, ebpf.rs, asm.rs, bpf_sys.rs)"]
    end

    docker -- "start / unpause / die / destroy events (Unix socket)" --> subscribe
    entry --> daemon
    coord -- reconcile each --> inspect
    handle -- "start / unpause: reconcile_container → process_one" --> inspect
    handle -- "die / destroy: terminate_container" --> terminate
    apply --> cgroup
    terminate --> cgroup
```

### Reconciliation

`Processor::reconcile` is the one idempotent path every trigger runs: a start or unpause event, the
startup pass, a systemd reload and a config reload. It computes the complete desired set for the
container under the current config and sets exactly that set, including none at all: a container
that policy disables or does not opt in, one with invalid labels, and one whose device set cannot be
established all get the empty set, so an earlier grant is revoked rather than kept. A container that
is not running, or that Docker cannot report on, has its grants revoked in the cgroup its lifecycle
was last verified in (`Processor::terminate` for `die` and `destroy`, a periodic `Processor::sweep`
for records whose cgroup is gone).

Before changing a cgroup the processor pins the container's process with a pidfd, resolves the
cgroup from `/proc/<pid>/cgroup`, opens it as a directory handle, and re-checks that the process is
alive, that Docker still reports it as the container's process with the same start time and, for a
grant, that it is in that cgroup. All mutation goes through the handle, never the path again. A run
found in another cgroup than the one it was last verified in (systemd inside the container moving
its processes into a child cgroup, for one) first has the empty set applied at the previous cgroup,
since a grant on a parent applies to every descendant; until that succeeds the new cgroup is not
granted and the container is retried. The run is then verified again, cgroup membership included,
since it can move once more while the previous cgroup is revoked. On cgroup v1 a child cannot hold
what its parent denies, so such a container gets no grants there.

### Coordinator

The coordinator (`src/daemon/coordinator.rs`) is the single owner of reconciliation passes.
Startup, `SIGHUP` (through `Processor::publish_and_reconcile`, which publishes the new config
generation) and systemd reloads only request a pass; one task runs them. A request arriving
while a pass runs makes that pass stop after its current container and start again under the newest
request. Containers whose reconcile failed are retried with backoff
(`sda_reconcile_pending_containers`); `sda_reload_incomplete` is 1 until a pass for the latest
request has visited every running container, and `config reload complete` is logged when it has.
The retries, the prune of the dedup map and the lifecycle sweep that come due also run between two
passes, so requests that keep arriving while each pass runs cannot starve them.

The device hot-plug watcher requests passes with `request_hotplug`, which adds no new config
request: such a pass runs under the latest one, and announces no reload. Each hot-plug request has
a sequence (`seq`); a pass that takes requests records the containers it lists, and once every one
of them has been reconciled successfully after the list, or is gone, the coordinator logs
`device hot-plug pass complete` with the highest `seq` it covers and the reasons (`change`,
`catchup`, `fallback`). That line covers every earlier request too, and an earlier request gets no
line of its own: a container an earlier pass listed and a later one did not was no longer running
when the later list was taken. A container whose apply keeps failing holds back only the passes that
listed it. Requests made while a pass runs coalesce into one trailing pass.

Events go through the coordinator too (`Coordinator::handle_event`). Every reconcile or cleanup of a
container first reserves it, so work requested for a container that is already being handled
coalesces into one follow-up instead of running twice.

### Startup back-fill

On daemon start, the first pass lists the running containers and reconciles each one. Without this,
containers that started before the daemon would have no device access until their next restart, and
grants a previous instance left behind would stay.

The Docker event stream is opened **before** the listing, with `Since` set to the time captured just
before subscribing. A container that starts while the list is being processed is therefore still
delivered as a `start` event instead of falling into the gap between the list and the subscription
(the typical node-boot case). The stream is not read until the event loop consumes it, so events
that arrive during the listing wait in the open stream, with backpressure on the socket; nothing is
dropped. `daemon::run` starts consuming events once the first pass has ended.

The coordinator's `processed` map records, for every container a pass reconciled
successfully, the time captured just before it was inspected. A `start` or `unpause` event for a
container in the map is skipped only if its timestamp is not newer than that time: Docker emits
`start` after the container is running, so an older event was already visible to the inspect. A
newer event (for example `docker restart` shortly after the daemon started) belongs to a new run
with a new cgroup and is applied. The entry is removed by the first event for that ID either way,
and entries older than `PROCESSED_TTL` (2 × the 30 s maximum backoff) are ignored and pruned; the
prune timer is armed only while the map has entries, so an idle daemon does not wake for it. Event
time and daemon time come from the same host clock.

Passes, retries and events share the same per-container code path (`process_one`), so all of them
record the same metrics and log a `Warn` on failure (`could not process running container` in a
pass, `could not reconcile pending container` on retry, `could not process container` for events).

### Event loop reconnect

`listen_events` wraps `consume_events` in a reconnect loop with exponential backoff (`1s`→`30s`). If
the Docker event stream drops (daemon restart, socket error, channel close), the loop reconnects
rather than exiting.

On re-subscription `Since` is set to one nanosecond after the last received event (or the original
startup time if no event arrived yet), so events emitted during the disconnect are delivered while
the last event is not replayed. dockerd only replays what it still buffers, and a restarted dockerd
has nothing buffered, so every successful re-subscription also requests a coordinator pass that
re-lists and reconciles every running container
(`docker event stream re-subscribed; reconciling running containers`). Replayed start events the
pass already covered are skipped through the `processed` map.

Cancellation (the first SIGTERM or SIGINT cancels the run's `CancellationToken`) exits cleanly at
any point; `daemon::run` waits for the coordinator and every blocking transaction, so shutdown does
not cut off a reconcile in the middle of its cgroup mutation.

### systemd daemon-reload handling

`systemctl daemon-reload` can detach cgroup BPF programs. The optional DBus watcher
(`src/systemd.rs`) subscribes to `org.freedesktop.systemd1.Manager.Reloading` and requests a pass
when it receives the completion edge (`active=false`). Any client on the system bus can emit a
signal with that name, so the watcher only counts one sent from `/org/freedesktop/systemd1` by the
unique bus name that owns `org.freedesktop.systemd1` (resolved with `GetNameOwner` at startup and
followed through the bus daemon's `NameOwnerChanged`). Re-applies are coalesced: reloads that
complete while one runs lead to a single trailing run.

The watcher runs on its own task, started before the startup pass, so connecting to the bus
never delays the pass or the event loop. Each connection attempt is bounded (10 s): the connection
is bound to the attempt, so one that times out is closed, which fails whatever it was waiting on,
and the next attempt starts only after it has returned. An attempt that fails, and a subscription
that is lost later (the bus daemon restarting, for one), is retried with a backoff of 1 s doubling
to 5 min, which starts over once a subscription has held for 5 min; the first failure is logged at
`Warn`, later ones at `Debug`. Every successful subscription requests a pass, because a reload that
completed while the watcher was not subscribed, including one during the startup pass, sent a signal
nobody received.

### Device hot-plug

A container's grants are computed when it is reconciled, and a directory mount such as
`/dev/bus/usb` is walked at that moment. To grant a device plugged in later (or re-enumerated
under a new name or minor), and to revoke one that is gone, the daemon watches the host's
devtmpfs, bind-mounted at `/dev`, with inotify (`src/hotplug.rs`), and requests a pass over
every container after a change. It is on by default; `--watch-devices=false` (or the key
`watch-devices: false`) turns it off, and it is fixed at startup ([Configuration](configuration.md)).

**An event is only a hint.** The pass it requests reconciles every container through the one
reconcile path: the policy, the globs, `openat2` and the fail-closed rules decide access as for any
other pass. No name read from an event becomes a rule, and none is logged. Removal needs no extra
code: a reconcile makes the cgroup equal to the complete desired set.

**Coverage.** Watched: every directory on the devtmpfs reachable from `/dev` without crossing a
mount or following a symlink, at most 16 levels deep and 1024 directories. Other filesystems
mounted under `/dev` (devpts, `/dev/shm`, mqueue, hugetlbfs) are not watched: they are
reconciled on start, reload and `SIGHUP` as before. The watch is:

- _unavailable_ until the first walk completes, and whenever no inotify instance is established
  (initialisation failing and backing off, or a rebuild after an event-queue overflow or a lost
  `/dev`);
- _degraded_ when some directory in scope is left unwatched: a watch or an open that fails with
  anything but "gone" (`ENOSPC` past `fs.inotify.max_user_watches`, `EACCES`), a listing that
  fails, or the depth or count limit; the daemon warns once per transition (`device hot-plug
  watch incomplete: part of /dev is not watched; requesting passes periodically`);
- _full_ only after a walk that left nothing in scope unwatched.

While the watch is not full, a fallback timer requests a pass every 60 s, and while it is degraded
also asks the watcher to walk everything again, which retries the missing watches. A walk that
makes the watch full again requests one more pass, since a node made in a directory before its new
watch existed is seen by no event. 60 s is the interval of the request: when the pass completes
still depends on Docker and the coordinator.

**Traversal.** Every directory is opened by its path relative to `/dev` from one pinned `/dev`
descriptor, with `openat2` under `RESOLVE_BENEATH`, `RESOLVE_NO_SYMLINKS`,
`RESOLVE_NO_MAGICLINKS` and `RESOLVE_NO_XDEV` (and the device resolution's `EAGAIN` retry), and
must be on `/dev`'s device. The watch is added on the opened inode through `/proc/self/fd`, so a
path swapped after the check cannot redirect it, and its children are listed from the same
descriptor. A directory created or moved in is added with its subtree (its listing catches what was
created before the watch); a directory moved out or renamed makes the watcher walk everything again
and drop the watches it no longer finds.

**Threading and shutdown.** All inotify I/O and walks run on one blocking worker thread, which
never waits on the async side: hints go through a one-slot channel with `try_send`, the watch count
once through a oneshot, and its result is its return value. Shutdown sets a cancel flag, which the
worker checks every 250 ms, before each directory it opens and for each directory entry it reads;
the worker also ends when its hint channel closes, so a supervisor dropped without setting the
flag does not leave it running.

**Debounce.** Hints are collapsed into one request: 500 ms after the last one, at the latest 2 s
after the first, so a steady stream of changes still requests a pass every 2 s. Each request
counts in `sda_hotplug_passes_total`. Any change in a watched directory counts, not only a device
node: a container that can write to a bind-mounted devtmpfs directory can keep the daemon running a
pass over every container every 2 s, so treat such a writable mount as part of the daemon's load.

**Rebuilds.** An event-queue overflow (events, removals of watches included, were lost) or `/dev`
itself removed, moved or unmounted ends the watch; the supervisor builds a fresh one with the same
backoff as the systemd watcher (1 s doubling to 5 min, the first failure a warning). Every
establish, the first included, logs `watching /dev for device hot-plug` with the `seq` of a
catch-up request, since changes made while nothing watched were missed. The watcher starts once the
startup pass has ended.

**Turning it off.** `--watch-devices=false` stops future passes; it revokes nothing. On cgroup v1,
the record of the exceptions the daemon added to `devices.allow` lives in its memory, and
`devices.list` cannot tell them from the runtime's baseline, so a restarted daemon cannot revoke an
exception an earlier one added: a grant for a node removed while no daemon ran (or before a restart
with the watch off revoked it) stays until the container is recreated. To take such access away
before a restart, let the running daemon revoke it and check that it did: opening the node in the
container fails with `EPERM` (or `device hot-plug pass complete` is logged with a `seq` at least
that of the `device hot-plug pass requested` line, at debug level, that followed the removal; an
earlier completion line proves nothing about the removal). When that cannot be checked, recreate
the container. cgroup v2 has no such gap: the daemon recognises its own BPF wrapper by its encoding.

## Launcher

Swarm rejects `privileged`, `cgroup: host`, `pid: host` and `userns_mode: host` on services, so the
Swarm service runs the image as `swarm-device-access launch [launch flags] -- [daemon flags]`,
unprivileged and with only the Docker socket (`src/launcher`):

1. **Self-identification.** The launcher finds its container ID in `/proc/self/mountinfo`: the root
   of the `/etc/hostname`, `/etc/hosts` and `/etc/resolv.conf` mounts is
   `…/containers/<64 hex>/<file>` whatever the data-root. It inspects that container and takes its
   `Image`, the `sha256:` image ID. No match, two IDs, a failed inspect or a non-ID image all exit
   non-zero.
2. **Stale-daemon cleanup.** Every container named `swarm-device-access` is checked. A daemon (label
   `io.github.leinardi.swarm-device-access.role=daemon`) is removed only when its launcher (label
   `io.github.leinardi.swarm-device-access.launcher`) is confirmed gone (`NotFound`) or not running,
   or is this very container restarted; one left by the old `sh` wrapper (image title
   `swarm-device-access`, no role label) is removed too. A live owner, any other inspect error or a
   foreign container aborts the launcher.
3. **Create, attach, wait, start**, in the order the `docker run` CLI uses. `daemon_spec`
   (`src/launcher/spec.rs`) is the one source of the daemon's privileged set: the image ID,
   `Privileged`, host cgroup, PID and user namespaces, network `none` (or `host` with
   `--host-network`), `AutoRemove`, a 10s stop timeout, and bind `Mounts` (never `Binds`, so a
   missing source fails the create) for the Docker socket, `/sys` at `/host/sys`, `/dev`, and
   optionally the DBus socket and a read-only config directory. The attach copy task starts before
   the start call, and the wait for `removed` is registered before it, so no output and no exit is
   missed. Any failure after the create removes the created container.
4. **Supervision.** The attach and wait streams run detached from the signal's cancellation; only
   their establishment is bounded (`DOCKER_CALL_TIMEOUT`), raced against the cancellation, and a
   call that loses the race is dropped, which closes its connection. The launcher returns
   the daemon's status after it is removed and its output drained. `SIGTERM`, a broken wait stream
   or a lost log stream stop the daemon **by ID**, and every shutdown shares one 20s budget (a 10s
   stop plus `DOCKER_CALL_TIMEOUT`) for the stop, the wait for the removal and the drain, inside the
   compose files' `stop_grace_period: 30s`. With the wait stream broken, the removal is confirmed by
   polling inspect until the daemon is gone.

## BPF program structure

For cgroup v2 hosts, device control is implemented via `BPF_CGROUP_DEVICE` programs. The code in
`src/cgroup/ebpf.rs` (ported from runc/opencontainers-cgroups, originally from crun) builds the
BPF instruction list with the instruction model of `src/cgroup/asm.rs`, whose encoding is
byte-identical to the `cilium/ebpf/asm` encoding 1.x used, so the daemon recognises the wrappers 1.x
attached. `src/cgroup/bpf_sys.rs`, the only module allowed `unsafe`, issues the raw `bpf(2)`
commands that load, attach, query and dump the programs.

Each device rule produces a block of instructions that match on four fields loaded at program entry:

```
R2 = type   (lower 16 bits of access_type: BPF_DEVCG_DEV_CHAR=2, BPF_DEVCG_DEV_BLOCK=1)
R3 = access (upper 16 bits: READ|WRITE|MKNOD bits)
R4 = major
R5 = minor
```

One rule block:

```
JNE  R2, bpfType  → next-block      ; type mismatch → skip
MOV  R6, R3
AND  R6, bpfAccess
JNE  R6, R3        → next-block      ; access not fully covered → skip
JNE  R4, major     → next-block      ; major mismatch
JNE  R5, minor     → next-block      ; minor mismatch
MOV  R0, 1                           ; allow
RETURN
```

The rule blocks sit inside an owned wrapper around the runtime's original filter
(`src/cgroup/owned.rs`):

```
HEADER, init, rule blocks, TRAILER, original
```

A request no rule block allows falls through to the original program, so the runtime's own
restrictions still apply. The header and trailer are dead stores to `R0` that identify the wrapper
(`sda_devfilter` in `bpftool`); on the next change the daemon strips its wrapper back to the
original and wraps it again, so grants replace each other instead of piling up. The new program is
attached with `BPF_F_ALLOW_MULTI` (or `BPF_F_REPLACE` where supported) before the old one is
detached. [Host requirements](host-requirements.md) describes what the runtime filter must look
like for this to work.

## Device mount collection

For every bind mount (`Type: bind`) whose source is `/dev` or lives under `/dev/`, the processor
collects one device rule per device node. Other mount types (volumes, tmpfs) are never walked,
whatever their `Source` says: only a bind mount's source is a host path.

- **Single-file mount** (e.g. `/dev/nvidia0`): the source is one candidate. A missing or non-device
  source is an error, because it was mounted explicitly.
- **Directory mount** (e.g. `/dev`, `/dev/dri`): the tree is walked only to enumerate names; each
  entry is one candidate named after the mount source. Enumeration must be complete: a root that
  cannot be opened, a directory that cannot be read, any walk error, or more than 4096 entries in
  one mount (`mount too large; narrow the bind mount`) makes the container's whole desired set empty
  with a retryable error, since an alias that was not seen might deny a device that was. There is no
  depth cap and no subtree exception.

`/dev` is opened once per container reconcile. Each candidate goes through one evaluation on file
descriptors, so an entry swapped between enumeration and use is judged by what it is when opened,
not by its name:

1. The name must be clean (no `..`, `//` or trailing `/`) and under `/dev`; otherwise `Warn`
   `device path resolves outside /dev` (`reason=outside_dev`) and it is skipped.
2. It is opened with `openat2(O_PATH, RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS)` beneath the `/dev`
   descriptor: symlinks are followed, but no step may leave `/dev`. A lookup the kernel answers
   with `EAGAIN` (a concurrent mount or rename raced a `..` step) or `EINTR` is tried again, up
   to 8 attempts in all, before it counts as an `openat2` error. The kernel also refuses an
   absolute symlink back into `/dev` (`EXDEV`); the link itself is then read and, if its target is
   under `/dev`, followed by hand (at most 40 hops). A link that leaves `/dev`
   (`/dev/log -> /run/...`, `/dev/stdin -> /proc/self/fd/0`) is skipped as `outside_dev` (`Warn`
   `device path resolves outside /dev` when an explicit allow glob names it, `Debug` otherwise:
   every whole-`/dev` mount holds such links); a dangling name is skipped as `dangling` (`Warn`
   `device symlink matches allow policy but cannot be resolved` when an explicit allow glob names
   it, `Debug` otherwise).
3. `fstat` on the descriptor gives the type and `major:minor`; a directory or a non-device entry is
   skipped at `Debug`.
4. The device's kernel name is read from `<sysfs>/dev/{char,block}/<major>:<minor>/uevent`: exactly
   one `DEVNAME=` line with a clean relative value. The canonical name is `/dev/` plus that value.
   sysfs is `/host/sys` when mounted, else `/sys`.
5. Deny globs are checked on the alias, the resolved node (from `/proc/self/fd`) and the canonical
   name; allow globs on the canonical and the resolved name.

Candidates are aggregated per device across all of the container's mounts: a device is granted once,
only when it is authorized and no candidate that resolves to it is denied. A deny on one name that
suppresses an otherwise allowed device is logged at `Info` with `denied_by`.

A candidate whose identity cannot be established (another `openat2` error, an `EAGAIN` or `EINTR`
that lasted all 8 attempts, `fstat` failure, a missing, unreadable or ambiguous `DEVNAME`) and
that policy would otherwise grant, and errors reading the tree itself during the walk, are
per-device errors: each is logged as `Warn`
`device rule failed` and counted in `sda_rule_failures_total`, and the container's whole desired set
becomes empty with a retryable error until every device resolves. A device without a `DEVNAME` that
its other names already exclude (e.g. `/dev/pts/*` under an allow list that does not name it) is
simply not granted.

Each enabled container with at least one `/dev` mount produces one summary line with counts only:

```
level=INFO msg="container processed" id=abc pid=1234 devices_granted=12 skipped=87 errors=0 dry_run=false
```

`devices_granted` is the number of granted devices, `skipped` counts candidates excluded by policy,
names outside `/dev`, dangling names, symlinks to directories and non-device entries, and `errors`
counts per-device failures.

## Module layout

| Module | Responsibility |
| --- | --- |
| `src/main.rs`, `src/run.rs` | Entrypoint: the runtime (service-kit's `build_runtime` and `run_until_exit`), startup checks (`openat2` probe, `RLIMIT_MEMLOCK`), the `tracing` subscriber (`src/logging.rs`), store, Docker client, metrics server, processor and `daemon::run`; the shutdown budget (service-kit's `shutdown_signal`); the `SIGHUP` reload task (`hangup_channel`); `launch` dispatch |
| `src/cli.rs`, `src/cli/settings.rs` | The daemon's and `launch`'s flags (double-dash only, Q1); settings merge (command line over file over default), validation, restart-only changes and the `SIGHUP` `Reloader` |
| `src/launcher` | Launcher mode: self-identification (`self_id.rs`), the daemon container spec (`spec.rs`, `daemon_spec`, the privileged set), stale-daemon cleanup (`stale.rs`), the write-capable Engine client (`engine.rs`), attach/wait/start and supervision |
| `src/config` | Strict YAML loader (`load_file`, shape checks), runtime config `Store` with generations and its single `Publisher` |
| `src/policy` | Policy evaluation: mode (opt-in/all), label parsing, glob allow/deny (`Global::denied`, `Global::authorized`) |
| `src/daemon` | Event loop (`run`, `events.rs`: `listen_events`, `consume_events`) and the coordinator (`coordinator.rs`) that owns passes, retries, the `processed` dedup, container reservations and `process_one` |
| `src/processor` | `reconcile`, `terminate`, `sweep`, `publish_and_reconcile` (`reconcile.rs`); desired-set computation (`rules.rs`: `collect_mount_rules`; `devfs.rs`), process pinning (`pin.rs`), lifecycle history (`lifecycle.rs`) |
| `src/cgroup` | Device-rule application behind `Interface::set_device_rules(handle, rules)`: cgroup v1 (`v1.rs`, `v1set.rs`, `ledger.rs`) and v2 (`v2.rs`, `v2plan.rs`, `v2ops.rs`, `owned.rs`, `ebpf.rs`, `asm.rs`, `bpf_sys.rs`); cgroup handles (`handle.rs`); `/proc` cgroup parsing (`api.rs`). NVIDIA-derived code. |
| `src/docker` | The daemon's read-only `DockerApi` on rust-common's `docker-client` (bollard): `GET` only, over the configured unix socket only, each call bounded as a whole; the converted types, the event stream and Go's `CallContext`; `Client::transport`, which hands bollard's client to the launcher's engine alone |
| `src/metrics`, `src/server.rs`, `src/server` | Prometheus metrics (`Recorder`, with a no-op form) on prometheus-client's registry and OpenMetrics text exposition (Q14); the `/metrics`, `/healthz` and `/readyz` routes as an axum router on service-kit's `http` server (5 s header-read timeout, 30 s write-stall timeout, 5 s drain; Q11) |
| `src/systemd.rs` | D-Bus watcher for systemd's `Reloading` signal (zbus) |
| `src/hotplug.rs` | The `/dev` watch: inotify on the devtmpfs from one blocking worker, fd-anchored traversal, debounce, coverage and the fallback timer, and its supervisor ([Device hot-plug](#device-hot-plug)) |
| `src/task.rs`, `src/version.rs` | Awaiting spawned work to completion; the build's version stamps (`BUILD`, service-kit's `buildinfo!`) |
| rust-common crates | `tracing-setup`: the `tracing` subscriber (`text` or `json`, reloadable on `SIGHUP`); `clock`: the one wall-clock read behind the injected `Clock` |

## Policy model

The daemon uses a two-level policy:

**Global policy** (flags / config file):

- `--policy-mode` (`opt-in` or `all`): controls which containers are processed.
  - `opt-in`: only containers with label `swarm-device-access.enable=true`.
  - `all`: all containers unless `swarm-device-access.enable=false`.
- `--device-allow`: repeatable glob — defines the maximum allowed set of `/dev/...` paths. Empty =
  all.
- `--device-deny`: repeatable glob — paths always excluded. Takes priority over allow.

**Per-container policy** (Docker labels):

Declare these labels under top-level `labels:` in your Swarm stack file.
Docker copies top-level labels into each task container, which is the only
place the daemon reads them. Labels under `deploy.labels:` are Swarm service
metadata and are ignored: the daemon never inspects the parent service or the
node's Swarm role, so the policy for a container is the same on every node and
across daemon restarts.

| Label | Description |
| --- | --- |
| `swarm-device-access.enable` | `true` to opt in, `false` to explicitly opt out. |
| `swarm-device-access.device-allow` | Comma-separated globs narrowing global allow. Empty = inherit. |
| `swarm-device-access.device-deny` | Comma-separated globs added on top of global deny. |

**Decision rule** for a given container and device (see [Device mount
collection](#device-mount-collection) for its names):

```
enabled    = (enable != false) AND (mode=all OR enable=true)
Denied(p)     = p matches global-deny OR p matches container-deny
Authorized(p) = (global-allow empty OR p matches global-allow)
            AND (container-allow empty OR p matches container-allow)
granted    = no name it was found by (alias, resolved, canonical) is Denied
         AND Authorized(canonical) AND Authorized(resolved)
```

Global is the maximum allowed access; per-container labels can only narrow it. Deny always wins over
allow. Invalid label values cause the container to be skipped (fail-closed).

## Runtime contract

The daemon **must** run as root with:

- `--privileged` (a smaller capability set is not supported; the privileged tests run with
  `CAP_BPF`, `CAP_SYS_ADMIN` and `CAP_SYS_RESOURCE`)
- `--cgroupns=host`, `--pid=host`, `--userns=host`
- `/sys` bind-mounted at `/host/sys` inside the container
- `/dev` bind-mounted (device candidates are opened beneath it with `openat2` and identified with
  `fstat` and sysfs)
- `/var/run/docker.sock` bind-mounted

The DBus socket is optional — enables systemd reload handling. Mount as
`-v /run/dbus/system_bus_socket:/var/run/dbus/system_bus_socket`; the container-side path must be
under `/var/run/` because `dhi.io/static` has no `/var/run → /run` symlink.

## Observability

### Prometheus metrics (`--metrics-addr`)

When `--metrics-addr=127.0.0.1:9090` is set, the daemon exposes:

| Endpoint | Description |
| --- | --- |
| `/metrics` | Prometheus text format |
| `/healthz` | Liveness probe — always `200 OK` |
| `/readyz` | `200 OK` when subscribed to Docker events; `503` on startup or reconnect |

Metrics exposed:

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `sda_events_total` | counter | `event` | Docker events received (`start`, `unpause`, `die`, `destroy`) |
| `sda_rules_applied_total` | counter | `result` | Containers handled: `ok` = no container-level failure (includes policy, label and no-pid skips and partial per-device failures); `error` = container-level failure |
| `sda_reload_reapplies_total` | counter | — | Re-applies after systemd daemon-reload |
| `sda_docker_reconnects_total` | counter | — | Docker event stream reconnects |
| `sda_apply_duration_seconds` | histogram | — | Wall-clock time per container apply |
| `sda_containers_scanned_total` | counter | — | Containers that passed policy and were processed |
| `sda_containers_skipped_total` | counter | `reason` | Containers skipped (`policy`, `invalid_labels`, `no_pid`) |
| `sda_device_files_discovered_total` | counter | — | Device files found across all processed containers |
| `sda_device_candidates_skipped_total` | counter | `reason` | Names under a `/dev` mount that name no device: `outside_dev`, `dangling`, `not_device` |
| `sda_rule_failures_total` | counter | — | Per-device rule failures (including walk errors); the per-device failure signal |
| `sda_dry_run_skips_total` | counter | — | Rules skipped in dry-run mode |
| `sda_last_event_timestamp_seconds` | gauge | — | Unix timestamp of last container processed successfully (event, startup or reload) |
| `sda_reconcile_pending_containers` | gauge | — | Containers whose last reconcile failed and are retried with backoff |
| `sda_reload_incomplete` | gauge | — | 1 until a pass for the latest config and trigger has reached every running container, else 0 |
| `sda_hotplug_passes_total` | counter | — | Passes requested after device nodes changed under `/dev` (not in 1.x, Q19; 0 with `--watch-devices=false`) |

### No debug server (`--debug-addr`)

There is no pprof server since 2.0 (Q2 in [Migrating from 1.x](migration.md)): `--debug-addr` and the
`debug-addr` key must be empty, and any other value is refused at startup and on reload.

The metrics server binds its address before the daemon goes on, and a busy or invalid address
makes the daemon exit with an error. It allows 5 s to read a request's head (an idle keep-alive wait
included), closes a connection whose write stalls for 30 s, and drains for at most 5 s at shutdown.

## Dry-run mode

`--dry-run` logs the complete device set each container _would_ get (at `Info` level) without pinning
its process, reading its `/proc` entry, querying its cgroup, calling `bpf(2)` or writing to
`devices.allow`/`devices.deny`. Useful for auditing policy and CI smoke tests.

```
level=INFO msg="dry-run: would add device rule" id=abc type=c major=195 minor=0
level=INFO msg="dry-run: would set device rules" id=abc rules=1
```

## Troubleshooting

### Container gets `EACCES` opening a device after daemon is running

1. Enable debug logs: `--log-level debug`
2. Confirm the container's mount source starts with `/dev`:

   ```
   level=DEBUG msg="device mount detected" id=abc source=/dev/nvidia0
   ```

3. Confirm a rule was applied:

   ```
   level=DEBUG msg="setting device rule" pid=1234 cgroup=/host/sys/fs/cgroup/... type=c major=195 minor=0
   ```

4. If step 2 fires but step 3 does not, look for `container processed` with `errors` above 0,
   `device rule failed` or `device set incomplete` (a device whose identity could not be
   established), and for `cgroup path resolved`; a `/proc` parse failure usually means `pid: host`
   is not set.
5. If rules were applied but the container still gets `EACCES`, verify the container is on cgroup v2
   and `BPF_F_ALLOW_MULTI` is supported (kernel ≥ 4.15).

### A device plugged in after the container started stays denied

1. Check that the watch is on and established: `watching /dev for device hot-plug` at startup.
   Without it, look for `device hot-plug watch unavailable; retrying in the background` and its
   `error` (`inotify init: Too many open files` means `fs.inotify.max_user_instances` is
   exhausted), or for `--watch-devices=false` in the command line or `watch-devices: false` in the
   config file.
2. `device hot-plug watch incomplete` means part of `/dev` is not watched (often
   `fs.inotify.max_user_watches`, see [Host requirements](host-requirements.md)); the daemon then
   requests a pass every 60 s instead, so the device follows within about a minute.
3. With `--log-level=debug`, each change logs `device hot-plug pass requested` (`reason=change`),
   and `device hot-plug pass complete` once every container has settled. A marker that never comes
   means a container's apply keeps failing: its `reconciliation incomplete; retrying` warnings say
   which.
4. The node must be on the devtmpfs: nodes under other filesystems mounted in `/dev` (devpts,
   `/dev/shm`) are not watched and are granted only on the next start, reload or `SIGHUP`.
5. The pass still applies the policy: a node a glob denies stays denied (see the `EACCES` steps
   above).

### Daemon does not re-apply rules after `systemctl daemon-reload`

Ensure the host DBus socket is bind-mounted as
`-v /run/dbus/system_bus_socket:/var/run/dbus/system_bus_socket`. Without it, the reload watcher
cannot subscribe: the first failure is logged at `Warn`
(`systemd reload handling unavailable; retrying in the background`) and it keeps retrying at
`Debug`. The container-side path must be `/var/run/dbus/system_bus_socket` — `dhi.io/static` has no
`/var/run → /run` symlink.

### Daemon cannot connect to Docker

Check the socket path with `--docker-socket`. Default: `/var/run/docker.sock`. On some hosts Docker
Desktop uses a different path.

Its Docker client (`src/docker`) negotiates the API version once, with `GET /version`, and sends
every request under the negotiated `/v<major>.<minor>` prefix. The client sets no minimum version
of its own: a request an older engine cannot serve answers that engine's error, which the daemon
logs (Q16).
