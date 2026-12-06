# Testing

This project has two test levels: the unit, golden and meta-tests of the Cargo workspace
(`make rust-test`, part of `make verify`) and the integration suite in the `testenv` crate, behind
its `integration` feature, which runs against a live Docker daemon.

The integration suite has three parts:

- **Dry-run tests** run the daemon binary as an unprivileged host process with `--dry-run`. They
  verify the event, inspect, policy and device discovery pipeline without reading a container's
  cgroup or attaching BPF programs, and are safe on any host with Docker.
- **The enforcement tests** run the daemon image for real. They check that an opted-in container
  can open a bind-mounted device only after the daemon attached its BPF program, that an
  unlabelled container still cannot, and that the rule comes back after `systemctl daemon-reload`.
  `TestEnforce_HotplugFollowsDeviceNodes` creates and removes a device node under a `/dev`
  directory an opted-in container binds, through a privileged helper container, and checks that
  the daemon's `/dev` watch grants and then revokes it with no container restart, and that
  `--watch-devices=false` does not. Every other test runs the Rust daemon with
  `--watch-devices=false`, since 1.x had no watch and its passes would add the records those tests
  count. `TestLauncher_RunsDaemonFromItsOwnImage` runs the image in launch mode. They are guarded by
  `SDA_IT_ENFORCE=1` and skip without it.
- **The upgrade and rollback gate** (`TestUpgrade_GoToRustAndBack`, also behind
  `SDA_IT_ENFORCE=1`) runs the last 1.x Go daemon and the Rust daemon on one container, described
  below.

`make test-integration` is the single way to run the suite. It builds the image from the shipped
`deployments/docker/Dockerfile` with `make docker-build` under the fixed tag
`swarm-device-access:integration`, copies the binary out of that image, pulls the pinned 1.x
image, and owns the suite deadline. The build pulls the `dhi.io` bases, so it needs a
`docker login dhi.io`:

```bash
make test-integration                                        # dry-run and identity tests only
make test-integration RUN='^TestDaemon_DryRun_'              # Go's -run semantics
make test-integration SDA_IT_ENFORCE=1                       # plus the enforcement tests and the gate
make test-integration SDA_IT_ENFORCE=1 SDA_IT_REQUIRE_RELOAD=1
```

The GitHub integration workflow runs the guarded suite on every push to `master` and on every
pull request from this repository, with both variables set:

- `SDA_IT_ENFORCE=1` is the guard. With it set, a missing prerequisite fails the run instead of
  skipping it, and the workflow also fails the job if any test reports `SKIP`, so a green run
  always means BPF was exercised.
- `SDA_IT_REQUIRE_RELOAD=1` makes reload coverage mandatory. The reload subtest first proves that
  `daemon-reload` wipes the device program on this host; without the variable, a host where that
  cannot be proven skips only that subtest.

Pull requests from another repository (a fork) are the exception: GitHub gives them no secrets, so
they cannot log in to `dhi.io` to build the image every test runs against. For them the job is named
`integration (fork: not run)`, runs nothing and says so with a warning; the push to master that
merges the pull request runs the suite in full. The gate is where the pull request comes from, not
whether the secret is set: on a same-repository pull request or a push, a missing `DHI_TOKEN` fails
the job. A push to the `master` branch of a contributor's fork therefore fails that check, since the
fork has no `DHI_TOKEN`. The release workflow does not run the suite again: it requires this job to
have passed on the push of the commit it releases ([What CI
proves](https://github.com/leinardi/swarm-device-access/blob/master/docs/internal/release.md#what-ci-proves)).

Prerequisites for the enforcement tests:

- cgroup v2;
- systemd as init, with its DBus socket at `/run/dbus/system_bus_socket`;
- passwordless `sudo` for `sudo -n systemctl daemon-reload` (reload subtest) and for the gate's
  `sudo -n <binary> --dump-device-programs <pid>`;
- the device node `/dev/loop-control`, or `/dev/loop0` as a fallback;
- a writable host `/dev` (devtmpfs) for the hot-plug test's `/dev/sda-it-<pid>` directory, which
  it removes when it ends;
- a Docker login to `dhi.io`, whose base images the daemon image is built from.

**Safety.** The enforcement tests attach BPF programs to their own test containers, run
`systemctl daemon-reload` on the host and create device nodes under the host's `/dev`. Only run
them on a throwaway or trusted host, such as a CI runner or a disposable VM.

Every container the suite creates carries the `swarm-device-access-it.envid` label. Each run
prints a one-line cleanup command for its own containers; after a killed run,
`make sweep-test-leaks` removes the leftovers of every run.

The native privileged checklist below is now partly automated. The enforcement tests cover step
3 (an opted-in container with a real `/dev/...` bind mount gets its rule), check the outcome of
step 4 by opening the device rather than inspecting the program with `bpftool`, and cover step 7
(the rule is re-applied after `systemctl daemon-reload`). Run the checklist by hand for the
remaining steps, and for these on hosts the tests do not cover.

## How the suite runs

- **Identity check.** Before any test, the runner runs the binary and the image with `-help`. The
  1.x Go daemon's `flag` package prints its usage and exits 0; the Rust daemon refuses a
  single-dash long flag with exit 2 and
  `error: single-dash long flags are not supported: '-help'; use '--help'`. The binary must also
  be a static ELF. Any other answer, an unset variable or an unreachable Docker daemon fails the
  run; none of them skips it. `TestIdentity_RefusesGoImage` is the check's negative control: it
  requires the check to refuse the pinned 1.x image (`SDA_GO_TEST_IMAGE`), after proving that
  image answers `-help` as the Go daemon.
- **Tests.** The dry-run, enforcement and launcher tests keep the names of the 1.x Go tests they
  were ported from. The binary runs as a host process with `--dry-run` and the double-dash flags;
  the enforcement and launcher tests run the image.
- **Upgrade and rollback gate.** `TestUpgrade_GoToRustAndBack` runs both daemons on one labelled
  container whose cgroup survives every step: the Go daemon grants the device, the Rust daemon
  with `--device-deny` for it revokes the Go-attached wrapper, the Rust daemon with the original
  policy grants it again, and the Go daemon with the narrower policy revokes the Rust-attached
  wrapper. After each step it probes the device from inside the container and reads the BPF
  programs attached to the container's cgroup: after a grant exactly one owned wrapper per runtime
  original and no stale wrapper, after a revocation no owned wrapper and each runtime original
  attached bare exactly once. The programs are read as root by the suite's own binary
  (`sudo -n <binary> --dump-device-programs <pid>`) and classified with the daemon's own code. The
  Go daemon is `SDA_GO_TEST_IMAGE`, the last published 1.x image pinned by digest in
  `.mk/integration-test.mk`, which `make test-integration` pulls (`make go-test-image`); it must
  answer `-help` as the Go daemon (exit 0 and its usage), the identity check inverted, so neither
  build can stand in for the other.
- **Run filter.** `RUN` goes to the runner's `--run` with Go's `-run` semantics (a regular
  expression per `/`-separated level), and a pattern that selects no test fails the run, where Go
  would pass with "no tests to run".
- **Deadline and cleanup.** `SDA_IT_SUITE_TIMEOUT` (default 4m) bounds the run, and SIGINT or
  SIGTERM ends it the same way, so the cleanups still run. Everything the suite creates carries the
  `swarm-device-access-it.envid` label plus its owner, start time and PID namespace; a run removes
  the leftovers of earlier runs only once they are older than an hour (`SDA_IT_STALE_AFTER`) and
  their owner process is gone from this host. `make sweep-test-leaks` removes the leftovers of
  every run, whatever their age.

## Dry-Run Coverage

The dry-run tests cover:

- Docker event subscription for `start` events.
- Startup enumeration against currently running containers.
- Container inspection.
- `/dev/...` bind mount detection.
- Dry-run device rule generation for `/dev/null`.
- `--policy-mode=opt-in` filtering: containers without `swarm-device-access.enable=true` are skipped.
- Per-container `swarm-device-access.enable` label opt-in.

## Rust `bpf(2)` test

`tests/bpf_privileged.rs` loads each runtime fixture under `tests/testdata/devfilter`, and the
daemon's wrapper around it, into the running kernel through the Rust `bpf(2)` module, and compares
the kernel's dumps with the committed `.reloaded` and `.wrapped` files, which the Go
`TestCaptureFixtures` recorded. It attaches nothing, but it needs `CAP_BPF` and `CAP_SYS_ADMIN`,
so it is built only with the `privileged-tests` feature and no gate runs it. Run it by hand, on a
throwaway host: build it as your user, then run the binary cargo prints as root.

```bash
cargo test --features privileged-tests --test bpf_privileged --no-run
sudo target/debug/deps/bpf_privileged-<hash>
```

## Native Privileged Checklist

Use this checklist manually on a trusted Linux host when changing cgroup, BPF,
or deployment behavior:

1. Build and run the daemon container with host privileges:

   ```bash
   make docker-build
   make docker-run DOCKER_RUN_ARGS="--log-level debug"
   ```

2. Verify the container has the required runtime wiring:

   ```bash
   docker inspect swarm-device-access
   ```

3. Start a consumer container with `--label swarm-device-access.enable=true` and
   a real `/dev/...` bind mount and confirm the daemon logs `device mount detected`
   and `setting device rule`. (For Swarm stacks, the equivalent placement is the
   service's top-level `labels:`, which Docker copies into every task container;
   `docker service create --container-label` writes to the same location. Do not
   use `deploy.labels:` or `docker service create --label`: those are service
   metadata, which the daemon ignores; see [Container labels](labels.md).)

4. If the host uses cgroup v2, confirm a `BPF_CGROUP_DEVICE` program is attached
   to the consumer cgroup with `bpftool`.

5. Test directory walking with a directory such as `/dev/bus/usb` when such
   devices are present.

6. Test `--device-allow` and `--device-deny` with a dry-run daemon first, then with
   the privileged daemon.

7. If `/run/dbus/system_bus_socket` is mounted and systemd is available, run
   `systemctl daemon-reload` and verify the daemon logs that it re-applied rules.

8. On a Swarm node, `kill -9` the launcher task's container and confirm that Swarm's replacement
   task removes the orphaned daemon and that exactly one `swarm-device-access` daemon container is
   running afterwards, labelled with the new launcher's ID
   (`docker ps --filter 'name=^swarm-device-access$' --format '{{.ID}} {{.Label "io.github.leinardi.swarm-device-access.launcher"}}'`;
   without the anchors the filter also matches the launcher task's container).
   `TestLauncher_RunsDaemonFromItsOwnImage` covers the same case outside Swarm.

9. Verify observability by starting with `--metrics-addr 127.0.0.1:9090`, then checking
   `/healthz`, `/readyz` and `/metrics`.

## Field test

Moved to
[Field test](https://github.com/leinardi/swarm-device-access/blob/master/docs/internal/qa/field-test.md),
a maintainer page that the site does not publish.
