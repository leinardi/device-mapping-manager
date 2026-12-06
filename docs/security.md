# Security model

This daemon is powerful by design. It runs privileged, mounts the host `/dev`
tree, and can talk to the Docker socket. Treat it as host-root equivalent: if it
is compromised or misconfigured, every container on that node may be affected.

The default policy mode is `opt-in` for that reason. Only containers with
`swarm-device-access.enable: "true"` are processed, so unrelated containers that
happen to bind-mount something under `/dev` are not silently granted access.

If every workload on the node is trusted, `--policy-mode=all` can be used to
process all containers unless they explicitly set
`swarm-device-access.enable: "false"`.

The security authority is a device's canonical identity: its device number,
named by its kernel name (`DEVNAME` in sysfs). Cgroup rules grant a
`major:minor`, not a path. A deny glob that matches only an alias (a
`/dev/disk/by-id/...` link, a node someone planted under `/dev/shm`) vetoes the
device while that alias is present when the daemon evaluates the container,
but a container that can change the directory it mounts can hide the alias
before a later pass. Treat alias-level deny as a best-effort veto, and write
the denies you rely on against kernel names, for example `/dev/sd*` and
`/dev/nvme*`. Allow globs are always checked against the kernel name and the
node a name resolves to, so an alias alone never grants a device.

## Docker API access

The launcher and the daemon both reach Docker through the socket mounted into
them. These are the requests the code sends; both negotiate the API version
first with `GET /version`.

- **The daemon** only reads: `GET /_ping`, `GET /containers/json` (the running
  containers), `GET /containers/{id}/json` (inspect) and `GET /events`. Its
  Docker client has no write call, and the repository's meta-tests keep every
  Engine write inside the launcher's code.
- **The launcher** inspects its own container to find its image, lists the
  containers named `swarm-device-access`, and inspects launcher containers to
  decide who owns a daemon. It then creates, attaches to, waits on, starts,
  stops and removes the daemon container it manages. Before it creates one, it
  removes a stale container of that name only when its labels allow it:
  - with the daemon role label, when its owner label names this same launcher
    container (a restart), or names a container that is gone or not running.
    The launcher checks only whether that container runs, not that it is a
    launcher: the owner label can name any container ID. A daemon-role
    container without an owner label is refused;
  - without the daemon role label, only when its image-title label matches the
    daemon of the old `sh` wrapper.

  These checks read a name and labels, which anyone able to create containers
  can set. Any other container of that name is refused, not removed, and the
  launcher stops before creating its daemon.

This is what the code sends, not a limit Docker enforces. An unrestricted
Docker socket confers full API access, and a `:ro` bind mount does not
restrict the HTTP methods that go through it; an Engine authorization plugin
can still limit requests. Without one, the socket alone makes the launcher
host-root equivalent, as well as the daemon.

See [SECURITY.md](https://github.com/leinardi/swarm-device-access/blob/master/SECURITY.md) for the
threat model and disclosure policy.
