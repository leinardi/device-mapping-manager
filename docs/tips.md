# Tips and limitations

## Placing tasks on nodes with the device

The daemon grants access on whichever node a task lands on; it does not decide
where tasks run. Label the nodes that have the device and constrain the service
to them, or Swarm may start the task on a node where the bind mount fails:

```bash
docker node update --label-add device.zigbee=true node-1
```

```yaml
    deploy:
      placement:
        constraints:
          - node.labels.device.zigbee == true
```

For NVIDIA GPUs, `generic_resources` also lets Swarm schedule by GPU count (see
[Alternatives](alternatives.md)).

## Stable names for USB and serial devices

A USB adapter can come up as `/dev/ttyUSB0` on one boot and `/dev/ttyUSB1` on
the next. Mount a stable alias instead: the links udev already creates under
`/dev/serial/by-id/`, or a name of your own from a udev rule:

```text
# /etc/udev/rules.d/99-zigbee.rules
SUBSYSTEM=="tty", ATTRS{idVendor}=="10c4", ATTRS{idProduct}=="ea60", SYMLINK+="zigbee"
```

```yaml
    volumes:
      - /dev/zigbee:/dev/zigbee
    labels:
      swarm-device-access.enable: "true"
      swarm-device-access.device-allow: "/dev/ttyUSB*"
```

Write `device-allow` against the kernel name the alias points to
(`/dev/ttyUSB*` here), not the alias: an allow glob that names only the alias
grants nothing (see [Container Labels](labels.md)).

## Devices that appear after the container starts

The daemon watches `/dev` for device nodes being added or removed
(`--watch-devices`, on by default) and reconciles every container after a
change, usually within 2 seconds. A device plugged in after the container
started is granted, and one that is unplugged is revoked, by the same policy
and labels as at startup (see [Device hot-plug](architecture.md#device-hot-plug)).
What the container can reach still depends on its mounts:

- A directory mount (`/dev/bus/usb`, `/dev/dri`) shows new nodes inside the
  container, and the daemon grants them, even when the device comes back under
  a new name or number (`/dev/bus/usb/003/005` replugged as `003/015`). Write
  the allow glob against the children (`/dev/bus/usb/*/*`).
- A mount of a single node or alias (`/dev/zigbee`) is fixed when the container
  starts: Docker resolves it then. If the device comes back as another node
  (`/dev/ttyUSB1` instead of `/dev/ttyUSB0`), the container does not see it:
  restart the task, or mount the directory that holds the node instead.

With `--watch-devices=false`, a new node is granted only at the next pass (a
`SIGHUP`, a daemon restart, a `systemctl daemon-reload` or the container's own
restart). Restart the task, or trigger a pass for every container on that node
with `docker kill -s HUP swarm-device-access`; it works without a config file.

## Common devices

The daemon lets a container open the device nodes it mounts, through a cgroup
rule. Whether the process can then use a node is decided separately, as on any
host: by the node's file permissions and by the process's capabilities. Some
devices need one of those as well:

| Device | Mount | `device-allow` | Also needed |
| --- | --- | --- | --- |
| GPU render node (VAAPI, Quick Sync) | `/dev/dri` | `/dev/dri/renderD*` | A process that does not run as root needs the group that owns the node |
| Webcam | `/dev/video0` | `/dev/video*` | A process that does not run as root needs the group that owns the node |
| USB devices (`libusb`) | `/dev/bus/usb` | `/dev/bus/usb/*/*` (one `*` per level, see [Container Labels](labels.md)) | A process that does not run as root needs write access to the node, which is often root's only; see [above](#devices-that-appear-after-the-container-starts) for replugging |
| TUN (VPN) | `/dev/net/tun` | `/dev/net/tun` (often not needed, see TUN below) | `NET_ADMIN` to create the interface |
| FUSE | `/dev/fuse` | See [FUSE](#fuse) | See [FUSE](#fuse) |

The `card*` nodes in `/dev/dri` can belong to another group than the render
nodes (`video` instead of `render` on many distributions), so the allow glob
above names only the render nodes, which is what VAAPI and Quick Sync use.

The `device-allow` column narrows what a container gets; in the default
`opt-in` mode the container also needs `swarm-device-access.enable: "true"`, as
in the [example above](#stable-names-for-usb-and-serial-devices).

**Groups.** Look up the group that owns the node on the node itself, as a
number: `stat -c '%g %G' /dev/dri/renderD128` prints, for example, `110 render`.
Pass the number, not the name: the container's `/etc/group` is not the host's.
It must be the same on every node the service can run on. `docker stack deploy`
does not accept `group_add` (`additional property 'group_add' is not
allowed`), so set the group on the service itself:

```bash
docker service update --group-add 110 media_jellyfin
```

A later `docker stack deploy` of the stack drops that group again, so run the
update after each deploy. A service created with
`docker service create --group 110 ...` keeps it, but is not part of a stack:
manage it outside `docker stack deploy`. An image that runs as root inside the
container needs no group.

USB nodes are often writable only by root (`crw-rw-r--`, owned by `root:root`),
and `libusb` opens them read-write, so a process that does not run as root
gets `Permission denied` until a udev rule on the host gives the node a group
(or a mode) it can use; then pass that group as above.

**TUN.** With most runc releases Docker's default device rules already let
every container open `/dev/net/tun`, so a VPN needs only the mount and
`NET_ADMIN`. runc 1.2.0 to 1.2.3 dropped that default rule (1.2.4 restored it);
the opt-in label below lets the daemon grant the node either way. All of it is
accepted by `docker stack deploy`:

```yaml
services:
  vpn:
    image: your/vpn-image
    labels:
      swarm-device-access.enable: "true"
      swarm-device-access.device-allow: "/dev/net/tun"
    cap_add:
      - NET_ADMIN
    volumes:
      - /dev/net/tun:/dev/net/tun
```

**When an open fails**, the error is a hint, not proof of the cause:

- `Operation not permitted` (`EPERM`) when opening the node can mean the
  container has no cgroup rule for it: check the opt-in label, the allow and
  deny globs, and the daemon log for the container.
- `No such file or directory` (`ENOENT`) can mean the node is not in the
  container: it is not mounted, or a single-node mount still points at a device
  that was unplugged.
- `Permission denied` (`EACCES`) can mean the node's file permissions: the
  process lacks the group that owns it.
- `Operation not permitted` from a later step, such as creating the TUN
  interface (`ioctl(TUNSETIFF)`), can mean the process lacks a capability.

## FUSE

Granting `/dev/fuse` lets a container open it, but mounting a FUSE filesystem
also needs `CAP_SYS_ADMIN` (`cap_add`) and an AppArmor profile that allows
`mount`. Docker's default profile denies it, and `docker stack deploy` ignores
`security_opt`, so on AppArmor hosts the device grant alone is not enough.
