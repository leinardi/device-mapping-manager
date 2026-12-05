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

//! Go's `devfs.go` tests live in `rules_test.go`: `TestProbeOpenat2` and
//! `TestRealDevFS_Openat2Containment` are here, `TestCollect_RealDevNull` with the collection
//! tests.

use std::cell::Cell;
use std::os::unix::fs::symlink;

use super::*;
use crate::test_support::TempDir;

/// Go: `TestProbeOpenat2`.
#[test]
fn probe_openat2_succeeds_or_reports_unsupported() {
    let result = probe_openat2();
    assert!(
        matches!(result, Ok(()) | Err(ProbeError::Unsupported(_))),
        "probe_openat2 = {result:?}, want Ok or Unsupported"
    );
}

/// Go: `TestRealDevFS_Openat2Containment`. The real `openat2` against regular files:
/// `RESOLVE_BENEATH` refuses an absolute symlink and a relative one that climbs out, and
/// `read_link` returns the link itself.
#[test]
fn real_dev_fs_openat2_containment() {
    if probe_openat2().is_err() {
        // Go skips without openat2; the daemon refuses to start there.
        return;
    }
    let outside_dir = TempDir::new("sda-test");
    let outside = outside_dir.path().join("secret");
    let root = TempDir::new("sda-test");
    std::fs::write(&outside, b"").unwrap();
    std::fs::write(root.path().join("inside"), b"").unwrap();
    symlink(&outside, root.path().join("abs")).unwrap();
    let climb = format!(
        "../{}/secret",
        outside_dir.path().file_name().unwrap().to_str().unwrap()
    );
    symlink(climb, root.path().join("climb")).unwrap();
    symlink("inside", root.path().join("rel")).unwrap();

    let dev = RealDevFs::open(root.path().to_str().unwrap(), "/sys").unwrap();
    for name in ["abs", "climb"] {
        let errno = dev.open_beneath(name).err().map(|error| error.errno());
        assert_eq!(errno, Some(Errno::XDEV), "open_beneath({name})");
    }
    assert_eq!(
        dev.read_link("abs"),
        Ok(outside.to_str().unwrap().to_owned())
    );
    let node = dev.open_beneath("rel").unwrap();
    assert_eq!(node.stat(), Ok(NodeKind::Other));
    assert_eq!(node.resolved(), "/dev/inside");
}

thread_local! {
    /// The calls the scripted `openat2` has taken on this thread.
    static OPENAT2_CALLS: Cell<usize> = const { Cell::new(0) };
    /// The errno the scripted `openat2` returns, and for how many calls, before it delegates.
    static OPENAT2_SCRIPT: Cell<(Errno, usize)> = const { Cell::new((Errno::AGAIN, 0)) };
}

/// An `openat2` that fails its first calls with the scripted errno and then calls the kernel.
fn scripted_openat2(
    dir: BorrowedFd<'_>,
    path: &str,
    flags: OFlags,
    mode: Mode,
    resolve: ResolveFlags,
) -> Result<OwnedFd, Errno> {
    let call = OPENAT2_CALLS.get() + 1;
    OPENAT2_CALLS.set(call);
    let (errno, failures) = OPENAT2_SCRIPT.get();
    if call <= failures {
        return Err(errno);
    }
    sys_openat2(dir, path, flags, mode, resolve)
}

/// A `/dev` holding a regular file and a relative link to it, whose `openat2` fails its first
/// `failures` calls with `errno`.
fn scripted_dev(errno: Errno, failures: usize) -> (TempDir, RealDevFs) {
    OPENAT2_CALLS.set(0);
    OPENAT2_SCRIPT.set((errno, failures));
    let root = TempDir::new("sda-test");
    std::fs::write(root.path().join("file"), b"").unwrap();
    symlink("file", root.path().join("link")).unwrap();
    let dev = RealDevFs::open(root.path().to_str().unwrap(), "/sys")
        .unwrap()
        .with_openat2(scripted_openat2);
    (root, dev)
}

/// Issue #43: a lookup that a concurrent mount or rename races (`EAGAIN`) is retried, and one
/// that succeeds on the last attempt opens the entry.
#[test]
fn real_dev_fs_retries_eagain() {
    if probe_openat2().is_err() {
        return;
    }
    let (_root, dev) = scripted_dev(Errno::AGAIN, OPENAT2_ATTEMPTS - 1);
    let node = dev.open_beneath("file").unwrap();
    assert_eq!(node.stat(), Ok(NodeKind::Other));
    assert_eq!(OPENAT2_CALLS.get(), OPENAT2_ATTEMPTS);
}

/// The retry is bounded: an `EAGAIN` on every attempt is the error it was without the retry.
#[test]
fn real_dev_fs_gives_up_after_the_attempts() {
    let (_root, dev) = scripted_dev(Errno::AGAIN, usize::MAX);
    assert_eq!(
        dev.open_beneath("file").err().unwrap().to_string(),
        "openat2 file: Resource temporarily unavailable (os error 11)"
    );
    assert_eq!(OPENAT2_CALLS.get(), OPENAT2_ATTEMPTS);
}

/// An interrupted lookup is retried too.
#[test]
fn real_dev_fs_retries_eintr() {
    if probe_openat2().is_err() {
        return;
    }
    let (_root, dev) = scripted_dev(Errno::INTR, 1);
    assert!(dev.open_beneath("file").is_ok());
    assert_eq!(OPENAT2_CALLS.get(), 2);
}

/// Any other errno is the answer: `EXDEV` (an absolute link, which the rules follow by hand) and
/// `EACCES` come back from the first call.
#[test]
fn real_dev_fs_does_not_retry_other_errnos() {
    for errno in [Errno::XDEV, Errno::ACCESS] {
        let (_root, dev) = scripted_dev(errno, usize::MAX);
        let got = dev.open_beneath("file").err().map(|error| error.errno());
        assert_eq!(got, Some(errno));
        assert_eq!(OPENAT2_CALLS.get(), 1, "{errno:?}");
    }
}

/// `read_link` opens the link through the same retry.
#[test]
fn real_dev_fs_read_link_retries_eagain() {
    if probe_openat2().is_err() {
        return;
    }
    let (_root, dev) = scripted_dev(Errno::AGAIN, 1);
    assert_eq!(dev.read_link("link"), Ok("file".to_owned()));
    assert_eq!(OPENAT2_CALLS.get(), 2);
}

/// The texts of the real seam's failures, each the output of the Go code failing the same way.
#[test]
fn real_dev_fs_error_texts() {
    let missing = TempDir::new("sda-test");
    let gone = missing.path().join("gone");
    let gone = gone.to_str().unwrap();
    assert_eq!(
        RealDevFs::open(gone, "/sys").unwrap_err().to_string(),
        format!("open {gone}: No such file or directory (os error 2)")
    );

    let root = TempDir::new("sda-test");
    let dev = RealDevFs::open(root.path().to_str().unwrap(), gone).unwrap();
    assert_eq!(
        dev.open_beneath("nope").err().unwrap().to_string(),
        "openat2 nope: No such file or directory (os error 2)"
    );
    std::fs::write(root.path().join("file"), b"").unwrap();
    assert_eq!(
        dev.read_link("file").unwrap_err().to_string(),
        "readlink file: No such file or directory (os error 2)"
    );
    let uevent = format!("{gone}/dev/char/1:3/uevent");
    assert_eq!(
        dev.read_uevent(DeviceId {
            kind: DeviceType::Char,
            major: 1,
            minor: 3,
        })
        .unwrap_err()
        .to_string(),
        format!("read {uevent}: open {uevent}: No such file or directory (os error 2)")
    );
}

/// The real `/dev/null` is a character device 1:3 whose sysfs uevent names it.
#[test]
fn real_dev_fs_identifies_dev_null() {
    if probe_openat2().is_err() {
        return;
    }
    let dev = RealDevFs::open(DEV_ROOT, "/sys").unwrap();
    let null = DeviceId {
        kind: DeviceType::Char,
        major: 1,
        minor: 3,
    };
    let node = dev.open_beneath("null").unwrap();
    assert_eq!(node.stat(), Ok(NodeKind::Device(null)));
    assert_eq!(node.resolved(), "/dev/null");
    let uevent = String::from_utf8(dev.read_uevent(null).unwrap()).unwrap();
    assert!(
        uevent.lines().any(|line| line == "DEVNAME=null"),
        "{uevent}"
    );
}

/// Go's `filepath.WalkDir` order: the root, then every name in lexical order, directories before
/// their contents; a directory that cannot be listed is visited again with the error.
#[test]
fn walk_dir_visits_in_lexical_order() {
    let root = TempDir::new("sda-test");
    std::fs::create_dir_all(root.path().join("b/c")).unwrap();
    std::fs::write(root.path().join("b/c/z"), b"").unwrap();
    std::fs::write(root.path().join("a"), b"").unwrap();
    std::fs::write(root.path().join("b/0"), b"").unwrap();
    let base = root.path().to_str().unwrap();

    let mut seen = Vec::new();
    walk_dir(base, &mut |path, is_dir, error| {
        let rel = path.strip_prefix(base).unwrap().to_owned();
        seen.push((rel, is_dir, error.map(|error| error.to_string())));
        WalkControl::Continue
    });
    let want: Vec<(String, bool, Option<String>)> = [
        ("", true),
        ("/a", false),
        ("/b", true),
        ("/b/0", false),
        ("/b/c", true),
        ("/b/c/z", false),
    ]
    .into_iter()
    .map(|(rel, is_dir)| (rel.to_owned(), is_dir, None))
    .collect();
    assert_eq!(seen, want);

    let mut visits = 0;
    walk_dir(base, &mut |_, _, _| {
        visits += 1;
        if visits == 2 {
            WalkControl::SkipAll
        } else {
            WalkControl::Continue
        }
    });
    assert_eq!(visits, 2, "SkipAll ends the walk");

    let gone = format!("{base}/gone");
    let mut errors = Vec::new();
    walk_dir(&gone, &mut |path, _, error| {
        errors.push((path.to_owned(), error.map(|error| error.to_string())));
        WalkControl::Continue
    });
    assert_eq!(
        errors,
        [(
            gone.clone(),
            Some(format!(
                "lstat {gone}: No such file or directory (os error 2)"
            ))
        )]
    );
}

#[test]
fn relative_beneath_keeps_only_names_under_the_directory() {
    for (dir, target, want) in [
        ("/dev", "/dev", Some(".")),
        ("/dev", "/dev/dri/card0", Some("dri/card0")),
        ("/dev/", "/dev/null", Some("null")),
        ("/dev", "/devices/x", None),
        ("/dev", "/tmp/x", None),
        ("/dev", "relative", None),
        ("/", "/x", Some("x")),
    ] {
        assert_eq!(
            relative_beneath(dir, target).as_deref(),
            want,
            "{dir} {target}"
        );
    }
}

#[test]
fn sysfs_root_prefers_the_host_mount() {
    let host = TempDir::new("sda-test");
    let host_root = host.path().to_str().unwrap();
    assert_eq!(sysfs_root_for(host_root), "/sys");
    std::fs::create_dir_all(host.path().join("sys/dev")).unwrap();
    assert_eq!(sysfs_root_for(host_root), format!("{host_root}/sys"));
}

#[test]
fn device_id_and_sys_error_texts() {
    let sda = DeviceId {
        kind: DeviceType::Block,
        major: 8,
        minor: 0,
    };
    assert_eq!(sda.to_string(), "b 8:0");
    assert_eq!(
        SysError::new("openat2 sda", Errno::XDEV).to_string(),
        "openat2 sda: Invalid cross-device link (os error 18)"
    );
    assert_eq!(
        SysError::new("", Errno::INVAL).to_string(),
        "Invalid argument (os error 22)"
    );
}
