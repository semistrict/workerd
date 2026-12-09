// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! The FFI island of a cluster on cladefs cells (`cells.rs`): cladefs's SQLite extension's C
//! functions (its `include/sqlite_cladefs.h`), found with `dlsym` in the library workerd's SQLite
//! loaded, and called with C strings. Every `unsafe` of the cells is here.
#![allow(
    unsafe_code,
    reason = "calls of the cladefs extension's C functions, found in its library with dlsym"
)]

use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_int;

use crate::Epoch;
use crate::Error;
use crate::Result;
use crate::cells::{CellsDaemon, CellsSetup};

/// `SQLITE_CLADEFS_NAME_BYTES`, `SQLITE_CLADEFS_CELL_BYTES`, `SQLITE_CLADEFS_WAL` and
/// `SQLITE_CLADEFS_DROP_WAL` (cladefs's `include/sqlite_cladefs.h`).
const NAME_BYTES: usize = 27;
const CELL_BYTES: usize = 28;
const WAL: u32 = 1;
const DROP_WAL: u32 = 2;
/// `SQLITE_CLADEFS_DEFERRED`: an embedded cell's commits durable once `sqlite_cladefs_durable`
/// says.
const DEFERRED: u32 = 1;

type Grant = unsafe extern "C" fn(*const c_char, *const c_char, *mut c_char, usize) -> c_int;
type Boot = unsafe extern "C" fn(*const c_char) -> c_int;
type GrantEmbedded = unsafe extern "C" fn(*const c_char, u32, *mut c_char, usize) -> c_int;
type Done = unsafe extern "C" fn(*mut libc::c_void, c_int);
type Durable = unsafe extern "C" fn(*const c_char, Done, *mut libc::c_void) -> c_int;
type Revoke = unsafe extern "C" fn(*const c_char) -> c_int;
type Create = unsafe extern "C" fn(*const c_char, u64, u64, u32, *mut c_char, usize) -> c_int;
type Take = unsafe extern "C" fn(*const c_char, *const c_char, u64, u64, u32) -> c_int;
type Fork =
    unsafe extern "C" fn(*const c_char, *const c_char, u64, u32, *mut c_char, usize) -> c_int;
type OfCell = unsafe extern "C" fn(*const c_char, *const c_char) -> c_int;

/// The extension's C functions, and the daemon they reach.
#[derive(Clone, Copy)]
struct Functions {
    grant: Grant,
    revoke: Revoke,
    create: Create,
    take: Take,
    fork: Fork,
    sync: OfCell,
    drop: OfCell,
    delete: OfCell,
    hold: Revoke,
    release: Revoke,
}

/// The extension, its functions found in the library workerd's SQLite loaded, and the daemon's
/// sockets as C strings. Plain data, so it goes to the blocking pool by value.
#[derive(Clone)]
pub(crate) struct Extension {
    functions: Functions,
    /// The daemon its cells are granted of.
    daemon: Daemon,
    control_socket: CString,
    tenant: u64,
    capacity: u64,
    /// The flags of a take: `WAL`, to which a take that drops a dead host's WAL adds `DROP_WAL`.
    take_flags: u32,
    /// Whether a takeover may drop a dead host's WAL (`ClusterCells.takeOverLostWal`).
    pub(crate) take_over_lost_wal: bool,
    /// How long a takeover waits for the last leader's host to let a cell go
    /// (`ClusterCells.takeOverWaitMs`).
    pub(crate) release_wait: std::time::Duration,
    /// The flags of a cell made or forked: `WAL`.
    make_flags: u32,
}

/// `text` as a C string: one with a NUL in it names nothing workerd could reach.
fn c_string(what: &str, text: impl Into<Vec<u8>>) -> Result<CString> {
    CString::new(text).map_err(|_| Error::Config(format!("cluster cells: {what} holds a NUL")))
}

/// What a call that failed with `errno` says.
pub(crate) fn failed(what: &str, errno: c_int) -> Error {
    Error::Replica(format!(
        "{what}: {}",
        std::io::Error::from_raw_os_error(errno)
    ))
}

/// The text a function wrote in `out`, NUL-terminated.
fn written(out: &[c_char]) -> Result<String> {
    // SAFETY: the extension wrote a C string within `out`, which it was given the length of.
    let text = unsafe { CStr::from_ptr(out.as_ptr()) };
    Ok(text
        .to_str()
        .map_err(|_| Error::Replica("the cladefs extension wrote no UTF-8".into()))?
        .to_owned())
}

/// Boots the daemon workerd embeds from the configuration at `config`, once a process: a node
/// made again in the process finds it booted, as the first boot left it.
fn boot(find: &dyn Fn(&CStr) -> Result<*mut libc::c_void>, config: &std::path::Path) -> Result<()> {
    // The process's one daemon, as libcladefs embeds one a process: its boot's outcome.
    static BOOTED: std::sync::OnceLock<std::result::Result<(), c_int>> = std::sync::OnceLock::new();
    // SAFETY: the symbol is the function include/sqlite_cladefs.h declares for it.
    let call =
        unsafe { std::mem::transmute::<*mut libc::c_void, Boot>(find(c"sqlite_cladefs_boot")?) };
    let path = c_string("daemonConfig", config.as_os_str().as_encoded_bytes())?;
    // SAFETY: a C string.
    let booted = *BOOTED.get_or_init(|| match unsafe { call(path.as_ptr()) } {
        0 => Ok(()),
        errno => Err(errno),
    });
    booted.map_err(|errno| {
        failed(
            &format!("booting the cladefs daemon of {}", config.display()),
            errno,
        )
    })
}

/// The daemon an extension's cells are of, and the functions that reach it.
#[derive(Clone)]
enum Daemon {
    /// The host's cladefsd, at its VM socket of the cells' tenant.
    Host { vm_socket: CString },
    /// The one workerd embeds: its cells granted deferred, their commits made durable by
    /// `sqlite_cladefs_durable`.
    Embedded {
        grant: GrantEmbedded,
        durable: Durable,
    },
}

/// What `sqlite_cladefs_durable` calls once a wait ends, from a thread of the daemon's: its errno,
/// sent to the waiter (`Extension::durable`).
unsafe extern "C" fn durable_done(arg: *mut libc::c_void, errno: c_int) {
    // SAFETY: `arg` is the sender `Extension::durable` boxed for this call, which calls it once.
    let done = unsafe { Box::from_raw(arg.cast::<futures::channel::oneshot::Sender<c_int>>()) };
    // A waiter gone (its request dropped) needs no answer.
    let _ = done.send(errno);
}

impl Extension {
    /// The functions of the extension at `setup.extension`, which workerd's SQLite must have
    /// loaded already (`RTLD_NOLOAD`): the VFS its databases open on is registered by that load.
    /// With an embedded daemon (`CellsDaemon::Embedded`), boots it through the extension, once.
    pub(crate) fn find(setup: &CellsSetup) -> Result<Self> {
        let path = c_string("extension", setup.extension.as_os_str().as_encoded_bytes())?;
        // SAFETY: a lookup of a library loaded already, which stays loaded for the process: SQLite
        // keeps an extension that registered a VFS loaded (SQLITE_OK_LOAD_PERMANENTLY).
        let library = unsafe { libc::dlopen(path.as_ptr(), libc::RTLD_NOW | libc::RTLD_NOLOAD) };
        if library.is_null() {
            return Err(Error::Config(format!(
                "cluster cells: {} is not loaded into workerd's SQLite",
                setup.extension.display()
            )));
        }
        let find = |symbol: &CStr| {
            // SAFETY: a lookup of a C string in a library loaded.
            let found = unsafe { libc::dlsym(library, symbol.as_ptr()) };
            if found.is_null() {
                return Err(Error::Config(format!(
                    "cluster cells: {} has no {symbol:?}: not cladefs's SQLite extension, or an old one",
                    setup.extension.display()
                )));
            }
            Ok(found)
        };
        // SAFETY: each symbol is the function of the type include/sqlite_cladefs.h declares for it.
        let functions = unsafe {
            Functions {
                grant: std::mem::transmute::<*mut libc::c_void, Grant>(find(
                    c"sqlite_cladefs_grant",
                )?),
                revoke: std::mem::transmute::<*mut libc::c_void, Revoke>(find(
                    c"sqlite_cladefs_revoke",
                )?),
                create: std::mem::transmute::<*mut libc::c_void, Create>(find(
                    c"sqlite_cladefs_create",
                )?),
                take: std::mem::transmute::<*mut libc::c_void, Take>(find(c"sqlite_cladefs_take")?),
                fork: std::mem::transmute::<*mut libc::c_void, Fork>(find(c"sqlite_cladefs_fork")?),
                sync: std::mem::transmute::<*mut libc::c_void, OfCell>(find(
                    c"sqlite_cladefs_sync",
                )?),
                drop: std::mem::transmute::<*mut libc::c_void, OfCell>(find(
                    c"sqlite_cladefs_drop",
                )?),
                delete: std::mem::transmute::<*mut libc::c_void, OfCell>(find(
                    c"sqlite_cladefs_delete",
                )?),
                hold: std::mem::transmute::<*mut libc::c_void, Revoke>(find(
                    c"sqlite_cladefs_hold",
                )?),
                release: std::mem::transmute::<*mut libc::c_void, Revoke>(find(
                    c"sqlite_cladefs_release",
                )?),
            }
        };
        let daemon = match &setup.daemon {
            CellsDaemon::Host { vm_socket } => Daemon::Host {
                vm_socket: c_string("vmSocket", vm_socket.as_os_str().as_encoded_bytes())?,
            },
            CellsDaemon::Embedded { config } => {
                boot(&find, config)?;
                // SAFETY: each symbol is the function include/sqlite_cladefs.h declares for it.
                unsafe {
                    Daemon::Embedded {
                        grant: std::mem::transmute::<*mut libc::c_void, GrantEmbedded>(find(
                            c"sqlite_cladefs_grant_embedded",
                        )?),
                        durable: std::mem::transmute::<*mut libc::c_void, Durable>(find(
                            c"sqlite_cladefs_durable",
                        )?),
                    }
                }
            }
        };
        let wal = if setup.wal { WAL } else { 0 };
        Ok(Self {
            functions,
            daemon,
            control_socket: c_string(
                "controlSocket",
                setup.control_socket.as_os_str().as_encoded_bytes(),
            )?,
            tenant: setup.tenant,
            capacity: setup.capacity,
            take_flags: wal,
            take_over_lost_wal: setup.take_over_lost_wal,
            release_wait: setup.release_wait,
            make_flags: wal,
        })
    }

    /// Returns once the commits so far of the database open as `name` are durable, if the cells
    /// are the embedded daemon's, whose commits are ordered as made and durable once it says
    /// (`sqlite_cladefs_durable`): waits of many objects' commits end together, at one sync of the
    /// host's WAL. A database not open, or made durable as it commits, has nothing to wait for.
    pub(crate) async fn durable(&self, name: &str) -> Result<()> {
        let Daemon::Embedded { durable, .. } = &self.daemon else {
            return Ok(());
        };
        let id = c_string("a name", name)?;
        let (done, answer) = futures::channel::oneshot::channel::<c_int>();
        let done = Box::into_raw(Box::new(done));
        // SAFETY: a C string, and a callback taking the box made for it, once, unless the call
        // refuses at once, which calls it never.
        match unsafe { durable(id.as_ptr(), durable_done, done.cast()) } {
            0 => {}
            refused => {
                // SAFETY: never handed on: the call refused, calling no callback.
                drop(unsafe { Box::from_raw(done) });
                return match refused {
                    libc::ENOENT | libc::EOPNOTSUPP => Ok(()),
                    errno => Err(failed(&format!("making {name}'s commits durable"), errno)),
                };
            }
        }
        match answer.await {
            Ok(0) => Ok(()),
            Ok(errno) => Err(failed(&format!("making {name}'s commits durable"), errno)),
            Err(_) => Err(Error::Replica(format!(
                "{name}: the daemon dropped a wait of its commits"
            ))),
        }
    }

    /// Grants `cell` to the VFS: the name its database opens by.
    pub(crate) fn grant(&self, cell: &str) -> Result<String> {
        let id = c_string("a cell", cell)?;
        let mut name = [0 as c_char; NAME_BYTES];
        // SAFETY: C strings, and room of `name.len()` bytes.
        let errno = unsafe {
            match &self.daemon {
                Daemon::Host { vm_socket } => (self.functions.grant)(
                    vm_socket.as_ptr(),
                    id.as_ptr(),
                    name.as_mut_ptr(),
                    name.len(),
                ),
                // Its commits made durable by `durable`, many cells' at once (`Cells::settle`).
                Daemon::Embedded { grant, .. } => {
                    grant(id.as_ptr(), DEFERRED, name.as_mut_ptr(), name.len())
                }
            }
        };
        match errno {
            0 => written(&name),
            errno => Err(failed(&format!("granting cell {cell}"), errno)),
        }
    }

    /// Takes back a name `grant` gave. A name it never gave is no name to take back.
    pub(crate) fn revoke(&self, name: &str) {
        let Ok(name) = c_string("a name", name) else {
            return;
        };
        // SAFETY: a C string.
        let errno = unsafe { (self.functions.revoke)(name.as_ptr()) };
        if errno != 0 && errno != libc::ENOENT {
            tracing::warn!(
                "cluster cells: revoking a name: {}",
                std::io::Error::from_raw_os_error(errno)
            );
        }
    }

    /// Holds the cell granted as `name` open, as a connection does, so that the databases
    /// workerd opens on it, on its loop, find it open. Blocks while the cell opens. Or the errno
    /// it was refused with: `ESTALE` for this host's copy left behind by another writer's commits
    /// past its own, which is dropped and the cell taken again.
    pub(crate) fn hold(&self, name: &str) -> std::result::Result<(), c_int> {
        let held = CString::new(name).map_err(|_| libc::EINVAL)?;
        // SAFETY: a C string.
        match unsafe { (self.functions.hold)(held.as_ptr()) } {
            0 => Ok(()),
            errno => Err(errno),
        }
    }

    /// Lets go of a hold `hold` took. One never taken is none to let go of.
    pub(crate) fn release(&self, name: &str) {
        let Ok(held) = c_string("a name", name) else {
            return;
        };
        // SAFETY: a C string.
        let errno = unsafe { (self.functions.release)(held.as_ptr()) };
        if errno != 0 && errno != libc::ENOENT {
            tracing::warn!(
                "cluster cells: letting go of a cell held open: {}",
                std::io::Error::from_raw_os_error(errno)
            );
        }
    }

    /// Makes a new cell: its ID.
    pub(crate) fn create(&self) -> Result<String> {
        let mut cell = [0 as c_char; CELL_BYTES];
        // SAFETY: a C string, and room of `cell.len()` bytes.
        let errno = unsafe {
            (self.functions.create)(
                self.control_socket.as_ptr(),
                self.tenant,
                self.capacity,
                self.make_flags,
                cell.as_mut_ptr(),
                cell.len(),
            )
        };
        match errno {
            0 => written(&cell),
            errno => Err(failed("making a cell", errno)),
        }
    }

    /// Takes `cell` onto this host at the placement `token`, fencing its writer elsewhere, and,
    /// with `drop_wal`, dropping the commits only another host's WAL holds: or the errno it was
    /// refused with, `EBUSY` while the cell's head names another host's WAL.
    pub(crate) fn take(
        &self,
        cell: &str,
        token: Epoch,
        drop_wal: bool,
    ) -> std::result::Result<(), c_int> {
        let id = CString::new(cell).map_err(|_| libc::EINVAL)?;
        let flags = self.take_flags | if drop_wal { DROP_WAL } else { 0 };
        // SAFETY: C strings.
        let errno = unsafe {
            (self.functions.take)(
                self.control_socket.as_ptr(),
                id.as_ptr(),
                token,
                self.capacity,
                flags,
            )
        };
        match errno {
            0 => Ok(()),
            errno => Err(errno),
        }
    }

    /// Forks the live `cell` as it is now, placed at `token`: the fork's ID.
    pub(crate) fn fork(&self, cell: &str, token: Epoch) -> Result<String> {
        let id = c_string("a cell", cell)?;
        let mut fork = [0 as c_char; CELL_BYTES];
        // SAFETY: C strings, and room of `fork.len()` bytes.
        let errno = unsafe {
            (self.functions.fork)(
                self.control_socket.as_ptr(),
                id.as_ptr(),
                token,
                self.make_flags,
                fork.as_mut_ptr(),
                fork.len(),
            )
        };
        match errno {
            0 => written(&fork),
            errno => Err(failed(&format!("forking cell {cell}"), errno)),
        }
    }

    /// One of the calls of a cell alone.
    fn of_cell(&self, what: &str, call: OfCell, cell: &str) -> Result<()> {
        let id = c_string("a cell", cell)?;
        // SAFETY: C strings.
        match unsafe { call(self.control_socket.as_ptr(), id.as_ptr()) } {
            0 => Ok(()),
            errno => Err(failed(&format!("{what} cell {cell}"), errno)),
        }
    }

    pub(crate) fn sync(&self, cell: &str) -> Result<()> {
        self.of_cell("syncing", self.functions.sync, cell)
    }

    /// Drops this host's copy of `cell`. A host with no copy (`ENOENT`) has none to drop.
    pub(crate) fn drop_copy(&self, cell: &str) -> Result<()> {
        let id = c_string("a cell", cell)?;
        // SAFETY: C strings.
        match unsafe { (self.functions.drop)(self.control_socket.as_ptr(), id.as_ptr()) } {
            0 | libc::ENOENT => Ok(()),
            errno => Err(failed(&format!("dropping cell {cell}"), errno)),
        }
    }

    pub(crate) fn delete(&self, cell: &str) -> Result<()> {
        self.of_cell("deleting", self.functions.delete, cell)
    }
}
