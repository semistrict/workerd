// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! Durable Objects whose databases are cladefs SQLite cells (`ClusterConfig.cells`): each lane of
//! an object, its root's database and each facet's, is a cell of the host's cladefs daemon, which
//! holds what the object committed and uploads it to the daemon's own bucket. The cluster's bucket
//! names each lane's cell, `do/<namespace>/<actor>/cells/<lane>`, written once, by the leader that
//! made the cell.
//!
//! In place of the log store's capture, upload, compaction and restore:
//!
//! - A commit is acknowledged once SQLite's commit returns: the daemon has it then, in the host's
//!   WAL with `ClusterCells.wal`.
//! - A takeover takes every cell of the object onto this host at the leadership epoch, the cells'
//!   placement token, which fences the old leader's writes; then opens the epoch.
//! - A handoff syncs each cell to the daemon's bucket before the leadership is released; the next
//!   leader takes the cells at the next epoch.
//! - A copy of a cell kept on a host that was not the cell's last writer is behind: it is dropped
//!   before the host takes the cell back.
//!
//! The daemon is reached through cladefs's SQLite extension, `libsqlite_cladefs_ext.so`, which
//! workerd's SQLite loaded (registering the VFS `cladefs`): its C functions grant a cell to the VFS
//! by a name only workerd knows, and make, take, fork, sync, drop and delete cells. Each blocks, on a
//! runtime of its own, so it runs on the blocking pool, or, where workerd's API is synchronous
//! (facets' clones and deletions), on a thread of its own while the loop waits, as the file copies
//! it replaces did.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_int;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

use futures::future::LocalBoxFuture;

use crate::Bucket;
use crate::Epoch;
use crate::Error;
use crate::Guard;
use crate::Leadership;
use crate::Result;
use crate::leader::blocking;
use crate::leadership::Led;
use crate::log::DB;

/// Spawns a task on the server's loop, to run until it ends or the server does.
pub type Spawn = Rc<dyn Fn(LocalBoxFuture<'static, ()>)>;

/// Where an instance's cells are: its host's daemon, and the extension that reaches it.
#[derive(Clone)]
pub struct CellsSetup {
    /// `libsqlite_cladefs_ext.so`, which workerd's SQLite loaded.
    pub extension: PathBuf,
    /// The daemon's VM socket of the cells' tenant.
    pub vm_socket: PathBuf,
    /// The daemon's control socket.
    pub control_socket: PathBuf,
    pub tenant: u64,
    /// The most bytes a cell holds.
    pub capacity: u64,
    /// Commits wait for the host's WAL.
    pub wal: bool,
    /// A takeover drops commits only a dead host's WAL holds (`ClusterCells.takeOverLostWal`).
    pub take_over_lost_wal: bool,
    /// Where the records of facets made and deleted from workerd's synchronous paths are written.
    pub spawn: Spawn,
}

/// `SQLITE_CLADEFS_NAME_BYTES`, `SQLITE_CLADEFS_CELL_BYTES`, `SQLITE_CLADEFS_WAL` and
/// `SQLITE_CLADEFS_DROP_WAL` (cladefs's `include/sqlite_cladefs.h`).
const NAME_BYTES: usize = 27;
const CELL_BYTES: usize = 28;
const WAL: u32 = 1;
const DROP_WAL: u32 = 2;

type Grant = unsafe extern "C" fn(*const c_char, *const c_char, *mut c_char, usize) -> c_int;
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
}

/// The extension, its functions found in the library workerd's SQLite loaded, and the daemon's
/// sockets as C strings. Plain data, so it goes to the blocking pool by value.
#[derive(Clone)]
struct Extension {
    functions: Functions,
    vm_socket: CString,
    control_socket: CString,
    tenant: u64,
    capacity: u64,
    /// The flags of a take: `WAL`, `DROP_WAL`.
    take_flags: u32,
    /// The flags of a cell made or forked: `WAL`.
    make_flags: u32,
}

/// `text` as a C string: one with a NUL in it names nothing workerd could reach.
fn c_string(what: &str, text: impl Into<Vec<u8>>) -> Result<CString> {
    CString::new(text).map_err(|_| Error::Config(format!("cluster cells: {what} holds a NUL")))
}

/// What a call that failed with `errno` says.
fn failed(what: &str, errno: c_int) -> Error {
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

impl Extension {
    /// The functions of the extension at `setup.extension`, which workerd's SQLite must have
    /// loaded already (`RTLD_NOLOAD`): the VFS its databases open on is registered by that load.
    fn find(setup: &CellsSetup) -> Result<Self> {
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
            }
        };
        let wal = if setup.wal { WAL } else { 0 };
        let drop_wal = if setup.take_over_lost_wal {
            DROP_WAL
        } else {
            0
        };
        Ok(Self {
            functions,
            vm_socket: c_string("vmSocket", setup.vm_socket.as_os_str().as_encoded_bytes())?,
            control_socket: c_string(
                "controlSocket",
                setup.control_socket.as_os_str().as_encoded_bytes(),
            )?,
            tenant: setup.tenant,
            capacity: setup.capacity,
            take_flags: wal | drop_wal,
            make_flags: wal,
        })
    }

    /// Grants `cell` to the VFS: the name its database opens by.
    fn grant(&self, cell: &str) -> Result<String> {
        let id = c_string("a cell", cell)?;
        let mut name = [0 as c_char; NAME_BYTES];
        // SAFETY: C strings, and room of `name.len()` bytes.
        let errno = unsafe {
            (self.functions.grant)(
                self.vm_socket.as_ptr(),
                id.as_ptr(),
                name.as_mut_ptr(),
                name.len(),
            )
        };
        match errno {
            0 => written(&name),
            errno => Err(failed(&format!("granting cell {cell}"), errno)),
        }
    }

    /// Takes back a name `grant` gave. A name it never gave is no name to take back.
    fn revoke(&self, name: &str) {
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

    /// Makes a new cell: its ID.
    fn create(&self) -> Result<String> {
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

    /// Takes `cell` onto this host at the placement `token`, fencing its writer elsewhere.
    fn take(&self, cell: &str, token: Epoch) -> Result<()> {
        let id = c_string("a cell", cell)?;
        // SAFETY: C strings.
        let errno = unsafe {
            (self.functions.take)(
                self.control_socket.as_ptr(),
                id.as_ptr(),
                token,
                self.capacity,
                self.take_flags,
            )
        };
        match errno {
            0 => Ok(()),
            errno => Err(failed(&format!("taking cell {cell} at {token}"), errno)),
        }
    }

    /// Forks the live `cell` as it is now, placed at `token`: the fork's ID.
    fn fork(&self, cell: &str, token: Epoch) -> Result<String> {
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

    fn sync(&self, cell: &str) -> Result<()> {
        self.of_cell("syncing", self.functions.sync, cell)
    }

    /// Drops this host's copy of `cell`. A host with no copy has none to drop.
    fn drop_copy(&self, cell: &str) -> Result<()> {
        match self.of_cell("dropping", self.functions.drop, cell) {
            Err(Error::Replica(_)) if !self.has_copy(cell) => Ok(()),
            dropped => dropped,
        }
    }

    /// Whether the daemon keeps a copy of `cell` here: a sync of one it has none of says so.
    fn has_copy(&self, cell: &str) -> bool {
        let Ok(id) = c_string("a cell", cell) else {
            return false;
        };
        // SAFETY: C strings.
        let errno = unsafe { (self.functions.sync)(self.control_socket.as_ptr(), id.as_ptr()) };
        errno != libc::ENOENT
    }

    fn delete(&self, cell: &str) -> Result<()> {
        self.of_cell("deleting", self.functions.delete, cell)
    }
}

/// Runs `f`, a blocking call of the extension, on a thread of its own while the caller waits: for
/// workerd's synchronous paths, which run on the loop thread, where the extension's runtime can't
/// start inside workerd's.
fn waiting<T: Send>(f: impl FnOnce() -> Result<T> + Send) -> Result<T> {
    std::thread::scope(|scope| {
        scope
            .spawn(f)
            .join()
            .map_err(|_| Error::Replica("a call of the cladefs extension panicked".into()))?
    })
}

/// A lane of an object opened here: its cell, the name its database opens by, and the name of the
/// file workerd says that database is (`database_reset`), once opened.
#[derive(Clone, Debug)]
struct Lane {
    cell: String,
    name: Option<String>,
    file: Option<String>,
}

/// The last component of `path`, a database's file as workerd names it.
fn file_name(path: &str) -> &str {
    path.rsplit(['/', '\\']).next().unwrap_or(path)
}

/// An object this node leads: the epoch, its lanes' cells, and their names.
#[derive(Clone, Debug)]
struct Object {
    epoch: Epoch,
    lanes: BTreeMap<String, Lane>,
}

pub struct Cells {
    bucket: Bucket,
    extension: Extension,
    objects: RefCell<HashMap<String, Object>>,
    /// New objects' first epochs, opened at the claim, until their databases open.
    opened: RefCell<HashMap<String, Epoch>>,
    /// Objects workerd closed, until their eviction.
    retiring: RefCell<HashMap<String, Object>>,
    /// Objects evicted here at an epoch: this host's copies of their cells are current.
    dormant: RefCell<HashMap<String, Object>>,
    /// An object's operations on its lanes, one at a time: a facet made and one deleted under the
    /// same name never cross.
    turns: RefCell<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    spawn: Spawn,
}

fn object_key(ns: &str, actor: &str) -> String {
    format!("{ns}/{actor}")
}

impl Cells {
    /// Over the cluster's `bucket`, reaching the daemon `setup` names through the extension
    /// workerd's SQLite loaded.
    pub fn new(bucket: Bucket, setup: &CellsSetup) -> Result<Self> {
        Ok(Self {
            bucket,
            extension: Extension::find(setup)?,
            objects: RefCell::default(),
            opened: RefCell::default(),
            retiring: RefCell::default(),
            dormant: RefCell::default(),
            turns: RefCell::default(),
            spawn: Rc::clone(&setup.spawn),
        })
    }

    /// Where the cluster's bucket names `ns/actor`'s lanes' cells.
    fn lanes_key(&self, ns: &str, actor: &str) -> String {
        format!("{}cells/", crate::object_prefix(ns, actor))
    }

    fn turn(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(self.turns.borrow_mut().entry(key.to_owned()).or_default())
    }

    /// Runs `work` on the server's loop in `key`'s turn, which it takes now if it is free, so that
    /// whatever takes the turn after this call waits for `work`.
    fn in_turn(&self, key: &str, work: impl Future<Output = ()> + 'static) {
        let turn = self.turn(key);
        let held = Arc::clone(&turn).try_lock_owned();
        (self.spawn)(Box::pin(async move {
            let _turn = match held {
                Ok(held) => held,
                Err(_) => turn.lock_owned().await,
            };
            work.await;
        }));
    }

    /// The cells the bucket names for `ns/actor`'s lanes, by lane.
    async fn recorded(&self, ns: &str, actor: &str) -> Result<BTreeMap<String, String>> {
        let prefix = self.lanes_key(ns, actor);
        let mut lanes = BTreeMap::new();
        for entry in self.bucket.list(&prefix).await? {
            let Some(lane) = entry.key.strip_prefix(&prefix) else {
                continue;
            };
            let Some((body, _)) = self.bucket.get(&entry.key).await? else {
                // Deleted since the listing: a lane gone.
                continue;
            };
            let cell = String::from_utf8(body)
                .map_err(|_| Error::Replica(format!("{}: no cell", entry.key)))?;
            lanes.insert(lane.to_owned(), cell);
        }
        Ok(lanes)
    }

    /// The cell of a lane the bucket names none for, made here and named, once: if another made one
    /// first, its, and this one deleted.
    async fn make_lane(&self, ns: &str, actor: &str, lane: &str, epoch: Epoch) -> Result<String> {
        let extension = self.extension.clone();
        let made = blocking(move || extension.create()).await?;
        let key = format!("{}{lane}", self.lanes_key(ns, actor));
        if self
            .bucket
            .put_if(&key, made.clone().into_bytes(), Guard::Absent)
            .await?
            .is_some()
        {
            return Ok(made);
        }
        let extension = self.extension.clone();
        let ours = made.clone();
        blocking(move || extension.delete(&ours)).await?;
        let Some((body, _)) = self.bucket.get(&key).await? else {
            return Err(Error::Replica(format!(
                "{key}: refused as written, then gone"
            )));
        };
        let theirs =
            String::from_utf8(body).map_err(|_| Error::Replica(format!("{key}: no cell")))?;
        let extension = self.extension.clone();
        let taking = theirs.clone();
        blocking(move || extension.take(&taking, epoch)).await?;
        Ok(theirs)
    }

    /// Take the object over at `led.epoch`: its cells, every lane's, onto this host at the epoch,
    /// fencing the old leader, then the epoch opened. Its root's database's cell is granted, ready
    /// for workerd to open.
    pub async fn take_over(
        &self,
        leadership: &Leadership,
        ns: &str,
        actor: &str,
        led: &Led,
        file: &str,
    ) -> Result<()> {
        let key = object_key(ns, actor);
        let turn = self.turn(&key);
        let _turn = turn.lock().await;
        if self.objects.borrow().contains_key(&key) {
            return Ok(());
        }
        let fresh = self.opened.borrow().get(&key) == Some(&led.epoch);
        let dormant = self.dormant.borrow_mut().remove(&key);
        // Woken where it was evicted, leader.json unchanged: its cells are placed here at the
        // epoch, and this host's copies are current.
        if led.recover.is_none() {
            let Some(mut object) = dormant.filter(|o| o.epoch == led.epoch) else {
                return Err(Error::Replica(format!("{key}: not open here, nor dormant")));
            };
            self.grant_root(&mut object, file).await?;
            self.objects.borrow_mut().insert(key, object);
            return Ok(());
        }
        // This host's copies are its own last writes if it evicted the epoch the takeover
        // recovers; any other copy here is behind another host's and is dropped.
        let current = dormant
            .as_ref()
            .is_some_and(|o| Some(o.epoch) == led.recover);
        let recorded = self.recorded(ns, actor).await?;
        let mut lanes = BTreeMap::new();
        for (lane, cell) in recorded {
            let extension = self.extension.clone();
            let (taking, epoch) = (cell.clone(), led.epoch);
            blocking(move || {
                if !current {
                    extension.drop_copy(&taking)?;
                }
                extension.take(&taking, epoch)
            })
            .await?;
            lanes.insert(
                lane,
                Lane {
                    cell,
                    name: None,
                    file: None,
                },
            );
        }
        if !lanes.contains_key(DB) {
            let cell = self.make_lane(ns, actor, DB, led.epoch).await?;
            lanes.insert(
                DB.to_owned(),
                Lane {
                    cell,
                    name: None,
                    file: None,
                },
            );
        }
        let mut object = Object {
            epoch: led.epoch,
            lanes,
        };
        // A new object opened its epoch at its claim; any other opens it now, its cells fenced.
        if fresh {
            self.opened.borrow_mut().remove(&key);
        } else if !leadership.open(ns, actor, led.epoch).await? {
            return Err(Error::Replica(format!(
                "{key}: epoch {} was superseded before it opened",
                led.epoch
            )));
        }
        tracing::info!(
            "cluster: {key} epoch {} open on {} cells",
            led.epoch,
            object.lanes.len()
        );
        self.grant_root(&mut object, file).await?;
        self.objects.borrow_mut().insert(key, object);
        Ok(())
    }

    /// Grants the root's database's cell, unless granted already; workerd names its file `file`.
    async fn grant_root(&self, object: &mut Object, file: &str) -> Result<()> {
        let Some(lane) = object.lanes.get_mut(DB) else {
            return Err(Error::Replica(
                "an object without its database's cell".into(),
            ));
        };
        lane.file = Some(file_name(file).to_owned());
        if lane.name.is_none() {
            let extension = self.extension.clone();
            let cell = lane.cell.clone();
            lane.name = Some(blocking(move || extension.grant(&cell)).await?);
        }
        Ok(())
    }

    /// Open a new object's first epoch at its claim, as the log store does
    /// (`Leaders::open_fresh`): its cells are made as its lanes open.
    pub async fn open_fresh(
        &self,
        leadership: &Leadership,
        ns: &str,
        actor: &str,
        led: &Led,
    ) -> Result<bool> {
        if !leadership.open(ns, actor, led.epoch).await? {
            return Ok(false);
        }
        tracing::info!("cluster: {ns}/{actor} epoch {} opens new", led.epoch);
        self.opened
            .borrow_mut()
            .insert(object_key(ns, actor), led.epoch);
        Ok(true)
    }

    /// The name lane `lane` of an object open here opens by, its cell taken, made, and granted as
    /// needed: a facet's, as it starts, its database the file workerd names `file`.
    pub async fn open_lane(&self, ns: &str, actor: &str, lane: &str, file: &str) -> Result<String> {
        let key = object_key(ns, actor);
        let turn = self.turn(&key);
        let _turn = turn.lock().await;
        let (epoch, known) = {
            let objects = self.objects.borrow();
            let object = objects
                .get(&key)
                .ok_or_else(|| Error::Replica(format!("{key} is not open here")))?;
            (object.epoch, object.lanes.get(lane).cloned())
        };
        let cell = match known {
            Some(Lane {
                name: Some(name), ..
            }) => return Ok(name),
            Some(Lane {
                cell, name: None, ..
            }) => cell,
            None => self.make_lane(ns, actor, lane, epoch).await?,
        };
        let extension = self.extension.clone();
        let granting = cell.clone();
        let name = blocking(move || extension.grant(&granting)).await?;
        let mut objects = self.objects.borrow_mut();
        let object = objects
            .get_mut(&key)
            .filter(|o| o.epoch == epoch)
            .ok_or_else(|| Error::Replica(format!("{key} left this node as its lane opened")))?;
        let file = Some(file_name(file).to_owned());
        object.lanes.insert(
            lane.to_owned(),
            Lane {
                cell,
                name: Some(name.clone()),
                file,
            },
        );
        Ok(name)
    }

    /// The name the root's database of an object open here opens by.
    pub fn root_name(&self, ns: &str, actor: &str) -> Result<String> {
        let objects = self.objects.borrow();
        objects
            .get(&object_key(ns, actor))
            .and_then(|o| o.lanes.get(DB))
            .and_then(|lane| lane.name.clone())
            .ok_or_else(|| {
                Error::Replica(format!("{ns}/{actor}: its database is not granted here"))
            })
    }

    /// The lanes of an object's subtree `prefix` (a facet's, with its descendants'), their cells
    /// deleted and no longer named: a facet deleted. On the loop thread, waiting, as workerd's
    /// facet API is synchronous; its turn is free then, as the loop runs nothing else meanwhile.
    pub fn delete_lanes(&self, ns: &str, actor: &str, prefix: &str) -> Result<()> {
        let key = object_key(ns, actor);
        let gone = {
            let mut objects = self.objects.borrow_mut();
            let object = objects
                .get_mut(&key)
                .ok_or_else(|| Error::Replica(format!("{key} is not open here")))?;
            let gone: Vec<(String, Lane)> = object
                .lanes
                .iter()
                .filter(|(lane, _)| lane.starts_with(prefix))
                .map(|(lane, cell)| (lane.clone(), cell.clone()))
                .collect();
            object.lanes.retain(|lane, _| !lane.starts_with(prefix));
            gone
        };
        self.delete_cells(ns, actor, gone);
        Ok(())
    }

    /// Deletes `lanes`' cells, their names taken back, and the bucket's records of them: the
    /// records first, so that no record ever names a cell gone, then the cells, in the object's
    /// turn. A cell whose deletion fails is left to the daemon's bucket, named by nothing.
    fn delete_cells(&self, ns: &str, actor: &str, lanes: Vec<(String, Lane)>) {
        if lanes.is_empty() {
            return;
        }
        let key = object_key(ns, actor);
        let records = self.lanes_key(ns, actor);
        let extension = self.extension.clone();
        let bucket = self.bucket.clone();
        let object = key.clone();
        self.in_turn(&key, async move {
            for (lane, Lane { cell, name, .. }) in lanes {
                if let Some(name) = &name {
                    extension.revoke(name);
                }
                if let Err(e) = bucket.delete(&format!("{records}{lane}")).await {
                    tracing::error!("cluster: {object}: unnaming the cell of lane {lane}: {e}");
                    continue;
                }
                let extension = extension.clone();
                if let Err(e) = blocking(move || extension.delete(&cell)).await {
                    tracing::warn!("cluster: {object}: deleting the cell of lane {lane}: {e}");
                }
            }
        });
    }

    /// The lanes of an object's subtree `dst` replaced by forks of `src`'s, as they are now: a facet
    /// cloned. On the loop thread, waiting, so no commit comes between the forks of one tree.
    pub fn clone_lanes(&self, ns: &str, actor: &str, src: &str, dst: &str) -> Result<()> {
        self.delete_lanes(ns, actor, dst)?;
        let key = object_key(ns, actor);
        let (epoch, sources) = {
            let objects = self.objects.borrow();
            let object = objects
                .get(&key)
                .ok_or_else(|| Error::Replica(format!("{key} is not open here")))?;
            let sources: Vec<(String, String)> = object
                .lanes
                .iter()
                .filter_map(|(lane, l)| {
                    let rest = lane.strip_prefix(src)?;
                    Some((format!("{dst}{rest}"), l.cell.clone()))
                })
                .collect();
            (object.epoch, sources)
        };
        let extension = self.extension.clone();
        let forks = waiting(move || {
            let mut forks = Vec::new();
            for (lane, cell) in sources {
                forks.push((lane, extension.fork(&cell, epoch)?));
            }
            Ok(forks)
        })?;
        let records = self.lanes_key(ns, actor);
        let bucket = self.bucket.clone();
        let named = forks.clone();
        let object = key.clone();
        self.in_turn(&key, async move {
            for (lane, fork) in named {
                let record = format!("{records}{lane}");
                match bucket
                    .put_if(&record, fork.into_bytes(), Guard::Absent)
                    .await
                {
                    Ok(Some(_)) => {}
                    Ok(None) => tracing::error!("cluster: {object}: {record} named another cell"),
                    Err(e) => tracing::error!("cluster: {object}: naming {record}: {e}"),
                }
            }
        });
        let mut objects = self.objects.borrow_mut();
        if let Some(object) = objects.get_mut(&key).filter(|o| o.epoch == epoch) {
            for (lane, cell) in forks {
                object.lanes.insert(
                    lane,
                    Lane {
                        cell,
                        name: None,
                        file: None,
                    },
                );
            }
        }
        Ok(())
    }

    /// The database workerd names `file` of an object was reset (`deleteAll()`): its lane's
    /// descendants' lanes go with it.
    pub fn database_reset(&self, ns: &str, actor: &str, file: &str) -> Result<()> {
        let key = object_key(ns, actor);
        let gone = {
            let mut objects = self.objects.borrow_mut();
            let Some(object) = objects.get_mut(&key) else {
                return Ok(());
            };
            let file = file_name(file);
            let Some(lane) = object
                .lanes
                .iter()
                .find(|(_, l)| l.file.as_deref() == Some(file))
                .map(|(lane, _)| lane.clone())
            else {
                return Ok(());
            };
            let lane = lane.as_str();
            let Some(prefix) = lane.strip_suffix(DB) else {
                return Ok(());
            };
            let gone: Vec<(String, Lane)> = object
                .lanes
                .iter()
                .filter(|(l, _)| l.starts_with(prefix) && l.as_str() != lane)
                .map(|(l, c)| (l.clone(), c.clone()))
                .collect();
            object
                .lanes
                .retain(|l, _| !(l.starts_with(prefix) && l.as_str() != lane));
            gone
        };
        self.delete_cells(ns, actor, gone);
        Ok(())
    }

    /// Whether an object is open here, or opened by its claim.
    pub fn holds(&self, ns: &str, actor: &str) -> bool {
        let key = object_key(ns, actor);
        self.objects.borrow().contains_key(&key) || self.opened.borrow().contains_key(&key)
    }

    /// Whether an object is open here, opened by its claim, or syncing its eviction.
    pub fn busy(&self, ns: &str, actor: &str) -> bool {
        self.holds(ns, actor) || self.retiring.borrow().contains_key(&object_key(ns, actor))
    }

    /// Stop serving an object workerd closed, keeping it for its eviction.
    pub fn retire(&self, ns: &str, actor: &str) {
        let key = object_key(ns, actor);
        self.opened.borrow_mut().remove(&key);
        if let Some(object) = self.objects.borrow_mut().remove(&key) {
            self.retiring.borrow_mut().insert(key, object);
        }
    }

    /// Keep an object workerd evicted: its names taken back, its cells synced to the daemon's
    /// bucket, so that the next leader, here or elsewhere, finds what it committed; this host's
    /// copies remembered as current.
    pub async fn evict(&self, ns: &str, actor: &str, epoch: Epoch) {
        let key = object_key(ns, actor);
        let Some(mut object) = self.retiring.borrow_mut().remove(&key) else {
            return;
        };
        let extension = self.extension.clone();
        let lanes = std::mem::take(&mut object.lanes);
        let synced = blocking(move || {
            let mut kept = BTreeMap::new();
            for (lane, Lane { cell, name, .. }) in lanes {
                if let Some(name) = name {
                    extension.revoke(&name);
                }
                extension.sync(&cell)?;
                kept.insert(
                    lane,
                    Lane {
                        cell,
                        name: None,
                        file: None,
                    },
                );
            }
            Ok(kept)
        })
        .await;
        match synced {
            Ok(lanes) if object.epoch == epoch => {
                object.lanes = lanes;
                self.dormant.borrow_mut().insert(key, object);
            }
            Ok(_) => {}
            // Not dormant: the next takeover here drops this host's copies and takes the cells
            // from the daemon's bucket, which the daemon keeps uploading to.
            Err(e) => tracing::warn!("cluster: {key}: syncing its cells at eviction: {e}"),
        }
    }

    /// The epoch this node evicted an object at, its cells synced.
    pub fn dormant(&self, ns: &str, actor: &str) -> Option<Epoch> {
        self.dormant
            .borrow()
            .get(&object_key(ns, actor))
            .map(|o| o.epoch)
    }

    /// Forget an object this node handed off: its copies of the object's cells dropped, as the
    /// next leader writes them elsewhere.
    pub async fn forget(&self, ns: &str, actor: &str) {
        let key = object_key(ns, actor);
        let Some(object) = self.dormant.borrow_mut().remove(&key) else {
            return;
        };
        let extension = self.extension.clone();
        let dropped = blocking(move || {
            for lane in object.lanes.values() {
                extension.drop_copy(&lane.cell)?;
            }
            Ok(())
        })
        .await;
        // A copy left behind is dropped by the next takeover here, as one behind; it costs this
        // host's disk alone meanwhile.
        if let Err(e) = dropped {
            tracing::warn!("cluster: {key}: dropping its cells' copies after handoff: {e}");
        }
    }

    /// Forget an object that left this node.
    pub fn close(&self, ns: &str, actor: &str) {
        let key = object_key(ns, actor);
        if let Some(object) = self.objects.borrow_mut().remove(&key) {
            for name in object.lanes.values().filter_map(|l| l.name.as_ref()) {
                self.extension.revoke(name);
            }
        }
        self.opened.borrow_mut().remove(&key);
    }
}
