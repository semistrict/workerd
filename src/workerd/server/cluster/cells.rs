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
//! - A copy of a cell a host kept while another wrote it needs no dropping: a cell opens as the
//!   bucket holds it, the host's own commits after; one whose own commits another writer moved past
//!   refuses to open (`ESTALE`), and is dropped and taken again then (`hold_cell`).
//! - An object's cells are held open while it is open or dormant here, so that workerd, which opens
//!   databases on its loop, never waits there for the daemon (`Extension::hold`).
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
use crate::cladefs::Extension;
use crate::cladefs::failed;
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
    /// The daemon the cells are of.
    pub daemon: CellsDaemon,
    /// The daemon's control socket.
    pub control_socket: PathBuf,
    pub tenant: u64,
    /// The most bytes a cell holds.
    pub capacity: u64,
    /// Commits wait for the host's WAL.
    pub wal: bool,
    /// A takeover drops commits only a dead host's WAL holds (`ClusterCells.takeOverLostWal`).
    pub take_over_lost_wal: bool,
    /// How long a takeover waits for the last leader's host to let a cell go before it takes that
    /// host's WAL for lost (`ClusterCells.takeOverWaitMs`).
    pub release_wait: std::time::Duration,
    /// Where the records of facets made and deleted from workerd's synchronous paths are written.
    pub spawn: Spawn,
}

/// The daemon an instance's cells are of.
#[derive(Clone)]
pub enum CellsDaemon {
    /// A cladefsd of the host's, its VM socket of the cells' tenant (`ClusterCells.vmSocket`).
    Host { vm_socket: PathBuf },
    /// One workerd embeds, booted from this configuration (`ClusterCells.daemonConfig`).
    Embedded { config: PathBuf },
}

/// Dormant objects this node keeps their cells held open for, to resume at once.
const DORMANT_MAX: usize = 1024;

/// Tests may lower the dormant cap through this environment variable to exercise eviction past it
/// without starting over a thousand objects.
const DORMANT_MAX_ENV: &str = "WORKERD_CLUSTER_CELLS_DORMANT_MAX";

fn dormant_max() -> usize {
    std::env::var(DORMANT_MAX_ENV)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DORMANT_MAX)
}

/// Takes `cell` onto this host at `epoch`, waiting out its last host's release of it: a cell whose
/// commits wait for the host's WAL names that WAL in its head until its host closes it, after its
/// last connection, and another host's take is refused meanwhile (`EBUSY`). Past the extension's
/// `release_wait`, that host's WAL is taken for lost, its commits only it held dropped, if the
/// cluster allows (`takeOverLostWal`). Blocks: on the blocking pool.
fn take_cell(extension: &Extension, cell: &str, epoch: Epoch) -> Result<()> {
    let what = || format!("taking cell {cell} at {epoch}");
    let deadline = std::time::Instant::now() + extension.release_wait;
    let mut pause = std::time::Duration::from_millis(20);
    loop {
        match extension.take(cell, epoch, false) {
            Ok(()) => return Ok(()),
            Err(libc::EBUSY) if std::time::Instant::now() < deadline => {
                std::thread::sleep(pause);
                pause = (pause * 2).min(std::time::Duration::from_millis(500));
            }
            Err(libc::EBUSY) if extension.take_over_lost_wal => {
                tracing::warn!(
                    "cluster: cell {cell}: its last host held it past {:?}: dropping the commits \
                     only its WAL holds (takeOverLostWal)",
                    extension.release_wait
                );
                return extension
                    .take(cell, epoch, true)
                    .map_err(|errno| failed(&what(), errno));
            }
            Err(errno) => return Err(failed(&what(), errno)),
        }
    }
}

/// Grants `cell` (unless `name` is its grant already) and holds it open, as workerd's databases on
/// it need it before they open on workerd's loop: its name. Holding opens the cell, which:
/// - refuses a copy here left behind by another writer's commits past its own (`ESTALE`): it is
///   dropped, and the cell taken again at `epoch`, as the bucket holds it;
/// - refuses while the cell's head names another host's WAL (`EBUSY`), as a copy here was placed
///   without a look at it (`sqlite_cladefs_take`): waited out as `take_cell` waits; past the wait,
///   with `takeOverLostWal`, the copy dropped and the cell taken dropping that WAL.
///
/// A name granted here and not held is taken back. Blocks: on the blocking pool.
fn hold_cell(
    extension: &Extension,
    cell: &str,
    name: Option<String>,
    epoch: Epoch,
) -> Result<String> {
    let fresh = name.is_none();
    let name = match name {
        Some(name) => name,
        None => extension.grant(cell)?,
    };
    let held = holding(extension, cell, &name, epoch);
    if held.is_err() && fresh {
        extension.revoke(&name);
    }
    held.map(|()| name)
}

fn holding(extension: &Extension, cell: &str, name: &str, epoch: Epoch) -> Result<()> {
    let what = || format!("holding cell {cell} open");
    let deadline = std::time::Instant::now() + extension.release_wait;
    let mut pause = std::time::Duration::from_millis(20);
    loop {
        match extension.hold(name) {
            Ok(()) => return Ok(()),
            Err(libc::ESTALE) => {
                tracing::warn!("cluster: cell {cell}: this host's copy is behind: dropped");
                extension.drop_copy(cell)?;
                take_cell(extension, cell, epoch)?;
            }
            Err(libc::EBUSY) if std::time::Instant::now() < deadline => {
                std::thread::sleep(pause);
                pause = (pause * 2).min(std::time::Duration::from_millis(500));
            }
            Err(libc::EBUSY) if extension.take_over_lost_wal => {
                tracing::warn!(
                    "cluster: cell {cell}: another host's WAL held it past {:?}: this host's copy \
                     dropped, the commits only that WAL holds dropped (takeOverLostWal)",
                    extension.release_wait
                );
                extension.drop_copy(cell)?;
                extension
                    .take(cell, epoch, true)
                    .map_err(|errno| failed(&format!("taking cell {cell} at {epoch}"), errno))?;
                return extension.hold(name).map_err(|errno| failed(&what(), errno));
            }
            Err(errno) => return Err(failed(&what(), errno)),
        }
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

/// A lane of an object here: its cell, the name its database opens by, and the name of the file
/// workerd says that database is (`database_reset`), once opened.
#[derive(Clone, Debug)]
struct Lane {
    cell: String,
    name: Option<String>,
    file: Option<String>,
    /// Whether its name holds the cell open (`Extension::hold`): while the object is open or
    /// dormant here, so that workerd's databases open on its loop without waiting for the cell.
    held: bool,
}

impl Lane {
    fn new(cell: String) -> Self {
        Self {
            cell,
            name: None,
            file: None,
            held: false,
        }
    }
}

/// The last component of `path`, a database's file as workerd names it.
fn file_name(path: &str) -> &str {
    path.rsplit(['/', '\\']).next().unwrap_or(path)
}

/// An object here: the epoch, its lanes' cells and their names, and when it was last closed here
/// (`serial`), which tells one closing's eviction from the next's and dormant objects' age.
#[derive(Clone, Debug)]
struct Object {
    epoch: Epoch,
    lanes: BTreeMap<String, Lane>,
    serial: u64,
    /// Whether its cells synced at its last eviction: the daemon's bucket holds what it committed.
    synced: bool,
}

/// Process-wide connection details. The coordinator already loaded the SQLite VFS and
/// booted the embedded daemon (if any). No SQLite connections or loop handles travel with it.
#[derive(Clone)]
pub(crate) struct SharedCells {
    extension: Extension,
    dormant_max: usize,
}

impl SharedCells {
    pub(crate) fn worker(&self, bucket: Bucket, spawn: Spawn, index: usize, count: usize) -> Cells {
        // The fixed worker pool assigns every root and its facets to the same loop. Divide
        // the node's dormant budget among these loops without a lock in the eviction path.
        let limit = self.dormant_max / count + usize::from(index < self.dormant_max % count);
        Cells::on_loop(bucket, self.extension.clone(), spawn, limit)
    }
}

/// Where an object is on this node. Every lane named in an object of `objects` or `dormant` (or
/// `retiring`) is held, and nothing else is: an object leaving the three lets go of its holds and
/// names (`Cells::let_go`).
pub struct Cells {
    bucket: Bucket,
    extension: Extension,
    /// Objects open here.
    objects: RefCell<HashMap<String, Object>>,
    /// New objects' first epochs, opened at the claim, until their databases open.
    opened: RefCell<HashMap<String, Epoch>>,
    /// Objects workerd closed, until their eviction syncs them.
    retiring: RefCell<HashMap<String, Object>>,
    /// Objects evicted here, their cells synced and still held: the next request here resumes them
    /// at once, at their epoch.
    dormant: RefCell<HashMap<String, Object>>,
    /// An object's operations on its lanes, one at a time: a facet made and one deleted under the
    /// same name never cross.
    turns: RefCell<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Objects whose facets' records failed to be written: their next commit fails (`settle`).
    unrecorded: Rc<RefCell<HashMap<String, Error>>>,
    serial: std::cell::Cell<u64>,
    dormant_max: usize,
    spawn: Spawn,
}

fn object_key(ns: &str, actor: &str) -> String {
    format!("{ns}/{actor}")
}

impl Cells {
    /// Over the cluster's `bucket`, reaching the daemon `setup` names through the extension
    /// workerd's SQLite loaded.
    pub fn new(bucket: Bucket, setup: &CellsSetup) -> Result<Self> {
        Ok(Self::on_loop(
            bucket,
            Extension::find(setup)?,
            Rc::clone(&setup.spawn),
            dormant_max(),
        ))
    }

    /// Only the loaded extension and the node's dormant budget cross thread boundaries.
    pub(crate) fn shared(&self) -> SharedCells {
        SharedCells {
            extension: self.extension.clone(),
            dormant_max: self.dormant_max,
        }
    }

    fn on_loop(bucket: Bucket, extension: Extension, spawn: Spawn, dormant_max: usize) -> Self {
        Self {
            bucket,
            extension,
            objects: RefCell::default(),
            opened: RefCell::default(),
            retiring: RefCell::default(),
            dormant: RefCell::default(),
            turns: RefCell::default(),
            unrecorded: Rc::default(),
            serial: std::cell::Cell::new(0),
            dormant_max,
            spawn,
        }
    }

    fn next_serial(&self) -> u64 {
        let serial = self.serial.get() + 1;
        self.serial.set(serial);
        serial
    }

    /// Where the cluster's bucket names `ns/actor`'s lanes' cells.
    fn lanes_key(&self, ns: &str, actor: &str) -> String {
        format!("{}/cells/", crate::object_prefix(ns, actor))
    }

    fn turn(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(self.turns.borrow_mut().entry(key.to_owned()).or_default())
    }

    /// Writes an object's facets' records on the server's loop in `key`'s turn, which it takes now
    /// if it is free, so that whatever takes the turn after this call waits for them; a failure
    /// fails the object's next commit (`settle`).
    fn in_turn(&self, key: &str, work: impl Future<Output = Result<()>> + 'static) {
        let turn = self.turn(key);
        let held = Arc::clone(&turn).try_lock_owned();
        let (unrecorded, key) = (Rc::clone(&self.unrecorded), key.to_owned());
        (self.spawn)(Box::pin(async move {
            let _turn = match held {
                Ok(held) => held,
                Err(_) => turn.lock_owned().await,
            };
            if let Err(e) = work.await {
                tracing::error!("cluster: {key}: writing its facets' records: {e}");
                unrecorded.borrow_mut().entry(key).or_insert(e);
            }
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
        blocking(move || take_cell(&extension, &taking, epoch)).await?;
        Ok(theirs)
    }

    /// Take the object over at `led.epoch`: its cells, every lane's, onto this host at the epoch,
    /// fencing the old leader, then the epoch opened. Its root's database's cell is held, ready
    /// for workerd to open. A takeover that fails leaves what this node kept of the object as it
    /// was, for the next to try again.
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
        // Open here already: at its epoch, nothing to do (as `Leaders::take_over`); claimed at a
        // new one, taken over from what is open here.
        let open = match led.recover {
            None if self.objects.borrow().contains_key(&key) => return Ok(()),
            None => None,
            Some(_) => self.objects.borrow_mut().remove(&key),
        };
        // Closed here, its eviction still syncing or done: this host wrote its cells last, at
        // that epoch. An eviction still to come finds the object gone and lets it be.
        let retiring = self.retiring.borrow_mut().remove(&key);
        let previous = open
            .or(retiring)
            .or_else(|| self.dormant.borrow_mut().remove(&key));
        let kept = previous.clone();
        match self
            .taking(leadership, ns, actor, led, file, previous)
            .await
        {
            Ok(object) => {
                self.objects.borrow_mut().insert(key, object);
                Ok(())
            }
            Err(e) => {
                if let Some(kept) = kept {
                    self.dormant.borrow_mut().insert(key, kept);
                }
                Err(e)
            }
        }
    }

    /// What `take_over` does, from what this node kept of the object (`previous`): the object open.
    async fn taking(
        &self,
        leadership: &Leadership,
        ns: &str,
        actor: &str,
        led: &Led,
        file: &str,
        previous: Option<Object>,
    ) -> Result<Object> {
        let key = object_key(ns, actor);
        let fresh = self.opened.borrow().get(&key) == Some(&led.epoch);
        // Woken where it was closed, leader.json unchanged: its cells are placed here at the
        // epoch, held, and this host's copies are current.
        if led.recover.is_none() {
            let Some(mut object) = previous.filter(|o| o.epoch == led.epoch) else {
                return Err(Error::Replica(format!("{key}: not open here, nor dormant")));
            };
            self.hold_root(&mut object, file).await?;
            tracing::info!(
                "cluster: {key} epoch {} resumes on {} cells",
                led.epoch,
                object.lanes.len()
            );
            return Ok(object);
        }
        // A new epoch. This host's copies need no dropping: a cell opens as the bucket holds it,
        // this host's commits after (`hold_cell` drops one another writer moved past). Their names
        // here go on, held as they were. Nothing of `previous` is let go before the epoch opens: a
        // takeover that fails leaves it to `take_over` to put back whole.
        let mut kept: BTreeMap<String, Lane> = previous.map(|o| o.lanes).unwrap_or_default();
        let mut lanes = BTreeMap::new();
        for (lane, cell) in self.recorded(ns, actor).await? {
            let extension = self.extension.clone();
            let (taking, epoch) = (cell.clone(), led.epoch);
            blocking(move || take_cell(&extension, &taking, epoch)).await?;
            let lane_state = match kept.remove(&lane) {
                Some(known) if known.cell == cell => Lane { cell, ..known },
                // The bucket names another cell for it now: this host's name was the old one's.
                Some(stale) => {
                    kept.insert(format!("{lane}#stale"), stale);
                    Lane::new(cell)
                }
                None => Lane::new(cell),
            };
            lanes.insert(lane, lane_state);
        }
        if !lanes.contains_key(DB) {
            let cell = self.make_lane(ns, actor, DB, led.epoch).await?;
            lanes.insert(DB.to_owned(), Lane::new(cell));
        }
        let mut object = Object {
            epoch: led.epoch,
            lanes,
            serial: 0,
            synced: false,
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
        self.hold_root(&mut object, file).await?;
        // Open: the names of lanes the bucket names no cell for any more go, and any record failure
        // of an earlier tenure here with them.
        self.let_go_lanes(kept.into_values().collect(), true).await;
        self.unrecorded.borrow_mut().remove(&key);
        Ok(object)
    }

    /// Holds the root's database's cell, unless held already; workerd names its file `file`.
    async fn hold_root(&self, object: &mut Object, file: &str) -> Result<()> {
        let epoch = object.epoch;
        let Some(lane) = object.lanes.get_mut(DB) else {
            return Err(Error::Replica(
                "an object without its database's cell".into(),
            ));
        };
        lane.file = Some(file_name(file).to_owned());
        if !lane.held {
            let extension = self.extension.clone();
            let (cell, name) = (lane.cell.clone(), lane.name.clone());
            lane.name = Some(blocking(move || hold_cell(&extension, &cell, name, epoch)).await?);
            lane.held = true;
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

    /// The name lane `lane` of an object open here opens by, its cell made and held as needed: a
    /// facet's, as it starts, its database the file workerd names `file`.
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
        let (cell, name) = match known {
            Some(Lane {
                name: Some(name),
                held: true,
                ..
            }) => {
                // Opened again, perhaps carried across a takeover: its file is workerd's now.
                let mut objects = self.objects.borrow_mut();
                if let Some(lane) = objects.get_mut(&key).and_then(|o| o.lanes.get_mut(lane)) {
                    lane.file = Some(file_name(file).to_owned());
                }
                return Ok(name);
            }
            Some(Lane { cell, name, .. }) => (cell, name),
            None => (self.make_lane(ns, actor, lane, epoch).await?, None),
        };
        let extension = self.extension.clone();
        let holding = cell.clone();
        let name = blocking(move || hold_cell(&extension, &holding, name, epoch)).await?;
        let mut objects = self.objects.borrow_mut();
        let Some(object) = objects.get_mut(&key).filter(|o| o.epoch == epoch) else {
            // Left this node meanwhile, its holds let go: this one too.
            drop(objects);
            self.extension.release(&name);
            self.extension.revoke(&name);
            return Err(Error::Replica(format!(
                "{key} left this node as its lane opened"
            )));
        };
        let file = Some(file_name(file).to_owned());
        object.lanes.insert(
            lane.to_owned(),
            Lane {
                cell,
                name: Some(name.clone()),
                file,
                held: true,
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
    /// deleted and no longer named: a facet deleted.
    pub fn delete_lanes(&self, ns: &str, actor: &str, prefix: &str) -> Result<()> {
        let key = object_key(ns, actor);
        let gone = {
            let mut objects = self.objects.borrow_mut();
            let object = objects
                .get_mut(&key)
                .ok_or_else(|| Error::Replica(format!("{key} is not open here")))?;
            let gone: Vec<(String, Lane)> = (object.lanes.iter())
                .filter(|(lane, _)| lane.starts_with(prefix))
                .map(|(lane, l)| (lane.clone(), l.clone()))
                .collect();
            object.lanes.retain(|lane, _| !lane.starts_with(prefix));
            gone
        };
        self.delete_cells(ns, actor, gone);
        Ok(())
    }

    /// Deletes `lanes`' cells, their names let go, and the bucket's records of them: the records
    /// first, so that no record ever names a cell gone, then the cells, in the object's turn. A
    /// record not deleted fails the object's next commit; a cell whose deletion fails is left to
    /// the daemon's bucket, named by nothing.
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
            for (
                lane,
                Lane {
                    cell, name, held, ..
                },
            ) in lanes
            {
                if let Some(name) = &name {
                    if held {
                        extension.release(name);
                    }
                    extension.revoke(name);
                }
                bucket.delete(&format!("{records}{lane}")).await?;
                let extension = extension.clone();
                if let Err(e) = blocking(move || extension.delete(&cell)).await {
                    tracing::warn!("cluster: {object}: deleting the cell of lane {lane}: {e}");
                }
            }
            Ok(())
        });
    }

    /// The lanes of an object's subtree `dst` replaced by forks of `src`'s, as they are now: a facet
    /// cloned. On the loop thread, waiting, so no commit comes between the forks of one tree; their
    /// records written behind, before the object's next commit (`settle`).
    pub fn clone_lanes(&self, ns: &str, actor: &str, src: &str, dst: &str) -> Result<()> {
        self.delete_lanes(ns, actor, dst)?;
        let key = object_key(ns, actor);
        let (epoch, sources) = {
            let objects = self.objects.borrow();
            let object = objects
                .get(&key)
                .ok_or_else(|| Error::Replica(format!("{key} is not open here")))?;
            let sources: Vec<(String, String)> = (object.lanes.iter())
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
        self.in_turn(&key, async move {
            for (lane, fork) in named {
                let record = format!("{records}{lane}");
                if bucket
                    .put_if(&record, fork.into_bytes(), Guard::Absent)
                    .await?
                    .is_none()
                {
                    return Err(Error::Replica(format!("{record} named another cell")));
                }
            }
            Ok(())
        });
        let mut objects = self.objects.borrow_mut();
        if let Some(object) = objects.get_mut(&key).filter(|o| o.epoch == epoch) {
            for (lane, cell) in forks {
                object.lanes.insert(lane, Lane::new(cell));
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
            let Some(lane) = (object.lanes.iter())
                .find(|(_, l)| l.file.as_deref() == Some(file))
                .map(|(lane, _)| lane.clone())
            else {
                return Ok(());
            };
            let Some(prefix) = lane.strip_suffix(DB) else {
                return Ok(());
            };
            let below = |l: &str| l.starts_with(prefix) && l != lane;
            let gone: Vec<(String, Lane)> = (object.lanes.iter())
                .filter(|(l, _)| below(l))
                .map(|(l, c)| (l.clone(), c.clone()))
                .collect();
            object.lanes.retain(|l, _| !below(l));
            gone
        };
        self.delete_cells(ns, actor, gone);
        Ok(())
    }

    /// Once the object's lane operations so far, facets' records among them, are done: what a
    /// commit waits for, as workerd holds a facet's creation or deletion until its commit, so that
    /// it is durable once it returns. A record not written fails it, and the object leaves this
    /// node, so that its next request takes it over from what the bucket records.
    pub async fn settle(&self, ns: &str, actor: &str) -> Result<()> {
        let key = object_key(ns, actor);
        let turn = self.turn(&key);
        drop(turn.lock().await);
        // Taken out in a statement of its own: the borrow goes with it, before `close` borrows
        // `unrecorded` again (an `if let`'s scrutinee would hold it through its body).
        let failed = self.unrecorded.borrow_mut().remove(&key);
        if let Some(e) = failed {
            self.close(ns, actor);
            return Err(Error::Replica(format!("{key}: its facets' records: {e}")));
        }
        // Its lanes' commits durable, an embedded daemon's cells' being ordered as made: each a
        // wait of its own, which can overlap other objects' waits.
        let names: Vec<String> = match self.objects.borrow().get(&key) {
            Some(object) => object
                .lanes
                .values()
                .filter_map(|lane| lane.name.clone())
                .collect(),
            None => Vec::new(),
        };
        let waits = names.iter().map(|name| self.extension.durable(name));
        futures::future::try_join_all(waits).await?;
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
        let object = self.objects.borrow_mut().remove(&key);
        tracing::info!("cluster: {key} closed here (open: {})", object.is_some());
        if let Some(mut object) = object {
            object.serial = self.next_serial();
            self.retiring.borrow_mut().insert(key, object);
        }
    }

    /// Syncs `cells` to the daemon's bucket, one after another, off the loop.
    async fn sync_cells(&self, cells: Vec<String>) -> Result<()> {
        let extension = self.extension.clone();
        blocking(move || {
            for cell in &cells {
                extension.sync(cell)?;
            }
            Ok(())
        })
        .await
    }

    /// Keep an object workerd evicted, held still, dormant, so that the next request here resumes
    /// it at once; with `sync` (a handoff), its cells synced to the daemon's bucket first, so that
    /// the next leader elsewhere finds what it committed. An idle eviction leaves its commits on the
    /// host's WAL, durable, uploaded as the daemon's interval says. Whether its cells synced: a
    /// handoff releases no object whose cells hold commits the bucket lacks.
    pub async fn evict(&self, ns: &str, actor: &str, epoch: Epoch, sync: bool) -> bool {
        let key = object_key(ns, actor);
        // Seen as closed here (`dormant`) while it syncs: a request meanwhile resumes it here.
        let Some(object) = self.retiring.borrow().get(&key).cloned() else {
            // Evicted before, or not here at all: nothing of it here to sync, or synced as its
            // last eviction left it, or, unsynced and asked to sync (a handoff), synced now.
            let unsynced = (self.dormant.borrow().get(&key))
                .filter(|o| sync && !o.synced)
                .map(|o| (o.serial, o.lanes.values().map(|l| l.cell.clone()).collect()));
            let Some((serial, cells)) = unsynced else {
                return self.dormant.borrow().get(&key).is_none_or(|o| o.synced);
            };
            let synced = self.sync_cells(cells).await.is_ok();
            if let Some(object) = self.dormant.borrow_mut().get_mut(&key)
                && object.serial == serial
            {
                object.synced = synced;
            }
            return synced;
        };
        // An idle object's eviction (`sync` false) leaves its commits on the host's WAL, durable,
        // uploaded as the daemon's interval says: it is led here still, the next request resuming
        // it here. Only one leaving this host, a handoff, syncs them to the bucket first.
        let synced = match sync {
            true => {
                self.sync_cells(object.lanes.values().map(|l| l.cell.clone()).collect())
                    .await
            }
            false => Err(Error::Replica(format!("{key}: evicted idle, not synced"))),
        };
        // This closing's, unless resumed meanwhile, or closed again, whose own eviction decides.
        let mine = self
            .retiring
            .borrow()
            .get(&key)
            .is_some_and(|o| o.serial == object.serial);
        if !mine {
            return synced.is_ok();
        }
        let Some(mut object) = self.retiring.borrow_mut().remove(&key) else {
            return false;
        };
        object.synced = synced.is_ok();
        tracing::info!("cluster: {key} evicted at epoch {epoch}: {synced:?}");
        if object.epoch != epoch {
            self.let_go(object, true).await;
            return false;
        }
        if sync && let Err(e) = &synced {
            // Dormant still, held: the commits the bucket lacks are this host's, which a resume
            // here serves and a handoff syncs; a takeover elsewhere waits for them.
            tracing::warn!("cluster: {key}: syncing its cells at eviction: {e}");
        }
        // Insert into `dormant` before any `.await` so `key` is never absent from both `retiring`
        // and `dormant` while `let_go` runs for an older evicted entry.
        self.dormant.borrow_mut().insert(key, object);
        // Bounded: past `dormant_max`, the dormant object closed longest ago lets go.
        let gone = {
            let mut dormant = self.dormant.borrow_mut();
            let oldest = (dormant.len() > self.dormant_max)
                .then(|| {
                    dormant
                        .iter()
                        .min_by_key(|(_, o)| o.serial)
                        .map(|(k, _)| k.clone())
                })
                .flatten();
            oldest.and_then(|oldest| dormant.remove(&oldest))
        };
        if let Some(gone) = gone {
            self.let_go(gone, true).await;
        }
        synced.is_ok()
    }

    /// Lets go of `object`'s cells held here, and with `revoke`, of their names; their copies stay.
    async fn let_go(&self, object: Object, revoke: bool) {
        self.let_go_lanes(object.lanes.into_values().collect(), revoke)
            .await;
    }

    async fn let_go_lanes(&self, lanes: Vec<Lane>, revoke: bool) {
        let named: Vec<(bool, String)> = lanes
            .into_iter()
            .filter_map(|l| Some((l.held, l.name?)))
            .collect();
        if named.is_empty() {
            return;
        }
        let extension = self.extension.clone();
        // Ok(()) always: `release` and `revoke` say what fails themselves.
        let _ = blocking(move || {
            for (held, name) in &named {
                if *held {
                    extension.release(name);
                }
                if revoke {
                    extension.revoke(name);
                }
            }
            Ok(())
        })
        .await;
    }

    /// The epoch this node closed an object at, its eviction syncing its cells or done: the next
    /// request here resumes it at that epoch, its cells current here.
    pub fn dormant(&self, ns: &str, actor: &str) -> Option<Epoch> {
        let key = object_key(ns, actor);
        let retiring = self.retiring.borrow().get(&key).map(|o| o.epoch);
        if retiring.is_some() {
            return retiring;
        }
        let mut dormant = self.dormant.borrow_mut();
        let object = dormant.get_mut(&key)?;
        // Touch it so a concurrent `evict` past `dormant_max` does not pop the entry this claim
        // is about to resume (`take_over`).
        object.serial = self.next_serial();
        Some(object.epoch)
    }

    /// Forget an object this node handed off, its cells synced: their holds and names let go at
    /// once, so that the next leader takes them as soon as workerd's databases are closed, and
    /// this host's copies dropped behind the handoff.
    pub async fn forget(&self, ns: &str, actor: &str) {
        let key = object_key(ns, actor);
        let Some(object) = self.dormant.borrow_mut().remove(&key) else {
            tracing::info!("cluster: {key} handed off, not dormant here");
            return;
        };
        tracing::info!("cluster: {key} handed off: letting its cells go");
        self.unrecorded.borrow_mut().remove(&key);
        let cells: Vec<String> = object.lanes.values().map(|l| l.cell.clone()).collect();
        self.let_go(object, true).await;
        // A copy a cell still closing keeps (EBUSY) stays: it opens as the bucket holds the cell,
        // should this host take it again; it costs this host's disk alone meanwhile.
        let extension = self.extension.clone();
        (self.spawn)(Box::pin(async move {
            let dropped = blocking(move || {
                for cell in &cells {
                    extension.drop_copy(cell)?;
                }
                Ok(())
            })
            .await;
            if let Err(e) = dropped {
                tracing::warn!("cluster: {key}: dropping its cells' copies after handoff: {e}");
            }
        }));
    }

    /// Forget an object that left this node: its holds and names let go.
    pub fn close(&self, ns: &str, actor: &str) {
        let key = object_key(ns, actor);
        self.unrecorded.borrow_mut().remove(&key);
        if let Some(object) = self.objects.borrow_mut().remove(&key) {
            for lane in object.lanes.values() {
                let Some(name) = &lane.name else { continue };
                if lane.held {
                    self.extension.release(name);
                }
                self.extension.revoke(name);
            }
        }
        self.opened.borrow_mut().remove(&key);
    }
}
