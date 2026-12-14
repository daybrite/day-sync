// Copyright © The Daybrite Project
// SPDX-License-Identifier: MPL-2.0
use crate::{
    BookmarkValue, Change, Checkpoint, Probe,
    identity::Identity,
    wire::{self, Transaction},
};
use day_persistence::{
    ColumnValue, DbError, FromRow, Refresh, RowChange, SqlType, SqliteConnection,
    SqliteConnectionExt, TransactionParticipant, Value, ValueCodec, WriteOrigin,
};
use std::{collections::BTreeMap, fs::File, sync::Arc};

pub(crate) fn error(s: &str) -> DbError {
    DbError::driver(s)
}
pub(crate) fn text(s: impl Into<String>) -> Value {
    Value::Text(s.into())
}
pub(crate) fn int(n: u64) -> Value {
    Value::Int(n as i64)
}
pub(crate) fn rows(
    c: &mut dyn SqliteConnection,
    sql: &str,
    params: &[Value],
) -> Result<Vec<Vec<Value>>, DbError> {
    let mut out = vec![];
    c.query(sql, params, &mut |r| {
        out.push((0..r.len()).map(|i| r.get(i)).collect());
    })?;
    Ok(out)
}
pub(crate) fn number(v: &Value) -> Result<u64, DbError> {
    u64::try_from(v.as_int()?).map_err(|_| error("sync.invalid_counter"))
}
/// A stored counter: an `INTEGER` this crate wrote from a `u64`. A negative value is not one
/// it wrote and reads as `sync.invalid_counter`, as [`number`] does. A tuple column takes the
/// type; a `FromRow` struct field takes it as a codec, `#[model(with = Counter)]`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counter(pub(crate) u64);
impl ColumnValue for Counter {
    const SQL_TYPE: SqlType = SqlType::Integer;
    fn to_sqlite_value(&self) -> Value {
        int(self.0)
    }
    fn from_sqlite_value(v: Value) -> Result<Self, DbError> {
        number(&v).map(Counter)
    }
}
impl ValueCodec<u64> for Counter {
    const SQL_TYPE: SqlType = SqlType::Integer;
    fn to_sqlite_value(v: &u64) -> Value {
        int(*v)
    }
    fn from_sqlite_value(v: Value) -> Result<u64, DbError> {
        number(&v)
    }
}
/// The store's one configuration row.
#[derive(FromRow)]
pub(crate) struct Config {
    pub(crate) space: String,
    pub(crate) actor: String,
    #[model(with = Counter)]
    pub(crate) next_sequence: u64,
    #[model(with = Counter)]
    pub(crate) clock: u64,
    /// The remote this store publishes to, once one is set.
    pub(crate) endpoint: Option<String>,
    #[model(with = Counter)]
    pub(crate) poisoned: u64,
}
pub(crate) fn config(c: &mut dyn SqliteConnection) -> Result<Config, DbError> {
    c.query_one(
        concat!(
            "SELECT space,actor,next_sequence,clock,endpoint,poisoned ",
            "FROM _day_sync_config WHERE id=1"
        ),
        &[],
    )?
    .ok_or_else(|| error("sync.missing_config"))
}
pub(crate) fn healthy(c: &mut dyn SqliteConnection) -> Result<(), DbError> {
    if config(c)?.poisoned != 0 {
        return Err(error("sync.fork_quarantined"));
    }
    Ok(())
}
pub(crate) fn frontier(c: &mut dyn SqliteConnection) -> Result<BTreeMap<String, u64>, DbError> {
    Ok(c
        .query_as::<(String, Counter)>(
            "SELECT actor,sequence FROM _day_sync_frontiers ORDER BY actor",
            &[],
        )?
        .into_iter()
        .map(|(actor, Counter(sequence))| (actor, sequence))
        .collect())
}
pub(crate) fn install(c: &mut dyn SqliteConnection, identity: &Identity) -> Result<(), DbError> {
    let space = identity.space();
    identity.validate().map_err(|_| error("sync.identity"))?;
    // Both pragmas are per connection: every open re-applies them on the connection that
    // writes the store. On Apple platforms a plain fsync does not flush the drive cache, so a
    // commit that was published and then lost in a power cut would leave the server ahead of
    // this writer. A full fsync on every commit costs about twenty times a plain one, so it
    // is paid only at checkpoints, and a pass checkpoints once before it publishes anything.
    c.execute_batch("PRAGMA synchronous=FULL;")?;
    if cfg!(any(target_os = "macos", target_os = "ios")) {
        c.execute_batch("PRAGMA checkpoint_fullfsync=ON;")?;
    }
    c.begin()?;
    let result = (|| {
        // This is crate-owned protocol DDL, not an application resource.
        c.execute_batch(include_str!("schema.sql"))?;
        let exists = c.query_one::<(String, Counter, String)>(
            "SELECT space,version,actor FROM _day_sync_config WHERE id=1",
            &[],
        )?;
        if let Some((saved, Counter(version), actor)) = &exists {
            if *version != 5 {
                return Err(error("sync.unsupported_schema"));
            }
            if saved != space || actor != identity.actor() {
                return Err(error("sync.wrong_space"));
            }
        } else {
            if !rows(c, "SELECT id FROM sync_bookmarks LIMIT 1", &[])?.is_empty() {
                return Err(error("sync.requires_empty_initial_store"));
            }
            c.execute(concat!(
"INSERT INTO ",
"_day_sync_config(id,version,space,actor,next_sequence,clock) VALUES(1,5,?,?,1,0)"
),&[text(space),text(identity.actor())])?;
        }
        let descriptor = identity.space.to_bytes().map_err(|_| error("sync.space"))?;
        let saved = c.query_one::<(Vec<u8>,)>(
            "SELECT descriptor FROM _day_sync_space WHERE id=1",
            &[],
        )?;
        if let Some((saved,)) = saved {
            if saved != descriptor {
                return Err(error("sync.wrong_space"));
            }
        } else {
            if exists.is_some() {
                return Err(error("sync.missing_space"));
            }
            c.execute(
                "INSERT INTO _day_sync_space VALUES(1,?)",
                &[Value::Blob(descriptor)],
            )?;
        }
        insert_member(
            c,
            &identity.to_bytes().map_err(|_| error("sync.identity"))?,
            identity,
        )?;
        if !rows(c, "SELECT object FROM _day_sync_dirty LIMIT 1", &[])?.is_empty() {
            return Err(error("sync.orphan_dirty_state"));
        }
        c.commit()
    })();
    if result.is_err() {
        let _ = c.rollback();
    }
    result
}
pub(crate) struct Journal {
    pub application: Option<Arc<dyn crate::Application>>,
    pub probe: Probe,
    pub identity: Arc<Identity>,
    pub _lease: File,
}
impl TransactionParticipant for Journal {
    fn begin(&self, c: &mut dyn SqliteConnection, origin: WriteOrigin) -> Result<(), DbError> {
        if origin == WriteOrigin::Local
            && !rows(c, "SELECT id FROM _day_sync_fence", &[])?.is_empty()
        {
            return Err(error("sync.epoch_frozen"));
        }
        if origin == WriteOrigin::RemoteImport
            && !rows(c, "SELECT id FROM _day_sync_handoff", &[])?.is_empty()
        {
            return Err(error("sync.epoch_retired"));
        }
        c.execute(
            "UPDATE _day_sync_guard SET mode=? WHERE id=1",
            &[Value::Int(match origin {
                WriteOrigin::Local => 1,
                WriteOrigin::RemoteImport => 2,
                WriteOrigin::Maintenance => 0,
            })],
        )?;
        if origin == WriteOrigin::RemoteImport
            && let Some(app) = &self.application
        {
            app.before_import(c)?;
        }
        if origin != WriteOrigin::Maintenance {
            healthy(c)?;
        }
        Ok(())
    }
    fn before_commit(
        &self,
        c: &mut dyn SqliteConnection,
        origin: WriteOrigin,
        changes: &[RowChange],
    ) -> Result<Refresh, DbError> {
        if origin == WriteOrigin::Local {
            if let Some(app) = &self.application {
                for change in app.capture(c, changes)? {
                    app.validate(&change)?;
                    if let Some(v) = change.value {
                        c.execute(
                            concat!(
                                concat!(
                                    "INSERT INTO sync_bookmarks(id,url,title) VALUES(?,?,?) ON ",
                                    "CONFLICT(id) DO "
                                ),
                                "UPDATE SET url=excluded.url,title=excluded.title"
                            ),
                            &[text(&change.id), text(v.url), text(v.title)],
                        )?;
                    } else {
                        c.execute("DELETE FROM sync_bookmarks WHERE id=?", &[text(&change.id)])?;
                    }
                    c.execute(
                        "INSERT OR IGNORE INTO _day_sync_dirty VALUES(?)",
                        &[text(change.id)],
                    )?;
                }
            }
            loop {
                let dirty = c.query_as::<(String,)>(
                    "SELECT object FROM _day_sync_dirty ORDER BY object LIMIT 128",
                    &[],
                )?;
                if dirty.is_empty() {
                    break;
                }
                {
                    (self.probe)(Checkpoint::BeforeJournal)?;
                    let cfg = config(c)?;
                    let sequence = cfg.next_sequence;
                    let clock = cfg
                        .clock
                        .checked_add(1)
                        .filter(|n| *n < i64::MAX as u64)
                        .ok_or_else(|| error("sync.clock_exhausted"))?;
                    if sequence >= i64::MAX as u64 {
                        return Err(error("sync.sequence_exhausted"));
                    }
                    let actor = cfg.actor;
                    let context = frontier(c)?;
                    let previous = if sequence == 1 {
                        None
                    } else {
                        Some(
                            c.query_one::<(String,)>(
                                "SELECT hash FROM _day_sync_frontiers WHERE actor=? AND sequence=?",
                                &[text(&actor), int(sequence - 1)],
                            )?
                            .ok_or_else(|| error("sync.missing_predecessor"))?
                            .0,
                        )
                    };
                    let revision = reader(self.application.as_deref());
                    // One transaction carries one required revision, so an older build still
                    // reads the changes it understands from a commit that also holds newer ones.
                    // Changes needing another revision stay dirty for the next record.
                    let mut requires = None;
                    let mut changes = vec![];
                    let mut size = 16_384;
                    for (id,) in dirty {
                        let value = c
                            .query_one::<(String, String)>(
                                "SELECT url,title FROM sync_bookmarks WHERE id=?",
                                &[text(&id)],
                            )?
                            .map(|(url, title)| BookmarkValue { url, title });
                        let change = Change { id, value };
                        let needed = self
                            .application
                            .as_ref()
                            .map_or(1, |app| app.requires(&change));
                        if needed == 0 || needed > revision {
                            return Err(error("sync.invalid_requirement"));
                        }
                        if *requires.get_or_insert(needed) != needed {
                            continue;
                        }
                        let bytes = serde_json::to_vec(&change)
                            .map_err(|_| error("sync.encode"))?
                            .len();
                        if size + bytes > wire::MAX_BYTES && !changes.is_empty() {
                            break;
                        }
                        size += bytes;
                        if let Some(app) = &self.application {
                            app.validate(&change)?;
                        }
                        changes.push(change);
                    }
                    let tx = Transaction {
                        version: 5,
                        requires: requires.unwrap_or(1),
                        revision,
                        space: cfg.space,
                        actor,
                        sequence,
                        lamport: clock,
                        previous,
                        context,
                        changes,
                    };
                    let bytes = self
                        .identity
                        .encode_record(&tx)
                        .map_err(|_| error("sync.invalid_or_oversized_transaction"))?;
                    let hash = wire::digest(&bytes);
                    reserve(c, &tx, &hash, &bytes, true)?;
                    merge(
                        c,
                        &tx,
                        self.application.is_some(),
                        self.application.as_deref(),
                    )?;
                    for change in &tx.changes {
                        c.execute(
                            "DELETE FROM _day_sync_dirty WHERE object=?",
                            &[text(&change.id)],
                        )?;
                    }
                    c.execute(
                        concat!(
                            "UPDATE _day_sync_config SET next_sequence=?,clock=? WHERE ",
                            "id=1"
                        ),
                        &[int(sequence + 1), int(clock)],
                    )?;
                    (self.probe)(Checkpoint::AfterJournal)?;
                }
            }
        }
        if origin == WriteOrigin::RemoteImport {
            (self.probe)(Checkpoint::BeforeApplyCommit)?;
        }
        c.execute("DELETE FROM _day_sync_dirty", &[])?;
        c.execute("UPDATE _day_sync_guard SET mode=0 WHERE id=1", &[])?;
        // Capture projects retained remote state into the model inside this same local
        // transaction (an arrival takes its archived choices), so resident rows of the
        // adapter's tables are re-read after COMMIT. Imports refresh through the replica's
        // own rescan.
        Ok(match (&self.application, origin) {
            (Some(app), WriteOrigin::Local) => match app.projected_tables() {
                Some(tables) => Refresh::Tables(tables.to_vec()),
                None => Refresh::All,
            },
            _ => Refresh::None,
        })
    }
}
pub(crate) fn reserve(
    c: &mut dyn SqliteConnection,
    tx: &Transaction,
    hash: &str,
    bytes: &[u8],
    local: bool,
) -> Result<(), DbError> {
    // Separate retained-history budget; 4,096 is a compaction trigger, not a lifetime cap.
    let retained = c.query_one::<(u64,)>("SELECT count(*) FROM _day_sync_transactions", &[])?;
    if retained.map_or(0, |(n,)| n) >= 65_536 {
        return Err(error("sync.retention_limit"));
    }
    c.execute(concat!(
"INSERT INTO ",
"_day_sync_transactions(actor,sequence,hash,bytes,lamport,local,applied,published) VALUES(?,?,?,?,?,?,?,0)"
),&[text(&tx.actor),int(tx.sequence),text(hash),Value::Blob(bytes.to_vec()),int(tx.lamport),Value::Int(i64::from(local)),Value::Int(i64::from(local))])?;
    Ok(())
}
/// The record revision this build reads: its application's, or 1 for plain bookmarks.
pub(crate) fn reader(application: Option<&dyn crate::Application>) -> u32 {
    application.map_or(1, super::application::Application::revision)
}
/// Apply a causally ready transaction. Preserve concurrent candidates; a concurrent deletion
/// projects as deleted, otherwise the maximum (Lamport, actor, sequence) is deterministic.
/// The transaction supersedes only observed candidates its writer's revision could read; a value
/// requiring a newer revision stays a concurrent candidate for readers that understand both.
pub(crate) fn merge(
    c: &mut dyn SqliteConnection,
    tx: &Transaction,
    project: bool,
    application: Option<&dyn crate::Application>,
) -> Result<(), DbError> {
    for change in &tx.changes {
        for (actor, seen) in &tx.context {
            c.execute(
                "DELETE FROM _day_sync_candidates WHERE object=? AND actor=? AND sequence<=? AND requires<=?",
                &[
                    text(&change.id),
                    text(actor),
                    int(*seen),
                    int(tx.revision.into()),
                ],
            )?;
        }
        let value = change
            .value
            .as_ref()
            .map(|v| {
                serde_json::to_vec(v)
                    .map(Value::Blob)
                    .map_err(|_| error("sync.encode"))
            })
            .transpose()?
            .unwrap_or(Value::Null);
        c.execute(
            concat!(
                "INSERT INTO ",
                "_day_sync_candidates(object,actor,sequence,value,lamport,requires,revision) ",
                "VALUES(?,?,?,?,?,?,?)"
            ),
            &[
                text(&change.id),
                text(&tx.actor),
                int(tx.sequence),
                value,
                int(tx.lamport),
                int(tx.requires.into()),
                int(tx.revision.into()),
            ],
        )?;
        if project {
            project_object(c, &change.id, application)?;
        }
    }
    let hash = c
        .query_one::<(String,)>(
            "SELECT hash FROM _day_sync_transactions WHERE actor=? AND sequence=?",
            &[text(&tx.actor), int(tx.sequence)],
        )?
        .ok_or_else(|| error("sync.missing_transaction"))?
        .0;
    c.execute(
        concat!(
            concat!(
                "INSERT INTO _day_sync_frontiers(actor,sequence,hash,lamport) VALUES(?,?,?,?) ",
                "ON CONFLICT(actor) "
            ),
            "DO UPDATE SET sequence=excluded.sequence,hash=excluded.hash,lamport=excluded.lamport"
        ),
        &[
            text(&tx.actor),
            int(tx.sequence),
            text(&hash),
            int(tx.lamport),
        ],
    )?;
    c.execute(
        concat!(
            "UPDATE _day_sync_transactions SET applied=1 WHERE actor=? ",
            "AND sequence=?"
        ),
        &[text(&tx.actor), int(tx.sequence)],
    )?;
    c.execute(
        "UPDATE _day_sync_loaded SET applied=1 WHERE name=?",
        &[text(tx.filename(&hash))],
    )?;
    c.execute(
        "UPDATE _day_sync_config SET clock=max(clock,?) WHERE id=1",
        &[int(tx.lamport)],
    )?;
    Ok(())
}
/// Project an object's resolved candidate. While any candidate requires a newer revision than
/// this build reads, the object is held: it resolves only the candidates this build can read (so
/// devices at one revision agree, whatever the arrival order), or keeps its projected value when
/// it can read none. An upgrade resolves the complete set, as every newer reader does.
pub(crate) fn project_object(
    c: &mut dyn SqliteConnection,
    object: &str,
    application: Option<&dyn crate::Application>,
) -> Result<(), DbError> {
    let held = c
        .query_one::<(Option<Counter>,)>(
            "SELECT max(requires) FROM _day_sync_candidates WHERE object=? AND requires>?",
            &[text(object), int(reader(application).into())],
        )?
        .and_then(|(requires,)| requires);
    let is_held = held.is_some();
    let required = held.map(|Counter(n)| n as u32);
    if let Some(requires) = held {
        c.execute(
            concat!(
                "INSERT INTO _day_sync_held(object,requires) VALUES(?,?) ",
                "ON CONFLICT(object) DO UPDATE SET requires=excluded.requires"
            ),
            &[text(object), requires.to_sqlite_value()],
        )?;
    } else {
        c.execute("DELETE FROM _day_sync_held WHERE object=?", &[text(object)])?;
    }
    let candidates = c.query_as::<(Option<Vec<u8>>,)>(
        "SELECT value FROM _day_sync_candidates WHERE object=? AND requires<=? ORDER BY value IS NULL DESC,lamport DESC,actor DESC,sequence DESC",
        &[text(object), int(reader(application).into())],
    )?;
    if candidates.is_empty() {
        if !is_held {
            c.execute("DELETE FROM sync_bookmarks WHERE id=?", &[text(object)])?;
            if let Some(app) = application {
                app.project(c, object, None)?;
            }
        }
        if let Some(app) = application {
            app.held(c, object, required)?;
        }
        return Ok(());
    }
    let values = candidates
        .iter()
        .map(|(value,)| {
            value
                .as_deref()
                .map(serde_json::from_slice)
                .transpose()
                .map_err(|_| error("sync.invalid_candidate"))
        })
        .collect::<Result<Vec<Option<BookmarkValue>>, DbError>>()?;
    let index = if let Some(app) = application {
        // A value released by an upgrade was stored unread; check every candidate now.
        for value in &values {
            app.validate(&Change {
                id: object.into(),
                value: value.clone(),
            })?;
        }
        app.resolve(&values)?
    } else {
        0
    };
    let winner = candidates
        .get(index)
        .ok_or_else(|| error("sync.invalid_resolution"))?;
    if let (Some(bytes),) = winner {
        let value: BookmarkValue =
            serde_json::from_slice(bytes).map_err(|_| error("sync.invalid_candidate"))?;
        c.execute(
            concat!(
                concat!(
                    "INSERT INTO sync_bookmarks(id,url,title) VALUES(?,?,?) ON ",
                    "CONFLICT(id) DO "
                ),
                "UPDATE SET url=excluded.url,title=excluded.title"
            ),
            &[text(object), text(value.url), text(value.title)],
        )?;
    } else {
        c.execute("DELETE FROM sync_bookmarks WHERE id=?", &[text(object)])?;
    }
    if let Some(app) = application {
        app.project(c, object, values[index].as_ref())?;
        app.held(c, object, required)?;
    }
    Ok(())
}
/// Project every held object this build can now read. Returns how many it released.
pub(crate) fn release_held(
    c: &mut dyn SqliteConnection,
    application: Option<&dyn crate::Application>,
) -> Result<usize, DbError> {
    let held = c.query_as::<(String,)>(
        "SELECT object FROM _day_sync_held WHERE requires<=? ORDER BY object",
        &[int(reader(application).into())],
    )?;
    for (object,) in &held {
        project_object(c, object, application)?;
    }
    Ok(held.len())
}
/// Objects held for a newer build, and the highest revision they need (0 when none).
pub(crate) fn held(c: &mut dyn SqliteConnection) -> Result<(u64, u32), DbError> {
    let (Counter(count), Counter(requires)) = c
        .query_one(
            "SELECT count(*),coalesce(max(requires),0) FROM _day_sync_held",
            &[],
        )?
        .unwrap_or_default();
    Ok((
        count,
        u32::try_from(requires).map_err(|_| error("sync.invalid_counter"))?,
    ))
}
pub(crate) fn ready(
    c: &mut dyn SqliteConnection,
    tx: &Transaction,
    identity: &Identity,
) -> Result<bool, DbError> {
    let current = frontier(c)?;
    if current.get(&tx.actor).copied().unwrap_or(0) + 1 != tx.sequence
        || tx
            .context
            .iter()
            .any(|(actor, seq)| current.get(actor).copied().unwrap_or(0) < *seq)
    {
        return Ok(false);
    }
    let head = c.query_one::<(String,)>(
        "SELECT hash FROM _day_sync_frontiers WHERE actor=?",
        &[text(&tx.actor)],
    )?;
    if tx.previous.as_deref() != head.as_ref().map(|(hash,)| hash.as_str()) {
        return Err(error("sync.hash_chain_mismatch"));
    }
    let mut exact = 0;
    let mut upper = 0;
    let mut compacted = false;
    for (actor, seq) in &tx.context {
        if let Some((Counter(clock), bytes)) = c.query_one::<(Counter, Vec<u8>)>("SELECT lamport,bytes FROM _day_sync_transactions WHERE actor=? AND sequence=? AND applied=1",&[text(actor),int(*seq)])? {
            exact = exact.max(clock);
            upper = upper.max(clock);
            let dependency = identity.decode_record(&bytes).map_err(|_| error("sync.dependency_integrity"))?;
            if dependency.context.iter().any(|(a,n)| tx.context.get(a).copied().unwrap_or(0) < *n) {
                return Err(error("sync.non_closed_context"));
            }
        } else {
            let (Counter(sequence), Counter(clock)) = c.query_one::<(Counter, Counter)>("SELECT sequence,lamport FROM _day_sync_frontiers WHERE actor=?",&[text(actor)])?.ok_or_else(|| error("sync.missing_dependency"))?;
            upper = upper.max(clock);
            if sequence == *seq { exact = exact.max(clock); } else { compacted = true; }
        }
    }
    if tx.lamport <= exact
        || tx.lamport > upper.saturating_add(1)
        || (!compacted && tx.lamport != exact.saturating_add(1))
    {
        return Err(error("sync.invalid_lamport"));
    }
    Ok(true)
}

pub(crate) fn members(c: &mut dyn SqliteConnection) -> Result<Vec<Vec<u8>>, DbError> {
    Ok(c
        .query_as::<(Vec<u8>,)>("SELECT bytes FROM _day_sync_members ORDER BY actor", &[])?
        .into_iter()
        .map(|(bytes,)| bytes)
        .collect())
}
pub(crate) fn insert_member(
    c: &mut dyn SqliteConnection,
    bytes: &[u8],
    identity: &Identity,
) -> Result<(), DbError> {
    let member = Identity::from_bytes(bytes).map_err(|_| error("sync.invalid_member"))?;
    if member.space != identity.space {
        return Err(error("sync.wrong_space"));
    }
    let existing = c.query_one::<(Vec<u8>,)>(
        "SELECT bytes FROM _day_sync_members WHERE actor=?",
        &[text(&member.actor)],
    )?;
    if let Some((existing,)) = existing {
        if existing != bytes {
            return Err(error("sync.member_collision"));
        }
        return Ok(());
    }
    if members(c)?.len() >= wire::MAX_ACTORS {
        return Err(error("sync.member_limit"));
    }
    c.execute(
        "INSERT INTO _day_sync_members(actor,bytes) VALUES(?,?)",
        &[text(member.actor), Value::Blob(bytes.to_vec())],
    )?;
    Ok(())
}

/// Exact history evidence retained either as a record or an individually applied input receipt.
pub(crate) fn recorded_hash(
    c: &mut dyn SqliteConnection,
    actor: &str,
    sequence: u64,
) -> Result<Option<String>, DbError> {
    Ok(c.query_one::<(String,)>("SELECT hash FROM _day_sync_transactions WHERE actor=? AND sequence=? UNION ALL SELECT hash FROM _day_sync_loaded WHERE applied=1 AND name GLOB ? LIMIT 1",
        &[text(actor), int(sequence), text(wire::record_name(actor, sequence, "*"))])?
        .map(|(hash,)| hash))
}
