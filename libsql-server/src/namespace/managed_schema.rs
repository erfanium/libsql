use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::Serialize;

use crate::connection::{Connection as _, MakeConnection as _};
use crate::database::Database;
use crate::error::Error;
use crate::query_analysis::{Statement, StmtKind};
use crate::BLOCKING_RT;

use super::meta_store::MetaStore;
use super::Namespace;

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct ManagedSchema {
    pub id: i64,
    pub name: String,
    /// Version of the latest migration: every namespace of the schema is at this version.
    pub version: i64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct SchemaMigration {
    pub version: i64,
    pub statement: String,
    pub created_at: String,
}

#[derive(Debug, Default)]
pub(crate) struct AppliedSchemaVersion {
    version: AtomicI64,
    migrating: tokio::sync::Mutex<()>,
}

pub(super) fn setup_tables(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS managed_schemas (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
        );
        CREATE TABLE IF NOT EXISTS managed_schema_migrations (
            schema_id INTEGER NOT NULL REFERENCES managed_schemas (id),
            version INTEGER NOT NULL,
            statement TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            PRIMARY KEY (schema_id, version)
        );",
    )
}

pub(super) fn latest_versions(conn: &rusqlite::Connection) -> rusqlite::Result<HashMap<i64, i64>> {
    let mut stmt = conn.prepare(
        "SELECT schema_id, MAX(version) FROM managed_schema_migrations GROUP BY schema_id",
    )?;
    let rows = stmt.query_map((), |r| Ok((r.get(0)?, r.get(1)?)))?;
    rows.collect()
}

fn validate_statement(statement: &str) -> crate::Result<()> {
    let mut count = 0;
    for stmt in Statement::parse(statement) {
        let stmt = stmt.map_err(|e| Error::InvalidMigration(e.to_string()))?;
        if !matches!(stmt.kind, StmtKind::DDL) {
            return Err(Error::InvalidMigration(format!(
                "only schema changes (DDL) are allowed, `{}` is not one",
                stmt.stmt.trim()
            )));
        }
        count += 1;
    }
    if count == 0 {
        return Err(Error::InvalidMigration(
            "the statement contains no SQL".to_string(),
        ));
    }
    Ok(())
}

fn dry_run(tx: &rusqlite::Transaction, schema_id: i64, statement: &str) -> crate::Result<()> {
    let scratch = rusqlite::Connection::open_in_memory()?;
    let mut stmt = tx.prepare_cached(
        "SELECT statement FROM managed_schema_migrations WHERE schema_id = ?1 ORDER BY version",
    )?;
    for previous in stmt.query_map([schema_id], |r| r.get::<_, String>(0))? {
        scratch.execute_batch(&previous?)?;
    }
    scratch
        .execute_batch(statement)
        .map_err(|e| Error::InvalidMigration(e.to_string()))
}

fn insert_migration(
    tx: &rusqlite::Transaction,
    schema_id: i64,
    version: i64,
    statement: &str,
) -> crate::Result<SchemaMigration> {
    dry_run(tx, schema_id, statement)?;
    Ok(tx.query_row(
        "INSERT INTO managed_schema_migrations (schema_id, version, statement)
        VALUES (?1, ?2, ?3)
        RETURNING version, statement, created_at",
        params![schema_id, version, statement],
        migration_from_row,
    )?)
}

fn migration_from_row(row: &rusqlite::Row) -> rusqlite::Result<SchemaMigration> {
    Ok(SchemaMigration {
        version: row.get(0)?,
        statement: row.get(1)?,
        created_at: row.get(2)?,
    })
}

fn schema_from_row(row: &rusqlite::Row) -> rusqlite::Result<ManagedSchema> {
    Ok(ManagedSchema {
        id: row.get(0)?,
        name: row.get(1)?,
        version: row.get(2)?,
        created_at: row.get(3)?,
    })
}

pub(super) fn create_schema(
    conn: &mut rusqlite::Connection,
    name: &str,
    statement: &str,
) -> crate::Result<ManagedSchema> {
    if name.trim().is_empty() {
        return Err(Error::InvalidMigration(
            "the name of a schema can't be empty".to_string(),
        ));
    }
    validate_statement(statement)?;

    let tx = conn.transaction()?;
    let taken = tx
        .query_row(
            "SELECT 1 FROM managed_schemas WHERE name = ?1",
            [name],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if taken {
        return Err(Error::SchemaAlreadyExists(name.to_string()));
    }
    let id = tx.query_row(
        "INSERT INTO managed_schemas (name) VALUES (?1) RETURNING id",
        [name],
        |r| r.get(0),
    )?;
    insert_migration(&tx, id, 1, statement)?;
    let schema = get_schema(&tx, id)?;
    tx.commit()?;

    Ok(schema)
}

pub(super) fn add_migration(
    conn: &mut rusqlite::Connection,
    schema_id: i64,
    statement: &str,
) -> crate::Result<SchemaMigration> {
    validate_statement(statement)?;

    let tx = conn.transaction()?;
    let latest: Option<i64> = tx.query_row(
        "SELECT MAX(version) FROM managed_schema_migrations WHERE schema_id = ?1",
        [schema_id],
        |r| r.get(0),
    )?;
    let Some(latest) = latest else {
        return Err(Error::SchemaDoesntExist(schema_id));
    };
    let last_statement: String = tx.query_row(
        "SELECT statement FROM managed_schema_migrations WHERE schema_id = ?1 AND version = ?2",
        [schema_id, latest],
        |r| r.get(0),
    )?;
    if last_statement.trim() == statement.trim() {
        return Err(Error::MigrationAlreadyExists(schema_id, latest));
    }
    let migration = insert_migration(&tx, schema_id, latest + 1, statement)?;
    tx.commit()?;

    Ok(migration)
}

/// Deletes the schema and its migrations. The caller checks that no namespace uses it.
pub(super) fn delete_schema(tx: &rusqlite::Transaction, schema_id: i64) -> crate::Result<()> {
    tx.execute(
        "DELETE FROM managed_schema_migrations WHERE schema_id = ?1",
        [schema_id],
    )?;
    if tx.execute("DELETE FROM managed_schemas WHERE id = ?1", [schema_id])? == 0 {
        return Err(Error::SchemaDoesntExist(schema_id));
    }
    Ok(())
}

pub(super) fn list_schemas(conn: &rusqlite::Connection) -> crate::Result<Vec<ManagedSchema>> {
    let mut stmt = conn.prepare_cached(
        "SELECT s.id, s.name, MAX(m.version), s.created_at
        FROM managed_schemas s JOIN managed_schema_migrations m ON m.schema_id = s.id
        GROUP BY s.id ORDER BY s.id",
    )?;
    let rows = stmt.query_map((), schema_from_row)?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn get_schema(
    conn: &rusqlite::Connection,
    schema_id: i64,
) -> crate::Result<ManagedSchema> {
    conn.query_row(
        "SELECT s.id, s.name, MAX(m.version), s.created_at
        FROM managed_schemas s JOIN managed_schema_migrations m ON m.schema_id = s.id
        WHERE s.id = ?1 GROUP BY s.id",
        [schema_id],
        schema_from_row,
    )
    .optional()?
    .ok_or(Error::SchemaDoesntExist(schema_id))
}

pub(super) fn list_migrations(
    conn: &rusqlite::Connection,
    schema_id: i64,
) -> crate::Result<Vec<SchemaMigration>> {
    let mut stmt = conn.prepare_cached(
        "SELECT version, statement, created_at FROM managed_schema_migrations
        WHERE schema_id = ?1 ORDER BY version",
    )?;
    let rows = stmt.query_map([schema_id], migration_from_row)?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn get_migration(
    conn: &rusqlite::Connection,
    schema_id: i64,
    version: i64,
) -> crate::Result<SchemaMigration> {
    conn.query_row(
        "SELECT version, statement, created_at FROM managed_schema_migrations
        WHERE schema_id = ?1 AND version = ?2",
        [schema_id, version],
        migration_from_row,
    )
    .optional()?
    .ok_or(Error::MigrationDoesntExist(schema_id, version))
}

pub(super) async fn migrate_to_latest(ns: &Namespace, meta_store: &MetaStore) -> crate::Result<()> {
    let Some(schema_id) = ns.db_config_store.get().managed_schema_id else {
        return Ok(());
    };
    let Database::Primary(db) = &ns.db else {
        return Ok(());
    };
    let latest = meta_store
        .latest_schema_version(schema_id)
        .ok_or(Error::SchemaDoesntExist(schema_id))?;
    let applied = &ns.schema_version;
    if applied.version.load(Ordering::Acquire) >= latest {
        return Ok(());
    }

    let _migrating = applied.migrating.lock().await;
    if applied.version.load(Ordering::Acquire) >= latest {
        return Ok(());
    }

    let migrations = meta_store.schema_migrations(schema_id).await?;
    let target = migrations.last().map_or(0, |m| m.version);
    let conn = Arc::new(db.connection_maker.create().await?);
    let from = BLOCKING_RT
        .spawn_blocking(move || conn.with_raw(|conn| apply_migrations(conn, &migrations)))
        .await?
        .map_err(|e| Error::ManagedSchemaMigrationFailed(ns.name.clone(), target, e))?;
    if from < target {
        tracing::info!(
            namespace = %ns.name,
            schema_id,
            from,
            to = target,
            "migrated namespace to the latest version of its schema"
        );
    }

    applied.version.store(target, Ordering::Release);
    Ok(())
}

fn apply_migrations(
    conn: &mut rusqlite::Connection,
    migrations: &[SchemaMigration],
) -> Result<i64, String> {
    let target = migrations.last().map_or(0, |m| m.version);
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    let from: i64 = tx
        .query_row("PRAGMA user_version", (), |r| r.get(0))
        .map_err(|e| e.to_string())?;
    if from > target {
        return Err(format!(
            "the database is at version {from}, ahead of its schema"
        ));
    }
    if from == target {
        return Ok(from);
    }

    for migration in migrations.iter().filter(|m| m.version > from) {
        tx.execute_batch(&migration.statement)
            .map_err(|e| format!("migration {}: {e}", migration.version))?;
    }
    tx.pragma_update(None, "user_version", target)
        .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;

    Ok(from)
}

#[cfg(test)]
mod test {
    use super::*;

    fn meta_store() -> rusqlite::Connection {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        setup_tables(&conn).unwrap();
        conn
    }

    #[test]
    fn migrations_must_be_valid_ddl() {
        let mut meta = meta_store();

        for statement in [
            "",
            "  ;  ",
            "INSERT INTO t VALUES (1)",
            "CREATE TABLE t (x); INSERT INTO t VALUES (1)",
            "CREATE TABLE t (x",
            "BEGIN; CREATE TABLE t (x); COMMIT",
            "PRAGMA foreign_keys = ON",
            "ATTACH foo AS foo",
        ] {
            assert!(
                matches!(
                    create_schema(&mut meta, "s", statement),
                    Err(Error::InvalidMigration(_))
                ),
                "{statement:?} was accepted"
            );
        }

        let schema = create_schema(
            &mut meta,
            "s",
            "CREATE TABLE a (x); CREATE TABLE b (y); CREATE INDEX b_y ON b (y);",
        )
        .unwrap();
        assert_eq!(schema.version, 1);

        assert!(matches!(
            create_schema(&mut meta, "s", "CREATE TABLE c (x)"),
            Err(Error::SchemaAlreadyExists(_))
        ));
        assert!(matches!(
            add_migration(&mut meta, schema.id, "CREATE TABLE a (x)"),
            Err(Error::InvalidMigration(_))
        ));
        assert!(matches!(
            add_migration(&mut meta, schema.id, "ALTER TABLE missing ADD COLUMN z"),
            Err(Error::InvalidMigration(_))
        ));
        assert!(matches!(
            add_migration(&mut meta, 42, "CREATE TABLE c (x)"),
            Err(Error::SchemaDoesntExist(42))
        ));

        let migration = add_migration(&mut meta, schema.id, "ALTER TABLE a ADD COLUMN z").unwrap();
        assert_eq!(migration.version, 2);
        assert_eq!(get_schema(&meta, schema.id).unwrap().version, 2);
        assert_eq!(latest_versions(&meta).unwrap()[&schema.id], 2);

        assert!(matches!(
            add_migration(&mut meta, schema.id, " ALTER TABLE a ADD COLUMN z\n"),
            Err(Error::MigrationAlreadyExists(_, 2))
        ));
        // only the latest migration counts as a duplicate
        add_migration(&mut meta, schema.id, "CREATE INDEX a_x ON a (x)").unwrap();
    }

    #[test]
    fn delete_schema_removes_its_migrations() {
        let mut meta = meta_store();
        let schema = create_schema(&mut meta, "s", "CREATE TABLE a (x)").unwrap();
        add_migration(&mut meta, schema.id, "CREATE TABLE b (y)").unwrap();
        let other = create_schema(&mut meta, "o", "CREATE TABLE a (x)").unwrap();

        let tx = meta.transaction().unwrap();
        delete_schema(&tx, schema.id).unwrap();
        assert!(matches!(
            delete_schema(&tx, schema.id),
            Err(Error::SchemaDoesntExist(_))
        ));
        tx.commit().unwrap();

        assert!(list_migrations(&meta, schema.id).unwrap().is_empty());
        assert_eq!(list_schemas(&meta).unwrap().len(), 1);
        assert_eq!(list_migrations(&meta, other.id).unwrap().len(), 1);
        // the name is free again
        create_schema(&mut meta, "s", "CREATE TABLE a (x)").unwrap();
    }

    #[test]
    fn apply_starts_from_the_version_of_the_database() {
        let mut meta = meta_store();
        let schema = create_schema(&mut meta, "s", "CREATE TABLE a (x)").unwrap();
        add_migration(&mut meta, schema.id, "CREATE TABLE b (y)").unwrap();
        let migrations = list_migrations(&meta, schema.id).unwrap();
        let user_version = |db: &rusqlite::Connection| -> i64 {
            db.query_row("PRAGMA user_version", (), |r| r.get(0))
                .unwrap()
        };

        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        assert_eq!(apply_migrations(&mut db, &migrations[..1]), Ok(0));
        assert_eq!(user_version(&db), 1);
        assert_eq!(apply_migrations(&mut db, &migrations), Ok(1));
        assert_eq!(apply_migrations(&mut db, &migrations), Ok(2));
        assert_eq!(user_version(&db), 2);
        db.execute("INSERT INTO b VALUES (1)", ()).unwrap();

        assert!(apply_migrations(&mut db, &migrations[..1]).is_err());
    }

    #[test]
    fn apply_rolls_back_a_failed_migration() {
        let mut meta = meta_store();
        let schema = create_schema(&mut meta, "s", "CREATE TABLE a (x)").unwrap();
        add_migration(&mut meta, schema.id, "CREATE TABLE b (y)").unwrap();
        let mut migrations = list_migrations(&meta, schema.id).unwrap();
        migrations[1].statement = "CREATE TABLE b (y); CREATE TABLE a (x)".to_string();

        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        assert!(apply_migrations(&mut db, &migrations).is_err());
        let tables: i64 = db
            .query_row("SELECT count(*) FROM sqlite_schema", (), |r| r.get(0))
            .unwrap();
        assert_eq!(tables, 0);
    }
}
