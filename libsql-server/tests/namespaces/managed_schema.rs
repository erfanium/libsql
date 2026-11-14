use std::time::Duration;

use libsql::{Database, Value};
use serde_json::json;
use tempfile::tempdir;
use turmoil::Builder;

use crate::common::http::Client;
use crate::common::net::TurmoilConnector;

use super::make_primary;

async fn count(conn: &libsql::Connection, sql: &str) -> anyhow::Result<i64> {
    let mut rows = conn.query(sql, ()).await?;
    match rows.next().await?.unwrap().get_value(0)? {
        Value::Integer(n) => Ok(n),
        v => anyhow::bail!("not a count: {v:?}"),
    }
}

#[test]
fn namespaces_follow_the_migrations_of_their_schema() {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    let tmp = tempdir().unwrap();
    make_primary(&mut sim, tmp.path().to_path_buf());

    sim.client("client", async {
        let client = Client::new();

        let resp = client
            .post(
                "http://primary:8080/v1/schemas",
                json!({
                    "name": "app",
                    "statement": "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT); CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER)",
                }),
            )
            .await?;
        assert_eq!(resp.status(), 200);
        let schema = resp.json_value().await?;
        assert_eq!(schema["name"], "app");
        assert_eq!(schema["version"], 1);
        let schema_id = schema["id"].as_i64().unwrap();

        let resp = client
            .post(
                "http://primary:8080/v1/namespaces/foo/create",
                json!({ "schema_id": schema_id }),
            )
            .await?;
        assert_eq!(resp.status(), 200);

        let foo =
            Database::open_remote_with_connector("http://foo.primary:8080", "", TurmoilConnector)?;
        let foo_conn = foo.connect()?;
        foo_conn
            .execute("INSERT INTO users (name) VALUES ('ada')", ())
            .await?;

        let resp = client
            .post(
                &format!("http://primary:8080/v1/schemas/{schema_id}/migrations"),
                json!({ "statement": "ALTER TABLE users ADD COLUMN email TEXT; CREATE INDEX posts_user ON posts (user_id);" }),
            )
            .await?;
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.json_value().await?["version"], 2);

        foo_conn
            .execute(
                "INSERT INTO users (name, email) VALUES ('bob', 'bob@example.com')",
                (),
            )
            .await?;
        assert_eq!(
            count(&foo_conn, "SELECT count(*) FROM users WHERE email IS NULL").await?,
            1
        );
        assert_eq!(
            count(&foo_conn, "SELECT count(*) FROM sqlite_schema WHERE name = 'posts_user'")
                .await?,
            1
        );

        client
            .post(
                &format!("http://primary:8080/v1/schemas/{schema_id}/migrations"),
                json!({ "statement": "CREATE TABLE tags (name TEXT)" }),
            )
            .await?;
        client
            .post(
                "http://primary:8080/v1/namespaces/bar/create",
                json!({ "schema_id": schema_id }),
            )
            .await?;
        let bar =
            Database::open_remote_with_connector("http://bar.primary:8080", "", TurmoilConnector)?;
        let bar_conn = bar.connect()?;
        bar_conn
            .execute("INSERT INTO users (name, email) VALUES ('eve', 'e')", ())
            .await?;
        assert_eq!(count(&bar_conn, "SELECT count(*) FROM tags").await?, 0);

        let schemas = client
            .get("http://primary:8080/v1/schemas")
            .await?
            .json_value()
            .await?;
        assert_eq!(schemas["schemas"][0]["id"], schema_id);
        assert_eq!(schemas["schemas"][0]["version"], 3);

        let migrations = client
            .get(&format!(
                "http://primary:8080/v1/schemas/{schema_id}/migrations"
            ))
            .await?
            .json_value()
            .await?;
        let versions: Vec<_> = migrations["migrations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["version"].as_i64().unwrap())
            .collect();
        assert_eq!(versions, [1, 2, 3]);

        let migration = client
            .get(&format!(
                "http://primary:8080/v1/schemas/{schema_id}/migrations/3"
            ))
            .await?
            .json_value()
            .await?;
        assert_eq!(migration["statement"], "CREATE TABLE tags (name TEXT)");

        let config = client
            .get("http://primary:8080/v1/namespaces/foo/config")
            .await?
            .json_value()
            .await?;
        assert_eq!(config["schema_id"], schema_id);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn managed_namespaces_reject_ddl() {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    let tmp = tempdir().unwrap();
    make_primary(&mut sim, tmp.path().to_path_buf());

    sim.client("client", async {
        let client = Client::new();
        let schema = client
            .post(
                "http://primary:8080/v1/schemas",
                json!({ "name": "app", "statement": "CREATE TABLE t (x)" }),
            )
            .await?
            .json_value()
            .await?;
        client
            .post(
                "http://primary:8080/v1/namespaces/foo/create",
                json!({ "schema_id": schema["id"] }),
            )
            .await?;
        client
            .post("http://primary:8080/v1/namespaces/free/create", json!({}))
            .await?;

        let foo =
            Database::open_remote_with_connector("http://foo.primary:8080", "", TurmoilConnector)?;
        let foo_conn = foo.connect()?;
        for ddl in [
            "CREATE TABLE u (y)",
            "ALTER TABLE t ADD COLUMN y",
            "DROP TABLE t",
            "CREATE INDEX t_x ON t (x)",
            "CREATE VIEW v AS SELECT * FROM t",
            "PRAGMA user_version = 7",
        ] {
            let err = foo_conn.execute(ddl, ()).await.unwrap_err();
            assert!(err.to_string().contains("managed schema"), "{ddl}: {err}");
        }
        foo_conn.execute("INSERT INTO t VALUES (1)", ()).await?;
        foo_conn.execute("UPDATE t SET x = 2", ()).await?;
        assert_eq!(count(&foo_conn, "SELECT count(*) FROM t").await?, 1);
        assert_eq!(count(&foo_conn, "PRAGMA user_version").await?, 1);

        let free =
            Database::open_remote_with_connector("http://free.primary:8080", "", TurmoilConnector)?;
        free.connect()?.execute("CREATE TABLE u (y)", ()).await?;

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn invalid_schema_requests_are_rejected() {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    let tmp = tempdir().unwrap();
    make_primary(&mut sim, tmp.path().to_path_buf());

    sim.client("client", async {
        let client = Client::new();

        for statement in [
            "INSERT INTO t VALUES (1)",
            "CREATE TABLE t (x); DELETE FROM t",
            "CREATE TABLE t (",
            "",
        ] {
            let resp = client
                .post(
                    "http://primary:8080/v1/schemas",
                    json!({ "name": "app", "statement": statement }),
                )
                .await?;
            assert_eq!(resp.status(), 400, "{statement:?}");
        }

        let schema = client
            .post(
                "http://primary:8080/v1/schemas",
                json!({ "name": "app", "statement": "CREATE TABLE t (x)" }),
            )
            .await?
            .json_value()
            .await?;
        let schema_id = schema["id"].as_i64().unwrap();

        let resp = client
            .post(
                "http://primary:8080/v1/schemas",
                json!({ "name": "app", "statement": "CREATE TABLE u (x)" }),
            )
            .await?;
        assert_eq!(resp.status(), 409);

        let migrations = format!("http://primary:8080/v1/schemas/{schema_id}/migrations");
        for statement in ["CREATE TABLE t (y)", "DROP TABLE missing", "SELECT 1"] {
            let resp = client
                .post(&migrations, json!({ "statement": statement }))
                .await?;
            assert_eq!(resp.status(), 400, "{statement:?}");
        }

        let resp = client
            .post(
                "http://primary:8080/v1/schemas/42/migrations",
                json!({ "statement": "CREATE TABLE u (x)" }),
            )
            .await?;
        assert_eq!(resp.status(), 404);
        assert_eq!(
            client
                .get("http://primary:8080/v1/schemas/42")
                .await?
                .status(),
            404
        );
        assert_eq!(client.get(&format!("{migrations}/2")).await?.status(), 404);
        assert_eq!(
            client
                .get(&format!("http://primary:8080/v1/schemas/{schema_id}"))
                .await?
                .json_value()
                .await?["version"],
            1
        );

        let resp = client
            .post(
                "http://primary:8080/v1/namespaces/foo/create",
                json!({ "schema_id": 42 }),
            )
            .await?;
        assert_eq!(resp.status(), 404);

        let resp = client
            .post(
                "http://primary:8080/v1/namespaces/foo/create",
                json!({ "schema_id": schema_id, "dump_url": "file:///dump.sql" }),
            )
            .await?;
        assert_eq!(resp.status(), 400);

        client
            .post(
                "http://primary:8080/v1/namespaces/foo/create",
                json!({ "schema_id": schema_id }),
            )
            .await?;
        let resp = client
            .post("http://primary:8080/v1/namespaces/foo/fork/bar", json!({}))
            .await?;
        assert_eq!(resp.status(), 400);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn duplicate_migrations_are_rejected() {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    let tmp = tempdir().unwrap();
    make_primary(&mut sim, tmp.path().to_path_buf());

    sim.client("client", async {
        let client = Client::new();

        let schema = client
            .post(
                "http://primary:8080/v1/schemas",
                json!({ "name": "app", "statement": "CREATE TABLE t (x)" }),
            )
            .await?
            .json_value()
            .await?;
        let migrations = format!(
            "http://primary:8080/v1/schemas/{}/migrations",
            schema["id"].as_i64().unwrap()
        );

        let statement = "CREATE INDEX IF NOT EXISTS t_x ON t (x)";
        let resp = client
            .post(&migrations, json!({ "statement": statement }))
            .await?;
        assert_eq!(resp.status(), 200);
        let resp = client
            .post(&migrations, json!({ "statement": statement }))
            .await?;
        assert_eq!(resp.status(), 409);
        assert!(resp.body_string().await?.contains("already exists"));

        let resp = client
            .post(&migrations, json!({ "statement": "CREATE TABLE t (x)" }))
            .await?;
        // only the latest migration counts as a duplicate: this one fails the dry run instead
        assert_eq!(resp.status(), 400);

        let list = client.get(&migrations).await?.json_value().await?;
        assert_eq!(list["migrations"].as_array().unwrap().len(), 2);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn only_unused_schemas_can_be_deleted() {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    let tmp = tempdir().unwrap();
    make_primary(&mut sim, tmp.path().to_path_buf());

    sim.client("client", async {
        let client = Client::new();

        let schema = client
            .post(
                "http://primary:8080/v1/schemas",
                json!({ "name": "app", "statement": "CREATE TABLE t (x)" }),
            )
            .await?
            .json_value()
            .await?;
        let schema_id = schema["id"].as_i64().unwrap();
        let schema_url = format!("http://primary:8080/v1/schemas/{schema_id}");
        client
            .post(
                &format!("{schema_url}/migrations"),
                json!({ "statement": "CREATE TABLE u (y)" }),
            )
            .await?;
        client
            .post(
                "http://primary:8080/v1/namespaces/foo/create",
                json!({ "schema_id": schema_id }),
            )
            .await?;

        let resp = client.delete(&schema_url, json!({})).await?;
        assert_eq!(resp.status(), 409);
        assert!(resp.body_string().await?.contains("foo"));
        assert_eq!(client.get(&schema_url).await?.status(), 200);

        let resp = client
            .delete("http://primary:8080/v1/namespaces/foo", json!({}))
            .await?;
        assert_eq!(resp.status(), 200);

        let resp = client.delete(&schema_url, json!({})).await?;
        assert_eq!(resp.status(), 200);
        assert_eq!(client.get(&schema_url).await?.status(), 404);
        assert_eq!(
            client
                .get(&format!("{schema_url}/migrations/1"))
                .await?
                .status(),
            404
        );
        assert_eq!(client.delete(&schema_url, json!({})).await?.status(), 404);

        let resp = client
            .post(
                "http://primary:8080/v1/namespaces/bar/create",
                json!({ "schema_id": schema_id }),
            )
            .await?;
        assert_eq!(resp.status(), 404);

        Ok(())
    });

    sim.run().unwrap();
}
