//! Сквозная проверка синтетических ревизий через Lua, JSONL и Local.
use std::process::Command;
use typeql_sync::{
    local,
    model::{Id, PhysicalRow, Revision},
};

struct Case {
    dir: tempfile::TempDir,
}
impl Case {
    fn new(mode: &str) -> Self {
        let c = Self {
            dir: tempfile::tempdir().unwrap(),
        };
        c.config(mode);
        std::fs::write(c.path("sync.contracts.json"), serde_json::json!({"entries":{"raw.T":{
            "generation":0,"branches":[
                {"version":0,"schema_version":1,"table":"DEL","fields":[]},
                {"version":1,"schema_version":1,"table":"V1","fields":[{"name":"amount","type":"int"}]}
            ]}}}).to_string()).unwrap();
        c
    }
    fn path(&self, name: &str) -> std::path::PathBuf {
        self.dir.path().join(name)
    }
    fn config(&self, mode: &str) {
        std::fs::write(self.path("sync.lua"), format!("return {{ ['raw.T'] = sync.json('rows.jsonl'):{mode}:batch {{ read = 2, write = 1 }} }}")).unwrap();
    }
    fn rows(&self, rows: &[&str]) {
        std::fs::write(self.path("rows.jsonl"), rows.join("\n")).unwrap();
    }
    fn run(&self, success: bool) {
        let o = Command::new(env!("CARGO_BIN_EXE_typeql-sync"))
            .current_dir(self.dir.path())
            .arg(self.path("sync.lua"))
            .args(["raw.T", "--state"])
            .arg(self.path("state"))
            .output()
            .unwrap();
        assert_eq!(
            o.status.success(),
            success,
            "{}\n{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
    }
    fn physical(&self, version: i64) -> Vec<PhysicalRow> {
        local::accepted_rows(&self.path("state"), "raw.T", version).unwrap()
    }
}

#[test]
fn batch_states_and_retries() {
    let c = Case::new("full { revision = 'batch' }");
    let a = r#"{"id":1,"amount":10}"#;
    let b = r#"{"id":2,"amount":20}"#;
    c.rows(&[a, b]);
    c.run(true);
    c.rows(&[a, b, a]);
    c.run(true);
    assert_eq!(c.physical(1).len(), 2);
    // Конфликт одинакового ID за пределами блока не может частично принять поставку.
    c.rows(&[r#"{"id":1,"amount":11}"#, b, r#"{"id":1,"amount":12}"#]);
    c.run(false);
    assert_eq!(c.physical(1).len(), 2);
    c.rows(&[r#"{"id":1,"amount":11}"#, b, r#"{"id":1,"amount":11}"#]);
    c.run(true);
    let rows = c.physical(1);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2].id, Id::Int(1));
    assert_eq!(rows[2].revision, Revision::Int(2));
    assert_eq!(rows[2].values, vec![serde_json::json!(11)]);
    // Исчезновение второго ID не означает удаления; явное удаление и возврат — состояния.
    c.rows(&[r#"{"id":1,"_deleted":true}"#]);
    c.run(true);
    let deleted = c.physical(0);
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].revision, Revision::Int(3));
    c.rows(&[a]);
    c.run(true);
    let rows = c.physical(1);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[3].revision, Revision::Int(4));
    assert_eq!(c.physical(0).len(), 1);
}

#[test]
fn empty_snapshot_and_changed_binding() {
    let c = Case::new("incremental { by = 'id', revision = 'batch' }");
    c.rows(&[]);
    c.run(true);
    assert!(c.physical(1).is_empty());
    c.rows(&[r#"{"id":1,"amount":1}"#]);
    c.run(true);
    assert_eq!(c.physical(1)[0].revision, Revision::Int(2));
    c.config("incremental { by = 'amount', revision = 'batch' }");
    c.run(false);
    assert_eq!(c.physical(1).len(), 1);
}

#[test]
fn ordinary_history_cannot_silently_switch_to_batch() {
    let c = Case::new("full()");
    c.rows(&[r#"{"id":1,"revision":9,"amount":10}"#]);
    c.run(true);
    c.config("full { revision = 'batch' }");
    c.rows(&[r#"{"id":1,"amount":11}"#]);
    c.run(false);
    let rows = c.physical(1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].revision, Revision::Int(9));
    assert_eq!(rows[0].values, vec![serde_json::json!(10)]);
}

// Сервис нарушает контракт latest, пропуская один из запрошенных ID.
struct MissingLatest(typeql_sync::local::Local);
impl typeql_sync::model::Typeql for MissingLatest {
    fn overlap(
        &self,
        r: &typeql_sync::model::OverlapRequest,
    ) -> anyhow::Result<typeql_sync::model::Window> {
        self.0.overlap(r)
    }
    fn prepare(
        &self,
        r: &typeql_sync::model::PrepareRequest,
    ) -> anyhow::Result<typeql_sync::model::Prepared> {
        self.0.prepare(r)
    }
    fn prepare_batch(
        &self,
        r: &typeql_sync::model::PrepareRequest,
        v: i64,
    ) -> anyhow::Result<typeql_sync::model::Prepared> {
        self.0.prepare_batch(r, v)
    }
    fn latest(
        &self,
        attempt: &str,
        ids: &[Id],
    ) -> anyhow::Result<std::collections::HashMap<Id, Option<typeql_sync::model::LogicalState>>>
    {
        let mut states = self.0.latest(attempt, ids)?;
        if let Some(id) = ids.first() {
            states.remove(id);
        }
        Ok(states)
    }
    fn write_part(&self, a: &str, b: &typeql_sync::model::PartBlock) -> anyhow::Result<()> {
        self.0.write_part(a, b)
    }
    fn finish(
        &self,
        r: &typeql_sync::model::FinishRequest,
    ) -> anyhow::Result<typeql_sync::model::Outcome> {
        self.0.finish(r)
    }
    fn status(&self, a: &str) -> anyhow::Result<typeql_sync::model::Outcome> {
        self.0.status(a)
    }
    fn abort(&self, a: &str) -> anyhow::Result<()> {
        self.0.abort(a)
    }
    fn register(
        &self,
        p: &typeql_sync::model::FormatProposal,
    ) -> anyhow::Result<typeql_sync::model::RegisterOutcome> {
        self.0.register(p)
    }
}

#[test]
fn incomplete_latest_does_not_accept_or_advance() {
    let c = Case::new("full { revision = 'batch' }");
    c.rows(&[r#"{"id":1,"amount":10}"#, r#"{"id":2,"amount":20}"#]);
    c.run(true);
    c.rows(&[r#"{"id":1,"amount":11}"#, r#"{"id":2,"amount":21}"#]);
    let job = typeql_sync::config::load(&c.path("sync.lua"))
        .unwrap()
        .jobs
        .remove(0);
    let contracts = typeql_sync::model::Contracts::load(&c.path("sync.contracts.json")).unwrap();
    let tq = MissingLatest(typeql_sync::local::Local::open(&c.path("state"), contracts).unwrap());
    let err = typeql_sync::engine::run(&tq, &job).unwrap_err();
    assert!(
        format!("{err:#}").contains("неполный ответ latest"),
        "{err:#}"
    );
    assert_eq!(c.physical(1).len(), 2);
    drop(tq);
    c.run(true);
    assert_eq!(c.physical(1)[2].revision, Revision::Int(2));
}

#[test]
fn lost_finish_response_preserves_batch_revision() {
    use typeql_sync::model::{Contracts, Faults};
    let c = Case::new("full { revision = 'batch' }");
    c.rows(&[r#"{"id":1,"amount":10}"#]);
    let job = typeql_sync::config::load(&c.path("sync.lua"))
        .unwrap()
        .jobs
        .remove(0);
    let contracts = Contracts::load(&c.path("sync.contracts.json")).unwrap();
    let tq = typeql_sync::local::Local::open(&c.path("state"), contracts)
        .unwrap()
        .with_faults(
            "raw.T",
            Faults {
                drop_response: true,
                ..Default::default()
            },
        );
    typeql_sync::engine::run(&tq, &job).unwrap();
    drop(tq);
    c.run(true);
    assert_eq!(c.physical(1).len(), 1);
    c.rows(&[r#"{"id":1,"amount":11}"#]);
    c.run(true);
    assert_eq!(c.physical(1)[1].revision, Revision::Int(2));
}

#[test]
fn shared_revision_across_branches_and_conflict_with_accepted() {
    let c = Case::new("full { revision = 'batch' }");
    let a = r#"{"id":1,"amount":10}"#;
    c.rows(&[a, r#"{"id":2,"amount":20}"#]);
    c.run(true);
    // Первое состояние совпадает с принятым, второе для того же ID конфликтует.
    c.rows(&[a, r#"{"id":2,"_deleted":true}"#, r#"{"id":1,"amount":11}"#]);
    c.run(false);
    assert_eq!(c.physical(1).len(), 2);
    assert!(c.physical(0).is_empty());
    c.rows(&[r#"{"id":1,"amount":11}"#, r#"{"id":2,"_deleted":true}"#]);
    c.run(true);
    assert_eq!(c.physical(1)[2].revision, Revision::Int(2));
    assert_eq!(c.physical(0)[0].revision, Revision::Int(2));
}
