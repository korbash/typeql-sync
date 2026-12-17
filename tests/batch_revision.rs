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
        self.command(success, &[])
    }
    fn command(&self, success: bool, cmd: &[&str]) {
        let o = Command::new(env!("CARGO_BIN_EXE_typeql-sync"))
            .current_dir(self.dir.path())
            .args(cmd)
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
    // Исчезновение второго ID и явное удаление первого получают одну R.
    c.config("full { revision = 'batch', max_missing_percent = 50 }");
    c.rows(&[r#"{"id":1,"_deleted":true}"#]);
    c.run(true);
    let deleted = c.physical(0);
    assert_eq!(deleted.len(), 2);
    assert_eq!(deleted[0].revision, Revision::Int(3));
    c.rows(&[a]);
    c.run(true);
    let rows = c.physical(1);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[3].revision, Revision::Int(4));
    assert_eq!(c.physical(0).len(), 2);
}

#[test]
fn empty_delta_does_not_spend_revision_and_changed_binding() {
    let c = Case::new("incremental { by = 'id', revision = 'batch' }");
    c.rows(&[]);
    c.run(true);
    assert!(c.physical(1).is_empty());
    c.rows(&[r#"{"id":1,"amount":1}"#]);
    c.run(true);
    assert_eq!(c.physical(1)[0].revision, Revision::Int(1));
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

// Хранилище пропустило запрошенный ID.
use typeql_sync::model::{
    Backend, CheckpointStore, HistoryQuery, InputStore, LogicalState, PrepareRequest, Prepared,
    Publisher, Window,
};
struct MissingLatest(typeql_sync::local::Local);
impl Backend for MissingLatest {
    fn input(&self) -> &dyn InputStore {
        self
    }
    fn publisher(&self) -> &dyn Publisher {
        self.0.publisher()
    }
    fn checkpoints(&self) -> &dyn CheckpointStore {
        self.0.checkpoints()
    }
}
impl InputStore for MissingLatest {
    fn generation(&self, e: &str) -> anyhow::Result<u64> {
        self.0.input().generation(e)
    }
    fn history(&self, e: &str, g: u64, b: HistoryQuery<'_>) -> anyhow::Result<Window> {
        self.0.input().history(e, g, b)
    }
    fn begin(&self, r: &PrepareRequest) -> anyhow::Result<Prepared> {
        self.0.input().begin(r)
    }
    fn states(
        &self,
        attempt: &str,
        ids: &[Id],
    ) -> anyhow::Result<std::collections::HashMap<Id, Option<LogicalState>>> {
        let mut states = self.0.input().states(attempt, ids)?;
        if let Some(id) = ids.first() {
            states.remove(id);
        }
        Ok(states)
    }
    fn write_part(&self, a: &str, b: &typeql_sync::model::PartBlock) -> anyhow::Result<()> {
        self.0.input().write_part(a, b)
    }
    fn abort(&self, a: &str) -> anyhow::Result<()> {
        self.0.input().abort(a)
    }
    fn register(
        &self,
        p: &typeql_sync::model::FormatProposal,
    ) -> anyhow::Result<typeql_sync::model::RegisterOutcome> {
        self.0.input().register(p)
    }
}

#[test]
fn incomplete_latest_does_not_accept_or_advance() {
    let c = Case::new("incremental { by = 'id', overlap = 100, revision = 'batch' }");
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
        format!("{err:#}").contains("неполный ответ о последних состояниях"),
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

#[test]
fn eight_changes_disappearance_empty_return_and_cold_start() {
    let c = Case::new("full { revision = 'batch' }");
    let state = c.path("state");
    let write = |count: i64, changed: i64| {
        let text = (1..=count)
            .map(|id| serde_json::json!({"id":id,"amount":if id<=changed{55}else{1}}).to_string())
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(c.path("rows.jsonl"), text).unwrap();
    };
    let batches = || local::deliveries(&state, "raw.T", 0).unwrap().len();
    let lose = || std::fs::remove_file(state.join("entries/raw.T/g0/checkpoint.json")).unwrap();
    write(0, 0);
    c.run(true);
    c.run(true);
    assert_eq!(batches(), 1);
    write(25, 0);
    c.run(true);
    c.run(true);
    assert_eq!(batches(), 2);
    assert!(c.physical(1).iter().all(|r| r.revision == Revision::Int(1)));
    lose();
    c.run(false);
    c.command(false, &["recover", "cold"]);
    c.command(true, &["recover", "cold", "--confirm-same-source"]);
    assert_eq!(batches(), 2);
    write(25, 8);
    c.run(true);
    let live = c.physical(1);
    assert_eq!(live.len(), 33);
    assert!(live[25..].iter().all(|r| r.revision == Revision::Int(2)));
    write(24, 8);
    c.run(true);
    c.run(true);
    let deleted = c.physical(0);
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].id, Id::Int(25));
    assert_eq!(deleted[0].revision, Revision::Int(3));
    write(0, 0);
    c.run(false);
    assert_eq!(batches(), 4);
    c.config("full { revision='batch', max_missing_percent=100 }");
    c.run(true);
    c.run(true);
    assert_eq!(batches(), 5);
    assert_eq!(c.physical(0).len(), 25);
    assert!(
        c.physical(0)[1..]
            .iter()
            .all(|r| r.revision == Revision::Int(4))
    );
    write(1, 0);
    c.run(true);
    c.run(true);
    assert_eq!(batches(), 6);
    assert_eq!(c.physical(1).last().unwrap().revision, Revision::Int(5));
}

#[test]
fn supplied_revision_missing_policy_and_late_history() {
    for keep in [false, true] {
        let c = Case::new(if keep {
            "full { missing='keep' }"
        } else {
            "full()"
        });
        let first = r#"{"id":1,"revision":3,"amount":10}"#;
        let second = r#"{"id":2,"revision":5,"amount":20}"#;
        c.rows(&[first, second, first]);
        c.run(true);
        c.run(true);
        assert_eq!(c.physical(1).len(), 2);
        let before = local::position(&c.path("state"), "raw.T").unwrap();
        c.rows(&[r#"{"id":1,"revision":1,"amount":0}"#, second]);
        c.run(false);
        c.rows(&[
            first,
            r#"{"id":2,"revision":6,"amount":7}"#,
            r#"{"id":2,"revision":6,"amount":8}"#,
        ]);
        c.run(false);
        assert_eq!(local::position(&c.path("state"), "raw.T").unwrap(), before);
        c.rows(&[first]);
        c.run(keep);
        assert_eq!(local::position(&c.path("state"), "raw.T").unwrap(), before);
        c.rows(&[r#"{"id":1,"revision":4,"amount":10}"#]);
        c.run(keep);
        assert_eq!(c.physical(1).len(), if keep { 3 } else { 2 });
        if !keep {
            c.config("full { missing='keep' }");
            c.run(true);
            assert_eq!(c.physical(1).len(), 3);
        }
        assert!(c.physical(0).is_empty());
    }
    for bad in [
        "full {missing='drop'}",
        "full {revision='batch',missing='keep'}",
    ] {
        let c = Case::new(bad);
        assert!(typeql_sync::config::load(&c.path("sync.lua")).is_err());
    }
}

#[test]
fn latest_across_versions_deleted_and_canonical_json() {
    let c = Case::new("full { revision = 'batch', max_missing_percent=100 }");
    std::fs::write(
        c.path("sync.contracts.json"),
        serde_json::json!({"entries":{"raw.T":{"branches":[
            {"version":0,"schema_version":1,"table":"DEL","fields":[]},
            {"version":1,"schema_version":1,"table":"V1","fields":[{"name":"amount","type":"int"}]},
            {"version":2,"schema_version":2,"table":"V2","fields":[{"name":"detail","type":"json"}]}
        ]}}})
        .to_string(),
    )
    .unwrap();
    let a = r#"{"id":7,"amount":5}"#;
    let b = r#"{"id":7,"detail":{"x":1,"y":2}}"#;
    let reordered = r#"{"id":7,"detail":{"y":2,"x":1}}"#;
    for rows in [
        vec![a],
        vec![b],
        vec![reordered, b],
        vec![],
        vec![],
        vec![a],
        vec![a],
    ] {
        c.rows(&rows);
        c.run(true);
    }
    assert_eq!(c.physical(1).len(), 2);
    assert_eq!(c.physical(1)[1].revision, Revision::Int(4));
    assert_eq!(c.physical(2).len(), 1);
    assert_eq!(c.physical(0).len(), 1);
    assert_eq!(c.physical(0)[0].revision, Revision::Int(3));
}

#[test]
fn broken_page_after_live_snapshot_cannot_delete() {
    let c = Case::new("full { revision = 'batch' }");
    let state = c.path("state");
    let a = r#"{"id":1,"amount":10}"#;
    let b = r#"{"id":2,"amount":20}"#;
    c.rows(&[a, b, r#"{"id":3,"amount":30}"#]);
    c.run(true);
    let before = local::position(&state, "raw.T").unwrap();
    // Страница из двух строк уже сохранена. Конец следующей оборван.
    c.rows(&[a, b, r#"{"id":3,"amount":"#]);
    c.run(false);
    assert_eq!(local::position(&state, "raw.T").unwrap(), before);
    assert_eq!(local::deliveries(&state, "raw.T", 0).unwrap().len(), 1);
    assert!(c.physical(0).is_empty());
}

#[test]
fn full_cannot_restore_an_old_known_pair_over_deleted() {
    for mode in ["full()", "full {missing='keep'}"] {
        let c = Case::new(mode);
        let old = r#"{"id":17,"revision":10,"amount":42}"#;
        c.rows(&[old]);
        c.run(true);
        c.rows(&[r#"{"id":17,"revision":20,"_deleted":true}"#]);
        c.run(true);
        let before = local::position(&c.path("state"), "raw.T").unwrap();
        c.rows(&[old]);
        c.run(false);
        assert_eq!(local::position(&c.path("state"), "raw.T").unwrap(), before);
        assert_eq!(c.physical(0).len(), 1);
        assert_eq!(c.physical(1).len(), 1);
    }
}

#[test]
fn disappearance_limit_includes_empty_cold_and_exact_boundary() {
    let c = Case::new("full {revision='batch'}");
    let rows = (1..=10)
        .map(|id| format!(r#"{{"id":{id},"amount":1}}"#))
        .collect::<Vec<_>>();
    let lines = rows.iter().map(String::as_str).collect::<Vec<_>>();
    c.rows(&lines);
    c.run(true);
    c.rows(&lines[..9]);
    c.run(true); // ровно 10%
    let state = c.path("state");
    let before = local::position(&state, "raw.T").unwrap();
    c.rows(&lines[..8]);
    c.run(false); // 1 из 9
    assert_eq!(local::position(&state, "raw.T").unwrap(), before);
    std::fs::remove_file(state.join("entries/raw.T/g0/checkpoint.json")).unwrap();
    c.rows(&[]);
    let cold = ["recover", "cold", "--confirm-same-source"];
    c.command(false, &cold);
    assert_eq!(c.physical(0).len(), 1);
    assert_eq!(local::deliveries(&state, "raw.T", 0).unwrap().len(), 2);
    c.config("full {revision='batch',max_missing_percent=100}");
    c.command(true, &cold);
    assert_eq!(c.physical(0).len(), 10);
    for mode in [
        "full {max_missing_percent=100}",
        "full {revision='batch',max_missing_percent=-1}",
        "full {revision='batch',max_missing_percent=101}",
        "full {revision='batch',max_missing_percent=0.5}",
        "incremental {by='id', revision='batch',max_missing_percent=50}",
    ] {
        c.config(mode);
        assert!(typeql_sync::config::load(&c.path("sync.lua")).is_err());
    }
}
