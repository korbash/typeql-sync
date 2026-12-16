//! Проверка границы готовности без внешнего сервиса и дисковых записей блоков.
use anyhow::{Result, bail};
use std::{path::Path, sync::Mutex};
use typeql_sync::{destination::Destination, engine, model::*};

const ENTRY: &str = "raw.T";

#[derive(Default)]
struct State {
    events: Vec<String>,
    position: Option<Position>,
    finish: Option<FinishRequest>,
    writes: usize,
}
struct Fake {
    state: Mutex<State>,
    branches: Vec<BranchSchema>,
    fail_write: Option<usize>,
    lost_response: bool,
    finish_outcome: Option<Outcome>,
    status_outcome: Option<Outcome>,
}
impl Fake {
    fn new() -> Self {
        let c: Contracts = serde_json::from_value(serde_json::json!({"entries": {ENTRY: {
            "generation": 0, "branches": [
                {"version":1,"schema_version":1,"table":"V1", "fields":[{"name":"amount","type":"int"}], "forbid":["note"]},
                {"version":2,"schema_version":1,"table":"V2", "fields":[{"name":"note","type":"text"}], "forbid":["amount"]}
            ]
        }}})).unwrap();
        Self {
            state: Mutex::new(State::default()),
            branches: c.entries[ENTRY].branches.clone(),
            fail_write: None,
            lost_response: false,
            finish_outcome: None,
            status_outcome: None,
        }
    }
}
impl Typeql for Fake {
    fn overlap(&self, _: &OverlapRequest) -> Result<Window> {
        Ok(Window {
            entry: ENTRY.into(),
            generation: 0,
            position: self.state.lock().unwrap().position.clone(),
            pairs: Default::default(),
            complete: true,
            branches: self.branches.clone(),
            pending: None,
        })
    }
    fn prepare(&self, _: &PrepareRequest) -> Result<Prepared> {
        Ok(Prepared {
            attempt_id: "attempt".into(),
            batch_id: "1".into(),
            root: Default::default(),
            formats: self.branches.clone(),
        })
    }
    fn write_part(&self, _: &str, b: &PartBlock) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        s.writes += 1;
        s.events
            .push(format!("write:{}:{}", b.version, b.rows.len()));
        if self.fail_write == Some(s.writes) {
            bail!("write failure");
        }
        Ok(())
    }
    fn finish(&self, req: &FinishRequest) -> Result<Outcome> {
        let mut s = self.state.lock().unwrap();
        s.events.push("finish".into());
        s.position = Some(req.position.clone());
        s.finish = Some(req.clone());
        if self.lost_response {
            bail!("response lost");
        }
        Ok(self
            .finish_outcome
            .clone()
            .unwrap_or_else(|| Outcome::Accepted(req.position.clone())))
    }
    fn status(&self, id: &str) -> Result<Outcome> {
        let mut s = self.state.lock().unwrap();
        s.events.push(format!("status:{id}"));
        Ok(self
            .status_outcome
            .clone()
            .unwrap_or_else(|| Outcome::Accepted(s.position.clone().unwrap())))
    }
    fn abort(&self, _: &str) -> Result<()> {
        self.state.lock().unwrap().events.push("abort".into());
        Ok(())
    }
    fn register(&self, _: &FormatProposal) -> Result<RegisterOutcome> {
        Ok(RegisterOutcome::Declined(
            "тестовый контракт не разрешает новый формат".into(),
        ))
    }
}
struct Dest<'a> {
    fake: &'a Fake,
    fail: bool,
}
impl Destination for Dest<'_> {
    fn write(&self, _: &str, _: u64, _: &str, _: &BranchSchema, block: &PartBlock) -> Result<()> {
        self.fake.state.lock().unwrap().events.push(format!(
            "dest:{}:{}",
            block.version,
            block.rows.len()
        ));
        if self.fail && block.seq == 1 {
            bail!("destination failure");
        }
        Ok(())
    }
}
fn job(path: &Path, write: usize) -> Job {
    Job {
        entry: ENTRY.into(),
        source: SourceSpec::Json { path: path.into() },
        mode: Mode::Full,
        input: Default::default(),
        batch: Batch {
            read: if write == 100_000 { 1000 } else { 1 },
            write,
            bytes: None,
        },
        versions: Default::default(),
        target: Target::Local,
    }
}
fn run_rows(rows: &str, fake: &Fake, write: usize, dest_fail: bool) -> Result<JobReport> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("rows.jsonl");
    std::fs::write(&path, rows)?;
    engine::run_with_destination(
        fake,
        &job(&path, write),
        &Dest {
            fake,
            fail: dest_fail,
        },
        "test",
    )
}
fn events(fake: &Fake) -> Vec<String> {
    fake.state.lock().unwrap().events.clone()
}

#[test]
fn branches_and_remainders_precede_one_finish() {
    let f = Fake::new();
    let rows = "{\"id\":1,\"revision\":1,\"amount\":1}\n{\"id\":2,\"revision\":1,\"note\":\"x\"}\n{\"id\":3,\"revision\":1,\"amount\":2}\n{\"id\":4,\"revision\":1,\"amount\":3}\n";
    let r = run_rows(rows, &f, 2, false).unwrap();
    assert!(matches!(r.outcome, Outcome::Accepted(_)));
    assert_eq!(
        events(&f),
        [
            "write:1:2",
            "dest:1:2",
            "write:1:1",
            "dest:1:1",
            "write:2:1",
            "dest:2:1",
            "finish"
        ]
    );
    let s = f.state.lock().unwrap();
    let parts = &s.finish.as_ref().unwrap().parts;
    assert_eq!(
        parts
            .iter()
            .map(|p| (p.version, p.rows, p.blocks))
            .collect::<Vec<_>>(),
        vec![(1, 3, 2), (2, 1, 1)]
    );
}

#[test]
fn last_write_or_destination_failure_never_finishes() {
    let rows = "{\"id\":1,\"revision\":1,\"amount\":1}\n{\"id\":2,\"revision\":1,\"amount\":2}\n{\"id\":3,\"revision\":1,\"amount\":3}\n";
    let mut f = Fake::new();
    f.fail_write = Some(2);
    assert!(run_rows(rows, &f, 2, false).is_err());
    assert_eq!(events(&f), ["write:1:2", "dest:1:2", "write:1:1", "abort"]);
    let f = Fake::new();
    assert!(run_rows(rows, &f, 2, true).is_err());
    assert_eq!(
        events(&f),
        ["write:1:2", "dest:1:2", "write:1:1", "dest:1:1", "abort"]
    );
}

#[test]
fn rejected_last_page_and_lost_finish_response() {
    let bad =
        "{\"id\":1,\"revision\":1,\"amount\":1}\n{\"id\":2,\"revision\":1,\"unexpected\":2}\n";
    let f = Fake::new();
    let r = run_rows(bad, &f, 1, false).unwrap();
    assert!(matches!(r.outcome, Outcome::Rejected { .. }));
    assert_eq!(events(&f), ["write:1:1", "dest:1:1", "abort"]);
    let mut f = Fake::new();
    f.lost_response = true;
    let r = run_rows("{\"id\":1,\"revision\":1,\"amount\":1}\n", &f, 10, false).unwrap();
    assert!(matches!(r.outcome, Outcome::Accepted(_)));
    assert_eq!(
        events(&f),
        ["write:1:1", "dest:1:1", "finish", "status:attempt"]
    );
}

#[test]
fn empty_snapshot_then_empty_delta() {
    let f = Fake::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty");
    std::fs::write(&path, "").unwrap();
    let j = job(&path, 2);
    let d = Dest {
        fake: &f,
        fail: false,
    };
    let first = engine::run_with_destination(&f, &j, &d, "test").unwrap();
    assert!(!first.skipped);
    {
        let s = f.state.lock().unwrap();
        let fin = s.finish.as_ref().unwrap();
        assert_eq!(fin.kind, BatchKind::Snapshot);
        assert_eq!(fin.parts.len(), 2);
        assert!(fin.parts.iter().all(|p| p.rows == 0 && p.blocks == 0));
    }
    let second = engine::run_with_destination(&f, &j, &d, "test").unwrap();
    assert!(second.skipped);
    assert_eq!(events(&f), ["finish", "abort"]);
}

/// Большой контрактный пример запускается отдельно: cargo test --test finish -- --ignored
#[test]
#[ignore]
fn documented_six_blocks() {
    let f = Fake::new();
    let mut rows = String::new();
    for id in 0..523_400 {
        use std::fmt::Write;
        writeln!(rows, "{{\"id\":{id},\"revision\":1,\"amount\":1}}").unwrap();
    }
    let r = run_rows(&rows, &f, 100_000, false).unwrap();
    assert_eq!(r.stats.read, 523_400);
    assert_eq!(r.stats.blocks, 6);
    assert_eq!(r.stats.pages, 524);
    let e = events(&f);
    let writes: Vec<_> = e
        .iter()
        .filter(|x| x.starts_with("write:"))
        .cloned()
        .collect();
    assert_eq!(
        writes,
        [
            "write:1:100000",
            "write:1:100000",
            "write:1:100000",
            "write:1:100000",
            "write:1:100000",
            "write:1:23400"
        ]
    );
    assert_eq!(e.iter().filter(|x| *x == "finish").count(), 1);
    assert_eq!(e.iter().filter(|x| x.starts_with("dest:")).count(), 6);
    assert!(matches!(r.outcome, Outcome::Accepted(_)));
}

#[test]
fn six_blocks_two_branches_and_failed_final_remainder_preserves_position() {
    let mut rows = String::new();
    use std::fmt::Write;
    for id in 0..6 {
        writeln!(rows, "{{\"id\":{id},\"revision\":2,\"amount\":1}}").unwrap();
    }
    for id in 6..11 {
        writeln!(rows, "{{\"id\":{id},\"revision\":2,\"note\":\"x\"}}").unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows");
    std::fs::write(&path, rows).unwrap();
    let j = job(&path, 2);
    let old = Position {
        snapshot_done: true,
        batches: 4,
        binding: format!("{} + embedded:test", j.binding()),
        ..Default::default()
    };
    let mut f = Fake::new();
    f.fail_write = Some(6);
    f.state.lock().unwrap().position = Some(old.clone());
    let d = Dest {
        fake: &f,
        fail: false,
    };
    assert!(engine::run_with_destination(&f, &j, &d, "test").is_err());
    let s = f.state.lock().unwrap();
    assert_eq!(s.position.as_ref(), Some(&old));
    assert_eq!(s.writes, 6);
    assert_eq!(
        s.events.iter().filter(|e| e.starts_with("dest:")).count(),
        5
    );
    assert_eq!(&s.events[s.events.len() - 2..], ["write:2:1", "abort"]);
    assert!(!s.events.iter().any(|e| e == "finish"));
    drop(s);

    // Повтор того же входа с прежней позиции и без отказа: те же шесть блоков,
    // один сигнал готовности последним и один приём.
    f.fail_write = None;
    {
        let mut s = f.state.lock().unwrap();
        s.events.clear();
        s.writes = 0;
        assert_eq!(s.position.as_ref(), Some(&old));
    }
    let d = Dest {
        fake: &f,
        fail: false,
    };
    let report = engine::run_with_destination(&f, &j, &d, "test").unwrap();
    assert!(!report.skipped);
    assert_eq!(report.stats.blocks, 6);
    let s = f.state.lock().unwrap();
    assert_eq!(s.writes, 6);
    assert_eq!(
        s.events
            .iter()
            .filter(|e| e.starts_with("write:"))
            .cloned()
            .collect::<Vec<_>>(),
        [
            "write:1:2",
            "write:1:2",
            "write:1:2",
            "write:2:2",
            "write:2:2",
            "write:2:1"
        ]
    );
    assert_eq!(s.events.iter().filter(|e| *e == "finish").count(), 1);
    assert_eq!(s.events.last().unwrap(), "finish");
    assert!(!s.events.iter().any(|e| e.starts_with("status:")));
    let fin = s.finish.as_ref().unwrap();
    assert_eq!(
        fin.parts
            .iter()
            .map(|p| (p.version, p.rows, p.blocks))
            .collect::<Vec<_>>(),
        vec![(1, 6, 3), (2, 5, 3)]
    );
    assert_eq!(fin.position.batches, 5);
    match &report.outcome {
        Outcome::Accepted(p) => assert_eq!(p.batches, 5),
        other => panic!("ожидался приём, получено {other:?}"),
    }
    assert_eq!(s.position.as_ref().map(|p| p.batches), Some(5));
}

#[test]
fn foreign_attempt_outcomes_are_rejected_without_polling_foreign_id() {
    for foreign in [
        Outcome::Checking {
            attempt_id: "foreign".into(),
        },
        Outcome::Rejected {
            attempt_id: "foreign".into(),
            reason: "no".into(),
        },
    ] {
        let rows = "{\"id\":1,\"revision\":1,\"amount\":1}\n";
        let mut f = Fake::new();
        f.finish_outcome = Some(foreign.clone());
        assert!(run_rows(rows, &f, 10, false).is_err());
        assert_eq!(events(&f), ["write:1:1", "dest:1:1", "finish"]);

        let mut f = Fake::new();
        f.lost_response = true;
        f.status_outcome = Some(foreign);
        assert!(run_rows(rows, &f, 10, false).is_err());
        assert_eq!(
            events(&f),
            ["write:1:1", "dest:1:1", "finish", "status:attempt"]
        );
    }
}

#[test]
fn checking_polls_original_attempt_id() {
    let mut f = Fake::new();
    f.finish_outcome = Some(Outcome::Checking {
        attempt_id: "attempt".into(),
    });
    let report = run_rows("{\"id\":1,\"revision\":1,\"amount\":1}\n", &f, 10, false).unwrap();
    assert!(matches!(report.outcome, Outcome::Accepted(_)));
    assert_eq!(
        events(&f),
        ["write:1:1", "dest:1:1", "finish", "status:attempt"]
    );
}

#[cfg(feature = "http")]
#[test]
fn connector_read_failure_after_written_pages_never_finishes() {
    const CHILD: &str = "TYPEQL_SYNC_FINISH_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "connector_read_failure_after_written_pages_never_finishes",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("TYPEQL_SYNC_FINISH_TEST", "http://127.0.0.1:1")
            .env_remove("TYPEQL_SYNC_FINISH_TEST_TOKEN")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let mut j = job(Path::new("unused"), 2);
    j.source = SourceSpec::Connector {
        conn: "finish_test".into(),
        script: r#"return { ["raw.T"] = sync.connector("finish_test", function(api)
            api:emit { id = 1, revision = 1, amount = 1 }
            api:emit { id = 2, revision = 1, amount = 2 }
            api:emit { id = 3, revision = 1, amount = 3 }
            api:emit { id = 4, revision = 1, amount = 4 }
            error("page failure")
        end):full() }"#
            .into(),
    };
    let f = Fake::new();
    let old = Position {
        snapshot_done: true,
        batches: 4,
        binding: format!("{} + embedded:test", j.binding()),
        ..Default::default()
    };
    f.state.lock().unwrap().position = Some(old.clone());
    let d = Dest {
        fake: &f,
        fail: false,
    };
    let err = engine::run_with_destination(&f, &j, &d, "test").unwrap_err();
    assert!(format!("{err:#}").contains("page failure"), "{err:#}");
    let s = f.state.lock().unwrap();
    assert_eq!(s.position.as_ref(), Some(&old));
    assert_eq!(
        s.events,
        ["write:1:2", "dest:1:2", "write:1:2", "dest:1:2", "abort"]
    );
}
