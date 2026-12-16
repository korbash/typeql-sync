//! Предел выходного буфера в байтах и встроенное назначение.
//!
//! Предел `bytes` общий на вход, а не на каждую ветвь: блоки всех частей
//! уходят вместе, как только набран объём. Проверяется также, что разбивка
//! на блоки не влияет на `content_hash` части, а ошибка назначения не
//! двигает принятую позицию.

use std::path::Path;
use std::sync::Mutex;
use typeql_sync::destination::Destination;
use typeql_sync::engine;
use typeql_sync::local::{self, Local};
use typeql_sync::model::*;

const ENTRY: &str = "raw.ORDERS";

fn contracts() -> Contracts {
    serde_json::from_value(serde_json::json!({
        "entries": {
            ENTRY: {
                "generation": 0,
                "branches": [
                    {
                        "version": 1,
                        "schema_version": 1,
                        "table": "V1",
                        "fields": [{ "name": "note", "type": "text" }],
                        "forbid": ["amount"]
                    },
                    {
                        "version": 2,
                        "schema_version": 1,
                        "table": "V2",
                        "fields": [{ "name": "amount", "type": "int" }],
                        "forbid": ["note"]
                    }
                ]
            }
        }
    }))
    .expect("контракты разобраны")
}

fn job(path: &Path, write: usize, bytes: Option<usize>) -> Job {
    Job {
        entry: ENTRY.to_string(),
        source: SourceSpec::Json {
            path: path.to_path_buf(),
        },
        mode: Mode::Full,
        batch: Batch {
            read: 2,
            write,
            bytes,
        },
        versions: VersionOpts::default(),
        target: Target::Local,
        input: Default::default(),
    }
}

fn write_lines(path: &Path, lines: &[String]) {
    let text: String = lines.iter().map(|l| format!("{l}\n")).collect();
    std::fs::write(path, text).expect("срез записан");
}

/// `n` записей V1 с нагрузкой заданной длины.
fn v1(n: i64, pad: usize) -> Vec<String> {
    (1..=n)
        .map(|i| {
            let note = "x".repeat(pad);
            format!("{{\"id\":{i},\"revision\":{i},\"note\":\"{note}\"}}")
        })
        .collect()
}

fn accepted(r: &JobReport) -> Position {
    match &r.outcome {
        Outcome::Accepted(p) => p.clone(),
        other => panic!("вход не принят: {other:?}"),
    }
}

fn parts(state: &Path) -> Vec<PartSummary> {
    local::accepted_parts(state, ENTRY, 0).expect("части поставки")
}

struct Case {
    _dir: tempfile::TempDir,
    file: std::path::PathBuf,
    state: std::path::PathBuf,
}

impl Case {
    fn new() -> Case {
        let dir = tempfile::tempdir().expect("временный каталог");
        let file = dir.path().join("src.jsonl");
        let state = dir.path().join("state");
        Case {
            _dir: dir,
            file,
            state,
        }
    }
    fn tq(&self) -> Local {
        Local::open(&self.state, contracts()).expect("локальный TypeQL")
    }
}

// ---------------------------------------------------------------------------
// Предел буфера
// ---------------------------------------------------------------------------

/// Без `bytes` поведение прежнее: блоки режет только `write`.
#[test]
fn without_bytes_blocks_follow_write() {
    let c = Case::new();
    write_lines(&c.file, &v1(10, 4));
    let r = engine::run(&c.tq(), &job(&c.file, 4, None)).expect("опрос");
    assert_eq!(r.stats.new, 10);
    // 4 + 4 + 2
    assert_eq!(r.stats.blocks, 3);
}

/// Крупный предел не мешает обычному `write`: отправка по строкам.
#[test]
fn large_budget_keeps_write_blocks() {
    let c = Case::new();
    write_lines(&c.file, &v1(10, 4));
    let r = engine::run(&c.tq(), &job(&c.file, 4, Some(1 << 20))).expect("опрос");
    assert_eq!(r.stats.new, 10);
    assert_eq!(r.stats.blocks, 3);
}

/// Одинаковые строки дают одинаковые блоки: учёт не «уплывает» от истории
/// роста ёмкости вектора части (повторный счёт уже занятой ячейки).
#[test]
fn equal_rows_give_stable_blocks() {
    let c = Case::new();
    write_lines(&c.file, &v1(12, 50));
    let rec = Recorder::default();
    engine::run_with_destination(&c.tq(), &job(&c.file, 1000, Some(900)), &rec, "staging")
        .expect("опрос");
    let seen = rec.seen.lock().expect("журнал").clone();
    assert!(seen.len() > 2, "ожидалась разбивка на блоки: {seen:?}");
    assert_eq!(seen.iter().map(|s| s.2).sum::<usize>(), 12);
    let full = seen[0].2;
    assert!(
        seen[..seen.len() - 1].iter().all(|s| s.2 == full),
        "блоки равных строк разошлись: {seen:?}"
    );
    assert!(seen[seen.len() - 1].2 <= full, "{seen:?}");
}

/// Маленький предел: блоков больше, чем дал бы один `write`, и все строки на месте.
#[test]
fn small_budget_splits_blocks() {
    let c = Case::new();
    write_lines(&c.file, &v1(8, 64));
    let big = engine::run(&c.tq(), &job(&c.file, 1000, None)).expect("опрос без предела");
    assert_eq!(big.stats.blocks, 1);

    let c2 = Case::new();
    write_lines(&c2.file, &v1(8, 64));
    let r = engine::run(&c2.tq(), &job(&c2.file, 1000, Some(200))).expect("опрос с пределом");
    assert_eq!(r.stats.new, 8);
    assert!(r.stats.blocks > 1, "предел должен был разрезать часть");
    assert_eq!(
        local::accepted_rows(&c2.state, ENTRY, 1)
            .expect("строки ветви")
            .len(),
        8
    );
}

/// Предел общий на вход: обе ветви отправляются вместе, ни одна не копит свой буфер.
#[test]
fn budget_is_shared_between_branches() {
    let mut lines = Vec::new();
    for i in 1..=6 {
        let note = "y".repeat(80);
        lines.push(format!(
            "{{\"id\":{i},\"revision\":{i},\"note\":\"{note}\"}}"
        ));
        lines.push(format!(
            "{{\"id\":{},\"revision\":{},\"amount\":{i}}}",
            100 + i,
            100 + i
        ));
    }
    let c = Case::new();
    write_lines(&c.file, &lines);
    let r = engine::run(&c.tq(), &job(&c.file, 1000, Some(300))).expect("опрос");
    assert_eq!(r.stats.new, 12);
    let p = parts(&c.state);
    let v1_blocks = p.iter().find(|p| p.version == 1).expect("часть V1").blocks;
    let v2_blocks = p.iter().find(|p| p.version == 2).expect("часть V2").blocks;
    // Общий предел отправляет мелкую ветвь V2 вместе с крупной V1, а не копит её.
    assert!(
        v2_blocks > 1,
        "мелкая ветвь должна уходить вместе с общим буфером, блоков {v2_blocks}"
    );
    assert!(v1_blocks > 1);
}

/// `write` и `bytes` действуют вместе: блок не длиннее `write`, строки не
/// теряются. Точная граница общего бюджета проверена в `engine::tests`.
#[test]
fn write_and_bytes_apply_together() {
    let mut lines = Vec::new();
    for i in 1..=6 {
        let note = "y".repeat(40);
        lines.push(format!(
            "{{\"id\":{i},\"revision\":{i},\"note\":\"{note}\"}}"
        ));
        lines.push(format!(
            "{{\"id\":{},\"revision\":{},\"amount\":{i}}}",
            100 + i,
            100 + i
        ));
    }
    let c = Case::new();
    write_lines(&c.file, &lines);
    let rec = Recorder::default();
    let r = engine::run_with_destination(&c.tq(), &job(&c.file, 3, Some(600)), &rec, "staging")
        .expect("опрос");
    let seen = rec.seen.lock().expect("журнал").clone();
    assert_eq!(r.stats.new, 12);
    assert_eq!(seen.iter().map(|s| s.2).sum::<usize>(), 12, "{seen:?}");
    assert!(
        seen.iter().all(|s| s.2 <= 3),
        "блок длиннее write: {seen:?}"
    );
}

/// Строка крупнее предела идёт отдельным блоком сразу и ничего не теряет.
#[test]
fn oversized_row_goes_alone() {
    let mut lines = v1(2, 4);
    let note = "z".repeat(4096);
    lines.insert(
        1,
        format!("{{\"id\":99,\"revision\":99,\"note\":\"{note}\"}}"),
    );
    let c = Case::new();
    write_lines(&c.file, &lines);
    let r = engine::run(&c.tq(), &job(&c.file, 1000, Some(256))).expect("опрос");
    assert_eq!(r.stats.new, 3);
    let rows = local::accepted_rows(&c.state, ENTRY, 1).expect("строки ветви");
    assert_eq!(rows.len(), 3);
    assert!(
        rows.iter().any(|r| r.id == Id::Int(99)),
        "большая строка должна быть принята"
    );
    // Блоков ровно три: две мелкие строки не склеиваются с крупной.
    assert_eq!(r.stats.blocks, 3);
}

/// После раннего сброса приём продолжается: повтор тех же пар на втором опросе
/// пропущен целиком, включая уже сброшенные блоки.
#[test]
fn repeat_after_early_flush_is_skipped() {
    let c = Case::new();
    write_lines(&c.file, &v1(6, 64));
    let r1 = engine::run(&c.tq(), &job(&c.file, 1000, Some(200))).expect("первый опрос");
    assert_eq!(r1.stats.new, 6);
    assert!(r1.stats.blocks > 1);

    let r2 = engine::run(&c.tq(), &job(&c.file, 1000, Some(200))).expect("второй опрос");
    assert_eq!(r2.stats.new, 0);
    assert_eq!(r2.stats.repeated, 6);
    assert!(r2.skipped);
}

/// Пропущенные (известные) пары предел не расходуют: разбивка новых строк
/// совпадает с разбивкой того же набора без повторов.
#[test]
fn skipped_rows_do_not_consume_budget() {
    let fresh = {
        let c = Case::new();
        write_lines(&c.file, &v1(4, 64));
        engine::run(&c.tq(), &job(&c.file, 1000, Some(400))).expect("опрос")
    };

    let c = Case::new();
    write_lines(&c.file, &v1(4, 64));
    let tq = c.tq();
    engine::run(&tq, &job(&c.file, 1000, Some(400))).expect("первый опрос");
    // Те же 4 известные пары + 4 новые: известные не занимают буфер.
    let mut lines = v1(4, 64);
    lines.extend((5..=8).map(|i| {
        let note = "x".repeat(64);
        format!("{{\"id\":{i},\"revision\":{i},\"note\":\"{note}\"}}")
    }));
    write_lines(&c.file, &lines);
    let r2 = engine::run(&tq, &job(&c.file, 1000, Some(400))).expect("второй опрос");
    assert_eq!(r2.stats.new, 4);
    assert_eq!(r2.stats.repeated, 4);
    assert_eq!(
        r2.stats.blocks, fresh.stats.blocks,
        "повторы не должны менять разбивку"
    );
}

/// `content_hash` части зависит от строк, а не от разбивки на блоки.
#[test]
fn content_hash_is_independent_of_split() {
    let mut hashes = Vec::new();
    let mut blocks = Vec::new();
    for bytes in [None, Some(10_000), Some(300), Some(64)] {
        let c = Case::new();
        write_lines(&c.file, &v1(7, 48));
        let r = engine::run(&c.tq(), &job(&c.file, 1000, bytes)).expect("опрос");
        let p = parts(&c.state);
        let v1p = p.iter().find(|p| p.version == 1).expect("часть V1");
        assert_eq!(v1p.rows, 7);
        hashes.push(v1p.content_hash.clone());
        blocks.push(r.stats.blocks);
    }
    assert!(
        hashes.windows(2).all(|w| w[0] == w[1]),
        "content_hash разошёлся при разной разбивке: {hashes:?}"
    );
    assert!(
        blocks.iter().any(|b| *b != blocks[0]),
        "разбивка должна была различаться: {blocks:?}"
    );
}

// ---------------------------------------------------------------------------
// Встроенное назначение
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Recorder {
    /// (версия, номер блока, строк); `fail_after` блоков — и дальше ошибка.
    seen: Mutex<Vec<(i64, u32, usize)>>,
    fail_after: Option<usize>,
}

impl Destination for Recorder {
    fn write(
        &self,
        entry: &str,
        _generation: u64,
        attempt_id: &str,
        schema: &BranchSchema,
        block: &PartBlock,
    ) -> anyhow::Result<()> {
        assert_eq!(entry, ENTRY);
        assert!(!attempt_id.is_empty());
        assert_eq!(schema.version, block.version);
        let mut seen = self.seen.lock().expect("журнал назначения");
        if self.fail_after.is_some_and(|n| seen.len() >= n) {
            anyhow::bail!("назначение недоступно");
        }
        seen.push((block.version, block.seq, block.rows.len()));
        Ok(())
    }
}

/// Встроенный writer получает все блоки после записи черновика и до приёма.
#[test]
fn embedded_destination_sees_every_block() {
    let c = Case::new();
    write_lines(&c.file, &v1(5, 32));
    let rec = Recorder::default();
    let r = engine::run_with_destination(&c.tq(), &job(&c.file, 2, None), &rec, "staging")
        .expect("опрос");
    let seen = rec.seen.lock().expect("журнал").clone();
    assert_eq!(seen.len() as u64, r.stats.blocks);
    assert_eq!(seen.iter().map(|s| s.2).sum::<usize>(), 5);
    assert!(matches!(r.outcome, Outcome::Accepted(_)));
}

/// Ошибка назначения прерывает попытку: ни позиции, ни принятых пар.
#[test]
fn embedded_destination_failure_blocks_progress() {
    let c = Case::new();
    write_lines(&c.file, &v1(6, 32));
    let rec = Recorder {
        fail_after: Some(1),
        ..Default::default()
    };
    let err = engine::run_with_destination(&c.tq(), &job(&c.file, 2, None), &rec, "staging")
        .expect_err("ошибка назначения должна остановить вход");
    assert!(
        format!("{err:#}").contains("назначение"),
        "неожиданная ошибка: {err:#}"
    );
    assert!(
        local::position(&c.state, ENTRY).expect("позиция").is_none(),
        "позиция не должна двигаться"
    );
    assert!(
        local::accepted(&c.state, ENTRY).expect("окно").is_empty(),
        "принятых пар быть не должно"
    );
}

/// Назначение входит в привязку позиции: смена получателя не продолжается
/// по чужой позиции.
#[test]
fn embedded_destination_id_is_part_of_binding() {
    let c = Case::new();
    write_lines(&c.file, &v1(3, 8));
    let tq = c.tq();
    let rec = Recorder::default();
    engine::run_with_destination(&tq, &job(&c.file, 100, None), &rec, "staging").expect("опрос");

    let err = engine::run_with_destination(&tq, &job(&c.file, 100, None), &rec, "other")
        .expect_err("другая привязка должна быть замечена");
    assert!(format!("{err:#}").contains("привязки"), "ошибка: {err:#}");
}

/// Пустой идентификатор назначения не принимается: привязка позиции обязана
/// отличать получателей.
#[test]
fn embedded_destination_requires_id() {
    let c = Case::new();
    write_lines(&c.file, &v1(1, 8));
    let rec = Recorder::default();
    let err = engine::run_with_destination(&c.tq(), &job(&c.file, 10, None), &rec, "  ")
        .expect_err("пустой идентификатор");
    assert!(
        format!("{err:#}").contains("идентификатор"),
        "ошибка: {err:#}"
    );
}

/// Явно заданное назначение задания встроенным не подменяется.
#[test]
fn embedded_destination_does_not_replace_configured_target() {
    let c = Case::new();
    write_lines(&c.file, &v1(1, 8));
    let mut j = job(&c.file, 10, None);
    j.target = Target::ClickHouse {
        conn: "ch".into(),
        table: "staging.blocks".into(),
    };
    let rec = Recorder::default();
    let err =
        engine::run_with_destination(&c.tq(), &j, &rec, "staging").expect_err("подмена назначения");
    assert!(format!("{err:#}").contains("подменило"), "ошибка: {err:#}");
    assert!(rec.seen.lock().expect("журнал").is_empty());
}

/// `Target::Local` ничего не меняет: штатный `run` работает как прежде.
#[test]
fn local_target_changes_nothing() {
    let c = Case::new();
    write_lines(&c.file, &v1(4, 8));
    let r = engine::run(&c.tq(), &job(&c.file, 100, None)).expect("опрос");
    assert_eq!(r.stats.new, 4);
    assert_eq!(accepted(&r).batches, 1);
}
