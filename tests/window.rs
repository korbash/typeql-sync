//! Регрессии по окну и позиции: охват окна для полного чтения, сохранение
//! фактической B (включая открытую), пустой опрос без поставки и замороженный
//! срез JSONL. Только синтетика.

use std::path::Path;
use typeql_sync::engine;
use typeql_sync::local::Local;
use typeql_sync::model::*;
use typeql_sync::source::{Flow, PageSink};

const ENTRY: &str = "raw.ORDERS";

fn contracts() -> Contracts {
    serde_json::from_value(serde_json::json!({
        "entries": {
            ENTRY: {
                "generation": 0,
                "branches": [{
                    "version": 1,
                    "schema_version": 1,
                    "table": "V1",
                    "fields": [{ "name": "amount", "type": "int" }]
                }]
            }
        }
    }))
    .expect("контракты разобраны")
}

fn job(path: &Path, mode: Mode) -> Job {
    Job {
        entry: ENTRY.to_string(),
        source: SourceSpec::Json {
            path: path.to_path_buf(),
        },
        mode,
        batch: Batch {
            read: 2,
            write: 100,
            bytes: None,
        },
        versions: VersionOpts::default(),
        target: Default::default(),
        input: Default::default(),
    }
}

/// Переписать срез источника: пары `(id, revision)` с одинаковой нагрузкой.
fn write_rows(path: &Path, rows: &[(i64, i64)]) {
    let text: String = rows
        .iter()
        .map(|(id, rev)| format!("{{\"id\":{id},\"revision\":{rev},\"amount\":1}}\n"))
        .collect();
    std::fs::write(path, text).expect("срез записан");
}

/// Записать срез дословно: нужен для записей с повторяющимися ключами.
fn write_lines(path: &Path, lines: &[&str]) {
    let text: String = lines.iter().map(|l| format!("{l}\n")).collect();
    std::fs::write(path, text).expect("срез записан");
}

fn accepted(r: &JobReport) -> Position {
    match &r.outcome {
        Outcome::Accepted(p) => p.clone(),
        other => panic!("вход не принят: {other:?}"),
    }
}

#[test]
fn rows_overlap_keeps_open_lower_bound() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    let tq = Local::open(&dir.path().join("state"), contracts()).expect("локальный TypeQL");
    let mode = Mode::Incremental {
        overlap: Overlap::Rows(3),
        upper: Upper::Max,
    };

    write_rows(&file, &[(1, 10), (2, 20), (3, 30)]);
    let r1 = engine::run(&tq, &job(&file, mode)).expect("первый опрос");
    assert_eq!(accepted(&r1).b, Some(Revision::Int(10)));

    // Строк в окне стало меньше N: фактическая B открыта, и сохранить надо именно её.
    write_rows(&file, &[(3, 30), (4, 40)]);
    let p2 = accepted(&engine::run(&tq, &job(&file, mode)).expect("второй опрос"));
    assert_eq!(p2.b, None, "прежняя B = 10 скрыла бы поздние ревизии");
    assert_eq!(p2.h, Some(Revision::Int(40)));

    // Тот же срез: новых состояний нет, границы не изменились — поставки нет.
    let r3 = engine::run(&tq, &job(&file, mode)).expect("третий опрос");
    assert!(r3.skipped, "пустой опрос не создаёт батч");
    assert_eq!(accepted(&r3).batches, p2.batches);

    // Поздняя запись ниже прежней B доходит, потому что нижняя граница открыта.
    write_rows(&file, &[(9, 5), (3, 30), (4, 40)]);
    let r4 = engine::run(&tq, &job(&file, mode)).expect("четвёртый опрос");
    assert_eq!(r4.stats.new, 1, "поздняя ревизия 5 должна быть доставлена");
}

#[test]
fn full_mode_checks_whole_accepted_history() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    let tq = Local::open(&dir.path().join("state"), contracts()).expect("локальный TypeQL");

    write_rows(&file, &[(1, 10), (2, 20)]);
    let r1 = engine::run(&tq, &job(&file, Mode::Full)).expect("первый опрос");
    assert_eq!(r1.stats.new, 2);

    // Неизменный источник: при окне только от B пара (1, 10) ушла бы повторно.
    let r2 = engine::run(&tq, &job(&file, Mode::Full)).expect("второй опрос");
    assert_eq!(r2.stats.new, 0);
    assert_eq!(r2.stats.repeated, 2);
    assert!(r2.skipped);
}

#[test]
fn full_mode_keeps_upper_bound_monotonic() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    let tq = Local::open(&dir.path().join("state"), contracts()).expect("локальный TypeQL");

    let mut filtered = job(&file, Mode::Full);
    filtered.input.keep_missing = true;
    write_rows(&file, &[(1, 100), (2, 10)]);
    let r1 = engine::run(&tq, &filtered).expect("первый опрос");
    assert_eq!(r1.stats.new, 2);
    assert_eq!(accepted(&r1).h, Some(Revision::Int(100)));

    // Строка с максимальной ревизией ушла из выборки: максимум опроса стал ниже
    // принятого. Исчезновение не удаляет состояние, а H назад не едет.
    write_rows(&file, &[(2, 10), (3, 20)]);
    let r3 = engine::run(&tq, &filtered).expect("второй опрос");
    assert_eq!(r3.stats.new, 1, "новая пара (3, 20) должна быть принята");
    assert_eq!(r3.stats.repeated, 1);
    assert_eq!(accepted(&r3).h, Some(Revision::Int(100)));
}

#[test]
fn jsonl_rejects_upper_now() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    write_rows(&file, &[(1, 10)]);
    let job = job(
        &file,
        Mode::Incremental {
            overlap: Overlap::Zero,
            upper: Upper::Now,
        },
    );
    let err = engine::open_source(&job)
        .expect("коннектор открыт")
        .plan(None)
        .expect_err("у файла нет часов источника");
    assert!(err.to_string().contains("now"), "{err}");
}

// --- повторы ключей верхнего уровня ---------------------------------------
// Разбор записи из байтов проверяется в `bounds.rs`, здесь — поведение входа.

#[test]
fn known_pair_with_duplicate_fields_stays_repeated() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    let tq = Local::open(&dir.path().join("state"), contracts()).expect("локальный TypeQL");
    let mode = Mode::default();

    write_lines(&file, &[r#"{"id":1,"revision":10,"amount":1}"#]);
    let r1 = engine::run(&tq, &job(&file, mode)).expect("первый опрос");
    assert_eq!(r1.stats.new, 1);

    // Та же пара с неоднозначной нагрузкой: пропускаем как повтор, вход не рушим.
    write_lines(&file, &[r#"{"id":1,"revision":10,"amount":1,"amount":2}"#]);
    let r2 = engine::run(&tq, &job(&file, mode)).expect("второй опрос");
    assert_eq!(r2.stats.repeated, 1);
    assert_eq!(r2.stats.rejected, 0);

    // Новая пара с тем же повтором — отклонение без молчаливой потери поля.
    write_lines(
        &file,
        &[
            r#"{"id":1,"revision":10,"amount":1}"#,
            r#"{"id":2,"revision":20,"amount":1,"amount":2}"#,
        ],
    );
    let r3 = engine::run(&tq, &job(&file, mode)).expect("третий опрос");
    assert_eq!(r3.stats.rejected, 1);
    assert!(
        matches!(r3.outcome, Outcome::Rejected { .. }),
        "{:?}",
        r3.outcome
    );
}

#[test]
fn jsonl_slice_is_frozen_for_the_whole_poll() {
    struct Sink(Vec<Record>);
    impl PageSink for Sink {
        fn page(&mut self, rows: Vec<Record>) -> anyhow::Result<Flow> {
            self.0.extend(rows);
            Ok(Flow::Continue)
        }
    }

    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    write_rows(&file, &[(1, 10)]);
    let mut src = engine::open_source(&job(&file, Mode::default())).expect("коннектор открыт");
    let plan = src.plan(None).expect("границы зафиксированы");
    assert_eq!(plan.upper, Some(Revision::Int(10)));

    // Файл изменился после фиксации границ: чтение идёт по замороженному срезу.
    write_rows(&file, &[(1, 10), (2, 20)]);
    let mut sink = Sink(Vec::new());
    let bounds = src.read(&plan, &mut sink).expect("окно прочитано");
    assert_eq!(sink.0.len(), 1, "H и состав среза не должны разъезжаться");
    assert_eq!(bounds.h, Some(Revision::Int(10)));
    assert!(bounds.complete);
}
