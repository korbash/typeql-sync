//! Восстановление на уровне движка: потеря ответа, долгая проверка рядом с
//! независимым входом, отказ версии, сбой после блока, первый пустой снимок и
//! обычный повтор. Только синтетика, локальная замена TypeQL с отказами.

use std::path::{Path, PathBuf};
use typeql_sync::engine;
use typeql_sync::local::{self, Local};
use typeql_sync::model::*;

const ENTRY: &str = "raw.ORDERS";
const OTHER: &str = "raw.OTHER";

/// Два независимых входа с одной ветвью каждый.
fn contracts() -> Contracts {
    let branch = serde_json::json!({
        "generation": 0,
        "branches": [{
            "version": 1,
            "schema_version": 1,
            "table": "V1",
            "fields": [{ "name": "amount", "type": "int" }]
        }]
    });
    serde_json::from_value(serde_json::json!({
        "entries": { ENTRY: branch, OTHER: branch }
    }))
    .expect("контракты разобраны")
}

fn job_mode(entry: &str, path: &Path, mode: Mode) -> Job {
    Job {
        entry: entry.to_string(),
        source: SourceSpec::Json {
            path: path.to_path_buf(),
        },
        mode,
        batch: Batch {
            read: 2,
            write: 1,
            bytes: None,
        },
        versions: VersionOpts::default(),
        target: Default::default(),
        input: Default::default(),
    }
}

fn job_for(entry: &str, path: &Path) -> Job {
    job_mode(entry, path, Mode::default())
}

fn job(path: &Path) -> Job {
    job_for(ENTRY, path)
}

/// Полное чтение: весь срез перечитывается целиком, поэтому повторы видны
/// движку как известные пары, а не отсекаются нижней границей инкремента.
fn full_job(path: &Path) -> Job {
    job_mode(ENTRY, path, Mode::Full)
}

fn write_rows(path: &Path, rows: &[(i64, i64)]) {
    let text: String = rows
        .iter()
        .map(|(id, rev)| format!("{{\"id\":{id},\"revision\":{rev},\"amount\":1}}\n"))
        .collect();
    std::fs::write(path, text).expect("срез записан");
}

fn accepted(r: &JobReport) -> Position {
    match &r.outcome {
        Outcome::Accepted(p) => p.clone(),
        other => panic!("вход не принят: {other:?}"),
    }
}

/// Каталог состояния и файл источника одного теста.
fn setup(rows: &[(i64, i64)]) -> (tempfile::TempDir, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    let state = dir.path().join("state");
    write_rows(&file, rows);
    (dir, file, state)
}

/// Потерянный ответ `finish`: манифест уже опубликован, исход узнаётся по
/// известному заранее идентификатору попытки. Повтор ничего не публикует заново.
#[test]
fn lost_response_is_settled_by_attempt_id() {
    let (_d, file, state) = setup(&[(1, 10), (2, 20)]);
    let faults = Faults {
        drop_response: true,
        ..Faults::default()
    };
    let tq = Local::open(&state, contracts())
        .expect("локальный TypeQL")
        .with_faults(ENTRY, faults);

    let first = engine::run(&tq, &full_job(&file)).expect("исход найден по идентификатору попытки");
    assert_eq!(first.stats.new, 2);
    assert_eq!(accepted(&first).batches, 1);

    // Те же данные после восстановления связи: ни нового батча, ни дублей.
    let tq = Local::open(&state, contracts()).expect("локальный TypeQL");
    let second = engine::run(&tq, &full_job(&file)).expect("повтор после потери ответа");
    assert!(second.skipped, "поставка не повторяется");
    assert_eq!(second.stats.repeated, 2);
    assert_eq!(accepted(&second).batches, 1);

    let mut pairs = local::accepted(&state, ENTRY).expect("принятые пары");
    let before = pairs.len();
    pairs.dedup();
    assert_eq!(before, 2);
    assert_eq!(pairs.len(), 2, "состояния не продублированы");
}

/// Долгая проверка одного входа не держит другой: независимый источник
/// завершается в том же `run_all`.
#[test]
fn slow_check_does_not_block_independent_entry() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let slow = dir.path().join("slow.jsonl");
    let fast = dir.path().join("fast.jsonl");
    write_rows(&slow, &[(1, 10)]);
    write_rows(&fast, &[(5, 50)]);
    let tq = Local::open(&dir.path().join("state"), contracts())
        .expect("локальный TypeQL")
        .with_faults(
            ENTRY,
            Faults {
                slow_check: 20,
                ..Faults::default()
            },
        );

    let jobs = vec![job_for(ENTRY, &slow), job_for(OTHER, &fast)];
    let results = engine::run_all(&tq, &jobs);
    assert_eq!(results.len(), 2);
    for (entry, res) in results {
        let r = res.unwrap_or_else(|e| panic!("вход {entry}: {e:#}"));
        assert_eq!(r.stats.new, 1, "вход {entry}");
        assert_eq!(accepted(&r).batches, 1, "вход {entry}");
    }
}

/// Отказ одной версии: прогресс не продвигается, позиция остаётся прежней.
#[test]
fn rejected_version_does_not_advance_progress() {
    let (_d, file, state) = setup(&[(1, 10)]);
    let tq = Local::open(&state, contracts())
        .expect("локальный TypeQL")
        .with_faults(
            ENTRY,
            Faults {
                reject_version: Some(1),
                ..Faults::default()
            },
        );

    let r = engine::run(&tq, &job(&file)).expect("отказ возвращается заданию");
    match &r.outcome {
        Outcome::Rejected { reason, .. } => assert!(reason.contains("ветви 1"), "{reason}"),
        other => panic!("ожидался отказ: {other:?}"),
    }
    assert!(
        local::position(&state, ENTRY)
            .expect("чтение позиции")
            .is_none(),
        "принятой позиции после отказа нет"
    );
    assert!(local::accepted(&state, ENTRY).expect("пары").is_empty());

    // После устранения причины те же данные проходят обычным путём.
    let tq = Local::open(&state, contracts()).expect("локальный TypeQL");
    let ok = engine::run(&tq, &job(&file)).expect("повтор без отказа");
    assert_eq!(ok.stats.new, 1, "данные не потеряны");
    assert_eq!(accepted(&ok).batches, 1);
}

/// Сбой после успешно записанного блока: манифеста нет, позиция не двигается,
/// следующий запуск очищает черновик и доставляет всё заново.
#[test]
fn failure_after_block_does_not_advance_progress() {
    let (_d, file, state) = setup(&[(1, 10), (2, 20), (3, 30)]);
    let tq = Local::open(&state, contracts())
        .expect("локальный TypeQL")
        .with_faults(
            ENTRY,
            Faults {
                // write = 1: сбой наступает после первого записанного блока.
                fail_after_blocks: Some(1),
                ..Faults::default()
            },
        );

    let err = engine::run(&tq, &job(&file)).expect_err("сбой записи останавливает вход");
    let text = format!("{err:#}");
    assert!(text.contains("сбой записи"), "{text}");
    assert!(
        local::position(&state, ENTRY)
            .expect("чтение позиции")
            .is_none(),
        "позиция не опережает приём"
    );

    let tq = Local::open(&state, contracts()).expect("локальный TypeQL");
    let ok = engine::run(&tq, &job(&file)).expect("запуск после сбоя");
    assert_eq!(
        ok.stats.new, 3,
        "недописанный черновик не считается принятым"
    );
    assert_eq!(accepted(&ok).batches, 1);
    assert_eq!(local::accepted(&state, ENTRY).expect("пары").len(), 3);
}

/// Первый снимок пустого источника отправляется и принимается, дальше обычная
/// пустая дельта поставки не создаёт.
#[test]
fn first_snapshot_is_sent_even_when_empty() {
    let (_d, file, state) = setup(&[]);
    let tq = Local::open(&state, contracts()).expect("локальный TypeQL");

    let first = engine::run(&tq, &job(&file)).expect("пустой начальный снимок");
    assert!(!first.skipped, "начальный снимок обязателен");
    assert_eq!(first.stats.read, 0);
    assert_eq!(first.stats.new, 0);
    let pos = accepted(&first);
    assert!(pos.snapshot_done);
    assert_eq!(pos.batches, 1);

    let second = engine::run(&tq, &job(&file)).expect("пустая дельта");
    assert!(second.skipped, "пустая дельта батча не создаёт");
    assert_eq!(accepted(&second).batches, 1);

    // Снимок принят — следующие данные идут дельтой.
    write_rows(&file, &[(1, 10)]);
    let third = engine::run(&tq, &job(&file)).expect("дельта после пустого снимка");
    assert_eq!(third.stats.new, 1);
    assert_eq!(accepted(&third).batches, 2);
}

/// Обычный повтор доставки: известные пары пропускаются по окну, новая пара
/// проходит, позиция и число батчей сохраняются.
#[test]
fn ordinary_redelivery_skips_known_pairs() {
    let (_d, file, state) = setup(&[(1, 10), (2, 20)]);
    let tq = Local::open(&state, contracts()).expect("локальный TypeQL");

    let first = engine::run(&tq, &full_job(&file)).expect("первая поставка");
    assert_eq!(first.stats.new, 2);
    let pos = accepted(&first);

    // Тот же срез целиком: всё прочитано и всё пропущено.
    let second = engine::run(&tq, &full_job(&file)).expect("повторная доставка");
    assert_eq!(second.stats.read, 2);
    assert_eq!(second.stats.repeated, 2);
    assert_eq!(second.stats.new, 0);
    assert!(second.skipped);
    assert_eq!(accepted(&second), pos, "позиция не изменилась");

    // Повтор вместе с новой ревизией того же ключа: новая пара сохраняется.
    write_rows(&file, &[(1, 10), (2, 20), (1, 30)]);
    let third = engine::run(&tq, &full_job(&file)).expect("повтор и новая ревизия");
    assert_eq!(third.stats.new, 1);
    assert_eq!(third.stats.repeated, third.stats.read - 1);
    assert_eq!(accepted(&third).batches, 2);
    assert_eq!(local::accepted(&state, ENTRY).expect("пары").len(), 3);
}
