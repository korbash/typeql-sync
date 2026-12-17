//! Синтетическая ревизия и смена физической раскладки той же логической ветви.
//!
//! Сквозная проверка через настоящие `engine::run` + `local::Local` на JSONL.
//! Между запусками меняются только параметры доставки и записи формы, которые
//! в сравнение состояний входить не должны: физический `schema_version` и имя
//! таблицы той же ветви, alias переименованной колонки, порядок полей во входе
//! и эквивалентная запись типизированных decimal и времени. Такой запуск обязан
//! дать ноль новых строк и ту же принятую синтетическую ревизию. Содержательное
//! изменение следом получает R + 1 в закреплённом формате, а перезапуск с тем
//! же срезом второй ревизии не порождает.

use serde_json::json;
use typeql_sync::model::{
    Batch, Contracts, Id, InputOptions, Job, JobReport, Mode, Revision, SourceSpec,
};
use typeql_sync::{engine, local};

const ENTRY: &str = "raw.PRICES";

/// Раскладка 1: `price` первым, время вторым.
fn layout_v1() -> Contracts {
    serde_json::from_value(json!({"entries": {ENTRY: {"generation": 0, "branches": [
        {"version": 1, "schema_version": 1, "table": "PRICES_V1", "fields": [
            {"name": "price", "type": "decimal"},
            {"name": "changed_at", "type": "timestamp"}
        ]}
    ]}}}))
    .expect("контракт v1")
}

/// Та же логическая ветвь 1: другой `schema_version`, другая таблица, другой
/// порядок колонок и переименование `price` -> `amount` через alias.
fn layout_v2() -> Contracts {
    serde_json::from_value(json!({"entries": {ENTRY: {"generation": 0, "branches": [
        {"version": 1, "schema_version": 2, "table": "PRICES_V2", "fields": [
            {"name": "changed_at", "type": "timestamp"},
            {"name": "amount", "type": "decimal", "aliases": ["price"]}
        ]}
    ]}}}))
    .expect("контракт v2")
}

fn job(path: &std::path::Path) -> Job {
    Job {
        entry: ENTRY.to_string(),
        source: SourceSpec::Json {
            path: path.to_path_buf(),
        },
        input: InputOptions {
            by: None,
            batch_revision: true,
            keep_missing: false,
            max_missing_percent: Some(50),
        },
        mode: Mode::Full,
        batch: Batch {
            read: 1,
            write: 1,
            bytes: None,
        },
        versions: Default::default(),
        target: Default::default(),
    }
}

/// Один запуск: свой `Local` на свежих контрактах — это и есть перезапуск
/// процесса, состояние живёт только в каталоге.
fn poll(
    data: &std::path::Path,
    state: &std::path::Path,
    contracts: Contracts,
    rows: &[&str],
) -> JobReport {
    std::fs::write(data, rows.join("\n") + "\n").expect("срез источника");
    let tq = local::Local::open(state, contracts).expect("локальный TypeQL");
    engine::run(&tq, &job(data)).expect("опрос")
}

#[test]
fn layout_change_keeps_revision_and_content_change_advances_it() {
    let dir = tempfile::tempdir().expect("каталог");
    let data = dir.path().join("prices.jsonl");
    let state = dir.path().join("state");

    // 1. Первая дельта в раскладке 1. Одна общая ревизия R = 1.
    let first = poll(
        &data,
        &state,
        layout_v1(),
        &[
            r#"{"id":1,"price":"150.00","changed_at":"2026-01-01T00:00:00Z"}"#,
            r#"{"id":2,"price":"7.50","changed_at":"2026-02-01T12:00:00Z"}"#,
        ],
    );
    assert_eq!((first.stats.new, first.stats.repeated), (2, 0));
    let rows = local::accepted_rows(&state, ENTRY, 1).expect("принятые строки");
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r.revision == Revision::Int(1)));
    let accepted = local::position(&state, ENTRY).expect("позиция").unwrap();
    assert_eq!(accepted.batch_revision, Some(1));
    assert_eq!(accepted.batches, 1);

    // 2. Меняются только раскладка и запись значений: физический формат ветви,
    //    имя колонки через alias, порядок полей во входе, эквивалентные
    //    decimal и время с другим смещением. Состояние то же.
    let same = poll(
        &data,
        &state,
        layout_v2(),
        &[
            r#"{"changed_at":"2026-01-01T01:00:00+01:00","amount":1.5e2,"id":1}"#,
            r#"{"changed_at":"2026-02-01T07:00:00.000-05:00","amount":0.75e1,"id":2}"#,
        ],
    );
    assert_eq!(
        (same.stats.new, same.stats.repeated),
        (0, 2),
        "смена раскладки не меняет состояние"
    );
    assert!(same.skipped, "поставки без новых состояний быть не должно");
    assert_eq!(
        local::accepted_rows(&state, ENTRY, 1)
            .expect("строки")
            .len(),
        2,
        "ни одной новой строки"
    );
    let after = local::position(&state, ENTRY).expect("позиция").unwrap();
    assert_eq!(after.batch_revision, Some(1), "та же принятая ревизия");
    assert_eq!(after.batches, 1, "новой поставки нет");

    // 3. Содержательное изменение одного ID: R + 1 в закреплённом формате.
    let changed_rows = [
        r#"{"changed_at":"2026-01-01T00:00:00Z","amount":"160.00","id":1}"#,
        r#"{"changed_at":"2026-02-01T07:00:00.000-05:00","amount":0.75e1,"id":2}"#,
    ];
    let changed = poll(&data, &state, layout_v2(), &changed_rows);
    assert_eq!((changed.stats.new, changed.stats.repeated), (1, 1));
    let rows = local::accepted_rows(&state, ENTRY, 1).expect("строки");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2].id, Id::Int(1));
    assert_eq!(rows[2].revision, Revision::Int(2));
    // Значения — в порядке колонок раскладки 2, а не входа.
    assert_eq!(
        rows[2].values,
        vec![json!("2026-01-01T00:00:00Z"), json!("160.00")]
    );
    let parts = local::accepted_parts(&state, ENTRY, 0).expect("части");
    let last = parts.last().expect("часть дельты");
    assert_eq!(
        (
            last.version,
            last.schema_version,
            last.table.as_str(),
            last.rows
        ),
        (1, 2, "PRICES_V2", 1)
    );
    let after = local::position(&state, ENTRY).expect("позиция").unwrap();
    assert_eq!(after.batch_revision, Some(2));
    assert_eq!(after.batches, 2);

    // 4. Перезапуск на том же срезе: повтор не порождает ни строк, ни R + 1.
    let repeat = poll(&data, &state, layout_v2(), &changed_rows);
    assert_eq!((repeat.stats.new, repeat.stats.repeated), (0, 2));
    assert!(repeat.skipped);
    assert_eq!(
        local::accepted_rows(&state, ENTRY, 1)
            .expect("строки")
            .len(),
        3
    );
    let after = local::position(&state, ENTRY).expect("позиция").unwrap();
    assert_eq!(after.batch_revision, Some(2));
    assert_eq!(after.batches, 2);
}

#[test]
fn shared_snapshot_sql_normalized_cells_and_return() {
    fn layout(v: i64) -> Contracts {
        let price = if v == 1 {
            json!({"name":"price","type":"decimal"})
        } else {
            json!({"name":"amount","type":"decimal","aliases":["price"]})
        };
        serde_json::from_value(json!({"entries":{ENTRY:{"branches":[
           {"version":0,"schema_version":3,"table":"DEL","fields":[]},
           {"version":1,"schema_version":v,"table":format!("PRICES_{v}"),"fields":[price,
             {"name":"ts","type":"timestamp"},{"name":"note","type":"text","nullable":true},
             {"name":"active","type":"bool"},{"name":"payload","type":"json"}]}
        ]}}}))
        .unwrap()
    }
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let state = dir.path().join("state");
    let original = [
        r#"{"id":1,"price":"150.00","ts":"2026-01-01T00:00:00Z","note":null,"active":true,"payload":{"a":1,"b":2}}"#,
        r#"{"id":2,"price":"-0","ts":"2026-01-01T00:00:00Z","note":"abc","active":false,"payload":[]}"#,
    ];
    let current = [
        r#"{"id":1,"amount":1.5e2,"ts":"2026-01-01T02:00:00+02:00","note":null,"active":true,"payload":{"b":2,"a":1}}"#,
        r#"{"id":2,"amount":"0.00","ts":"2026-01-01T00:00:00Z","note":"abc","active":false,"payload":[]}"#,
    ];
    assert_eq!(poll(&data, &state, layout(1), &original).stats.new, 2);
    assert!(poll(&data, &state, layout(2), &current).skipped);
    assert_eq!(poll(&data, &state, layout(2), &current[..1]).stats.new, 1);
    assert_eq!(
        local::accepted_rows(&state, ENTRY, 0).unwrap()[0].id,
        Id::Int(2)
    );
    assert_eq!(poll(&data, &state, layout(2), &current).stats.new, 1);
    assert_eq!(
        local::accepted_rows(&state, ENTRY, 1).unwrap()[2].revision,
        Revision::Int(3)
    );
}
