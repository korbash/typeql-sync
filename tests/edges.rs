//! Точечные регрессии: однозначность привязки позиции, синтаксис десятичного
//! значения и требование смещений для уже принятой поставки. Только синтетика.

use typeql_sync::model::*;

fn pg_query_job(sql: &str) -> Job {
    Job {
        entry: "raw.ORDERS".to_string(),
        source: SourceSpec::PgQuery {
            conn: "shop".into(),
            sql: sql.into(),
        },
        mode: Mode::default(),
        batch: Batch::default(),
        versions: VersionOpts::default(),
        target: Default::default(),
        input: Default::default(),
    }
}

/// Пробелы внутри строкового литерала меняют выборку, значит меняют и привязку:
/// сохранённые B и H прошлого запроса к новому не относятся.
#[test]
fn binding_does_not_normalize_query_text() {
    let a = pg_query_job("SELECT id, revision FROM t WHERE label='a  b'");
    let b = pg_query_job("SELECT id, revision FROM t WHERE label='a b'");
    assert_ne!(a.binding(), b.binding());

    // Разделители кортежа не склеиваются: имя подключения и объект различимы.
    let split_a = Job {
        source: SourceSpec::PgTable {
            conn: "shop".into(),
            table: "public orders".into(),
        },
        ..a.clone()
    };
    let split_b = Job {
        source: SourceSpec::PgTable {
            conn: "shop public".into(),
            table: "orders".into(),
        },
        ..a.clone()
    };
    assert_ne!(split_a.binding(), split_b.binding());
    // Та же настройка — та же привязка.
    assert_eq!(a.binding(), pg_query_job(a_sql()).binding());
}

fn a_sql() -> &'static str {
    "SELECT id, revision FROM t WHERE label='a  b'"
}

/// Строка принимается как `decimal` только если это числовой литерал.
#[test]
fn decimal_accepts_numbers_only() {
    let d = FieldType::Decimal;
    for ok in [
        "150.00",
        "0",
        "-12",
        "+7",
        "1.5e-3",
        "123456789012345678901234567890.123456789",
    ] {
        assert!(d.accepts(&serde_json::json!(ok)), "{ok}");
    }
    for bad in ["не число", "", " 1", "1 ", "1 2", "1,5", "150.", ".5", "1e"] {
        assert!(!d.accepts(&serde_json::json!(bad)), "{bad:?}");
    }
    // Точность строки сохраняется — значение не переводим в f64.
    assert!(d.accepts(&serde_json::json!("150.00")));
}

/// Уже принятая поставка без смещений не даёт права начать дельту: позиция чтения
/// не доказана. Первый запуск читает доступный диапазон.
#[cfg(feature = "kafka")]
#[test]
fn accepted_delta_requires_offsets() {
    use std::collections::BTreeMap;
    use typeql_sync::source::kafka::plan_offsets;

    let marks = BTreeMap::from([(0, (5i64, 9i64))]);

    let accepted_without_offsets = Position {
        ..Position::default()
    };
    let err = plan_offsets(&marks, Some(&accepted_without_offsets))
        .expect_err("смещения обязательны для принятой поставки");
    let text = format!("{err:#}");
    assert!(text.contains("смещени"), "{text}");

    // Первый запуск читает с начала доступного журнала.
    let first = plan_offsets(&marks, None).expect("первое подключение");
    assert_eq!(first.offsets, BTreeMap::from([(0, (5, 9))]));

    // Дельта с сохранёнными смещениями не меняется.
    let prev = Position {
        offsets: BTreeMap::from([(0, 7i64)]),
        ..Position::default()
    };
    let delta = plan_offsets(&marks, Some(&prev)).expect("дельта");
    assert_eq!(delta.offsets, BTreeMap::from([(0, (7, 9))]));
}
