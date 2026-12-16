//! Регрессии ядра: привязка принятой позиции, поколение входа, пустая дельта
//! и закреплённый физический формат ветви. Только синтетика.

use std::path::Path;
use typeql_sync::engine;
use typeql_sync::local::Local;
use typeql_sync::model::*;

const ENTRY: &str = "raw.ORDERS";

/// Контракт входа с одним форматом ветви 1.
fn contracts(generation: u64) -> Contracts {
    serde_json::from_value(serde_json::json!({
        "entries": {
            ENTRY: {
                "generation": generation,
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

/// Привязка не зависит от объёмов чтения и правил версий, но различает
/// коннектор, объект, имя подключения, режим, перекрытие и верхнюю границу.
#[test]
fn binding_covers_scope_only() {
    let base = job(Path::new("/tmp/a.jsonl"), Mode::default());
    let mut other = base.clone();
    other.batch = Batch {
        read: 1,
        write: 1,
        bytes: None,
    };
    other.versions = VersionOpts {
        match_mode: MatchMode::Strict,
        unknown: UnknownMode::Stop,
    };
    assert_eq!(
        base.binding(),
        other.binding(),
        "batch и versions не меняют смысл позиции"
    );

    let mut moved = base.clone();
    moved.source = SourceSpec::Json {
        path: "/tmp/b.jsonl".into(),
    };
    assert_ne!(base.binding(), moved.binding());

    let pg = Job {
        source: SourceSpec::PgTable {
            conn: "shop".into(),
            table: "public.orders".into(),
        },
        ..base.clone()
    };
    let pg_other_conn = Job {
        source: SourceSpec::PgTable {
            conn: "shop2".into(),
            table: "public.orders".into(),
        },
        ..base.clone()
    };
    let pg_query = Job {
        source: SourceSpec::PgQuery {
            conn: "shop".into(),
            sql: "select 1".into(),
        },
        ..base.clone()
    };
    assert_ne!(pg.binding(), pg_other_conn.binding());
    assert_ne!(pg.binding(), pg_query.binding());

    // Для Kafka привязка — подключение и тема. initial_snapshot снимается
    // после первого опроса и сменой источника не является.
    let k1 = Job {
        source: SourceSpec::Kafka {
            conn: "ev".into(),
            topic: "t".into(),
            initial_snapshot: true,
        },
        ..base.clone()
    };
    let k2 = Job {
        source: SourceSpec::Kafka {
            conn: "ev".into(),
            topic: "t".into(),
            initial_snapshot: false,
        },
        ..base.clone()
    };
    let k3 = Job {
        source: SourceSpec::Kafka {
            conn: "ev".into(),
            topic: "other".into(),
            initial_snapshot: true,
        },
        ..base.clone()
    };
    assert_eq!(k1.binding(), k2.binding());
    assert_ne!(k1.binding(), k3.binding());

    // Режим, перекрытие и верхняя граница меняют смысл сохранённых B и H.
    for mode in [
        Mode::Full,
        Mode::Incremental {
            overlap: Overlap::Num(5),
            upper: Upper::Max,
        },
        Mode::Incremental {
            overlap: Overlap::Zero,
            upper: Upper::Now,
        },
    ] {
        assert_ne!(
            base.binding(),
            job(Path::new("/tmp/a.jsonl"), mode).binding()
        );
    }
    // В привязке нет ни данных, ни строк подключения.
    assert!(!pg.binding().contains("TYPEQL_SYNC"));
}

/// Новые источники и назначения: область привязки различает подключение,
/// объект и целевую таблицу, но не содержит текста скрипта и DSN.
#[test]
fn binding_covers_new_sources_and_targets() {
    let base = job(Path::new("/tmp/a.jsonl"), Mode::default());
    let mongo = |db: &str| Job {
        source: SourceSpec::Mongo {
            conn: "shop".into(),
            database: db.into(),
            collection: "orders".into(),
        },
        ..base.clone()
    };
    assert_ne!(mongo("a").binding(), mongo("b").binding());

    // Текст конфигурации в привязку не входит: область — подключение и вход.
    let conn_job = |script: &str| Job {
        source: SourceSpec::Connector {
            conn: "shop".into(),
            script: script.into(),
        },
        ..base.clone()
    };
    assert_eq!(
        conn_job("-- a").binding(),
        conn_job("-- b totally other").binding()
    );
    assert!(!conn_job("-- secret text").binding().contains("secret"));

    // Задание без назначения сохраняет прежнюю привязку, с назначением — нет.
    assert_eq!(base.target, Target::Local);
    let sf = Job {
        target: Target::Snowflake {
            conn: "sf".into(),
            table: "STAGING.BLOCKS".into(),
        },
        ..base.clone()
    };
    let ch = Job {
        target: Target::ClickHouse {
            conn: "sf".into(),
            table: "STAGING.BLOCKS".into(),
        },
        ..base.clone()
    };
    assert_ne!(base.binding(), sf.binding());
    assert_ne!(sf.binding(), ch.binding());
    assert!(sf.binding().contains("STAGING.BLOCKS"));
}

/// Предел в байтах необязателен и по умолчанию отсутствует.
#[test]
fn batch_bytes_is_optional() {
    assert_eq!(Batch::default().bytes, None);
    let b: Batch = serde_json::from_value(serde_json::json!({ "read": 5, "write": 7 }))
        .expect("batch без bytes разбирается");
    assert_eq!(
        b,
        Batch {
            read: 5,
            write: 7,
            bytes: None
        }
    );
}

/// Смена источника в пределах одного входа и поколения останавливает опрос:
/// прежние B и H к новому источнику не относятся.
#[test]
fn position_is_not_reused_after_source_change() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let a = dir.path().join("a.jsonl");
    let b = dir.path().join("b.jsonl");
    write_rows(&a, &[(1, 10), (2, 20)]);
    write_rows(&b, &[(1, 10), (2, 20)]);
    let tq = Local::open(&dir.path().join("state"), contracts(0)).expect("локальный TypeQL");

    let first = engine::run(&tq, &job(&a, Mode::default())).expect("первый опрос");
    assert_eq!(first.stats.new, 2);
    let pos = accepted(&first);
    assert_eq!(pos.binding, job(&a, Mode::default()).binding());

    // Та же настройка — опрос продолжается по принятой позиции.
    engine::run(&tq, &job(&a, Mode::default())).expect("повторный опрос");

    for changed in [
        job(&b, Mode::default()),
        job(&a, Mode::Full),
        job(
            &a,
            Mode::Incremental {
                overlap: Overlap::Num(3),
                upper: Upper::Max,
            },
        ),
    ] {
        let err = engine::run(&tq, &changed).expect_err("позиция чужой привязки непригодна");
        let text = format!("{err:#}");
        assert!(text.contains("привязк"), "{text}");
    }

    // Позиция не испорчена: прежняя настройка работает дальше.
    write_rows(&a, &[(1, 10), (2, 20), (3, 30)]);
    let again = engine::run(&tq, &job(&a, Mode::default())).expect("опрос прежней настройки");
    assert_eq!(again.stats.new, 1);
}

/// Поколение входа берётся из контракта TypeQL, а не из запроса загрузчика.
#[test]
fn entry_runs_on_non_zero_generation() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    write_rows(&file, &[(1, 10)]);

    let tq = Local::open(&dir.path().join("state"), contracts(1)).expect("локальный TypeQL");
    let r = engine::run(&tq, &job(&file, Mode::default())).expect("вход поколения 1 запускается");
    assert_eq!(r.stats.new, 1);
    assert_eq!(accepted(&r).batches, 1);

    // Новое поколение начинается с чистой позиции: снимок, а не продолжение.
    let tq2 = Local::open(&dir.path().join("state"), contracts(2)).expect("локальный TypeQL");
    let r2 = engine::run(&tq2, &job(&file, Mode::default())).expect("вход поколения 2");
    assert_eq!(r2.stats.new, 1, "позиция поколения 1 не переиспользуется");
    assert_eq!(accepted(&r2).batches, 1);
}

/// Ход часов источника сам по себе поставки не создаёт.
#[test]
fn empty_delta_needs_new_data_or_log_movement() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    write_rows(&file, &[(1, 10)]);
    let tq = Local::open(&dir.path().join("state"), contracts(0)).expect("локальный TypeQL");

    let first = accepted(&engine::run(&tq, &job(&file, Mode::default())).expect("снимок"));
    assert_eq!(first.batches, 1);

    // Прежние пары, новых состояний нет: повтор не создаёт батч.
    write_rows(&file, &[(1, 10)]);
    let second = engine::run(&tq, &job(&file, Mode::default())).expect("пустая дельта");
    assert!(second.skipped, "батч без новых данных не создаётся");
    assert_eq!(accepted(&second).batches, 1);

    // Новое состояние — поставка есть.
    write_rows(&file, &[(1, 10), (2, 20)]);
    let third = engine::run(&tq, &job(&file, Mode::default())).expect("дельта с новой парой");
    assert!(!third.skipped);
    assert_eq!(accepted(&third).batches, 2);
}

/// Контракт входа с произвольным набором форматов ветви 1.
fn contracts_with(branches: serde_json::Value) -> Contracts {
    serde_json::from_value(serde_json::json!({
        "entries": { ENTRY: { "generation": 0, "branches": branches } }
    }))
    .expect("контракты разобраны")
}

/// На ветвь закрепляется один физический формат на всю попытку. Запись,
/// которая не отображается в закреплённый формат, — семантический отказ:
/// позиция не двигается, и подмена раскладки не происходит. Совместимость
/// восстанавливается только явным правилом (`aliases`), а не молча.
#[test]
fn branch_keeps_one_physical_format() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    let state = dir.path().join("state");
    let v1_amount = serde_json::json!({
        "version": 1, "schema_version": 1, "table": "V1",
        "fields": [{ "name": "amount", "type": "int" }]
    });

    // 1. Первая поставка в единственном объявленном формате ветви.
    write_rows(&file, &[(1, 10)]);
    let tq = Local::open(&state, contracts_with(serde_json::json!([v1_amount]))).expect("TypeQL");
    let first = accepted(&engine::run(&tq, &job(&file, Mode::default())).expect("первая поставка"));
    assert_eq!(first.batches, 1);
    drop(tq);

    // 2. Действующей раскладкой ветви объявлен новый формат: `total` вместо
    //    `amount`. Он закрепляется на попытку, и новая пара прежней формы
    //    в него не ложится.
    let v1_total = serde_json::json!({
        "version": 1, "schema_version": 2, "table": "V1_2",
        "fields": [{ "name": "total", "type": "int" }]
    });
    write_rows(&file, &[(1, 10), (2, 20)]);
    let tq = Local::open(&state, contracts_with(serde_json::json!([v1_total]))).expect("TypeQL");
    let report = engine::run(&tq, &job(&file, Mode::default())).expect("опрос завершён отказом");
    let reason = match &report.outcome {
        Outcome::Rejected { reason, .. } => reason.clone(),
        other => panic!("ожидался отказ поставки, получено {other:?}"),
    };
    assert!(
        reason.contains("amount"),
        "в причине должно быть неотображаемое поле: {reason}"
    );
    assert!(
        reason.contains("версия 1 формат 2"),
        "в причине должны быть ветвь и закреплённый формат: {reason}"
    );
    assert!(
        reason.contains("id=2") && reason.contains("revision=20"),
        "в причине должна быть отклонённая пара: {reason}"
    );
    assert_eq!(report.stats.new, 0, "ни одно состояние не отобрано");
    assert_eq!(report.stats.rejected, 1);
    assert_eq!(report.stats.repeated, 1, "принятая пара (1,10) пропущена");
    assert!(report.skipped, "поставки не было");
    drop(tq);

    // 3. Несовместимость снимается явным правилом: `amount` объявлен входным
    //    именем колонки `total`. Прежняя позиция цела, опрос продолжается.
    let v1_total_alias = serde_json::json!({
        "version": 1, "schema_version": 2, "table": "V1_2",
        "fields": [{ "name": "total", "type": "int", "aliases": ["amount"] }]
    });
    let tq =
        Local::open(&state, contracts_with(serde_json::json!([v1_total_alias]))).expect("TypeQL");
    let fixed = engine::run(&tq, &job(&file, Mode::default())).expect("опрос после исправления");
    assert_eq!(fixed.stats.new, 1, "новая пара (2,20) доставлена");
    assert_eq!(fixed.stats.rejected, 0);
    let pos = accepted(&fixed);
    assert_eq!(
        pos.batches, 2,
        "отказ не создал батч и не сдвинул позицию: это вторая принятая поставка"
    );
    assert_eq!(pos.h, Some(Revision::Int(20)));
}
