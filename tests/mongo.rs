//! Изолированная проверка коннектора MongoDB на синтетике.
//!
//! Тест помечен `#[ignore]` и требует локального replica set MongoDB 7:
//! строка подключения задаётся в `TYPEQL_SYNC_MONGO_TEST` и принимается только
//! для localhost. Тест сам создаёт уникальные коллекции в базе `tqs_test` и
//! удаляет только их. Рабочие подключения не используются.
//!
//! Запуск:
//! `TYPEQL_SYNC_MONGO_TEST='mongodb://127.0.0.1:27017/?replicaSet=rs0' \
//!  cargo test --features mongo --test mongo -- --ignored --nocapture`

#![cfg(feature = "mongo")]

use anyhow::Result;
use mongodb::bson::{Bson, Document, doc, oid::ObjectId};
use mongodb::sync::{Client, Collection};
use typeql_sync::model::*;
use typeql_sync::source::{self, Bounds, Flow, PageSink, Plan};

const CONN: &str = "mongo_test";
const DB: &str = "tqs_test";

// ---------------------------------------------------------------------------
// Приёмник страниц
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct Collect {
    pages: Vec<Vec<Record>>,
    stop_after: Option<usize>,
    accepted: PairSet,
}

impl Collect {
    fn knowing(pairs: &[(i64, i64)]) -> Collect {
        let mut c = Collect::default();
        for (id, rev) in pairs {
            c.accepted
                .insert(Pair::new(Id::Int(*id), Revision::Int(*rev)));
        }
        c
    }
    fn rows(&self) -> Vec<&Record> {
        self.pages.iter().flatten().collect()
    }
    fn sizes(&self) -> Vec<usize> {
        self.pages.iter().map(|p| p.len()).collect()
    }
    fn pairs(&self) -> Vec<(i64, i64)> {
        self.rows()
            .iter()
            .map(|r| match (&r.id, &r.revision) {
                (Id::Int(i), Revision::Int(v)) => (*i, *v),
                other => panic!("ожидались числовые id и revision, получено {other:?}"),
            })
            .collect()
    }
}

impl PageSink for Collect {
    fn known(&self, pair: &Pair) -> bool {
        self.accepted.contains(pair)
    }
    fn page(&mut self, rows: Vec<Record>) -> Result<Flow> {
        self.pages.push(rows);
        if let Some(n) = self.stop_after
            && self.pages.len() >= n
        {
            return Ok(Flow::Stop);
        }
        Ok(Flow::Continue)
    }
}

// ---------------------------------------------------------------------------
// Коллекция-песочница
// ---------------------------------------------------------------------------

/// Строка подключения теста. Только localhost и только из `TYPEQL_SYNC_MONGO_TEST`.
fn uri() -> Option<String> {
    let u = std::env::var(conn_env_name(CONN)).ok()?;
    let local = ["localhost", "127.0.0.1", "[::1]"]
        .iter()
        .any(|h| u.contains(h));
    assert!(
        local,
        "тест допускает только localhost в TYPEQL_SYNC_MONGO_TEST"
    );
    Some(u)
}

/// Уникальная коллекция; удаляется только она.
struct Sandbox {
    client: Client,
    name: String,
}

impl Sandbox {
    fn new(client: &Client, tag: &str) -> Sandbox {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Sandbox {
            client: client.clone(),
            name: format!("tqs_{tag}_{}_{stamp}", std::process::id()),
        }
    }
    fn coll(&self) -> Collection<Document> {
        self.client.database(DB).collection(&self.name)
    }
    fn fill(&self, docs: Vec<Document>) -> Result<()> {
        if !docs.is_empty() {
            self.coll().insert_many(docs).run()?;
        }
        Ok(())
    }
    fn spec(&self) -> SourceSpec {
        SourceSpec::Mongo {
            conn: CONN.into(),
            database: DB.into(),
            collection: self.name.clone(),
        }
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = self.coll().drop().run();
    }
}

// ---------------------------------------------------------------------------
// Короткие конструкторы
// ---------------------------------------------------------------------------

fn job(spec: SourceSpec, mode: Mode, read: usize) -> Job {
    Job {
        entry: "raw.TEST".into(),
        source: spec,
        mode,
        batch: Batch {
            read,
            write: 1000,
            bytes: None,
        },
        versions: VersionOpts::default(),
        target: Default::default(),
        input: Default::default(),
    }
}

fn inc(overlap: Overlap) -> Mode {
    Mode::Incremental {
        overlap,
        upper: Upper::Max,
    }
}

fn at(b: Revision, h: Revision) -> Position {
    Position {
        b: Some(b),
        h: Some(h),
        snapshot_done: true,
        ..Default::default()
    }
}

fn num(b: i64, h: i64) -> Position {
    at(Revision::Int(b), Revision::Int(h))
}

fn time(s: &str) -> Bson {
    let t: chrono::DateTime<chrono::Utc> = s.parse().expect("время теста");
    Bson::DateTime(mongodb::bson::DateTime::from_millis(t.timestamp_millis()))
}

fn poll(job: &Job, prev: Option<&Position>) -> Result<(Plan, Bounds, Collect)> {
    poll_with(job, prev, Collect::default())
}

fn poll_with(
    job: &Job,
    prev: Option<&Position>,
    mut sink: Collect,
) -> Result<(Plan, Bounds, Collect)> {
    let mut src = source::open(job)?;
    let plan = src.plan(prev)?;
    let bounds = src.read(&plan, &mut sink)?;
    Ok((plan, bounds, sink))
}

// ---------------------------------------------------------------------------
// Сценарии
// ---------------------------------------------------------------------------

/// Полное чтение: нагрузка сохраняется целиком, `_id` служебный, `id` — свой.
fn scenario_full(client: &Client) -> Result<()> {
    let s = Sandbox::new(client, "full");
    let oid = ObjectId::new();
    s.fill(vec![
        doc! { "_id": oid, "id": "a-1", "revision": 1_i64,
        "amount": Bson::Int64(9_007_199_254_740_993_i64),
        "note": Bson::Null,
        "nested": doc! { "x": 1_i32, "y": Bson::Null },
        "list": vec![Bson::Int32(1), Bson::Null] },
        doc! { "id": "a-2", "revision": 40_i32, "note": "" },
        doc! { "id": "a-3", "revision": 100_i64 },
    ])?;
    let j = job(s.spec(), Mode::Full, 1000);
    let (plan, bounds, sink) = poll(&j, None)?;
    assert_eq!(plan.kind, BatchKind::Snapshot);
    assert_eq!(plan.upper, Some(Revision::Int(100)));
    assert_eq!(bounds.b, Some(Revision::Int(100)));
    assert!(bounds.complete);
    let rows = sink.rows();
    assert_eq!(rows.len(), 3);
    let r = rows[0];
    assert_eq!(r.id, Id::Text("a-1".into()));
    // Служебный `_id` в нагрузку не попадает и `id` не подменяет.
    assert!(!r.fields.contains_key("_id"));
    assert!(!r.fields.contains_key("id"));
    assert_eq!(r.fields["amount"].to_string(), "9007199254740993");
    assert_eq!(r.fields["note"], serde_json::Value::Null);
    assert_eq!(r.fields["nested"]["y"], serde_json::Value::Null);
    assert_eq!(r.fields["list"][1], serde_json::Value::Null);
    // Отсутствие свойства и пустая строка различимы.
    assert!(!rows[1].fields.contains_key("nested"));
    assert_eq!(rows[1].fields["note"], serde_json::Value::String("".into()));
    Ok(())
}

/// Страницы, группа равных ревизий и пропуск известных пар.
fn scenario_pages(client: &Client) -> Result<()> {
    let s = Sandbox::new(client, "pages");
    let mut docs = Vec::new();
    for id in 1..=7_i64 {
        docs.push(doc! {
            "id": id,
            "revision": if id <= 5 { 10_i64 } else { 11_i64 },
            "amount": id * 100,
        });
    }
    s.fill(docs)?;
    let j = job(s.spec(), inc(Overlap::Num(0)), 2);
    let (plan, bounds, sink) = poll(&j, Some(&num(10, 10)))?;
    // Нулевое перекрытие перечитывает всю группу последней ревизии.
    assert_eq!(plan.lower, Some(Revision::Int(10)));
    assert_eq!(plan.upper, Some(Revision::Int(11)));
    assert_eq!(bounds.b, Some(Revision::Int(11)));
    assert!(bounds.complete);
    assert_eq!(sink.sizes(), vec![2, 2, 2, 1]);
    // Группа равных ревизий не теряется и не рвётся произвольно между страницами.
    assert_eq!(
        sink.pairs(),
        vec![
            (1, 10),
            (2, 10),
            (3, 10),
            (4, 10),
            (5, 10),
            (6, 11),
            (7, 11)
        ]
    );
    for r in sink.rows() {
        let id = match r.id {
            Id::Int(i) => i,
            ref other => panic!("ожидался числовой id, получено {other:?}"),
        };
        assert_eq!(r.fields["amount"], serde_json::json!(id * 100));
    }

    // Известные пары проходят страницей, но нагрузку коннектор не разбирает.
    let known: Vec<(i64, i64)> = (1..=5).map(|i| (i, 10)).collect();
    let (_, _, sink) = poll_with(&j, Some(&num(10, 10)), Collect::knowing(&known))?;
    for r in sink.rows() {
        let fresh = matches!(r.revision, Revision::Int(11));
        assert_eq!(r.fields.contains_key("amount"), fresh, "{r:?}");
    }

    // Остановка обработчика: окно прочитано не полностью.
    let stop = Collect {
        stop_after: Some(1),
        ..Default::default()
    };
    let (_, bounds, sink) = poll_with(&j, Some(&num(10, 10)), stop)?;
    assert!(!bounds.complete);
    assert_eq!(sink.sizes(), vec![2]);
    Ok(())
}

/// Временной курсор: перекрытие в секундах и опоздавшая строка на границе.
fn scenario_time(client: &Client) -> Result<()> {
    let s = Sandbox::new(client, "time");
    s.fill(vec![
        doc! { "id": 1_i64, "revision": time("2024-05-01T10:00:00Z") },
        doc! { "id": 2_i64, "revision": time("2024-05-01T10:00:05Z") },
    ])?;
    let prev = at(
        Revision::parse_time("2024-05-01T10:00:05Z")?,
        Revision::parse_time("2024-05-01T10:00:05Z")?,
    );
    // Опоздавшая строка с меньшим id приходит на нижней границе окна.
    s.fill(vec![
        doc! { "id": 0_i64, "revision": time("2024-05-01T10:00:04Z") },
    ])?;
    let j = job(s.spec(), inc(Overlap::Nanos(2_000_000_000)), 1000);
    let (plan, _, sink) = poll(&j, Some(&prev))?;
    assert_eq!(
        plan.lower,
        Some(Revision::parse_time("2024-05-01T10:00:05Z")?)
    );
    // Перекрытие 2 с отодвигает только предлагаемую следующую границу.
    assert_eq!(
        plan.fresh,
        Some(Revision::parse_time("2024-05-01T10:00:03Z")?)
    );
    let ids: Vec<Id> = sink.rows().iter().map(|r| r.id.clone()).collect();
    assert_eq!(ids, vec![Id::Int(2)]);

    // Следующий опрос от B = H − 2 с забирает опоздавшую строку ровно один раз.
    let next = at(plan.fresh.clone().unwrap(), plan.upper.clone().unwrap());
    let (_, _, sink) = poll(&j, Some(&next))?;
    let ids: Vec<Id> = sink.rows().iter().map(|r| r.id.clone()).collect();
    assert_eq!(ids, vec![Id::Int(0), Id::Int(2)]);
    Ok(())
}

/// `sync.rows(N)`: граница — ревизия N-й строки с конца, единицы не смешаны.
fn scenario_rows(client: &Client) -> Result<()> {
    let s = Sandbox::new(client, "rows");
    s.fill(
        (1..=6_i64)
            .map(|i| doc! { "id": i, "revision": i })
            .collect(),
    )?;
    let j = job(s.spec(), inc(Overlap::Rows(3)), 1000);
    let (plan, bounds, _) = poll(&j, Some(&num(1, 1)))?;
    assert_eq!(plan.upper, Some(Revision::Int(6)));
    assert_eq!(plan.fresh, Some(Revision::Int(4)));
    assert_eq!(bounds.b, Some(Revision::Int(4)));
    // Строк меньше N — нижняя граница свежей части остаётся открытой.
    let j = job(s.spec(), inc(Overlap::Rows(100)), 1000);
    let (plan, _, _) = poll(&j, Some(&num(1, 1)))?;
    assert_eq!(plan.fresh, None);
    Ok(())
}

/// Регрессия: смешанные шкалы `revision` отклоняются ДО фильтрации.
/// Иначе `$lte` с границей-датой из-за порядка типов BSON молча отбросил бы
/// все числовые ревизии — и в полном чтении, и в первом снимке.
fn scenario_mixed_scales(client: &Client) -> Result<()> {
    let s = Sandbox::new(client, "mixed_rev");
    s.fill(vec![
        doc! { "id": 1_i64, "revision": 7_i64 },
        doc! { "id": 2_i64, "revision": time("2024-05-01T10:00:00Z") },
    ])?;
    for mode in [Mode::Full, inc(Overlap::Zero)] {
        let e = poll(&job(s.spec(), mode, 1000), None)
            .expect_err("смешанные шкалы revision обязаны остановить вход");
        let text = e.to_string();
        assert!(text.contains("revision"), "{text}");
        assert!(text.contains("date") && text.contains("long"), "{text}");
    }
    Ok(())
}

/// Регрессия: `id` в виде ObjectId и его же hex-строки — разные записи одного
/// значения; смешение сливает состояния и обязано остановить вход.
fn scenario_mixed_ids(client: &Client) -> Result<()> {
    let s = Sandbox::new(client, "mixed_id");
    let oid = ObjectId::new();
    s.fill(vec![
        doc! { "id": oid, "revision": 1_i64 },
        doc! { "id": oid.to_hex(), "revision": 2_i64 },
    ])?;
    let e = poll(&job(s.spec(), Mode::Full, 1000), None)
        .expect_err("смешение ObjectId и строки обязано остановить вход");
    assert!(e.to_string().contains("objectId"), "{e}");

    // Один вид `id` (ObjectId) читается и даёт устойчивый hex.
    let ok = Sandbox::new(client, "oid_only");
    ok.fill(vec![doc! { "id": oid, "revision": 1_i64 }])?;
    let (_, _, sink) = poll(&job(ok.spec(), Mode::Full, 1000), None)?;
    assert_eq!(sink.rows()[0].id, Id::Text(oid.to_hex()));
    Ok(())
}

/// Регрессия: отсутствующий, null или массивный ключ не должен молча выпасть
/// из окна (в Mongo `{поле: null}` совпадает и с отсутствием поля).
fn scenario_bad_keys(client: &Client) -> Result<()> {
    for (tag, bad) in [
        ("missing", doc! { "revision": 2_i64 }),
        ("null_id", doc! { "id": Bson::Null, "revision": 2_i64 }),
        ("null_rev", doc! { "id": 2_i64, "revision": Bson::Null }),
        (
            "array_id",
            doc! { "id": vec![1_i32, 2_i32], "revision": 2_i64 },
        ),
        ("double_rev", doc! { "id": 2_i64, "revision": 2.5_f64 }),
    ] {
        let s = Sandbox::new(client, tag);
        s.fill(vec![doc! { "id": 1_i64, "revision": 1_i64 }, bad])?;
        let e = poll(&job(s.spec(), Mode::Full, 1000), None);
        assert!(e.is_err(), "{tag}: ожидался отказ, вход прошёл");
    }
    Ok(())
}

/// Неподдерживаемый тип нагрузки останавливает вход только для новой пары:
/// у принятой пары нагрузку коннектор не разбирает.
fn scenario_unsupported_payload(client: &Client) -> Result<()> {
    let s = Sandbox::new(client, "payload");
    s.fill(vec![
        doc! { "id": 1_i64, "revision": 1_i64, "weird": Bson::MaxKey },
    ])?;
    let j = job(s.spec(), Mode::Full, 1000);
    let e = poll(&j, None).expect_err("новая пара с непредставимым типом обязана остановить вход");
    assert!(e.to_string().contains("maxKey"), "{e}");
    let (_, _, sink) = poll_with(&j, None, Collect::knowing(&[(1, 1)]))?;
    assert_eq!(sink.rows().len(), 1);
    assert!(sink.rows()[0].fields.is_empty());
    Ok(())
}

/// Три последовательных опроса с локальным TypeQL: повтор не дублирует
/// состояния, опоздавшая строка доставляется ровно один раз.
fn scenario_local_runs(client: &Client) -> Result<()> {
    use typeql_sync::local::{self, Local};
    let s = Sandbox::new(client, "local");
    let dir = tempfile::Builder::new().prefix("tqs-mongo-").tempdir()?;
    let entry = "raw.MONGO";
    let contracts: Contracts = serde_json::from_value(serde_json::json!({
        "entries": { entry: { "generation": 0, "branches": [
            { "version": 1, "schema_version": 1, "table": "V1",
              "fields": [{ "name": "amount", "type": "int" }] }
        ] } }
    }))?;
    let tq = Local::open(dir.path(), contracts)?;
    let mut j = job(s.spec(), inc(Overlap::Num(1)), 2);
    j.entry = entry.into();

    s.fill(vec![
        doc! { "id": 1_i64, "revision": 10_i64, "amount": 1_i32 },
        doc! { "id": 2_i64, "revision": 11_i64, "amount": 2_i32 },
    ])?;
    let first = typeql_sync::engine::run(&tq, &j)?;
    assert_eq!(first.stats.new, 2);
    assert!(matches!(first.outcome, Outcome::Accepted(_)));

    // Повтор без изменений: новых состояний нет.
    let second = typeql_sync::engine::run(&tq, &j)?;
    assert_eq!(second.stats.new, 0);

    // Опоздавшая строка внутри перекрытия и новая ревизия прежней пары.
    s.fill(vec![
        doc! { "id": 3_i64, "revision": 10_i64, "amount": 3_i32 },
        doc! { "id": 1_i64, "revision": 12_i64, "amount": 4_i32 },
    ])?;
    let third = typeql_sync::engine::run(&tq, &j)?;
    assert_eq!(third.stats.new, 2);
    let accepted = local::accepted(dir.path(), entry)?;
    assert_eq!(accepted.len(), 4);
    Ok(())
}

#[test]
#[ignore = "требует локального replica set MongoDB и TYPEQL_SYNC_MONGO_TEST"]
fn mongo_connector() -> Result<()> {
    let Some(uri) = uri() else {
        eprintln!("TYPEQL_SYNC_MONGO_TEST не задана: проверка пропущена");
        return Ok(());
    };
    let client = Client::with_uri_str(&uri)?;
    scenario_full(&client)?;
    scenario_pages(&client)?;
    scenario_time(&client)?;
    scenario_rows(&client)?;
    scenario_mixed_scales(&client)?;
    scenario_mixed_ids(&client)?;
    scenario_bad_keys(&client)?;
    scenario_unsupported_payload(&client)?;
    scenario_local_runs(&client)?;
    Ok(())
}
