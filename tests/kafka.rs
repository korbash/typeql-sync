//! Проверки Kafka-коннектора.
//!
//! Транспорт настоящий: librdkafka MockCluster поднимает брокер в процессе теста,
//! producer и consumer ходят к нему по TCP. Внешних систем тесты не трогают.
//! Запуск: `cargo test --features kafka --test kafka`.
#![cfg(feature = "kafka")]

use rdkafka::config::ClientConfig;
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use typeql_sync::model::{
    Batch, BatchKind, Id, Job, Mode, Position, Record, Revision, SourceSpec, VersionOpts,
    WindowScope,
};
use typeql_sync::source::kafka::{
    KafkaSource, Observed, Watermarks, close_partition, plan_offsets, unread_report,
};
use typeql_sync::source::{Flow, PageSink, Plan, Source};

// ---------------------------------------------------------------------------
// Вспомогательное
// ---------------------------------------------------------------------------

fn job(topic: &str, initial_snapshot: bool, read: usize) -> Job {
    Job {
        entry: "raw.EVENTS".to_string(),
        source: SourceSpec::Kafka {
            conn: "events".to_string(),
            topic: topic.to_string(),
            initial_snapshot,
        },
        mode: Mode::default(),
        batch: Batch {
            read,
            write: 100_000,
            bytes: None,
        },
        versions: VersionOpts::default(),
        target: Default::default(),
        input: Default::default(),
    }
}

fn source(brokers: &str, topic: &str, initial_snapshot: bool, read: usize) -> KafkaSource {
    KafkaSource::connect(&job(topic, initial_snapshot, read), brokers)
        .expect("клиент Kafka")
        .with_timeouts(Duration::from_secs(5), Duration::from_secs(5))
}

fn accepted(offsets: &[(i32, i64)]) -> Position {
    Position {
        offsets: offsets.iter().copied().collect(),
        batches: 1,
        snapshot_done: true,
        ..Position::default()
    }
}

fn marks(v: &[(i32, i64, i64)]) -> Watermarks {
    v.iter().map(|(p, l, h)| (*p, (*l, *h))).collect()
}

/// Одно сообщение: `None` — пустое значение Kafka (tombstone).
fn produce(brokers: &str, topic: &str, partition: i32, payloads: &[Option<&str>]) {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "5000")
        .create()
        .expect("producer");
    for payload in payloads {
        let mut rec = BaseRecord::<str, str>::to(topic)
            .partition(partition)
            .key("k");
        if let Some(p) = payload {
            rec = rec.payload(p);
        }
        producer.send(rec).map_err(|(e, _)| e).expect("send");
    }
    let _ = producer.flush(Duration::from_secs(10));
}

fn body(id: i64, revision: i64) -> String {
    format!(
        r#"{{"id":{id},"revision":{revision},"amount":{}}}"#,
        id * 10
    )
}

/// Изолированный «молчащий брокер»: локальный сокет принимает соединение и не
/// отвечает. MockCluster задержкой ответа не управляет (в rdkafka 0.36 нет такой
/// настройки), а отключённый брокер даёт ошибку транспорта, а не простой.
/// Соединения держим открытыми, иначе клиент увидит разрыв вместо молчания.
fn silent_broker() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("сокет");
    let addr = listener.local_addr().expect("адрес").to_string();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming() {
            match stream {
                Ok(s) => held.push(s),
                Err(_) => break,
            }
        }
    });
    addr
}

#[derive(Default)]
struct Collect {
    pages: Vec<usize>,
    rows: Vec<Record>,
    stop_after_pages: Option<usize>,
}

impl PageSink for Collect {
    fn page(&mut self, rows: Vec<Record>) -> anyhow::Result<Flow> {
        self.pages.push(rows.len());
        self.rows.extend(rows);
        Ok(match self.stop_after_pages {
            Some(n) if self.pages.len() >= n => Flow::Stop,
            _ => Flow::Continue,
        })
    }
}

impl Collect {
    fn pairs(&self) -> Vec<(i64, i64)> {
        self.rows
            .iter()
            .map(|r| match (&r.id, &r.revision) {
                (Id::Int(i), Revision::Int(v)) => (*i, *v),
                other => panic!("ожидались целые id и revision, получено {other:?}"),
            })
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Планирование диапазонов без брокера
// ---------------------------------------------------------------------------

#[test]
fn first_connection_requires_confirmed_snapshot() {
    let err = plan_offsets(&marks(&[(0, 0, 5)]), None, false).unwrap_err();
    let text = err.to_string();
    assert!(text.contains("initial_snapshot"), "{text}");

    let plan = plan_offsets(&marks(&[(0, 0, 5)]), None, true).expect("подтверждённый снимок");
    assert_eq!(plan.kind, BatchKind::Snapshot);
    assert_eq!(plan.offsets, BTreeMap::from([(0, (0, 5))]));
    // Курсор revision для Kafka не используется.
    assert!(plan.lower.is_none() && plan.fresh.is_none() && plan.upper.is_none());
}

#[test]
fn snapshot_not_done_requires_confirmation_even_with_position() {
    let pos = Position {
        offsets: BTreeMap::from([(0, 2)]),
        ..Position::default()
    };
    assert!(plan_offsets(&marks(&[(0, 0, 5)]), Some(&pos), false).is_err());
}

/// Позиция есть, смещений в ней нет: начало чтения неизвестно. Без подтверждения
/// это отказ, а не тихая дельта с начала журнала.
#[test]
fn accepted_position_without_offsets_is_not_a_silent_delta() {
    let pos = Position {
        batches: 3,
        snapshot_done: true,
        ..Position::default()
    };
    // Подтверждение снимка в конфиге доказывает полноту только для первого
    // подключения и принятую позицию не заменяет: отказ при обоих флагах.
    for confirmed in [false, true] {
        let err = plan_offsets(&marks(&[(0, 5, 40)]), Some(&pos), confirmed)
            .expect_err("позиция без смещений должна отказывать");
        let text = format!("{err:#}");
        assert!(text.contains("нет смещения"), "{confirmed}: {text}");
        assert!(text.contains("снимок уже принят"), "{confirmed}: {text}");
    }
}

#[test]
fn delta_starts_from_accepted_offsets() {
    let plan = plan_offsets(
        &marks(&[(0, 0, 11), (1, 0, 4)]),
        Some(&accepted(&[(0, 8), (1, 4)])),
        false,
    )
    .expect("дельта");
    assert_eq!(plan.kind, BatchKind::Delta);
    assert_eq!(plan.offsets, BTreeMap::from([(0, (8, 11)), (1, (4, 4))]));
}

#[test]
fn retention_gap_stops_the_entry() {
    let err = plan_offsets(&marks(&[(0, 20, 40)]), Some(&accepted(&[(0, 8)])), true).unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("ретеншеном"), "{text}");
    assert!(text.contains("8"), "{text}");
}

#[test]
fn offset_beyond_end_stops_the_entry() {
    let err = plan_offsets(&marks(&[(0, 0, 3)]), Some(&accepted(&[(0, 10)])), true).unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("за концом журнала"), "{text}");
}

#[test]
fn lost_partition_stops_the_entry() {
    let err = plan_offsets(
        &marks(&[(0, 0, 3)]),
        Some(&accepted(&[(0, 3), (1, 7)])),
        true,
    )
    .unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("партиция 1"), "{text}");
}

#[test]
fn new_partition_is_read_from_the_start() {
    let plan = plan_offsets(
        &marks(&[(0, 0, 3), (1, 0, 2)]),
        Some(&accepted(&[(0, 3)])),
        false,
    )
    .expect("новая партиция");
    assert_eq!(plan.offsets, BTreeMap::from([(0, (3, 3)), (1, (0, 2))]));
}

#[test]
fn new_partition_without_log_start_stops_the_entry() {
    let err = plan_offsets(
        &marks(&[(0, 0, 3), (1, 5, 9)]),
        Some(&accepted(&[(0, 3)])),
        false,
    )
    .unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("новая партиция 1"), "{text}");
}

#[test]
fn missing_topic_stops_the_entry() {
    assert!(plan_offsets(&Watermarks::new(), None, true).is_err());
}

// ---------------------------------------------------------------------------
// Закрытие партиции: доказательство достижения границы
// ---------------------------------------------------------------------------

#[test]
fn message_below_the_boundary_continues_reading() {
    assert_eq!(
        close_partition(0, 8, 11, Observed::Message(8)).unwrap(),
        None
    );
}

/// Диапазон [8, 11): после 8 смещения 9 и 10 отсутствуют, первым приходит 11.
/// Партиция закрывается на 11, а не на 9 — иначе дыра перечитывалась бы вечно.
#[test]
fn message_at_or_above_the_boundary_closes_the_gap() {
    assert_eq!(
        close_partition(0, 9, 11, Observed::Message(11)).unwrap(),
        Some(11)
    );
    assert_eq!(
        close_partition(0, 9, 11, Observed::Message(42)).unwrap(),
        Some(11)
    );
}

#[test]
fn log_end_at_the_boundary_closes_the_partition() {
    assert_eq!(
        close_partition(0, 11, 11, Observed::LogEnd { low: 0, high: 11 }).unwrap(),
        Some(11)
    );
}

/// Усечение между `plan` и `read`: граница 11, журнал кончился на 9.
/// Конец журнала сам по себе достижения границы не доказывает.
#[test]
fn log_end_below_the_boundary_stops_the_entry() {
    let err = close_partition(0, 9, 11, Observed::LogEnd { low: 0, high: 9 }).unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("усечён"), "{text}");
    assert!(text.contains("11"), "{text}");
}

#[test]
fn log_end_after_retention_stops_the_entry() {
    let err = close_partition(0, 9, 11, Observed::LogEnd { low: 20, high: 40 }).unwrap_err();
    assert!(format!("{err:#}").contains("ретеншеном"));
}

/// Дыра в конце диапазона при живом журнале: конец журнала выше границы,
/// сообщений нет — смещений [9, 11) просто не существует.
#[test]
fn log_end_above_the_boundary_closes_the_hole() {
    assert_eq!(
        close_partition(0, 9, 11, Observed::LogEnd { low: 0, high: 20 }).unwrap(),
        Some(11)
    );
}

// ---------------------------------------------------------------------------
// Чтение через брокер MockCluster
// ---------------------------------------------------------------------------

#[test]
fn snapshot_reads_all_partitions_including_empty() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("orders", 3, 1).expect("тема");
    produce(
        &brokers,
        "orders",
        0,
        &[Some(&body(1, 10)), Some(&body(2, 20))],
    );
    produce(&brokers, "orders", 2, &[Some(&body(3, 30))]);

    let mut src = source(&brokers, "orders", true, 1000);
    assert_eq!(src.window_scope(), WindowScope::All);
    let plan = src.plan(None).expect("план");
    assert_eq!(plan.kind, BatchKind::Snapshot);
    assert_eq!(
        plan.offsets,
        BTreeMap::from([(0, (0, 2)), (1, (0, 0)), (2, (0, 1))])
    );

    let mut sink = Collect::default();
    let bounds = src.read(&plan, &mut sink).expect("чтение");
    assert!(bounds.complete);
    assert_eq!(bounds.offsets, BTreeMap::from([(0, 2), (1, 0), (2, 1)]));
    assert!(bounds.b.is_none() && bounds.h.is_none());
    let mut pairs = sink.pairs();
    pairs.sort();
    assert_eq!(pairs, vec![(1, 10), (2, 20), (3, 30)]);
}

/// README §3: принять диапазон [8, 11) из трёх повторов и убедиться, что
/// следующий запуск при той же верхней границе читает ноль сообщений.
#[test]
fn accepted_range_of_repeats_is_not_reread() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("events", 1, 1).expect("тема");
    let first: Vec<Option<String>> = (0..8).map(|i| Some(body(i, i * 100))).collect();
    let refs: Vec<Option<&str>> = first.iter().map(|s| s.as_deref()).collect();
    produce(&brokers, "events", 0, &refs);
    // Три повтора уже принятых пар.
    produce(
        &brokers,
        "events",
        0,
        &[
            Some(&body(1, 100)),
            Some(&body(2, 200)),
            Some(&body(3, 300)),
        ],
    );

    let mut src = source(&brokers, "events", false, 1000);
    let plan = src.plan(Some(&accepted(&[(0, 8)]))).expect("план");
    assert_eq!(plan.offsets, BTreeMap::from([(0, (8, 11))]));
    let mut sink = Collect::default();
    let bounds = src.read(&plan, &mut sink).expect("чтение");
    assert_eq!(sink.pairs(), vec![(1, 100), (2, 200), (3, 300)]);
    assert_eq!(bounds.offsets, BTreeMap::from([(0, 11)]));

    // Следующий запуск при той же верхней границе: ноль сообщений, позиция та же.
    let plan2 = src.plan(Some(&accepted(&[(0, 11)]))).expect("план 2");
    assert_eq!(plan2.offsets, BTreeMap::from([(0, (11, 11))]));
    let mut sink2 = Collect::default();
    let bounds2 = src.read(&plan2, &mut sink2).expect("чтение 2");
    assert!(sink2.pages.is_empty(), "пустой диапазон не даёт страниц");
    assert!(bounds2.complete);
    assert_eq!(bounds2.offsets, BTreeMap::from([(0, 11)]));
}

#[test]
fn revision_comes_from_the_message_not_from_the_offset() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("rev", 1, 1).expect("тема");
    // Смещения растут, ревизии идут вразнобой.
    produce(
        &brokers,
        "rev",
        0,
        &[Some(&body(7, 50)), Some(&body(7, 12)), Some(&body(7, 99))],
    );

    let mut src = source(&brokers, "rev", true, 1000);
    let plan = src.plan(None).expect("план");
    let mut sink = Collect::default();
    let bounds = src.read(&plan, &mut sink).expect("чтение");
    assert_eq!(sink.pairs(), vec![(7, 50), (7, 12), (7, 99)]);
    assert_eq!(bounds.offsets, BTreeMap::from([(0, 3)]));
}

#[test]
fn pages_follow_read_size() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("pages", 1, 1).expect("тема");
    let msgs: Vec<Option<String>> = (1..=5).map(|i| Some(body(i, i))).collect();
    let refs: Vec<Option<&str>> = msgs.iter().map(|s| s.as_deref()).collect();
    produce(&brokers, "pages", 0, &refs);

    let mut src = source(&brokers, "pages", true, 2);
    let plan = src.plan(None).expect("план");
    let mut sink = Collect::default();
    let bounds = src.read(&plan, &mut sink).expect("чтение");
    assert_eq!(sink.pages, vec![2, 2, 1]);
    assert_eq!(bounds.offsets, BTreeMap::from([(0, 5)]));
}

/// Остановка со стороны движка не продвигает смещения: повтор безопаснее потери.
#[test]
fn stop_from_the_sink_keeps_the_position() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("stop", 1, 1).expect("тема");
    let msgs: Vec<Option<String>> = (1..=6).map(|i| Some(body(i, i))).collect();
    let refs: Vec<Option<&str>> = msgs.iter().map(|s| s.as_deref()).collect();
    produce(&brokers, "stop", 0, &refs);

    let mut src = source(&brokers, "stop", true, 2);
    let plan = src.plan(None).expect("план");
    let mut sink = Collect {
        stop_after_pages: Some(1),
        ..Collect::default()
    };
    let bounds = src.read(&plan, &mut sink).expect("чтение");
    assert_eq!(sink.pages, vec![2]);
    assert!(!bounds.complete);
    assert_eq!(bounds.offsets, BTreeMap::from([(0, 0)]));
}

#[test]
fn empty_value_is_an_explicit_error() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("tomb", 1, 1).expect("тема");
    produce(&brokers, "tomb", 0, &[Some(&body(1, 1)), None]);

    let mut src = source(&brokers, "tomb", true, 1000);
    let plan = src.plan(None).expect("план");
    let mut sink = Collect::default();
    let err = src.read(&plan, &mut sink).unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("Deleted"), "{text}");
    assert!(text.contains("смещение 1"), "{text}");
}

#[test]
fn broken_json_points_at_partition_and_offset() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("broken", 1, 1).expect("тема");
    produce(&brokers, "broken", 0, &[Some(&body(1, 1)), Some("{oops")]);

    let mut src = source(&brokers, "broken", true, 1000);
    let plan = src.plan(None).expect("план");
    let mut sink = Collect::default();
    let err = src.read(&plan, &mut sink).unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("партиция 0"), "{text}");
    assert!(text.contains("смещение 1"), "{text}");
}

#[test]
fn record_without_revision_is_rejected() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("norev", 1, 1).expect("тема");
    produce(&brokers, "norev", 0, &[Some(r#"{"id":1,"amount":5}"#)]);

    let mut src = source(&brokers, "norev", true, 1000);
    let plan = src.plan(None).expect("план");
    let mut sink = Collect::default();
    let err = src.read(&plan, &mut sink).unwrap_err();
    assert!(format!("{err:#}").contains("revision"));
}

/// Диапазон зафиксирован один раз: сообщения, появившиеся после `plan`, ждут
/// следующего опроса и не сдвигают верхнюю границу.
#[test]
fn upper_bound_is_fixed_once() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("fixed", 1, 1).expect("тема");
    produce(
        &brokers,
        "fixed",
        0,
        &[Some(&body(1, 1)), Some(&body(2, 2))],
    );

    let mut src = source(&brokers, "fixed", true, 1000);
    let plan = src.plan(None).expect("план");
    assert_eq!(plan.offsets, BTreeMap::from([(0, (0, 2))]));
    produce(&brokers, "fixed", 0, &[Some(&body(3, 3))]);

    let mut sink = Collect::default();
    let bounds = src.read(&plan, &mut sink).expect("чтение");
    assert_eq!(sink.pairs(), vec![(1, 1), (2, 2)]);
    assert_eq!(bounds.offsets, BTreeMap::from([(0, 2)]));

    let plan2 = src.plan(Some(&accepted(&[(0, 2)]))).expect("план 2");
    assert_eq!(plan2.offsets, BTreeMap::from([(0, (2, 3))]));
}

/// Своей позиции у коннектора нет: смещения приходят только из принятой позиции.
#[test]
fn offsets_come_only_from_the_accepted_position() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("nogroup", 1, 1).expect("тема");
    produce(
        &brokers,
        "nogroup",
        0,
        &[Some(&body(1, 1)), Some(&body(2, 2))],
    );

    let mut src = source(&brokers, "nogroup", true, 1000);
    let plan = src.plan(None).expect("план");
    let mut sink = Collect::default();
    src.read(&plan, &mut sink).expect("чтение");

    // Позиция не подтверждена приёмом: принятой позиции нет вовсе, поэтому
    // тот же диапазон читается заново с начала журнала.
    let plan2 = src.plan(None).expect("план 2");
    assert_eq!(plan2.offsets, BTreeMap::from([(0, (0, 2))]));
    let mut sink2 = Collect::default();
    src.read(&plan2, &mut sink2).expect("чтение 2");
    assert_eq!(sink2.pairs(), vec![(1, 1), (2, 2)]);
}

/// План зафиксировал границу 11, а в журнале только 9 сообщений: конец журнала
/// ниже границы останавливает вход, а не засчитывает диапазон прочитанным.
#[test]
fn truncation_between_plan_and_read_stops_the_entry() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("cut", 1, 1).expect("тема");
    let msgs: Vec<Option<String>> = (0..9).map(|i| Some(body(i, i))).collect();
    let refs: Vec<Option<&str>> = msgs.iter().map(|s| s.as_deref()).collect();
    produce(&brokers, "cut", 0, &refs);

    let mut src = source(&brokers, "cut", true, 1000);
    // Граница из прошлого плана: тогда high был 11.
    let plan = Plan {
        offsets: BTreeMap::from([(0, (8, 11))]),
        ..Plan::default()
    };
    let mut sink = Collect::default();
    let err = src.read(&plan, &mut sink).unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("усечён"), "{text}");
    // Сообщение 8 отдано, но позиция не продвинута: вход остановлен.
    assert_eq!(sink.pairs(), vec![] as Vec<(i64, i64)>);
}

/// Срок ожидания проверяется на каждой итерации: молчащий брокер не даёт
/// коннектору висеть и не продвигает позицию.
#[test]
fn deadline_stops_a_stalled_read() {
    let brokers = silent_broker();
    let mut src = KafkaSource::connect(&job("slow", true, 1000), &brokers)
        .expect("клиент")
        .with_timeouts(Duration::from_secs(1), Duration::from_secs(1));
    let plan = Plan {
        offsets: BTreeMap::from([(0, (0, 2))]),
        ..Plan::default()
    };
    let mut sink = Collect::default();
    let started = std::time::Instant::now();
    let err = src.read(&plan, &mut sink).unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("не прочитан"), "{text}");
    // В диагностике видно, где именно остановилось чтение.
    assert!(text.contains("0: 0 из 2"), "{text}");
    assert!(
        started.elapsed() < Duration::from_secs(25),
        "срок не сработал"
    );
    assert!(sink.pages.is_empty());
    assert!(!text.contains("позиция продвинута"), "{text}");
}

/// Ошибка от брокера тоже сообщает непрочитанные партиции и не двигает позицию.
#[test]
fn read_error_from_the_broker_reports_unread_partitions() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("oor", 1, 1).expect("тема");
    produce(&brokers, "oor", 0, &[Some(&body(1, 1)), Some(&body(2, 2))]);

    let mut src = source(&brokers, "oor", true, 1000);
    // Смещение за концом журнала: `auto.offset.reset = error`, прыжка на конец нет.
    let plan = Plan {
        offsets: BTreeMap::from([(0, (50, 60))]),
        ..Plan::default()
    };
    let mut sink = Collect::default();
    let err = src.read(&plan, &mut sink).unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("0: 50 из 60"), "{text}");
    assert!(text.contains("позиция не продвинута"), "{text}");
    assert!(sink.pages.is_empty());
}

/// Ошибка чтения несёт ту же диагностику непрочитанных партиций, что и срок:
/// по тексту видно, где остановился опрос.
#[test]
fn read_error_reports_unread_partitions() {
    assert_eq!(
        unread_report(
            &Plan {
                offsets: BTreeMap::from([(0, (4, 9)), (1, (2, 2)), (2, (0, 3))]),
                ..Plan::default()
            },
            &BTreeMap::from([(0, 6), (1, 2), (2, 0)]),
            &BTreeSet::from([2]),
        ),
        // Партиция 1 с пустым диапазоном и закрытая партиция 2 в отчёт не попадают.
        "0: 6 из 9"
    );
}

/// Граница в пустой партиции: конец журнала ниже границы — вход остановлен.
#[test]
fn empty_partition_below_the_boundary_stops_the_entry() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("stall", 2, 1).expect("тема");
    produce(&brokers, "stall", 0, &[Some(&body(1, 1))]);

    let mut src = source(&brokers, "stall", true, 1000);
    let plan = src.plan(None).expect("план");
    assert_eq!(
        plan.offsets,
        BTreeMap::from([(0, (0, 1)), (1, (0, 0))]),
        "в партиции 1 сообщений нет"
    );
    let stalled = Plan {
        offsets: BTreeMap::from([(1, (0, 1))]),
        ..Plan::default()
    };
    let mut sink = Collect::default();
    let err = src.read(&stalled, &mut sink).unwrap_err();
    assert!(format!("{err:#}").contains("усечён"));
    assert!(sink.pages.is_empty());
}

#[test]
fn unreachable_broker_fails_within_the_timeout() {
    // Изолированный брокер, который не отвечает: внешних систем тест не трогает.
    let brokers = silent_broker();
    let mut src = KafkaSource::connect(&job("gone", true, 1000), &brokers)
        .expect("клиент")
        .with_timeouts(Duration::from_secs(1), Duration::from_secs(1));
    let started = std::time::Instant::now();
    let err = src.plan(None).unwrap_err();
    assert!(!format!("{err:#}").is_empty());
    assert!(
        started.elapsed() < Duration::from_secs(25),
        "срок не сработал"
    );
}

/// Необязательная проверка на настоящем брокере: `scripts/test-kafka.sh`.
/// Без `TYPEQL_SYNC_KAFKA_BROKER` тест пропускается.
#[test]
#[ignore = "нужен локальный брокер: TYPEQL_SYNC_KAFKA_BROKER"]
fn real_broker_roundtrip() {
    let Ok(brokers) = std::env::var("TYPEQL_SYNC_KAFKA_BROKER") else {
        eprintln!("пропуск: не задан TYPEQL_SYNC_KAFKA_BROKER");
        return;
    };
    let topic = std::env::var("TYPEQL_SYNC_KAFKA_TOPIC").unwrap_or_else(|_| {
        format!(
            "typeql-sync-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
        )
    });
    produce(
        &brokers,
        &topic,
        0,
        &[Some(&body(1, 10)), Some(&body(2, 20)), Some(&body(1, 30))],
    );

    let mut src = source(&brokers, &topic, true, 1000);
    let marks = src.watermarks().expect("границы темы");
    let plan = src.plan(None).expect("план");
    assert_eq!(plan.kind, BatchKind::Snapshot);
    let mut sink = Collect::default();
    let bounds = src.read(&plan, &mut sink).expect("чтение");
    assert!(bounds.complete, "границы темы: {marks:?}");
    assert_eq!(sink.pairs(), vec![(1, 10), (2, 20), (1, 30)]);

    // Повтор с принятой позицией: ноль сообщений, позиция не меняется.
    let pos = Position {
        offsets: bounds.offsets.clone(),
        batches: 1,
        snapshot_done: true,
        ..Position::default()
    };
    let plan2 = src.plan(Some(&pos)).expect("план 2");
    let mut sink2 = Collect::default();
    let bounds2 = src.read(&plan2, &mut sink2).expect("чтение 2");
    assert!(sink2.pages.is_empty());
    assert_eq!(bounds2.offsets, bounds.offsets);
}

// ---------------------------------------------------------------------------
// Сквозная проверка через настоящий CLI: Kafka (MockCluster) → engine → Local
// ---------------------------------------------------------------------------

/// Рабочий каталог сквозного прогона: конфиг, контракты и своё состояние.
/// Адрес MockCluster уходит только дочернему процессу (`TYPEQL_SYNC_EVENTS`),
/// окружение самого теста не меняется. Внешних систем нет.
struct Cli {
    dir: tempfile::TempDir,
    state: tempfile::TempDir,
    brokers: String,
}

struct Run {
    code: i32,
    out: String,
    err: String,
}

impl Run {
    fn has(&self, needle: &str) -> &Run {
        assert!(
            self.out.contains(needle) || self.err.contains(needle),
            "в выводе нет {needle:?}\nкод {}\nstdout:\n{}\nstderr:\n{}",
            self.code,
            self.out,
            self.err
        );
        self
    }
}

impl Cli {
    fn new(brokers: &str, topic: &str) -> Cli {
        let cli = Cli {
            dir: tempfile::tempdir().expect("каталог конфигурации"),
            state: tempfile::tempdir().expect("каталог состояния"),
            brokers: brokers.to_string(),
        };
        let lua = format!(
            "return {{ [\"raw.EVENTS\"] = sync.kafka(\"events\"):topic(\"{topic}\")\
             :initial_snapshot():batch {{ read = 1000, write = 10 }} }}"
        );
        let contracts = serde_json::json!({ "entries": { "raw.EVENTS": {
            "generation": 0,
            "branches": [
                { "version": 0, "schema_version": 3, "table": "RAW_EVENTS_DELETED", "fields": [] },
                { "version": 1, "schema_version": 5, "table": "RAW_EVENTS_V1",
                  "fields": [{ "name": "amount", "type": "int" }] }
            ]
        }}});
        std::fs::write(cli.dir.path().join("sync.lua"), lua).expect("конфиг");
        std::fs::write(
            cli.dir.path().join("sync.contracts.json"),
            serde_json::to_string(&contracts).expect("контракты"),
        )
        .expect("контракты");
        cli
    }

    fn run(&self) -> Run {
        let o = std::process::Command::new(env!("CARGO_BIN_EXE_typeql-sync"))
            .current_dir(self.dir.path())
            .arg("sync.lua")
            .arg("raw.EVENTS")
            .arg("--state")
            .arg(self.state.path())
            // Только дочерний процесс: глобальные переменные теста не трогаем.
            .env("TYPEQL_SYNC_EVENTS", &self.brokers)
            .output()
            .expect("запуск typeql-sync");
        Run {
            code: o.status.code().unwrap_or(-1),
            out: String::from_utf8_lossy(&o.stdout).into_owned(),
            err: String::from_utf8_lossy(&o.stderr).into_owned(),
        }
    }

    fn json(&self, rel: &str) -> serde_json::Value {
        let path = self.state.path().join("entries/raw.EVENTS/g0").join(rel);
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("чтение {}: {e}", path.display()));
        serde_json::from_str(&text).expect("JSON состояния")
    }
}

/// README §3 и `docs/incremental.md`: начальный снимок, затем диапазон [8, 11)
/// из одних повторов. Движение смещений обязано дать ровно одну пустую дельту
/// с одной пустой зарегистрированной частью и позицией 11. Третий запуск при
/// том же конце журнала поставки не создаёт.
#[test]
fn cli_empty_delta_for_repeats_moves_offsets() {
    let cluster = MockCluster::new(1).expect("mock");
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic("cli", 1, 1).expect("тема");
    let first: Vec<Option<String>> = (0..8).map(|i| Some(body(i, i * 100))).collect();
    let refs: Vec<Option<&str>> = first.iter().map(|s| s.as_deref()).collect();
    produce(&brokers, "cli", 0, &refs);

    let cli = Cli::new(&brokers, "cli");

    // 1. Начальный снимок: восемь состояний V1, части всех объявленных ветвей.
    let snapshot = cli.run();
    assert_eq!(snapshot.code, 0, "stderr:\n{}", snapshot.err);
    snapshot.has("read=8 repeated=0 new=8 rejected=0");
    snapshot.has("принято, всего принято поставок 1");
    assert_eq!(cli.json("accepted.json")["position"]["offsets"]["0"], 8);

    // 2. Диапазон [8, 11): только повторы уже принятых пар.
    produce(
        &brokers,
        "cli",
        0,
        &[
            Some(&body(1, 100)),
            Some(&body(2, 200)),
            Some(&body(3, 300)),
        ],
    );
    let delta = cli.run();
    assert_eq!(delta.code, 0, "stderr:\n{}", delta.err);
    delta.has("read=3 repeated=3 new=0 rejected=0 blocks=0 []");
    delta.has("принято, всего принято поставок 2");

    let accepted = cli.json("accepted.json");
    assert_eq!(accepted["position"]["offsets"]["0"], 11);
    assert_eq!(
        accepted["batches"],
        serde_json::json!(["1", "2"]),
        "ровно две принятые поставки: снимок и одна пустая дельта"
    );

    // Пустая дельта: одна зарегистрированная часть без строк и без блоков.
    let batch = cli.json("batches/2/batch.json");
    assert_eq!(batch["kind"], "delta");
    assert_eq!(batch["position"]["offsets"]["0"], 11);
    assert_eq!(batch["pairs"], serde_json::json!([]));
    let parts = batch["parts"].as_array().expect("части поставки");
    assert_eq!(parts.len(), 1, "ожидалась одна пустая часть: {parts:?}");
    assert_eq!(parts[0]["rows"], 0);
    assert_eq!(parts[0]["blocks"], 0);

    // 3. Тот же конец журнала: смещения не двинулись, поставки нет.
    let again = cli.run();
    assert_eq!(again.code, 0, "stderr:\n{}", again.err);
    again.has("read=0 repeated=0 new=0 rejected=0 blocks=0 []");
    again.has("без поставки, позиция сохранена, всего принято поставок 2");
    assert_eq!(cli.json("accepted.json")["position"]["offsets"]["0"], 11);
    assert_eq!(
        cli.json("accepted.json")["batches"],
        serde_json::json!(["1", "2"])
    );
}

#[test]
fn overlap_is_rejected_for_kafka() {
    let mut j = job("any", true, 1000);
    j.mode = Mode::Incremental {
        overlap: typeql_sync::model::Overlap::Num(5),
        upper: typeql_sync::model::Upper::Max,
    };
    // `KafkaSource` не реализует Debug, поэтому ошибку берём через `err()`.
    let err = KafkaSource::connect(&j, "127.0.0.1:1")
        .err()
        .expect("overlap для Kafka должен быть отклонён");
    assert!(format!("{err:#}").contains("overlap"));
}
