//! Изолированная проверка коннектора PostgreSQL.
//!
//! Тест сам поднимает кластер во временном каталоге (`initdb` + `pg_ctl`), слушает
//! только Unix-сокет внутри этого каталога (TCP закрыт) и сам его останавливает.
//! Рабочие подключения и внешние серверы не используются.
//!
//! Запуск: `cargo test --features pg --test postgres -- --nocapture`

#![cfg(feature = "pg")]

use anyhow::{Result, bail};
use postgres::{Client, NoTls};
use std::path::PathBuf;
use std::process::Command;
use tempfile::TempDir;
use typeql_sync::model::*;
use typeql_sync::source::{self, Bounds, Flow, PageSink, Plan};

// ---------------------------------------------------------------------------
// Кластер во временном каталоге
// ---------------------------------------------------------------------------

fn pg_cmd(bin: &str) -> Command {
    let mut c = Command::new(bin);
    for v in [
        "PGHOST",
        "PGPORT",
        "PGUSER",
        "PGDATABASE",
        "PGDATA",
        "PGPASSWORD",
        "PGSERVICE",
        "PGOPTIONS",
        "PGSSLMODE",
    ] {
        c.env_remove(v);
    }
    c
}

struct Cluster {
    sock: PathBuf,
    dir: TempDir,
}

impl Cluster {
    fn start() -> Result<Option<Cluster>> {
        if pg_cmd("initdb").arg("--version").output().is_err() {
            return Ok(None);
        }
        let dir = tempfile::Builder::new().prefix("tqs-pg-").tempdir()?;
        let data = dir.path().join("data");
        let sock = dir.path().join("sock");
        std::fs::create_dir_all(&sock)?;
        let out = pg_cmd("initdb")
            .args([
                "-D",
                data.to_str().unwrap(),
                "-U",
                "postgres",
                "-A",
                "trust",
                "--no-sync",
                "-E",
                "UTF8",
                "--locale=C",
            ])
            .output()?;
        if !out.status.success() {
            bail!("initdb: {}", String::from_utf8_lossy(&out.stderr));
        }
        let conf = data.join("postgresql.conf");
        let mut text = std::fs::read_to_string(&conf)?;
        text.push_str(&format!(
            "\n# тестовый кластер: только локальный сокет\n\
             listen_addresses = ''\n\
             unix_socket_directories = '{}'\n\
             port = 5432\n\
             fsync = off\n\
             full_page_writes = off\n\
             synchronous_commit = off\n\
             max_connections = 16\n\
             timezone = 'Asia/Tokyo'\n",
            sock.display()
        ));
        std::fs::write(&conf, text)?;
        let log = dir.path().join("pg.log");
        let out = pg_cmd("pg_ctl")
            .args([
                "-D",
                data.to_str().unwrap(),
                "-l",
                log.to_str().unwrap(),
                "-w",
                "start",
            ])
            .output()?;
        if !out.status.success() {
            bail!(
                "pg_ctl start: {}\n{}",
                String::from_utf8_lossy(&out.stderr),
                std::fs::read_to_string(&log).unwrap_or_default()
            );
        }
        Ok(Some(Cluster { sock, dir }))
    }

    fn dsn(&self) -> String {
        format!(
            "host={} port=5432 user=postgres dbname=postgres",
            self.sock.display()
        )
    }

    fn client(&self) -> Result<Client> {
        Ok(Client::connect(&self.dsn(), NoTls)?)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let data = self.dir.path().join("data");
        let _ = pg_cmd("pg_ctl")
            .args([
                "-D",
                data.to_str().unwrap(),
                "-m",
                "immediate",
                "-w",
                "stop",
            ])
            .output();
    }
}

// ---------------------------------------------------------------------------
// Приёмник страниц
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Collect {
    pages: Vec<Vec<Record>>,
    stop_after: Option<usize>,
    /// Пары, уже принятые движком: коннектор не обязан разбирать их нагрузку.
    accepted: PairSet,
}

impl Collect {
    fn new() -> Collect {
        Collect {
            pages: Vec::new(),
            stop_after: None,
            accepted: PairSet::default(),
        }
    }
    fn stopping(n: usize) -> Collect {
        Collect {
            stop_after: Some(n),
            ..Collect::new()
        }
    }
    /// Окно принятых пар `(id, revision)` с числовым курсором.
    fn knowing(pairs: &[(i64, i64)]) -> Collect {
        let mut c = Collect::new();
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
    /// Пары `(id, revision)` для числового курсора.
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
    }
}

fn pg_table(t: &str) -> SourceSpec {
    SourceSpec::PgTable {
        conn: "shop".into(),
        table: t.into(),
    }
}

fn pg_query(sql: &str) -> SourceSpec {
    SourceSpec::PgQuery {
        conn: "shop".into(),
        sql: sql.into(),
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

/// Один опрос: зафиксировать границы и прочитать окно.
fn poll(job: &Job, prev: Option<&Position>) -> Result<(Plan, Bounds, Collect)> {
    poll_with(job, prev, Collect::new())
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

fn rev(r: &Option<Revision>) -> String {
    r.as_ref().map(|x| x.to_string()).unwrap_or("-".into())
}

// ---------------------------------------------------------------------------
// Сценарии
// ---------------------------------------------------------------------------

/// Полное чтение таблицы: все строки, точный `numeric`, границы по той же выборке.
fn scenario_full(c: &mut Client) -> Result<()> {
    c.batch_execute(
        "CREATE TABLE full_orders (
             id bigint NOT NULL,
             revision bigint NOT NULL,
             amount numeric(18,4),
             note text,
             big bigint
         );
         INSERT INTO full_orders VALUES
             (1, 1, 123.4500, 'раз', 9007199254740993),
             (2, 40, -0.0001, '', NULL),
             (3, 100, 0, NULL, 1);",
    )?;
    let j = job(pg_table("full_orders"), Mode::Full, 1000);
    let (plan, bounds, sink) = poll(&j, None)?;
    assert_eq!(plan.kind, BatchKind::Snapshot);
    assert_eq!(
        rev(&plan.lower),
        "-",
        "полное чтение начинается с начала данных"
    );
    assert_eq!(rev(&plan.upper), "100");
    assert_eq!(rev(&plan.fresh), "100");
    assert!(bounds.complete);
    assert_eq!(sink.pairs(), vec![(1, 1), (2, 40), (3, 100)]);

    let r = &sink.pages[0][0];
    assert_eq!(
        r.fields["amount"].to_string(),
        "123.4500",
        "масштаб numeric сохранён"
    );
    assert_eq!(r.fields["big"].as_i64(), Some(9007199254740993));
    assert_eq!(r.fields["note"], serde_json::json!("раз"));
    assert_eq!(sink.pages[0][1].fields["amount"].to_string(), "-0.0001");
    assert_eq!(sink.pages[0][1].fields["note"], serde_json::json!(""));
    assert!(
        sink.pages[0][2].fields["note"].is_null(),
        "NULL отличим от пустой строки"
    );

    // Полное чтение сверяется со всей принятой историей.
    let src = source::open(&j)?;
    assert_eq!(src.window_scope(), WindowScope::All);
    Ok(())
}

/// Числовое перекрытие, перекрытие по строкам, закрытый интервал на стыке опросов.
fn scenario_bounds(c: &mut Client) -> Result<()> {
    c.batch_execute(
        "CREATE TABLE b_orders (id bigint NOT NULL, revision bigint NOT NULL, note text);
         INSERT INTO b_orders VALUES
             (1, 1, 'a'), (2, 40, 'b'), (3, 40, 'c'), (4, 40, 'd'), (5, 98, 'e'), (6, 100, 'f');",
    )?;

    // overlap = 0: нижняя граница свежей части равна H, граничная группа перечитывается.
    let j0 = job(pg_table("b_orders"), inc(Overlap::Zero), 1000);
    let (p, b, s) = poll(&j0, None)?;
    assert_eq!(
        p.kind,
        BatchKind::Snapshot,
        "первый опрос поколения — снимок"
    );
    assert_eq!(rev(&p.lower), "-");
    assert_eq!(rev(&b.h), "100");
    assert_eq!(rev(&b.b), "100");
    assert_eq!(s.pairs().len(), 6);

    let (p, _, s) = poll(&j0, Some(&num(100, 100)))?;
    assert_eq!(p.kind, BatchKind::Delta);
    assert_eq!(
        s.pairs(),
        vec![(6, 100)],
        "при нуле перечитана вся группа последней revision"
    );

    // overlap = 60 по числовому курсору: B = 100 - 60 = 40.
    let j1 = job(pg_table("b_orders"), inc(Overlap::Num(60)), 1000);
    let (p, bnd, _) = poll(&j1, None)?;
    assert_eq!(rev(&p.fresh), "40");
    assert_eq!(rev(&bnd.b), "40");

    // overlap = rows(3): три строки с конца дают B = 40, в окне пять строк.
    let j2 = job(pg_table("b_orders"), inc(Overlap::Rows(3)), 1000);
    let (p, _, first) = poll(&j2, None)?;
    assert_eq!(rev(&p.fresh), "40", "B по 1,40,40,40,98,100 и rows(3)");
    assert_eq!(first.pairs().len(), 6);

    let (p, _, second) = poll(&j2, Some(&num(40, 100)))?;
    assert_eq!(rev(&p.lower), "40");
    assert_eq!(
        second.pairs(),
        vec![(2, 40), (3, 40), (4, 40), (5, 98), (6, 100)],
        "на границе включены все совпадения"
    );
    // Полнота на стыке: объединение опросов покрывает всё, пересечение — ровно хвост.
    let mut union: Vec<(i64, i64)> = first.pairs();
    union.extend(second.pairs());
    union.sort_unstable();
    union.dedup();
    assert_eq!(union.len(), 6);
    assert_eq!(
        second.pairs().iter().filter(|p| p.1 < 40).count(),
        0,
        "строго ниже B повторов нет"
    );

    // rows(N) при N больше числа строк: нижняя граница свежей части остаётся открытой.
    let j3 = job(pg_table("b_orders"), inc(Overlap::Rows(50)), 1000);
    let (p, bnd, _) = poll(&j3, None)?;
    assert_eq!(rev(&p.fresh), "-");
    assert_eq!(rev(&bnd.h), "100");

    // rows(0) == вся граничная группа.
    let j4 = job(pg_table("b_orders"), inc(Overlap::Rows(0)), 1000);
    let (p, _, _) = poll(&j4, None)?;
    assert_eq!(rev(&p.fresh), "100");

    // Пустая выборка: позиция сохраняется, H неизвестен.
    c.batch_execute("CREATE TABLE b_empty (id bigint NOT NULL, revision bigint NOT NULL)")?;
    let j5 = job(pg_table("b_empty"), inc(Overlap::Num(5)), 1000);
    let (p, bnd, s) = poll(&j5, None)?;
    assert_eq!(rev(&p.upper), "-");
    assert!(s.rows().is_empty());
    assert!(bnd.complete);

    // Откат максимума ревизии диагностируется, а не продолжается молча.
    let err = poll(&j1, Some(&num(500, 500))).unwrap_err().to_string();
    assert!(err.contains("откат максимума"), "неожиданно: {err}");
    Ok(())
}

/// Поздние события на нижней границе и группа равных `revision` больше `read`.
fn scenario_late_and_groups(c: &mut Client) -> Result<()> {
    c.batch_execute(
        "CREATE TABLE late_orders (id bigint NOT NULL, revision bigint NOT NULL);
         INSERT INTO late_orders VALUES (1, 1), (2, 40), (3, 40), (4, 98), (5, 100);",
    )?;
    let j = job(pg_table("late_orders"), inc(Overlap::Num(60)), 1000);
    let (_, bnd, first) = poll(&j, None)?;
    assert_eq!(rev(&bnd.b), "40");
    assert_eq!(first.pairs().len(), 5);

    // Поздняя строка на самой нижней границе и с меньшим ID.
    c.batch_execute("INSERT INTO late_orders VALUES (0, 40), (6, 40)")?;
    let (_, _, second) = poll(&j, Some(&num(40, 100)))?;
    let late: Vec<(i64, i64)> = second.pairs();
    assert_eq!(
        late.iter().filter(|p| **p == (0, 40)).count(),
        1,
        "поздняя строка доставлена ровно один раз"
    );
    assert!(late.contains(&(6, 40)));
    assert!(
        !late.iter().any(|p| p.1 < 40),
        "закрытый интервал не выходит ниже B"
    );

    // Третий опрос с той же позицией читает ту же граничную группу один раз.
    let (_, _, third) = poll(&j, Some(&num(40, 100)))?;
    assert_eq!(third.pairs(), late);

    // Группа равных revision больше размера страницы чтения.
    // Ещё одна строка внутри [40, 100]: в окне становится 7 строк при read = 2,
    // то есть последняя страница заведомо неполная.
    c.batch_execute("INSERT INTO late_orders VALUES (7, 98)")?;
    let j2 = job(pg_table("late_orders"), inc(Overlap::Num(60)), 2);
    let (_, bnd, s) = poll(&j2, Some(&num(40, 100)))?;
    assert!(bnd.complete);
    assert_eq!(
        s.sizes(),
        vec![2, 2, 2, 1],
        "страницы по read строк, последняя неполная"
    );
    let mut got = s.pairs();
    let total = got.len();
    got.sort_unstable();
    got.dedup();
    assert_eq!(got.len(), total, "ни одна строка не прочитана дважды");
    assert_eq!(total, 7);
    assert_eq!(got.iter().filter(|p| p.1 == 40).count(), 4);

    // Flow::Stop прекращает чтение и не выдаёт полноту.
    let (_, bnd, s) = poll_with(&j2, Some(&num(40, 100)), Collect::stopping(1))?;
    assert_eq!(s.sizes(), vec![2]);
    assert!(!bnd.complete, "остановленное чтение не считается полным");
    Ok(())
}

/// `:query(...)`: JOIN, WHERE и проекция имён. Границы считаются по той же выборке.
fn scenario_query(c: &mut Client) -> Result<()> {
    c.batch_execute(
        "CREATE TABLE q_orders (
             order_id bigint, change_no bigint, customer_id bigint, amount numeric(12,2), ready boolean
         );
         CREATE TABLE q_customers (cid bigint, country text);
         INSERT INTO q_customers VALUES (10, 'RU'), (11, 'KZ');
         INSERT INTO q_orders VALUES
             (1, 5, 10, 10.50, true),
             (2, 7, 11, 20.00, true),
             (3, 900, 10, 30.00, false),
             (4, 9, 99, 40.00, true);",
    )?;
    let sql = "SELECT o.order_id AS id, o.change_no AS revision, o.amount, c.country
               FROM q_orders o JOIN q_customers c ON c.cid = o.customer_id
               WHERE o.ready";
    let j = job(pg_query(sql), inc(Overlap::Num(2)), 1000);
    let (plan, bnd, s) = poll(&j, None)?;
    assert_eq!(
        rev(&plan.upper),
        "7",
        "H считается по запросу со всеми условиями, не по всей таблице"
    );
    assert_eq!(rev(&bnd.b), "5");
    assert_eq!(s.pairs(), vec![(1, 5), (2, 7)], "WHERE и JOIN применены");
    let first = &s.pages[0][0];
    assert_eq!(first.fields["country"], serde_json::json!("RU"));
    assert_eq!(first.fields["amount"].to_string(), "10.50");
    assert_eq!(
        first.fields.len(),
        2,
        "в полезных полях только проекция запроса"
    );

    // Инкремент по запросу: вторая строка приходит один раз.
    let (_, _, s2) = poll(&j, Some(&num(5, 7)))?;
    assert_eq!(s2.pairs(), vec![(1, 5), (2, 7)]);
    let (_, _, s3) = poll(&j, Some(&num(7, 7)))?;
    assert_eq!(s3.pairs(), vec![(2, 7)]);
    Ok(())
}

/// Временной курсор: `upper = "now"`, перекрытие в секундах, текстовый `id`.
fn scenario_time(c: &mut Client) -> Result<()> {
    c.batch_execute(
        "CREATE TABLE t_events (
             id text NOT NULL, revision timestamptz NOT NULL, payload jsonb, kind text
         );
         INSERT INTO t_events VALUES
             ('a', now() - interval '1 hour', '{\"x\": 1}', 'old'),
             ('b', now() - interval '1 second', '{\"x\": 2}', 'fresh'),
             ('c', now() + interval '1 hour', '{\"x\": 3}', 'future');",
    )?;
    let j = job(
        pg_table("t_events"),
        Mode::Incremental {
            overlap: Overlap::Nanos(2_000_000_000),
            upper: Upper::Now,
        },
        1000,
    );
    let (plan, bnd, s) = poll(&j, None)?;
    let ids: Vec<String> = s.rows().iter().map(|r| r.id.to_string()).collect();
    assert_eq!(
        ids,
        vec!["a", "b"],
        "строка из будущего выше H и не читается"
    );
    assert!(matches!(plan.upper, Some(Revision::Time(_))));
    let (Some(Revision::Time(h)), Some(Revision::Time(b))) = (&plan.upper, &plan.fresh) else {
        panic!("ожидались временные границы");
    };
    assert_eq!((*h - *b).num_seconds(), 2, "B = H − 2 секунды");
    assert!(bnd.complete);
    assert_eq!(s.rows()[1].fields["payload"], serde_json::json!({"x": 2}));

    // Следующий опрос от сохранённой B читает только свежую часть.
    let prev = at(plan.fresh.clone().unwrap(), plan.upper.clone().unwrap());
    let (_, _, s2) = poll(&j, Some(&prev))?;
    let ids2: Vec<String> = s2.rows().iter().map(|r| r.id.to_string()).collect();
    assert_eq!(ids2, vec!["b"]);

    // `upper = "max"` на том же источнике берёт максимум, включая будущее время.
    let j2 = job(pg_table("t_events"), inc(Overlap::Zero), 1000);
    let (_, _, s3) = poll(&j2, None)?;
    assert_eq!(s3.rows().len(), 3);

    // Шкалы не смешиваются.
    let err = poll(&j2, Some(&num(1, 2))).unwrap_err().to_string();
    assert!(err.contains("шкал"), "неожиданно: {err}");
    Ok(())
}

/// Смена схемы и ошибки входа. Каждая ошибка относится к конкретному входу.
fn scenario_errors(c: &mut Client) -> Result<()> {
    c.batch_execute(
        "CREATE TABLE e_orders (id bigint NOT NULL, revision bigint NOT NULL, amount numeric(8,2));
         INSERT INTO e_orders VALUES (1, 1, 1.00);",
    )?;
    let j = job(pg_table("e_orders"), inc(Overlap::Zero), 1000);
    assert_eq!(poll(&j, None)?.2.pairs(), vec![(1, 1)]);

    // Новая колонка: поле видно, молчаливой потери нет.
    c.batch_execute("ALTER TABLE e_orders ADD COLUMN discount numeric(8,2) DEFAULT 0")?;
    let (_, _, s) = poll(&j, None)?;
    assert_eq!(s.pages[0][0].fields["discount"].to_string(), "0.00");

    // Исчезла обязательная колонка — вход останавливается с понятной ошибкой.
    c.batch_execute("ALTER TABLE e_orders RENAME COLUMN revision TO rev")?;
    let err = poll(&j, None).unwrap_err().to_string();
    assert!(
        err.contains("revision") && err.contains("e_orders"),
        "неожиданно: {err}"
    );
    c.batch_execute("ALTER TABLE e_orders RENAME COLUMN rev TO revision")?;

    // Точный регистр имён.
    c.batch_execute(
        "CREATE TABLE e_case (\"ID\" bigint NOT NULL, revision bigint NOT NULL);
         INSERT INTO e_case VALUES (1, 1);",
    )?;
    let err = poll(&job(pg_table("e_case"), inc(Overlap::Zero), 1000), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("`id`"), "неожиданно: {err}");

    // Двойник `id` из JOIN со звёздочками.
    let dup = "SELECT a.*, b.* FROM e_orders a JOIN e_orders b ON b.id = a.id";
    let err = poll(&job(pg_query(dup), inc(Overlap::Zero), 1000), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("встречается"), "неожиданно: {err}");

    // NULL в ключе.
    c.batch_execute(
        "CREATE TABLE e_null (id bigint, revision bigint);
         INSERT INTO e_null VALUES (1, NULL);",
    )?;
    let err = poll(&job(pg_table("e_null"), inc(Overlap::Zero), 1000), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("revision"), "неожиданно: {err}");

    // Пустой текстовый ключ.
    c.batch_execute(
        "CREATE TABLE e_empty_id (id text NOT NULL, revision bigint NOT NULL);
         INSERT INTO e_empty_id VALUES ('  ', 1);",
    )?;
    let err = poll(&job(pg_table("e_empty_id"), inc(Overlap::Zero), 1000), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("пустой `id`"), "неожиданно: {err}");

    // Непригодная шкала ревизии.
    c.batch_execute("CREATE TABLE e_scale (id bigint NOT NULL, revision text NOT NULL)")?;
    let err = poll(&job(pg_table("e_scale"), inc(Overlap::Zero), 1000), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("revision"), "неожиданно: {err}");

    // `upper = "now"` с числовым курсором.
    let now_mode = Mode::Incremental {
        overlap: Overlap::Zero,
        upper: Upper::Now,
    };
    let err = poll(&job(pg_table("e_orders"), now_mode, 1000), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("now"), "неожиданно: {err}");

    // Неподдерживаемый тип колонки нагрузки останавливает вход с именем типа.
    c.batch_execute(
        "CREATE TABLE e_type (id bigint NOT NULL, revision bigint NOT NULL, p point);
         INSERT INTO e_type VALUES (1, 1, '(1,2)');",
    )?;
    let err = poll(&job(pg_table("e_type"), inc(Overlap::Zero), 1000), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("point"), "неожиданно: {err}");

    // Имена и запросы проверяются до подключения.
    for (spec, part) in [
        (pg_table(""), "пустое имя"),
        (pg_table("a.b.c"), "схема"),
        (pg_table("orders; drop table e_orders"), "недопустимое имя"),
        (pg_query("   "), "пустой SQL"),
        (pg_query("DELETE FROM e_orders"), "SELECT"),
        (pg_query("SELECT 1; SELECT 2"), "один оператор"),
    ] {
        // `Box<dyn Source>` не реализует Debug: берём ошибку через `err()`.
        let err = source::open(&job(spec, inc(Overlap::Zero), 1000))
            .err()
            .expect("спецификация должна быть отклонена")
            .to_string();
        assert!(err.contains(part), "ожидалось `{part}`, получено: {err}");
    }
    assert!(c.query_one("SELECT count(*) FROM e_orders", &[]).is_ok());

    // Несуществующая таблица и неизвестное подключение.
    let err = poll(&job(pg_table("e_absent"), inc(Overlap::Zero), 1000), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("e_absent"), "неожиданно: {err}");
    let absent = Job {
        source: SourceSpec::PgTable {
            conn: "absent".into(),
            table: "e_orders".into(),
        },
        ..job(pg_table("e_orders"), inc(Overlap::Zero), 1000)
    };
    let err = source::open(&absent)
        .err()
        .expect("неизвестное подключение должно быть отклонено")
        .to_string();
    assert!(err.contains("TYPEQL_SYNC_ABSENT"), "неожиданно: {err}");

    // Нулевой размер страницы чтения.
    let err = source::open(&job(pg_table("e_orders"), inc(Overlap::Zero), 0))
        .err()
        .expect("нулевой размер чтения должен быть отклонён")
        .to_string();
    assert!(err.contains("read"), "неожиданно: {err}");
    Ok(())
}

/// Срез опроса неизменен: записи, появившиеся во время чтения, в него не попадают.
fn scenario_snapshot(c: &mut Client) -> Result<()> {
    c.batch_execute(
        "CREATE TABLE s_orders (id bigint NOT NULL, revision bigint NOT NULL);
         INSERT INTO s_orders SELECT g, g FROM generate_series(1, 10) g;",
    )?;
    let j = job(pg_table("s_orders"), Mode::Full, 3);

    struct Writer<'a> {
        inner: Collect,
        client: &'a mut Client,
    }
    impl PageSink for Writer<'_> {
        fn page(&mut self, rows: Vec<Record>) -> Result<Flow> {
            // Пишем в источник прямо во время чтения окна.
            self.client
                .batch_execute("INSERT INTO s_orders VALUES (99, 99)")?;
            self.inner.page(rows)
        }
    }

    let mut src = source::open(&j)?;
    let plan = src.plan(None)?;
    assert_eq!(rev(&plan.upper), "10");
    let mut w = Writer {
        inner: Collect::new(),
        client: c,
    };
    let bounds = src.read(&plan, &mut w)?;
    assert!(bounds.complete);
    assert_eq!(w.inner.sizes(), vec![3, 3, 3, 1]);
    assert_eq!(
        w.inner.rows().len(),
        10,
        "новые строки в закреплённый срез не попали"
    );
    drop(src);

    // Следующий опрос видит добавленное.
    let (plan, _, s) = poll(&j, None)?;
    assert_eq!(rev(&plan.upper), "99");
    assert_eq!(s.rows().len(), 14);
    Ok(())
}

/// Нагрузка известной пары не разбирается: непригодное значение или тип не
/// должны останавливать вход до дедупликации.
fn scenario_lazy(_c: &mut Client) -> Result<()> {
    // Принятая пара (7, 10) с массивом и NaN в полезных колонках.
    let sql = "SELECT 7::bigint AS id, 10::bigint AS revision, ARRAY[1] AS extra,
                      'NaN'::float8 AS amount";
    let j = job(pg_query(sql), inc(Overlap::Zero), 1000);
    let (_, bnd, s) = poll_with(&j, None, Collect::knowing(&[(7, 10)]))?;
    assert!(bnd.complete);
    assert_eq!(
        s.pairs(),
        vec![(7, 10)],
        "повтор передан движку для счётчиков"
    );
    assert!(
        s.rows()[0].fields.is_empty(),
        "нагрузка повтора не разбиралась"
    );

    // Та же строка новой парой — явная ошибка входа.
    let err = poll(&j, None).unwrap_err().to_string();
    assert!(err.contains("extra"), "неожиданно: {err}");

    // Неоднозначные имена: повтор проходит, новая пара отклоняется.
    let dup = "SELECT 1::bigint AS id, 10::bigint AS revision, 2 AS amount, 3 AS amount";
    let jd = job(pg_query(dup), inc(Overlap::Zero), 1000);
    let (_, _, s) = poll_with(&jd, None, Collect::knowing(&[(1, 10)]))?;
    assert_eq!(s.rows().len(), 1);
    assert!(s.rows()[0].fields.is_empty());
    let err = poll(&jd, None).unwrap_err().to_string();
    assert!(err.contains("неоднозначные"), "неожиданно: {err}");

    // Повтор пары внутри одного блока разбирается ровно один раз.
    let twice = "SELECT * FROM (VALUES (1::bigint, 10::bigint, 'a'::text),
                                       (1::bigint, 10::bigint, 'b'::text)) v(id, revision, note)";
    let (_, _, s) = poll(&job(pg_query(twice), inc(Overlap::Zero), 1000), None)?;
    assert_eq!(
        s.pairs(),
        vec![(1, 10), (1, 10)],
        "обе строки переданы движку"
    );
    assert_eq!(
        s.rows().iter().filter(|r| r.fields.is_empty()).count(),
        1,
        "вторая встреча пары в блоке не разбирается"
    );
    Ok(())
}

/// Значения ключей и шкалы границ.
fn scenario_keys(c: &mut Client) -> Result<()> {
    // NULL в revision не должен тихо выпасть из окна через `WHERE revision <= H`.
    let nulls = "SELECT * FROM (VALUES (1::bigint, 10::bigint), (2, NULL)) v(id, revision)";
    let err = poll(&job(pg_query(nulls), inc(Overlap::Zero), 1000), None)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("NULL") && err.contains("revision"),
        "неожиданно: {err}"
    );
    let null_id = "SELECT * FROM (VALUES (NULL::bigint, 10::bigint)) v(id, revision)";
    let err = poll(&job(pg_query(null_id), inc(Overlap::Zero), 1000), None)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("NULL") && err.contains("`id`"),
        "неожиданно: {err}"
    );

    // numeric в ключе допустим только с нулевым масштабом значения.
    c.batch_execute(
        "CREATE TABLE k_num (id bigint NOT NULL, revision numeric(10,2) NOT NULL);
         INSERT INTO k_num VALUES (1, 10.00), (2, 20.00);",
    )?;
    let jn = job(pg_table("k_num"), inc(Overlap::Num(5)), 1000);
    let (plan, _, s) = poll(&jn, None)?;
    assert_eq!(rev(&plan.upper), "20");
    assert_eq!(rev(&plan.fresh), "15");
    assert_eq!(
        s.pairs(),
        vec![(1, 10), (2, 20)],
        "numeric scale 0 читается как целое"
    );
    c.batch_execute("INSERT INTO k_num VALUES (3, 30.50)")?;
    let err = poll(&jn, None).unwrap_err().to_string();
    assert!(err.contains("scale 0"), "неожиданно: {err}");

    // Числовая граница не обязана помещаться в тип колонки.
    c.batch_execute(
        "CREATE TABLE k_small (id bigint NOT NULL, revision smallint NOT NULL);
         INSERT INTO k_small VALUES (1, 1);",
    )?;
    let js = job(pg_table("k_small"), inc(Overlap::Num(40000)), 1000);
    let (plan, _, s) = poll(&js, None)?;
    assert_eq!(rev(&plan.upper), "1");
    assert_eq!(
        rev(&plan.fresh),
        "-39999",
        "B = H − overlap выходит за smallint"
    );
    assert_eq!(s.pairs(), vec![(1, 1)]);
    let (_, _, s) = poll(&js, Some(&num(-39999, 1)))?;
    assert_eq!(
        s.pairs(),
        vec![(1, 1)],
        "нижняя граница за диапазоном smallint работает"
    );
    Ok(())
}

/// Единая политика UTC для `timestamp` без зоны и точное чтение `time`.
fn scenario_utc(c: &mut Client) -> Result<()> {
    c.batch_execute(
        "CREATE TABLE u_events (id bigint NOT NULL, revision timestamp NOT NULL, t time);
         INSERT INTO u_events VALUES
             (1, now() AT TIME ZONE 'UTC' - interval '1 hour', '24:00:00'),
             (2, now() AT TIME ZONE 'UTC' + interval '3 hours', '13:45:06.5');",
    )?;
    // Зона сессии кластера не UTC: при `localtimestamp` вторая строка попала бы в окно.
    let tz: String = c.query_one("SHOW TimeZone", &[])?.get(0);
    assert_ne!(
        tz.to_uppercase(),
        "UTC",
        "сценарий требует зоны сессии не UTC"
    );

    let j = job(
        pg_table("u_events"),
        Mode::Incremental {
            overlap: Overlap::Zero,
            upper: Upper::Now,
        },
        1000,
    );
    let (plan, _, s) = poll(&j, None)?;
    let Some(Revision::Time(h)) = &plan.upper else {
        panic!("ожидалась временная граница");
    };
    let drift = (chrono::Utc::now() - *h).num_seconds().abs();
    assert!(
        drift < 120,
        "H должен быть временем UTC, расхождение {drift} с"
    );
    let ids: Vec<String> = s.rows().iter().map(|r| r.id.to_string()).collect();
    assert_eq!(
        ids,
        vec!["1"],
        "строка на 3 часа вперёд выше H и не читается"
    );

    // `time` читается точно: 24:00:00 не превращается в 00:00:00.
    let all = job(pg_table("u_events"), Mode::Full, 1000);
    let (_, _, s) = poll(&all, None)?;
    let times: Vec<String> = s
        .rows()
        .iter()
        .map(|r| r.fields["t"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(times, vec!["24:00:00", "13:45:06.5"]);
    Ok(())
}

// ---------------------------------------------------------------------------
// Точка входа
// ---------------------------------------------------------------------------

#[test]
fn postgres_connector() -> Result<()> {
    let Some(cluster) = Cluster::start()? else {
        eprintln!("ПРОПУСК: не найдены initdb и pg_ctl, тест PostgreSQL не запускался");
        return Ok(());
    };
    // Тест однопоточный: переменная окружения задаётся один раз до работы коннектора.
    unsafe { std::env::set_var("TYPEQL_SYNC_SHOP", cluster.dsn()) };
    unsafe { std::env::remove_var("TYPEQL_SYNC_ABSENT") };

    let mut c = cluster.client()?;
    type Scenario = (&'static str, fn(&mut Client) -> Result<()>);
    let scenarios: Vec<Scenario> = vec![
        ("полное чтение", scenario_full),
        ("границы опроса", scenario_bounds),
        ("поздние события и группы", scenario_late_and_groups),
        ("запрос с JOIN и WHERE", scenario_query),
        ("временной курсор", scenario_time),
        ("схема и ошибки", scenario_errors),
        ("неизменный срез", scenario_snapshot),
        ("ленивый разбор нагрузки", scenario_lazy),
        ("ключи и шкалы границ", scenario_keys),
        ("UTC и точное время", scenario_utc),
    ];
    for (name, f) in scenarios {
        f(&mut c).map_err(|e| anyhow::anyhow!("сценарий «{name}»: {e}"))?;
        eprintln!("ok: {name}");
    }
    drop(c);
    Ok(())
}
