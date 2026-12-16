//! Чтение декларативной конфигурации на Lua в [`crate::model::Config`].
//!
//! Конфиг описывает только задания: имена подключений, выборку, режим чтения,
//! размеры блоков и политику версий. Секретов в нём нет — DSN и
//! `bootstrap.servers` берутся из окружения (`model::conn_value`).
//!
//! Среда Lua урезана: доступны только `string`, `table`, `math` и базовые
//! функции. Библиотек `io`, `os`, `package` и `debug` нет, `load`, `dofile`,
//! `loadfile`, `require` и `print` удалены. Конфиг не может читать файлы,
//! ходить в сеть, запускать процессы или получать переменные окружения.
//!
//! Неизвестные ключи и несовместимые сочетания параметров — ошибка. Умолчания
//! применяются только там, где они объявлены в README §1.

use crate::model::{
    Batch, Config, InputOptions, Job, MatchMode, Mode, Overlap, SourceSpec, Target, UnknownMode,
    Upper, VersionOpts,
};
use anyhow::{Context, Result, anyhow, bail};
use mlua::{Lua, LuaOptions, StdLib, Table, Value};
use std::path::{Path, PathBuf};

/// Пролог DSL. Единственный код Lua, который загружается не из конфига.
const PRELUDE: &str = include_str!("config.lua");

/// Базовые функции, которые не нужны декларативному конфигу.
const BANNED: &[&str] = &[
    "load",
    "loadstring",
    "dofile",
    "loadfile",
    "require",
    "collectgarbage",
    "print",
];

/// Прочитать конфигурацию из файла. Задания отсортированы по адресу входа.
///
/// Относительные пути JSONL разрешаются от каталога самого Lua-файла, чтобы
/// запуск не зависел от текущего каталога процесса.
pub fn load(path: &Path) -> Result<Config> {
    let src = std::fs::read_to_string(path)
        .with_context(|| format!("конфигурация {}: чтение файла", path.display()))?;
    let mut config = from_source(&src, &path.display().to_string())?;
    let base = path.parent().unwrap_or(Path::new(""));
    if !base.as_os_str().is_empty() {
        for job in &mut config.jobs {
            if let SourceSpec::Json { path } = &mut job.source
                && path.is_relative()
            {
                *path = base.join(&*path);
            }
        }
    }
    Ok(config)
}

/// Разобрать конфигурацию из текста. `name` попадает в сообщения об ошибках.
/// Пути источников остаются такими, как их написал пользователь.
pub fn from_source(src: &str, name: &str) -> Result<Config> {
    let lua = sandbox().with_context(|| format!("конфигурация {name}: среда Lua"))?;
    let value: Value = lua
        .load(src)
        .set_name(name.to_string())
        .eval()
        .map_err(lua_error)
        .with_context(|| format!("конфигурация {name}"))?;
    let Value::Table(table) = value else {
        bail!(
            "конфигурация {name}: ожидалась таблица заданий, \
             например `return {{ [\"raw.ORDERS\"] = sync.json(\"orders.jsonl\"):full() }}`"
        );
    };
    to_config(&table, src).with_context(|| format!("конфигурация {name}"))
}

/// Lua без доступа к ОС: только `string`, `table`, `math` и базовые функции.
/// Та же среда нужна источнику-коннектору: он выполняет сохранённый текст
/// конфигурации заново и берёт функцию своего входа.
pub(crate) fn sandbox() -> Result<Lua> {
    let lua = Lua::new_with(
        StdLib::STRING | StdLib::TABLE | StdLib::MATH,
        LuaOptions::default(),
    )
    .lua()?;
    let globals = lua.globals();
    for name in BANNED {
        globals.raw_set(*name, Value::Nil).lua()?;
    }
    let sync: Table = lua.load(PRELUDE).set_name("sync").eval().lua()?;
    globals.raw_set("sync", sync).lua()?;
    Ok(lua)
}

/// Трассировка mlua не нужна в сообщении пользователю: оставляем первую часть.
fn clean(msg: &str) -> String {
    msg.split("stack traceback:")
        .next()
        .unwrap_or(msg)
        .trim()
        .to_string()
}

/// `mlua::Error` не `Send + Sync`, поэтому его нельзя отдать `anyhow` как есть
/// (E0277). Переносим всю цепочку причин текстом, чтобы не потерять исходное
/// сообщение Lua.
fn lua_error(e: mlua::Error) -> anyhow::Error {
    let mut msg = clean(&e.to_string());
    let mut cause: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(&e);
    while let Some(c) = cause {
        let text = clean(&c.to_string());
        if !text.is_empty() && !msg.contains(&text) {
            msg = format!("{msg}: {text}");
        }
        cause = c.source();
    }
    anyhow!(msg)
}

trait LuaCtx<T> {
    fn lua(self) -> Result<T>;
}

impl<T> LuaCtx<T> for mlua::Result<T> {
    fn lua(self) -> Result<T> {
        self.map_err(lua_error)
    }
}

fn to_config(table: &Table, src: &str) -> Result<Config> {
    let mut jobs: Vec<Job> = Vec::new();
    for pair in table.clone().pairs::<Value, Value>() {
        let (key, value) = pair.lua()?;
        let entry = match &key {
            Value::String(s) => s.to_str().lua()?.to_string(),
            other => bail!(
                "ключ таблицы заданий — адрес входа TypeQL строкой, получено {}",
                other.type_name()
            ),
        };
        if entry.trim().is_empty() || entry.trim() != entry {
            bail!("адрес входа {entry:?}: пустое имя или лишние пробелы");
        }
        let Value::Table(spec) = value else {
            bail!(
                "вход `{entry}`: ожидалась цепочка источника, \
                 например sync.postgres(\"shop\"):table(\"orders\"):full()"
            );
        };
        let job = job_from(&entry, &spec, src).with_context(|| format!("вход `{entry}`"))?;
        jobs.push(job);
    }
    if jobs.is_empty() {
        bail!("не объявлено ни одного входа");
    }
    jobs.sort_by(|a, b| a.entry.cmp(&b.entry));
    Ok(Config { jobs })
}

fn job_from(entry: &str, spec: &Table, src: &str) -> Result<Job> {
    if spec.raw_get::<Option<String>>("kind").lua()?.as_deref() != Some("job") {
        bail!(
            "значение не является заданием; постройте его через sync.postgres(...), \
             sync.kafka(...), sync.mongo(...), sync.connector(...) или sync.json(...)"
        );
    }
    let source = source_from(spec, src)?;
    let mode = mode_from(spec, &source)?;
    let input = input_from(spec)?;
    // Сочетания поля чтения, режима ревизии, источника и режима опроса
    // проверяет модель: пролог Lua не единственная линия защиты.
    input.validate(&source, &mode)?;
    let batch = batch_from(spec)?;
    let versions = versions_from(spec)?;
    let target = target_from(spec)?;
    Ok(Job {
        entry: entry.to_string(),
        source,
        mode,
        input,
        batch,
        versions,
        target,
    })
}

fn source_from(spec: &Table, src: &str) -> Result<SourceSpec> {
    let kind: String = spec.raw_get("source").lua()?;
    Ok(match kind.as_str() {
        "json" => SourceSpec::Json {
            path: PathBuf::from(spec.raw_get::<String>("path").lua()?),
        },
        "postgres" => {
            let conn: String = spec.raw_get("connection").lua()?;
            match spec.raw_get::<Option<String>>("table").lua()? {
                Some(table) => SourceSpec::PgTable { conn, table },
                None => SourceSpec::PgQuery {
                    conn,
                    sql: spec.raw_get::<String>("query").lua()?,
                },
            }
        }
        "kafka" => SourceSpec::Kafka {
            conn: spec.raw_get("connection").lua()?,
            topic: spec.raw_get("topic").lua()?,
            // Служебные ключи `_batch`, `_versions`, `_initial_snapshot`:
            // одноимённые поля перекрыли бы методы цепочки в Lua.
            initial_snapshot: spec
                .raw_get::<Option<bool>>("_initial_snapshot")
                .lua()?
                .unwrap_or(false),
        },
        "mongo" => SourceSpec::Mongo {
            conn: spec.raw_get("connection").lua()?,
            database: spec.raw_get("database").lua()?,
            collection: spec.raw_get("collection").lua()?,
        },
        // Функцию читателя не вызываем: сохраняем весь текст конфигурации,
        // источник выполнит его заново в такой же песочнице.
        "connector" => {
            if !matches!(
                spec.raw_get::<Value>("_callback").lua()?,
                Value::Function(_)
            ) {
                bail!(
                    "коннектор без функции чтения: нужен sync.connector(\"имя\", function(api) ... end)"
                );
            }
            SourceSpec::Connector {
                conn: spec.raw_get("connection").lua()?,
                script: src.to_string(),
            }
        }
        other => bail!("неизвестный источник `{other}`"),
    })
}

fn target_from(spec: &Table) -> Result<Target> {
    let Some(t) = spec.raw_get::<Option<Table>>("_to").lua()? else {
        return Ok(Target::Local);
    };
    let conn: String = t.raw_get("connection").lua()?;
    let table: String = t.raw_get("table").lua()?;
    Ok(match t.raw_get::<String>("target").lua()?.as_str() {
        "snowflake" => Target::Snowflake { conn, table },
        "clickhouse" => Target::ClickHouse { conn, table },
        other => bail!("неизвестное назначение записи `{other}`"),
    })
}

fn mode_from(spec: &Table, source: &SourceSpec) -> Result<Mode> {
    let kafka = matches!(source, SourceSpec::Kafka { .. });
    let connector = matches!(source, SourceSpec::Connector { .. });
    let mode = match spec.raw_get::<Option<String>>("mode").lua()?.as_deref() {
        // У журнала диапазон задают смещения партиций, режим чтения необязателен.
        None if kafka => Mode::default(),
        // Произвольный API читается только полностью.
        None if connector => Mode::Full,
        None => bail!("не указан режим чтения: добавьте :full() или :incremental{{ ... }}"),
        Some("full") => Mode::Full,
        Some("incremental") => {
            let overlap = overlap_from(&spec.raw_get::<Table>("overlap").lua()?)?;
            let upper = match spec.raw_get::<String>("upper").lua()?.as_str() {
                "now" => Upper::Now,
                _ => Upper::Max,
            };
            Mode::Incremental { overlap, upper }
        }
        Some(other) => bail!("неизвестный режим чтения `{other}`"),
    };
    // Для Kafka параметры курсора `revision` неприменимы — молча их не теряем.
    if kafka {
        match mode {
            Mode::Full => bail!(
                "Kafka: :full() неприменим, полный снимок подтверждается \
                 через :initial_snapshot(), а диапазон задают смещения партиций"
            ),
            Mode::Incremental {
                upper: Upper::Now, ..
            } => bail!(
                "Kafka: upper = \"now\" неприменим, верхнюю границу опроса \
                 задают смещения партиций"
            ),
            _ => {}
        }
    }
    if connector && mode != Mode::Full {
        bail!(
            "коннектор: доступен только полный режим, \
             уберите :incremental{{ ... }} или оставьте :full()"
        );
    }
    Ok(mode)
}

/// Параметры входа: поле чтения `by` и режим генерации ревизии.
/// Умолчания — чтение по `revision` и готовая ревизия поставщика.
fn input_from(spec: &Table) -> Result<InputOptions> {
    Ok(InputOptions {
        by: spec.raw_get::<Option<String>>("by").lua()?,
        batch_revision: spec
            .raw_get::<Option<bool>>("batch_revision")
            .lua()?
            .unwrap_or(false),
    })
}

fn overlap_from(t: &Table) -> Result<Overlap> {
    let unit: String = t.raw_get("unit").lua()?;
    let value: i64 = t.raw_get("value").lua()?;
    Ok(match unit.as_str() {
        // Ноль в любой записи означает «вся граничная группа» и совместим
        // с обеими шкалами курсора.
        "number" if value == 0 => Overlap::Zero,
        "number" => Overlap::Num(value),
        "seconds" if value == 0 => Overlap::Zero,
        "seconds" => Overlap::Nanos(value as i128 * 1_000_000_000),
        "rows" => Overlap::Rows(value as u64),
        other => bail!("неизвестная единица перекрытия `{other}`"),
    })
}

fn batch_from(spec: &Table) -> Result<Batch> {
    let mut batch = Batch::default();
    if let Some(t) = spec.raw_get::<Option<Table>>("_batch").lua()? {
        if let Some(read) = t.raw_get::<Option<usize>>("read").lua()? {
            batch.read = read;
        }
        let write = t.raw_get::<Option<usize>>("write").lua()?;
        if let Some(write) = write {
            batch.write = write;
        }
        if let Some(bytes) = t.raw_get::<Option<usize>>("bytes").lua()? {
            batch.bytes = Some(bytes);
            // Явного строкового предела нет: блок режет только размер.
            if write.is_none() {
                batch.write = usize::MAX;
            }
        }
    }
    Ok(batch)
}

fn versions_from(spec: &Table) -> Result<VersionOpts> {
    let mut opts = VersionOpts::default();
    if let Some(t) = spec.raw_get::<Option<Table>>("_versions").lua()? {
        if let Some(m) = t.raw_get::<Option<String>>("match").lua()? {
            opts.match_mode = if m == "strict" {
                MatchMode::Strict
            } else {
                MatchMode::Latest
            };
        }
        if let Some(u) = t.raw_get::<Option<String>>("unknown").lua()? {
            opts.unknown = if u == "stop" {
                UnknownMode::Stop
            } else {
                UnknownMode::Create
            };
        }
    }
    Ok(opts)
}

// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(src: &str) -> Config {
        from_source(src, "test.lua").expect("конфигурация должна быть принята")
    }

    fn err(src: &str) -> String {
        match from_source(src, "test.lua") {
            Ok(c) => panic!("ожидалась ошибка, получено {} заданий", c.jobs.len()),
            Err(e) => format!("{e:#}"),
        }
    }

    /// Текст ошибки содержит подсказку: иначе диагностика бесполезна.
    fn err_has(src: &str, needle: &str) {
        let msg = err(src);
        assert!(msg.contains(needle), "в сообщении нет {needle:?}: {msg}");
    }

    const FULL: &str = r#"
        local pg = sync.postgres("shop")
        return {
            ["raw.ORDERS"] = pg:table("orders")
                :incremental{ overlap = sync.seconds(2) }
                :batch{ read = 1000, write = 100000 },
            ["raw.READY"] = pg:query[[
                SELECT o.id, o.revision, o.amount FROM orders o WHERE o.ready
            ]]:incremental(),
            ["raw.COUNTRIES"] = pg:table("countries"):full(),
            ["raw.EVENTS"] = sync.kafka("events"):topic("orders")
                :initial_snapshot()
                :incremental{}
                :versions{ match = "strict", unknown = "stop" },
            ["raw.LOCAL"] = sync.json("orders.jsonl"):full(),
        }
    "#;

    #[test]
    fn разбирает_пример_и_сортирует_входы() {
        let c = ok(FULL);
        let entries: Vec<&str> = c.jobs.iter().map(|j| j.entry.as_str()).collect();
        assert_eq!(
            entries,
            [
                "raw.COUNTRIES",
                "raw.EVENTS",
                "raw.LOCAL",
                "raw.ORDERS",
                "raw.READY"
            ]
        );

        let orders = c.job("raw.ORDERS").unwrap();
        assert_eq!(
            orders.source,
            SourceSpec::PgTable {
                conn: "shop".into(),
                table: "orders".into()
            }
        );
        assert_eq!(
            orders.mode,
            Mode::Incremental {
                overlap: Overlap::Nanos(2_000_000_000),
                upper: Upper::Max
            }
        );
        assert_eq!(
            orders.batch,
            Batch {
                read: 1000,
                write: 100_000,
                bytes: None
            }
        );
        // политика версий по умолчанию
        assert_eq!(orders.versions, VersionOpts::default());
        // умолчания входа: читаем по `revision`, ревизию даёт поставщик
        assert_eq!(orders.input.by, None);
        assert!(!orders.input.batch_revision);

        let ready = c.job("raw.READY").unwrap();
        match &ready.source {
            SourceSpec::PgQuery { conn, sql } => {
                assert_eq!(conn, "shop");
                assert!(sql.contains("FROM orders o"), "{sql}");
            }
            other => panic!("ожидался запрос, получено {other:?}"),
        }
        // :incremental() == :incremental{ overlap = 0 }
        assert_eq!(
            ready.mode,
            Mode::Incremental {
                overlap: Overlap::Zero,
                upper: Upper::Max
            }
        );

        assert_eq!(c.job("raw.COUNTRIES").unwrap().mode, Mode::Full);
        assert_eq!(
            c.job("raw.LOCAL").unwrap().source,
            SourceSpec::Json {
                path: PathBuf::from("orders.jsonl")
            }
        );

        let events = c.job("raw.EVENTS").unwrap();
        assert_eq!(
            events.source,
            SourceSpec::Kafka {
                conn: "events".into(),
                topic: "orders".into(),
                initial_snapshot: true
            }
        );
        assert_eq!(
            events.versions,
            VersionOpts {
                match_mode: MatchMode::Strict,
                unknown: UnknownMode::Stop
            }
        );
        // умолчания размеров блоков не зависят от источника
        assert_eq!(events.batch, Batch::default());
    }

    #[test]
    fn единицы_перекрытия_и_верхняя_граница() {
        let c = ok(r#"
            local pg = sync.postgres("shop")
            return {
                ["a"] = pg:table("t"):incremental{ overlap = 100 },
                ["b"] = pg:table("t"):incremental{ overlap = sync.rows(100) },
                ["c"] = pg:table("t"):incremental{ overlap = sync.seconds(2), upper = "now" },
                ["d"] = pg:table("t"):incremental{ overlap = sync.rows(0) },
                ["e"] = pg:table("t"):incremental{ overlap = 0 },
                ["f"] = pg:table("t"):incremental{ overlap = sync.seconds(0) },
            }
        "#);
        let mode = |e: &str| c.job(e).unwrap().mode;
        assert_eq!(
            mode("a"),
            Mode::Incremental {
                overlap: Overlap::Num(100),
                upper: Upper::Max
            }
        );
        assert_eq!(
            mode("b"),
            Mode::Incremental {
                overlap: Overlap::Rows(100),
                upper: Upper::Max
            }
        );
        assert_eq!(
            mode("c"),
            Mode::Incremental {
                overlap: Overlap::Nanos(2_000_000_000),
                upper: Upper::Now
            }
        );
        // rows(0) = «вся группа последней revision», это не Zero другой шкалы
        assert_eq!(
            mode("d"),
            Mode::Incremental {
                overlap: Overlap::Rows(0),
                upper: Upper::Max
            }
        );
        // ноль совместим с любой шкалой курсора
        for e in ["e", "f"] {
            assert_eq!(
                mode(e),
                Mode::Incremental {
                    overlap: Overlap::Zero,
                    upper: Upper::Max
                }
            );
        }
    }

    // --- поле чтения `by` и режим ревизии ----------------------------------

    #[test]
    fn поле_чтения_by_разбирается_для_postgres_и_jsonl() {
        let c = ok(r#"
            local pg = sync.postgres("shop")
            return {
                ["a"] = pg:query[[
                    SELECT order_id AS id, change_no AS revision, amount FROM orders
                ]]:incremental{ by = "id", overlap = 10000 },
                ["b"] = pg:table("orders"):incremental{ by = "id", overlap = sync.hours(1) },
                ["c"] = pg:table("orders"):incremental{ by = "revision" },
                ["d"] = pg:table("orders"):incremental{ overlap = 5 },
                ["e"] = sync.json("f.jsonl"):incremental{ by = "seq" },
                ["f"] = pg:table("orders"):incremental{
                    by = "updated_at", overlap = sync.seconds(2), upper = "now" },
            }
        "#);
        let input = |e: &str| c.job(e).unwrap().input.clone();

        assert_eq!(input("a").by.as_deref(), Some("id"));
        assert!(!input("a").batch_revision);
        assert_eq!(
            c.job("a").unwrap().mode,
            Mode::Incremental {
                overlap: Overlap::Num(10_000),
                upper: Upper::Max
            }
        );

        assert_eq!(input("b").by.as_deref(), Some("id"));
        // час перекрытия по числовому курсору — та же временная шкала
        assert_eq!(
            c.job("b").unwrap().mode,
            Mode::Incremental {
                overlap: Overlap::Nanos(3_600_000_000_000),
                upper: Upper::Max
            }
        );

        // явное умолчание записывается так же, как любое другое поле
        assert_eq!(input("c").by.as_deref(), Some("revision"));
        // без `by` поле чтения остаётся умолчанием модели
        assert_eq!(input("d").by, None);
        assert_eq!(input("e").by.as_deref(), Some("seq"));

        assert_eq!(input("f").by.as_deref(), Some("updated_at"));
        assert_eq!(
            c.job("f").unwrap().mode,
            Mode::Incremental {
                overlap: Overlap::Nanos(2_000_000_000),
                upper: Upper::Now
            }
        );
    }

    #[test]
    fn режим_ревизии_batch_в_полном_и_инкрементальном_чтении() {
        let c = ok(r#"
            local pg = sync.postgres("shop")
            return {
                ["a"] = pg:query[[ SELECT product_id AS id, price FROM prices ]]
                    :full{ revision = "batch" }
                    :batch{ read = 1000, write = 100000 },
                ["b"] = pg:table("orders")
                    :incremental{ by = "id", overlap = sync.hours(1), revision = "batch" },
                ["c"] = sync.json("f.jsonl"):full{ revision = "batch" },
                ["d"] = sync.json("f.jsonl"):full(),
                ["e"] = pg:table("orders"):incremental{ by = "id" },
            }
        "#);
        let input = |e: &str| c.job(e).unwrap().input.clone();

        assert!(input("a").batch_revision);
        // при полном чтении курсора нет
        assert_eq!(input("a").by, None);
        assert_eq!(c.job("a").unwrap().mode, Mode::Full);
        assert_eq!(
            c.job("a").unwrap().batch,
            Batch {
                read: 1000,
                write: 100_000,
                bytes: None
            }
        );

        assert!(input("b").batch_revision);
        assert_eq!(input("b").by.as_deref(), Some("id"));
        assert_eq!(
            c.job("b").unwrap().mode,
            Mode::Incremental {
                overlap: Overlap::Nanos(3_600_000_000_000),
                upper: Upper::Max
            }
        );

        assert!(input("c").batch_revision);
        // режим генерации включается только явно
        assert!(!input("d").batch_revision);
        assert!(!input("e").batch_revision);
    }

    #[test]
    fn режим_ревизии_проверяется() {
        // единственное допустимое значение
        for src in [
            r#"return { a = sync.json("f.jsonl"):full{ revision = "generated" } }"#,
            r#"return { a = sync.json("f.jsonl"):full{ revision = "updated_at" } }"#,
            r#"return { a = sync.json("f.jsonl"):full{ revision = true } }"#,
            r#"return { a = sync.json("f.jsonl"):full{ revision = 1 } }"#,
            r#"return { a = sync.postgres("s"):table("t")
                 :incremental{ by = "id", revision = "auto" } }"#,
        ] {
            err_has(src, r#"допустимо только "batch""#);
        }

        // инкремент с генерацией требует явного поля чтения из входных данных
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ revision = "batch" } }"#,
            "требует явный by",
        );
        err_has(
            r#"return { a = sync.postgres("s"):table("t")
                 :incremental{ overlap = 10, revision = "batch" } }"#,
            "требует явный by",
        );
        // колонки revision в таком источнике нет, читать по ней нельзя
        err_has(
            r#"return { a = sync.postgres("s"):table("t")
                 :incremental{ by = "revision", revision = "batch" } }"#,
            r#"by = "revision" несовместим"#,
        );
    }

    #[test]
    fn новые_параметры_только_у_postgres_и_jsonl() {
        // Kafka: диапазон задают смещения партиций
        err_has(
            r#"return { a = sync.kafka("ev"):topic("t"):incremental{ by = "id" } }"#,
            "by поддержан только для PostgreSQL и JSON Lines",
        );
        err_has(
            r#"return { a = sync.kafka("ev"):topic("t")
                 :incremental{ by = "id", revision = "batch" } }"#,
            "поддержан только для PostgreSQL и JSON Lines",
        );
        // MongoDB
        err_has(
            r#"return { a = sync.mongo("m"):collection("db", "c"):incremental{ by = "_id" } }"#,
            "by поддержан только для PostgreSQL и JSON Lines",
        );
        err_has(
            r#"return { a = sync.mongo("m"):collection("db", "c"):full{ revision = "batch" } }"#,
            r#"revision = "batch" поддержан только для PostgreSQL и JSON Lines"#,
        );
        // свой API
        err_has(
            r#"return { a = sync.connector("api", function() end):full{ revision = "batch" } }"#,
            "поддержан только для PostgreSQL и JSON Lines",
        );
        // а у разрешённых источников те же параметры принимаются
        let c = ok(r#"
            return {
                a = sync.mongo("m"):collection("db", "c"):incremental{ overlap = 2 },
                b = sync.kafka("ev"):topic("t"):incremental{ overlap = 2 },
            }
        "#);
        assert_eq!(c.job("a").unwrap().input.by, None);
        assert!(!c.job("b").unwrap().input.batch_revision);
    }

    #[test]
    fn имя_поля_чтения_проверяется() {
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ by = "" } }"#,
            "пустое имя",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ by = "  " } }"#,
            "пустое имя",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ by = 7 } }"#,
            "by = number",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ by = { "id" } } }"#,
            "by = table",
        );
    }

    #[test]
    fn час_перекрытия_целый_и_без_переполнения() {
        let c = ok(r#"
            local pg = sync.postgres("shop")
            return {
                a = pg:table("t"):incremental{ by = "id", overlap = sync.hours(1) },
                b = pg:table("t"):incremental{ by = "id", overlap = sync.hours(24) },
                c = pg:table("t"):incremental{ by = "id", overlap = sync.hours(0) },
            }
        "#);
        let mode = |e: &str| c.job(e).unwrap().mode;
        assert_eq!(
            mode("a"),
            Mode::Incremental {
                overlap: Overlap::Nanos(3_600_000_000_000),
                upper: Upper::Max
            }
        );
        assert_eq!(
            mode("b"),
            Mode::Incremental {
                overlap: Overlap::Nanos(24 * 3_600_000_000_000),
                upper: Upper::Max
            }
        );
        // ноль в часах — тот же включительный ноль любой шкалы
        assert_eq!(
            mode("c"),
            Mode::Incremental {
                overlap: Overlap::Zero,
                upper: Upper::Max
            }
        );

        // Переполнение умножения не даёт тихо отрицательного перекрытия.
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ overlap = sync.hours(1e18) } }"#,
            "sync.hours",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{
                 overlap = sync.hours(math.maxinteger) } }"#,
            "слишком велико",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ overlap = sync.hours(-1) } }"#,
            "sync.hours",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ overlap = sync.hours(1.5) } }"#,
            "sync.hours",
        );
        err_has(r#"return { a = sync.hours("1") }"#, "sync.hours");
    }

    #[test]
    fn частичный_batch_дополняется_умолчаниями() {
        let c = ok(r#"return { a = sync.json("f.jsonl"):full():batch{ read = 7 } }"#);
        assert_eq!(
            c.job("a").unwrap().batch,
            Batch {
                read: 7,
                write: 100_000,
                bytes: None
            }
        );
    }

    #[test]
    fn цепочку_источника_можно_переиспользовать() {
        let c = ok(r#"
            local t = sync.postgres("shop"):table("orders")
            return { a = t:full(), b = t:incremental{ overlap = 5 } }
        "#);
        assert_eq!(c.job("a").unwrap().mode, Mode::Full);
        assert_eq!(
            c.job("b").unwrap().mode,
            Mode::Incremental {
                overlap: Overlap::Num(5),
                upper: Upper::Max
            }
        );
    }

    #[test]
    fn mongo_и_коннектор_разбираются_без_сборочных_признаков() {
        let src = r#"
            return {
                ["raw.M"] = sync.mongo("shop"):collection("db", "orders")
                    :incremental{ overlap = sync.seconds(2) },
                ["raw.A"] = sync.connector("api", function(api)
                    local r = api:get("/orders", { page = 1 })
                    api:emit(r)
                end),
                ["raw.F"] = sync.mongo("shop"):collection("db", "countries"):full(),
            }
        "#;
        let c = ok(src);
        assert_eq!(
            c.job("raw.M").unwrap().source,
            SourceSpec::Mongo {
                conn: "shop".into(),
                database: "db".into(),
                collection: "orders".into()
            }
        );
        assert_eq!(
            c.job("raw.M").unwrap().mode,
            Mode::Incremental {
                overlap: Overlap::Nanos(2_000_000_000),
                upper: Upper::Max
            }
        );
        assert_eq!(c.job("raw.F").unwrap().mode, Mode::Full);

        let a = c.job("raw.A").unwrap();
        // по умолчанию коннектор читается полностью
        assert_eq!(a.mode, Mode::Full);
        match &a.source {
            SourceSpec::Connector { conn, script } => {
                assert_eq!(conn, "api");
                // сохранён весь текст конфигурации
                assert_eq!(script, src);
            }
            other => panic!("ожидался коннектор, получено {other:?}"),
        }
    }

    #[test]
    fn коннектор_только_полный_режим_и_нужна_функция() {
        let c = ok(r#"return { a = sync.connector("api", function(api) end):full() }"#);
        assert_eq!(c.job("a").unwrap().mode, Mode::Full);
        err_has(
            r#"return { a = sync.connector("api", function(api) end):incremental{} }"#,
            "только полный режим",
        );
        err_has(r#"return { a = sync.connector("api") }"#, "нужна функция");
        err_has(
            r#"return { a = sync.connector("api", "GET /orders") }"#,
            "нужна функция",
        );
        err_has(
            r#"return { a = sync.connector("", function() end) }"#,
            "пустое имя",
        );
    }

    #[test]
    fn назначение_записи() {
        let c = ok(r#"
            return {
                a = sync.json("f.jsonl"):full():to(sync.clickhouse("ch", "staging.blocks")),
                b = sync.json("f.jsonl"):full():to(sync.snowflake("sf", "STAGING.BLOCKS")),
                c = sync.json("f.jsonl"):full(),
            }
        "#);
        assert_eq!(
            c.job("a").unwrap().target,
            Target::ClickHouse {
                conn: "ch".into(),
                table: "staging.blocks".into()
            }
        );
        assert_eq!(
            c.job("b").unwrap().target,
            Target::Snowflake {
                conn: "sf".into(),
                table: "STAGING.BLOCKS".into()
            }
        );
        assert_eq!(c.job("c").unwrap().target, Target::Local);
        // прежняя привязка Target::Local не меняется
        assert_eq!(
            c.job("c").unwrap().binding(),
            r#"["json","","f.jsonl","full"]"#
        );
    }

    #[test]
    fn назначение_проверяется() {
        err_has(
            r#"return { a = sync.json("f.jsonl"):full()
                 :to(sync.clickhouse("ch", "t")):to(sync.snowflake("sf", "T")) }"#,
            "to уже задан",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():to("clickhouse") }"#,
            "to: ожидается",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():to(sync.clickhouse("ch", "")) }"#,
            "пустое имя",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():into(sync.clickhouse("ch", "t")) }"#,
            "nil value",
        );
    }

    #[test]
    fn предел_блока_в_байтах() {
        let c = ok(r#"
            return {
                a = sync.json("f.jsonl"):full():batch{ bytes = sync.mib(16) },
                b = sync.json("f.jsonl"):full():batch{ write = 5000, bytes = 1024 },
                c = sync.json("f.jsonl"):full():batch{ read = 10 },
            }
        "#);
        // bytes без write снимает строковый предел
        assert_eq!(
            c.job("a").unwrap().batch,
            Batch {
                read: 1000,
                write: usize::MAX,
                bytes: Some(16 * 1024 * 1024)
            }
        );
        assert_eq!(
            c.job("b").unwrap().batch,
            Batch {
                read: 1000,
                write: 5000,
                bytes: Some(1024)
            }
        );
        assert_eq!(c.job("c").unwrap().batch.bytes, None);
    }

    #[test]
    fn предел_в_байтах_проверяется() {
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():batch{ bytes = 0 } }"#,
            "bytes = 0",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():batch{ bytes = -1 } }"#,
            "bytes = -1",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():batch{ bytes = 1.5 } }"#,
            "bytes = 1.5",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():batch{ byte = 1024 } }"#,
            "неизвестный параметр byte",
        );
        err_has(r#"return { a = sync.mib(0) }"#, "sync.mib");
        err_has(r#"return { a = sync.mib(1.5) }"#, "sync.mib");
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():batch{ bytes = sync.mib(1e18) } }"#,
            "sync.mib",
        );
    }

    // --- диагностика -------------------------------------------------------

    #[test]
    fn режим_чтения_обязателен() {
        err_has(
            r#"return { ["raw.X"] = sync.json("f.jsonl") }"#,
            "не указан режим чтения",
        );
        err_has(r#"return { ["raw.X"] = sync.json("f.jsonl") }"#, "raw.X");
    }

    #[test]
    fn два_режима_одновременно_запрещены() {
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():incremental() }"#,
            "mode уже задан",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental():full() }"#,
            "mode уже задан",
        );
    }

    #[test]
    fn повторный_batch_и_versions_запрещены() {
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():batch{read=1}:batch{read=2} }"#,
            "batch уже задан",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():versions{match="latest"}
                 :versions{unknown="stop"} }"#,
            "versions уже задан",
        );
    }

    #[test]
    fn неизвестные_ключи_не_игнорируются() {
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ overlap = 1, cursor = "ts" } }"#,
            "неизвестный параметр cursor",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():batch{ read = 1, page = 2 } }"#,
            "неизвестный параметр page",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():versions{ mach = "latest" } }"#,
            "неизвестный параметр mach",
        );
        // ключ по-прежнему не настраивается
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ key = "order_id" } }"#,
            "неизвестный параметр key",
        );
        // имя поля ревизии задаёт сам запрос: `revision` выбирает только режим
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ revision = "updated_at" } }"#,
            r#"допустимо только "batch""#,
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():key("id") }"#,
            "key",
        );
    }

    #[test]
    fn недопустимые_значения_параметров() {
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ overlap = -1 } }"#,
            "overlap = -1",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ overlap = 1.5 } }"#,
            "overlap = 1.5",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ overlap = "2s" } }"#,
            "overlap",
        );
        err_has(r#"return { a = sync.seconds(-2) }"#, "sync.seconds");
        err_has(r#"return { a = sync.rows(1.5) }"#, "sync.rows");
        err_has(
            r#"return { a = sync.json("f.jsonl"):incremental{ upper = "later" } }"#,
            "upper = later",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():batch{ read = 0 } }"#,
            "read = 0",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():batch{ write = -5 } }"#,
            "write = -5",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():versions{ match = "newest" } }"#,
            "match = newest",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full():versions{ unknown = "skip" } }"#,
            "unknown = skip",
        );
    }

    #[test]
    fn перекрытие_только_для_инкремента() {
        // У :full появился единственный параметр `revision`; курсор и перекрытие
        // по-прежнему относятся только к :incremental.
        err_has(
            r#"return { a = sync.json("f.jsonl"):full{ overlap = 2 } }"#,
            "full: неизвестный параметр overlap",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):full{ upper = "now" } }"#,
            "full: неизвестный параметр upper",
        );
        // `by` относится к чтению, у полного чтения курсора нет
        err_has(
            r#"return { a = sync.json("f.jsonl"):full{ by = "id" } }"#,
            "full: неизвестный параметр by",
        );
    }

    #[test]
    fn kafka_не_требует_режима_но_не_терпит_курсора_revision() {
        // Диапазон журнала задают смещения партиций: цепочки хватает самой по себе.
        let c = ok(r#"return { a = sync.kafka("ev"):topic("t"):initial_snapshot() }"#);
        let job = c.job("a").unwrap();
        assert_eq!(
            job.source,
            SourceSpec::Kafka {
                conn: "ev".into(),
                topic: "t".into(),
                initial_snapshot: true
            }
        );
        assert_eq!(job.mode, Mode::default());
        assert_eq!(job.batch, Batch::default());

        // :batch и :versions остаются применимыми
        let c = ok(
            r#"return { a = sync.kafka("ev"):topic("t"):initial_snapshot()
                        :batch{ write = 10 }:versions{ unknown = "stop" } }"#,
        );
        assert_eq!(c.job("a").unwrap().batch.write, 10);

        // Несовместимые параметры курсора не игнорируются
        err_has(
            r#"return { a = sync.kafka("ev"):topic("t"):initial_snapshot():full() }"#,
            ":full() неприменим",
        );
        err_has(
            r#"return { a = sync.kafka("ev"):topic("t"):incremental{ upper = "now" } }"#,
            "upper = \"now\" неприменим",
        );
    }

    #[test]
    fn подтверждение_снимка_только_для_kafka() {
        err_has(
            r#"return { a = sync.postgres("shop"):table("t"):initial_snapshot():full() }"#,
            "только",
        );
        err_has(
            r#"return { a = sync.json("f.jsonl"):initial_snapshot():full() }"#,
            "Kafka",
        );
        // без подтверждения конфиг принимается, вход останавливает коннектор
        let c = ok(r#"return { a = sync.kafka("ev"):topic("t"):incremental() }"#);
        assert_eq!(
            c.job("a").unwrap().source,
            SourceSpec::Kafka {
                conn: "ev".into(),
                topic: "t".into(),
                initial_snapshot: false
            }
        );
    }

    #[test]
    fn неизвестные_источники_и_пустые_имена() {
        err_has(
            r#"return { a = sync.api("frontend"):stream("events"):incremental() }"#,
            "sync.api",
        );
        err_has(r#"return { a = sync.redis("m") }"#, "поддержаны postgres");
        err_has(r#"return { a = sync.mongo("m") }"#, "не является заданием");
        err_has(
            r#"return { a = sync.postgres(""):table("t"):full() }"#,
            "пустое имя",
        );
        err_has(
            r#"return { a = sync.postgres("shop"):table(" "):full() }"#,
            "пустое имя",
        );
        err_has(r#"return { a = sync.json(42):full() }"#, "ожидается строка");
        err_has(
            r#"return { a = sync.postgres("shop").table("t"):full() }"#,
            "подключени",
        );
    }

    #[test]
    fn ключ_таблицы_это_адрес_входа() {
        err_has(
            r#"return { sync.json("f.jsonl"):full() }"#,
            "адрес входа TypeQL строкой",
        );
        err_has(
            r#"return { [""] = sync.json("f.jsonl"):full() }"#,
            "пустое имя",
        );
        err_has(
            r#"return { [" raw.X "] = sync.json("f.jsonl"):full() }"#,
            "лишние пробелы",
        );
    }

    #[test]
    fn значение_входа_должно_быть_заданием() {
        err_has(r#"return { a = 1 }"#, "ожидалась цепочка источника");
        err_has(
            r#"return { a = sync.postgres("shop") }"#,
            "не является заданием",
        );
        err_has(r#"return 42"#, "ожидалась таблица заданий");
        err_has(r#"return {}"#, "не объявлено ни одного входа");
    }

    #[test]
    fn ошибка_синтаксиса_видна() {
        let msg = err("return {");
        assert!(msg.contains("конфигурация test.lua"), "{msg}");
    }

    #[test]
    fn конфиг_не_имеет_доступа_к_ос() {
        for src in [
            r#"return { a = os.getenv("HOME") }"#,
            r#"return { a = io.open("/etc/passwd") }"#,
            r#"local f = require("os") return {}"#,
            r#"load("return 1")() return {}"#,
            r#"return { a = dofile("/etc/passwd") }"#,
            r#"return { a = debug.getinfo(1) }"#,
            r#"print("x") return {}"#,
        ] {
            let msg = err(src);
            assert!(
                msg.contains("nil value") || msg.contains("конфигурация"),
                "ожидался отказ для {src}: {msg}"
            );
        }
        // таблица sync защищена от подмены
        err_has(r#"sync.postgres = nil return {}"#, "только для чтения");
    }

    #[test]
    fn строка_и_математика_доступны() {
        let c = ok(r#"
            local jobs = {}
            for i = 1, 3 do
                jobs[string.format("raw.T%d", i)] =
                    sync.postgres("shop"):table("t" .. i):incremental{ overlap = math.floor(2.7) }
            end
            return jobs
        "#);
        assert_eq!(c.jobs.len(), 3);
        assert_eq!(
            c.job("raw.T2").unwrap().source,
            SourceSpec::PgTable {
                conn: "shop".into(),
                table: "t2".into()
            }
        );
        assert_eq!(
            c.job("raw.T1").unwrap().mode,
            Mode::Incremental {
                overlap: Overlap::Num(2),
                upper: Upper::Max
            }
        );
    }

    #[test]
    fn относительный_путь_jsonl_считается_от_каталога_конфига() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("sync.lua");
        let abs = dir.path().join("elsewhere.jsonl");
        std::fs::write(
            &cfg,
            format!(
                r#"return {{
                    ["raw.A"] = sync.json("data/orders.jsonl"):full(),
                    ["raw.B"] = sync.json({abs:?}):full(),
                }}"#
            ),
        )
        .unwrap();

        let c = load(&cfg).unwrap();
        assert_eq!(
            c.job("raw.A").unwrap().source,
            SourceSpec::Json {
                path: dir.path().join("data/orders.jsonl")
            }
        );
        // абсолютный путь остаётся как есть
        assert_eq!(
            c.job("raw.B").unwrap().source,
            SourceSpec::Json { path: abs }
        );
        // from_source путей не трогает
        let src = std::fs::read_to_string(&cfg).unwrap();
        assert_eq!(
            from_source(&src, "sync.lua")
                .unwrap()
                .job("raw.A")
                .unwrap()
                .source,
            SourceSpec::Json {
                path: PathBuf::from("data/orders.jsonl")
            }
        );
    }
}
