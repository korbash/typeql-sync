//! Коннектор MongoDB: `sync.mongo(conn):collection(db, coll)`.
//!
//! Один опрос = одна snapshot-сессия реплика-сета. В этом снимке вычисляются H
//! и B и потоково читается окно курсором с `batch_size = batch.read`: коллекция
//! целиком в память не попадает, границы относятся ровно к той же выборке.

use crate::model::*;
use crate::source::{Bounds, Flow, PageSink, Plan, Source, revision_plan};
use anyhow::{Result, anyhow, bail};
use chrono::{DateTime, SecondsFormat, Utc};
use mongodb::bson::{Bson, Document, doc};
use mongodb::sync::{Client, ClientSession, Collection};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// Служебный ключ Mongo. В нагрузку не попадает и `id` не подменяет.
const F_MONGO_ID: &str = "_id";

// ---------------------------------------------------------------------------
// Открытие
// ---------------------------------------------------------------------------

pub fn open(job: &Job) -> Result<Box<dyn Source>> {
    let SourceSpec::Mongo {
        conn,
        database,
        collection,
    } = &job.source
    else {
        bail!("не источник MongoDB: {:?}", job.source);
    };
    let label = format!("mongo({conn}):collection({database}.{collection})");
    if conn.trim().is_empty() {
        bail!("пустое имя подключения MongoDB");
    }
    if database.trim().is_empty() || collection.trim().is_empty() {
        bail!("{label}: имя базы и коллекции не должно быть пустым");
    }
    if job.batch.read == 0 {
        bail!("{label}: `batch.read` должен быть положительным");
    }
    if let Mode::Incremental {
        upper: Upper::Now, ..
    } = job.mode
    {
        bail!(
            "{label}: `upper = \"now\"` для MongoDB не поддержан: время сервера в snapshot-сессии недоступно"
        );
    }
    let dsn = conn_value(conn)?;
    // Текст ошибки драйвера повторяет строку подключения: в журнал он не идёт.
    let client = Client::with_uri_str(&dsn)
        .map_err(|_| anyhow!("{label}: строка подключения не принята драйвером"))?;
    let coll = client.database(database).collection::<Document>(collection);
    Ok(Box::new(MongoSource {
        label,
        client,
        coll,
        mode: job.mode,
        read_rows: job.batch.read,
        session: None,
    }))
}

pub struct MongoSource {
    label: String,
    client: Client,
    coll: Collection<Document>,
    mode: Mode,
    read_rows: usize,
    /// Snapshot-сессия текущего опроса: H, B и чтение идут в одном срезе.
    session: Option<ClientSession>,
}

impl Source for MongoSource {
    fn label(&self) -> String {
        self.label.clone()
    }

    fn window_scope(&self) -> WindowScope {
        match self.mode {
            Mode::Full => WindowScope::All,
            Mode::Incremental { .. } => WindowScope::FromB,
        }
    }

    fn plan(&mut self, prev: Option<&Position>) -> Result<Plan> {
        self.session = None;
        let mut s = self
            .client
            .start_session()
            .snapshot(true)
            .run()
            .map_err(|_| anyhow!("{}: не удалось открыть снимок", self.label))?;
        self.check_key_types(&mut s)?;
        let h = self.max_revision(&mut s)?;
        let rows_bound = match (&self.mode, &h) {
            (
                Mode::Incremental {
                    overlap: Overlap::Rows(n),
                    ..
                },
                Some(hh),
            ) => {
                if *n == 0 {
                    Some(hh.clone())
                } else {
                    self.rows_bound(&mut s, *n, hh)?
                }
            }
            _ => None,
        };
        let plan = revision_plan(&self.mode, prev, h, rows_bound)
            .map_err(|e| anyhow!("{}: {e}", self.label))?;
        self.session = Some(s);
        Ok(plan)
    }

    fn read(&mut self, plan: &Plan, sink: &mut dyn PageSink) -> Result<Bounds> {
        let Some(mut session) = self.session.take() else {
            bail!("{}: чтение вне зафиксированного снимка", self.label);
        };
        let filter = bounds_filter(plan).map_err(|e| anyhow!("{}: {e}", self.label))?;
        // Устойчивый порядок внутри опроса: группа равных `revision` не рвётся
        // произвольно между страницами.
        let mut cursor = self
            .coll
            .find(filter)
            .sort(doc! { F_REVISION: 1, F_MONGO_ID: 1 })
            .batch_size(self.read_rows.min(u32::MAX as usize) as u32)
            .session(&mut session)
            .run()
            .map_err(|e| anyhow!("{}: курсор не открыт: {e}", self.label))?;

        // Очень большой `read` не должен сразу занимать память: ёмкость растёт
        // по мере чтения, предел страницы задаёт только счётчик.
        let cap = self.read_rows.min(4096);
        let mut complete = true;
        let mut page: Vec<Record> = Vec::with_capacity(cap);
        // Повторы внутри одной страницы: прошлые страницы уже учтены `sink.known`.
        let mut local: PairSet = PairSet::default();
        let mut scale: Option<&'static str> = plan.upper.as_ref().map(|h| h.scale());
        loop {
            let more = cursor
                .advance(&mut session)
                .map_err(|e| anyhow!("{}: чтение страницы: {e}", self.label))?;
            if more {
                let d: Document = cursor
                    .deserialize_current()
                    .map_err(|e| anyhow!("{}: разбор документа: {e}", self.label))?;
                page.push(self.record(&d, sink, &mut local, &mut scale)?);
            }
            if !more || page.len() >= self.read_rows {
                let full = page.len() >= self.read_rows;
                if !page.is_empty() && sink.page(std::mem::take(&mut page))? == Flow::Stop {
                    complete = false;
                    break;
                }
                page = Vec::with_capacity(cap);
                local.clear();
                if !full {
                    break;
                }
            }
        }
        Ok(Bounds {
            b: plan.fresh.clone(),
            h: plan.upper.clone(),
            offsets: BTreeMap::new(),
            complete,
        })
    }
}

impl MongoSource {
    /// Типы ключей по всей коллекции в снимке, одним запросом и **до** любой
    /// фильтрации по `revision`. Иначе `$lte` с границей-датой из-за порядка
    /// типов BSON молча отбросил бы все числовые `revision`, а `id` одного
    /// значения в виде `ObjectId` и его же hex-строки слились бы в одну пару.
    fn check_key_types(&self, s: &mut ClientSession) -> Result<()> {
        let mut c = self
            .coll
            .aggregate(vec![
                doc! { "$group": {
                    "_id": { "r": { "$type": format!("${F_REVISION}") },
                             "i": { "$type": format!("${F_ID}") } },
                } },
                // Пар типов заведомо мало: предел защищает от долгого ответа.
                doc! { "$limit": 64_i64 },
            ])
            .session(&mut *s)
            .run()
            .map_err(|e| anyhow!("{}: проверка типов ключей: {e}", self.label))?;
        let mut revs: Vec<String> = Vec::new();
        let mut ids: Vec<String> = Vec::new();
        while c
            .advance(&mut *s)
            .map_err(|e| anyhow!("{}: проверка типов ключей: {e}", self.label))?
        {
            let d: Document = c
                .deserialize_current()
                .map_err(|e| anyhow!("{}: проверка типов ключей: {e}", self.label))?;
            let key = d.get_document(F_MONGO_ID).map_err(|e| {
                anyhow!(
                    "{}: проверка типов ключей: неожиданный ответ: {e}",
                    self.label
                )
            })?;
            for (field, acc) in [("r", &mut revs), ("i", &mut ids)] {
                let t = key.get_str(field).unwrap_or("missing").to_string();
                if !acc.contains(&t) {
                    acc.push(t);
                }
            }
        }
        check_types(F_REVISION, &revs, &[&["int", "long"], &["date"]])
            .map_err(|e| anyhow!("{}: {e}", self.label))?;
        check_types(F_ID, &ids, &[&["int", "long"], &["string"], &["objectId"]])
            .map_err(|e| anyhow!("{}: {e}", self.label))
    }

    /// H: максимум `revision` по той же коллекции в снимке.
    fn max_revision(&self, s: &mut ClientSession) -> Result<Option<Revision>> {
        self.one_revision(s, doc! {}, -1, 0)
    }

    /// B для `sync.rows(N)`: ревизия N-й строки с конца среди `revision ≤ H`.
    fn rows_bound(&self, s: &mut ClientSession, n: u64, h: &Revision) -> Result<Option<Revision>> {
        self.one_revision(s, doc! { F_REVISION: { "$lte": rev_bson(h) } }, -1, n - 1)
    }

    fn one_revision(
        &self,
        s: &mut ClientSession,
        filter: Document,
        order: i32,
        skip: u64,
    ) -> Result<Option<Revision>> {
        let mut c = self
            .coll
            .find(filter)
            .sort(doc! { F_REVISION: order })
            .skip(skip)
            .limit(1)
            .projection(doc! { F_REVISION: 1, F_MONGO_ID: 0 })
            .session(&mut *s)
            .run()
            .map_err(|e| anyhow!("{}: не удалось зафиксировать границу: {e}", self.label))?;
        if !c
            .advance(&mut *s)
            .map_err(|e| anyhow!("{}: не удалось зафиксировать границу: {e}", self.label))?
        {
            return Ok(None);
        }
        let d: Document = c
            .deserialize_current()
            .map_err(|e| anyhow!("{}: граница: {e}", self.label))?;
        let v = d
            .get(F_REVISION)
            .ok_or_else(|| anyhow!("{}: в документе нет поля `{F_REVISION}`", self.label))?;
        Ok(Some(
            revision_of(v).map_err(|e| anyhow!("{}: граница: {e}", self.label))?,
        ))
    }

    /// Ленивый разбор документа: сначала только `(id, revision)`. Нагрузку
    /// известной пары не трогаем — повтор не должен падать из-за нового или
    /// непредставимого типа поля. Повтор всё равно уходит движку в `repeated`.
    fn record(
        &self,
        d: &Document,
        sink: &dyn PageSink,
        local: &mut PairSet,
        scale: &mut Option<&'static str>,
    ) -> Result<Record> {
        let raw_id = d
            .get(F_ID)
            .ok_or_else(|| anyhow!("{}: документ без обязательного поля `{F_ID}`", self.label))?;
        let raw_rev = d.get(F_REVISION).ok_or_else(|| {
            anyhow!(
                "{}: документ без обязательного поля `{F_REVISION}`",
                self.label
            )
        })?;
        let id = id_of(raw_id).map_err(|e| anyhow!("{}: {e}", self.label))?;
        let revision = revision_of(raw_rev).map_err(|e| anyhow!("{}: {e}", self.label))?;
        // Единицы курсора не смешиваются: число и время в одной коллекции —
        // ошибка входа, а не повод сравнивать несравнимое.
        match scale {
            Some(known) if *known != revision.scale() => bail!(
                "{}: несовместимые шкалы `{F_REVISION}`: {known} и {} (документ {id})",
                self.label,
                revision.scale()
            ),
            Some(_) => {}
            None => *scale = Some(revision.scale()),
        }
        let mut keys = Map::new();
        keys.insert(F_ID.into(), id.to_value());
        keys.insert(F_REVISION.into(), revision.to_value());
        let mut rec =
            Record::from_json(Value::Object(keys)).map_err(|e| anyhow!("{}: {e}", self.label))?;
        let pair = rec.pair();
        if sink.known(&pair) || (!sink.full() && !local.insert(pair)) {
            return Ok(rec);
        }
        // Новая пара: только теперь разбираем полезные поля.
        for (k, v) in d {
            if k == F_ID || k == F_REVISION || k == F_MONGO_ID {
                continue;
            }
            rec.fields.insert(
                k.clone(),
                json_of(v, k).map_err(|e| anyhow!("{}: документ {id}: {e}", self.label))?,
            );
        }
        Ok(rec)
    }
}

// ---------------------------------------------------------------------------
// Границы и значения
// ---------------------------------------------------------------------------

/// Граница в BSON. Числовую границу пишем `Int64`: сравнение чисел в Mongo
/// не зависит от разрядности хранимого значения. Время округляется вниз до
/// миллисекунды — точности `BSON DateTime`; для `$gte` это безопасно.
fn rev_bson(r: &Revision) -> Bson {
    match r {
        Revision::Int(i) => Bson::Int64(*i),
        Revision::Time(t) => {
            Bson::DateTime(mongodb::bson::DateTime::from_millis(t.timestamp_millis()))
        }
    }
}

/// Наблюдённые типы поля должны целиком укладываться в одну разрешённую группу.
/// Пустая коллекция типов — пустая коллекция данных, это не ошибка.
fn check_types(field: &str, seen: &[String], allowed: &[&[&str]]) -> Result<()> {
    if seen.is_empty() {
        return Ok(());
    }
    if allowed
        .iter()
        .any(|g| seen.iter().all(|t| g.contains(&t.as_str())))
    {
        return Ok(());
    }
    let groups: Vec<String> = allowed.iter().map(|g| g.join("+")).collect();
    bail!(
        "поле `{field}`: типы {} в одной коллекции; допустима одна группа: {}",
        seen.join(", "),
        groups.join(" | ")
    )
}

fn bounds_filter(plan: &Plan) -> Result<Document> {
    let mut cond = Document::new();
    if let Some(l) = &plan.lower {
        cond.insert("$gte", rev_bson(l));
    }
    if let Some(h) = &plan.upper {
        if let (Some(l), Some(h)) = (&plan.lower, &plan.upper) {
            l.cmp_checked(h)?;
        }
        cond.insert("$lte", rev_bson(h));
    }
    Ok(if cond.is_empty() {
        Document::new()
    } else {
        doc! { F_REVISION: cond }
    })
}

fn stamp(ms: i64) -> Result<String> {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|t| t.to_rfc3339_opts(SecondsFormat::Millis, true))
        .ok_or_else(|| anyhow!("время {ms} мс вне допустимого диапазона"))
}

/// Ревизия: целое BSON (`int32`/`int64`) или `DateTime` UTC.
fn revision_of(v: &Bson) -> Result<Revision> {
    match v {
        Bson::Int32(i) => Ok(Revision::Int(*i as i64)),
        Bson::Int64(i) => Ok(Revision::Int(*i)),
        Bson::DateTime(t) => Revision::parse_time(&stamp(t.timestamp_millis())?),
        Bson::Null => bail!("`{F_REVISION}`: null запрещён"),
        other => bail!(
            "`{F_REVISION}`: допустимы int32, int64 и DateTime, получено {}",
            type_name(other)
        ),
    }
}

/// Идентификатор: текст, целое или `ObjectId` в шестнадцатеричной записи.
fn id_of(v: &Bson) -> Result<Id> {
    match v {
        Bson::Int32(i) => Ok(Id::Int(*i as i64)),
        Bson::Int64(i) => Ok(Id::Int(*i)),
        Bson::String(s) if !s.trim().is_empty() => Ok(Id::Text(s.clone())),
        Bson::String(_) => bail!("пустой `{F_ID}`"),
        Bson::ObjectId(o) => Ok(Id::Text(o.to_hex())),
        Bson::Null => bail!("`{F_ID}`: null запрещён"),
        other => bail!(
            "`{F_ID}`: допустимы текст, int32, int64 и ObjectId, получено {}",
            type_name(other)
        ),
    }
}

fn type_name(v: &Bson) -> &'static str {
    match v {
        Bson::Double(_) => "double",
        Bson::String(_) => "string",
        Bson::Array(_) => "array",
        Bson::Document(_) => "document",
        Bson::Boolean(_) => "bool",
        Bson::Null => "null",
        Bson::RegularExpression(_) => "regex",
        Bson::JavaScriptCode(_) | Bson::JavaScriptCodeWithScope(_) => "javascript",
        Bson::Int32(_) => "int32",
        Bson::Int64(_) => "int64",
        Bson::Timestamp(_) => "timestamp",
        Bson::Binary(_) => "binary",
        Bson::ObjectId(_) => "objectId",
        Bson::DateTime(_) => "date",
        Bson::Symbol(_) => "symbol",
        Bson::Decimal128(_) => "decimal128",
        Bson::Undefined => "undefined",
        Bson::MaxKey => "maxKey",
        Bson::MinKey => "minKey",
        Bson::DbPointer(_) => "dbPointer",
    }
}

/// Значение нагрузки без потери смысла: `null`, вложенные документы, массивы
/// и 64-битные целые сохраняются. Неподдерживаемый тип останавливает вход —
/// но только на новой паре, повтор сюда не попадает.
fn json_of(v: &Bson, path: &str) -> Result<Value> {
    Ok(match v {
        Bson::Null => Value::Null,
        Bson::Boolean(b) => Value::Bool(*b),
        Bson::Int32(i) => Value::from(*i as i64),
        Bson::Int64(i) => Value::from(*i),
        Bson::Double(d) => serde_json::Number::from_f64(*d)
            .map(Value::Number)
            .ok_or_else(|| anyhow!("поле `{path}`: NaN и бесконечность не представимы"))?,
        // Точное десятичное сохраняем строкой-литералом: f64 потерял бы знаки.
        Bson::Decimal128(d) => Value::String(d.to_string()),
        Bson::String(s) => Value::String(s.clone()),
        Bson::ObjectId(o) => Value::String(o.to_hex()),
        Bson::DateTime(t) => Value::String(stamp(t.timestamp_millis())?),
        Bson::Array(a) => Value::Array(
            a.iter()
                .enumerate()
                .map(|(i, x)| json_of(x, &format!("{path}[{i}]")))
                .collect::<Result<Vec<_>>>()?,
        ),
        Bson::Document(d) => Value::Object(
            d.iter()
                .map(|(k, x)| Ok((k.clone(), json_of(x, &format!("{path}.{k}"))?)))
                .collect::<Result<Map<String, Value>>>()?,
        ),
        other => bail!(
            "поле `{path}`: неподдерживаемый тип BSON `{}`",
            type_name(other)
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::{Decimal128, oid::ObjectId};
    use std::str::FromStr;

    fn dt(ms: i64) -> Bson {
        Bson::DateTime(mongodb::bson::DateTime::from_millis(ms))
    }

    #[test]
    fn keys_are_exact() {
        assert_eq!(id_of(&Bson::Int32(7)).unwrap(), Id::Int(7));
        assert_eq!(id_of(&Bson::Int64(i64::MAX)).unwrap(), Id::Int(i64::MAX));
        assert_eq!(
            id_of(&Bson::String("a-1".into())).unwrap(),
            Id::Text("a-1".into())
        );
        let oid = ObjectId::from_str("64b7f0c2a1b2c3d4e5f60718").unwrap();
        assert_eq!(
            id_of(&Bson::ObjectId(oid)).unwrap(),
            Id::Text("64b7f0c2a1b2c3d4e5f60718".into())
        );
        for bad in [
            Bson::Null,
            Bson::String("  ".into()),
            Bson::Double(1.0),
            Bson::Boolean(true),
        ] {
            assert!(id_of(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn revisions_keep_scale() {
        assert_eq!(revision_of(&Bson::Int32(3)).unwrap(), Revision::Int(3));
        assert_eq!(
            revision_of(&Bson::Int64(1 << 40)).unwrap(),
            Revision::Int(1 << 40)
        );
        assert_eq!(
            revision_of(&dt(1_700_000_000_123)).unwrap(),
            Revision::parse_time("2023-11-14T22:13:20.123Z").unwrap()
        );
        for bad in [Bson::Double(1.0), Bson::Null, Bson::String("5".into())] {
            assert!(revision_of(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn payload_keeps_values() {
        let d = doc! {
            "nothing": Bson::Null,
            "big": Bson::Int64(9_007_199_254_740_993_i64),
            "nested": doc! { "a": Bson::Int32(1), "b": Bson::Null },
            "list": vec![Bson::Int32(1), Bson::Null],
            "money": Bson::Decimal128(Decimal128::from_str("150.00").unwrap()),
            "when": dt(0),
        };
        let v = json_of(&Bson::Document(d), "").unwrap();
        assert_eq!(v["nothing"], Value::Null);
        assert_eq!(v["big"].to_string(), "9007199254740993");
        assert_eq!(v["nested"]["b"], Value::Null);
        assert_eq!(v["list"][1], Value::Null);
        assert_eq!(v["money"], Value::String("150.00".into()));
        assert_eq!(v["when"], Value::String("1970-01-01T00:00:00.000Z".into()));
    }

    #[test]
    fn unsupported_payload_stops() {
        assert!(json_of(&Bson::MaxKey, "f").is_err());
        assert!(json_of(&Bson::Double(f64::NAN), "f").is_err());
        assert!(json_of(&Bson::Array(vec![Bson::MinKey]), "f").is_err());
    }

    fn seen(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn key_types_must_be_one_group() {
        let rev: &[&[&str]] = &[&["int", "long"], &["date"]];
        let id: &[&[&str]] = &[&["int", "long"], &["string"], &["objectId"]];
        assert!(check_types(F_REVISION, &seen(&[]), rev).is_ok());
        assert!(check_types(F_REVISION, &seen(&["int", "long"]), rev).is_ok());
        assert!(check_types(F_REVISION, &seen(&["date"]), rev).is_ok());
        // Смешанные шкалы курсора и запрещённые типы — отказ до фильтрации.
        assert!(check_types(F_REVISION, &seen(&["int", "date"]), rev).is_err());
        assert!(check_types(F_REVISION, &seen(&["missing"]), rev).is_err());
        assert!(check_types(F_REVISION, &seen(&["null"]), rev).is_err());
        assert!(check_types(F_REVISION, &seen(&["array"]), rev).is_err());
        assert!(check_types(F_ID, &seen(&["objectId"]), id).is_ok());
        // ObjectId и его же hex-строка — разные записи одного значения.
        assert!(check_types(F_ID, &seen(&["objectId", "string"]), id).is_err());
        assert!(check_types(F_ID, &seen(&["string", "int"]), id).is_err());
    }

    #[test]
    fn filter_follows_plan() {
        let plan = Plan {
            lower: Some(Revision::Int(5)),
            upper: Some(Revision::Int(9)),
            ..Plan::default()
        };
        assert_eq!(
            bounds_filter(&plan).unwrap(),
            doc! { F_REVISION: { "$gte": 5_i64, "$lte": 9_i64 } }
        );
        assert_eq!(bounds_filter(&Plan::default()).unwrap(), Document::new());
        let open = Plan {
            upper: Some(Revision::Int(9)),
            ..Plan::default()
        };
        assert_eq!(
            bounds_filter(&open).unwrap(),
            doc! { F_REVISION: { "$lte": 9_i64 } }
        );
        // Шкалы не смешиваются даже в границах.
        let mixed = Plan {
            lower: Some(Revision::parse_time("2024-01-01T00:00:00Z").unwrap()),
            upper: Some(Revision::Int(9)),
            ..Plan::default()
        };
        assert!(bounds_filter(&mixed).is_err());
    }
}
