//! Коннектор PostgreSQL: `:table(...)` и `:query(...)`.
//!
//! Один опрос = одна транзакция `REPEATABLE READ READ ONLY`. В этом срезе
//! вычисляются H и B и затем потоково читается окно курсором `FETCH FORWARD read`.
//! Нагрузка целиком в память не попадает, границы относятся ровно к той же выборке.

use crate::model::*;
use crate::source::{Bounds, Flow, PageSink, Plan, Source, observed_plan, revision_plan};
use anyhow::{Result, anyhow, bail};
use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use postgres::types::{FromSql, Type};
use postgres::{Client, NoTls, Row};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// Имя курсора одного опроса.
const CURSOR: &str = "tqs_read";

// ---------------------------------------------------------------------------
// Открытие
// ---------------------------------------------------------------------------

pub fn open(job: &Job) -> Result<Box<dyn Source>> {
    let (conn, from, label) = match &job.source {
        SourceSpec::PgTable { conn, table } => (
            conn,
            table_source(table)?,
            format!("postgres({conn}):table({table})"),
        ),
        SourceSpec::PgQuery { conn, sql } => {
            (conn, query_source(sql)?, format!("postgres({conn}):query"))
        }
        other => bail!("не источник PostgreSQL: {other:?}"),
    };
    if conn.trim().is_empty() {
        bail!("пустое имя подключения PostgreSQL");
    }
    if job.batch.read == 0 {
        bail!("{label}: `batch.read` должен быть положительным");
    }
    let dsn = conn_value(conn)?;
    let client = Client::connect(&dsn, NoTls)
        .map_err(|e| anyhow!("{label}: подключение не установлено: {e}"))?;
    Ok(Box::new(PgSource {
        label,
        from,
        mode: job.mode,
        read_rows: job.batch.read,
        client,
        in_tx: false,
        cursor_ty: None,
        id_ty: None,
        original_revision_ty: None,
        dup_cols: Vec::new(),
        by: job.input.by().to_string(),
        batch_revision: job.input.batch_revision,
        generated: None,
        empty_h: None,
        cursor: CursorState::default(),
    }))
}

pub struct PgSource {
    label: String,
    /// Готовое `FROM`-выражение с псевдонимом `__s`.
    from: String,
    mode: Mode,
    read_rows: usize,
    client: Client,
    in_tx: bool,
    /// Тип поля курсора C в срезе опроса.
    cursor_ty: Option<Type>,
    /// Тип колонки `id` в том же срезе.
    id_ty: Option<Type>,
    /// Тип исходной revision; отсутствует при генерации для поставки.
    original_revision_ty: Option<Type>,
    /// Имена колонок, встречающиеся в выборке больше одного раза.
    dup_cols: Vec<String>,
    by: String,
    batch_revision: bool,
    generated: Option<i64>,
    empty_h: Option<Revision>,
    cursor: CursorState,
}

impl Drop for PgSource {
    fn drop(&mut self) {
        if self.in_tx {
            let _ = self.client.batch_execute("ROLLBACK");
        }
    }
}

// ---------------------------------------------------------------------------
// Имена выборки
// ---------------------------------------------------------------------------

/// Идентификатор без кавычек сворачивается PostgreSQL в нижний регистр,
/// `"Имя"` сохраняет регистр. Точка внутри закавыченного имени не поддерживается.
fn quote_ident(part: &str) -> Result<String> {
    let p = part.trim();
    if p.is_empty() {
        bail!("пустая часть имени таблицы");
    }
    if let Some(inner) = p.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
        if inner.is_empty() {
            bail!("пустое имя в кавычках");
        }
        return Ok(format!("\"{}\"", inner.replace('"', "\"\"")));
    }
    let ok = p
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
        && !p.starts_with(|c: char| c.is_ascii_digit());
    if !ok {
        bail!("недопустимое имя `{p}`: разрешены буквы, цифры, `_`, `$` или запись в кавычках");
    }
    Ok(p.to_string())
}

fn table_source(table: &str) -> Result<String> {
    if table.trim().is_empty() {
        bail!("пустое имя таблицы");
    }
    let parts: Vec<&str> = table.split('.').collect();
    if parts.len() > 2 {
        bail!("имя таблицы: ожидается `таблица` или `схема.таблица`, получено `{table}`");
    }
    let quoted = parts
        .iter()
        .map(|p| quote_ident(p))
        .collect::<Result<Vec<_>>>()?;
    Ok(format!("{} AS __s", quoted.join(".")))
}

fn query_source(sql: &str) -> Result<String> {
    let s = sql.trim().trim_end_matches(';').trim();
    if s.is_empty() {
        bail!("пустой SQL-запрос");
    }
    if s.contains(';') {
        bail!("в `:query(...)` допустим один оператор без `;`");
    }
    let head = s
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    if !matches!(head.as_str(), "select" | "with" | "values" | "table") {
        bail!("`:query(...)` ожидает SELECT, WITH, VALUES или TABLE, получено `{head}`");
    }
    Ok(format!("({s}) AS __s"))
}

// ---------------------------------------------------------------------------
// Срез, границы, чтение
// ---------------------------------------------------------------------------

impl Source for PgSource {
    fn label(&self) -> String {
        self.label.clone()
    }

    fn window_scope(&self) -> WindowScope {
        if self.batch_revision || self.by != F_REVISION {
            return WindowScope::All;
        }
        match self.mode {
            Mode::Full => WindowScope::All,
            Mode::Incremental { .. } => WindowScope::FromB,
        }
    }

    fn cursor_state(&self) -> CursorState {
        self.cursor.clone()
    }

    fn plan(&mut self, prev: Option<&Position>) -> Result<Plan> {
        self.rollback();
        self.client
            .batch_execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .map_err(|e| anyhow!("{}: не удалось открыть срез: {e}", self.label))?;
        self.in_tx = true;
        self.generated = if self.batch_revision {
            Some(next_batch_revision(prev)?)
        } else {
            None
        };
        self.cursor = CursorState::default();
        self.empty_h = None;
        self.check_schema()?;
        if self.batch_revision && matches!(self.mode, Mode::Full) {
            return revision_plan(&self.mode, prev, None, None);
        }
        let ty = self.cursor_ty.as_ref().unwrap();
        let kind = ty.name().to_string();
        if let Some(old) = prev.and_then(|p| p.cursor.kind.as_ref()) {
            if old != &kind {
                bail!(
                    "{}: тип курсора изменился с `{old}` на `{kind}`",
                    self.label
                );
            }
        } else if prev.is_some_and(|p| p.b.is_some() || p.h.is_some()) && self.by != F_REVISION {
            bail!("{}: у прежней позиции нет типа курсора", self.label);
        }
        self.cursor.kind = Some(kind);
        let h = self.upper_bound()?;
        let empty = h.is_none() && matches!(self.mode, Mode::Incremental { .. });
        self.empty_h = if empty {
            prev.and_then(|p| p.h.clone())
        } else {
            None
        };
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
                    self.rows_bound(*n, hh)?
                }
            }
            _ => None,
        };
        let mut plan = if matches!(self.mode, Mode::Incremental { overlap: Overlap::Nanos(n), .. } if n > 0)
            && self.cursor_ty.as_ref().and_then(rev_scale) == Some("number")
        {
            let at: DateTime<Utc> = self
                .client
                .query_one("SELECT transaction_timestamp()", &[])
                .map_err(|e| anyhow!("{}: время среза: {e}", self.label))?
                .get(0);
            let (plan, observations) = observed_plan(&self.mode, prev, h, at)?;
            self.cursor.observations = observations;
            plan
        } else {
            revision_plan(&self.mode, prev, h, rows_bound)
                .map_err(|e| anyhow!("{}: {e}", self.label))?
        };
        if empty {
            plan.fresh = prev.and_then(|p| p.b.clone());
        }
        Ok(plan)
    }

    fn read(&mut self, plan: &Plan, sink: &mut dyn PageSink) -> Result<Bounds> {
        if !self.in_tx {
            bail!("{}: чтение вне зафиксированного среза", self.label);
        }
        let result = self.read_in_tx(plan, sink);
        self.rollback();
        result
    }
}

impl PgSource {
    fn rollback(&mut self) {
        if self.in_tx {
            let _ = self.client.batch_execute("ROLLBACK");
            self.in_tx = false;
        }
    }

    /// Проверка выборки в том же срезе: обязательные имена, их типы и значения.
    /// Полезные колонки здесь не проверяются: у принятой пары нагрузка может быть
    /// непригодной (новый тип, `NaN`, двойное имя), и это не повод остановить вход.
    fn check_schema(&mut self) -> Result<()> {
        let stmt = self
            .client
            .prepare(&format!("SELECT * FROM {}", self.from))
            .map_err(|e| anyhow!("{}: выборка не принята сервером: {e}", self.label))?;
        let cols = stmt.columns();
        let mut required = vec![F_ID];
        if !self.batch_revision {
            required.push(F_REVISION);
        }
        // Поле курсора нужно только там, где оно читается: при генерации ревизии
        // полное чтение идёт без границ, а инкремент требует явного `by`.
        let uses_cursor = !self.batch_revision || matches!(self.mode, Mode::Incremental { .. });
        if uses_cursor && !required.contains(&self.by.as_str()) {
            required.push(&self.by);
        }
        if self.batch_revision && cols.iter().any(|c| c.name() == F_REVISION) {
            bail!("{}: revision присутствует при revision=batch", self.label);
        }
        for required in required {
            let n = cols.iter().filter(|c| c.name() == required).count();
            match n {
                1 => {}
                0 => bail!(
                    "{}: в выборке нет обязательной колонки `{required}` с точным регистром; \
                     колонки: {}",
                    self.label,
                    cols.iter().map(|c| c.name()).collect::<Vec<_>>().join(", ")
                ),
                _ => bail!(
                    "{}: колонка `{required}` встречается {n} раза; переименуйте её в проекции",
                    self.label
                ),
            }
        }
        // Неоднозначные имена полезных колонок (`SELECT 2 amount, 3 amount`) молча
        // затёрли бы значение. Для новой пары это ошибка, для повтора — нет.
        let mut dups: Vec<String> = Vec::new();
        for c in cols {
            if cols.iter().filter(|o| o.name() == c.name()).count() > 1
                && !dups.iter().any(|d| d == c.name())
            {
                dups.push(c.name().to_string());
            }
        }
        self.dup_cols = dups;

        let id_ty = cols
            .iter()
            .find(|c| c.name() == F_ID)
            .unwrap()
            .type_()
            .clone();
        if !id_ty_ok(&id_ty) {
            bail!(
                "{}: тип колонки `id` — `{}`; допустимы целые, numeric без дробной части, \
                 текстовые типы и uuid",
                self.label,
                id_ty.name()
            );
        }
        self.original_revision_ty = if self.batch_revision {
            None
        } else {
            let ty = cols
                .iter()
                .find(|c| c.name() == F_REVISION)
                .unwrap()
                .type_()
                .clone();
            if rev_scale(&ty).is_none() {
                bail!(
                    "{}: неподдерживаемый тип revision `{}`",
                    self.label,
                    ty.name()
                );
            }
            Some(ty)
        };
        let ty = if !uses_cursor {
            None
        } else {
            let ty = cols
                .iter()
                .find(|c| c.name() == self.by)
                .unwrap()
                .type_()
                .clone();
            if rev_scale(&ty).is_none() {
                bail!(
                    "{}: неподдерживаемый тип курсора `{}`",
                    self.label,
                    ty.name()
                );
            }
            if matches!(self.mode, Mode::Incremental { overlap: Overlap::Num(n), .. } if n != 0)
                && rev_scale(&ty) == Some("time")
            {
                bail!(
                    "{}: числовое перекрытие неприменимо к временному курсору `{}`",
                    self.label,
                    self.by
                );
            }
            if matches!(
                self.mode,
                Mode::Incremental {
                    upper: Upper::Now,
                    ..
                }
            ) && rev_scale(&ty) != Some("time")
            {
                bail!("{}: upper=now требует временной курсор", self.label);
            }
            Some(ty)
        };
        self.cursor_ty = ty;
        self.id_ty = Some(id_ty);
        self.check_keys()
    }

    /// Значения ключей в том же срезе: NULL не должен тихо выпасть из окна
    /// (фильтр по C отбросил бы его), `numeric` ключа обязан быть целым и в диапазоне i64.
    fn check_keys(&mut self) -> Result<()> {
        let numeric = |t: &Option<Type>| t.as_ref() == Some(&Type::NUMERIC);
        let mut checks: Vec<(String, String)> = Vec::new();
        let mut keys = vec![(F_ID.to_string(), numeric(&self.id_ty))];
        if self.cursor_ty.is_some() && self.by != F_ID {
            keys.push((self.by.clone(), numeric(&self.cursor_ty)));
        }
        if self.original_revision_ty.is_some() && self.by != F_REVISION {
            keys.push((F_REVISION.to_string(), numeric(&self.original_revision_ty)));
        }
        for (name, is_num) in keys {
            let q = format!("__s.\"{}\"", name.replace('"', "\"\""));
            checks.push((format!("{q} IS NULL"), format!("NULL в `{name}`")));
            if is_num {
                checks.push((format!("{q}::text IN ('NaN','Infinity','-Infinity')"), format!("неконечное значение numeric в `{name}`: требуется целое значение (scale 0) в диапазоне i64")));
                checks.push((format!("{q} <> trunc({q})"), format!("дробное значение numeric в `{name}`: требуется целое значение (scale 0) в диапазоне i64")));
                checks.push((format!("{q} < -9223372036854775808 OR {q} > 9223372036854775807"), format!("значение numeric в `{name}` вне диапазона i64: требуется целое значение (scale 0)")));
            }
        }
        let sql = format!(
            "SELECT {} FROM {} WHERE {} LIMIT 1",
            checks
                .iter()
                .map(|(c, _)| format!("({c})"))
                .collect::<Vec<_>>()
                .join(", "),
            self.from,
            checks
                .iter()
                .map(|(c, _)| c.clone())
                .collect::<Vec<_>>()
                .join(" OR ")
        );
        let rows = self
            .client
            .query(&sql, &[])
            .map_err(|e| anyhow!("{}: проверка ключей: {e}", self.label))?;
        let Some(row) = rows.first() else {
            return Ok(());
        };
        for (i, (_, why)) in checks.iter().enumerate() {
            if row.try_get::<_, Option<bool>>(i).unwrap_or(None) == Some(true) {
                bail!("{}: {why}", self.label);
            }
        }
        Ok(())
    }

    fn by_sql(&self) -> String {
        format!("\"{}\"", self.by.replace('"', "\"\""))
    }

    /// H: максимум C по той же выборке либо время источника.
    fn upper_bound(&mut self) -> Result<Option<Revision>> {
        let ty = self.cursor_ty.clone().expect("cursor_ty");
        let sql = match self.mode {
            Mode::Incremental {
                upper: Upper::Now, ..
            } => {
                // Единая политика: `timestamp` без зоны считаем временем UTC и
                // здесь, и при чтении колонок. Зона сессии на границу не влияет.
                if ty == Type::TIMESTAMPTZ {
                    "SELECT now()".to_string()
                } else {
                    "SELECT now() AT TIME ZONE 'UTC'".to_string()
                }
            }
            _ => format!("SELECT max(__s.{}) FROM {}", self.by_sql(), self.from),
        };
        let row = self
            .client
            .query_one(&sql, &[])
            .map_err(|e| anyhow!("{}: не удалось зафиксировать H: {e}", self.label))?;
        // Граница сравнивается с ревизиями записей, поэтому приводим её так же,
        // как ключ строки: `numeric(8, 2)` даёт `10.00`, а не целое.
        let v = key_value(decode(&row, 0, row.columns()[0].type_(), F_REVISION)?);
        if v.is_null() {
            return Ok(None);
        }
        let h = Revision::parse(&v).map_err(|e| anyhow!("{}: H: {e}", self.label))?;
        Ok(Some(h))
    }

    /// B для `sync.rows(N)`: C N-й строки с конца среди строк `C ≤ H`.
    fn rows_bound(&mut self, n: u64, h: &Revision) -> Result<Option<Revision>> {
        let sql = format!(
            "SELECT __s.{0} FROM {1} WHERE __s.{0} <= {2} ORDER BY __s.{0} DESC OFFSET {3} LIMIT 1",
            self.by_sql(),
            self.from,
            self.literal(h)?,
            n - 1
        );
        let rows = self
            .client
            .query(&sql, &[])
            .map_err(|e| anyhow!("{}: не удалось вычислить B по строкам: {e}", self.label))?;
        let Some(row) = rows.first() else {
            // Строк меньше N — нижняя граница свежей части остаётся открытой.
            return Ok(None);
        };
        let v = key_value(decode(row, 0, row.columns()[0].type_(), F_REVISION)?);
        if v.is_null() {
            bail!("{}: NULL в колонке курсора `{}`", self.label, self.by);
        }
        Ok(Some(
            Revision::parse(&v).map_err(|e| anyhow!("{}: B: {e}", self.label))?,
        ))
    }

    /// Литерал границы с приведением к типу курсора C.
    fn literal(&self, r: &Revision) -> Result<String> {
        let ty = self
            .cursor_ty
            .as_ref()
            .ok_or_else(|| anyhow!("{}: тип курсора не определён", self.label))?;
        let scale = rev_scale(ty).unwrap_or("");
        // Числовую границу приводим к bigint, а не к типу колонки: H − overlap
        // может выйти за диапазон smallint и сломать корректный опрос.
        let cast = if scale == "number" {
            "bigint"
        } else {
            ty.name()
        };
        let text = match (r, scale) {
            (Revision::Int(i), "number") => i.to_string(),
            (Revision::Time(t), "time") => {
                if *ty == Type::TIMESTAMPTZ {
                    t.to_rfc3339_opts(SecondsFormat::Micros, true)
                } else {
                    t.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f").to_string()
                }
            }
            _ => bail!(
                "{}: шкала границы `{}` не совпадает с типом колонки `{}`",
                self.label,
                r.scale(),
                ty.name()
            ),
        };
        if !text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || " -:+.".contains(c))
        {
            bail!("{}: недопустимое значение границы `{text}`", self.label);
        }
        Ok(format!("CAST('{text}' AS {cast})"))
    }

    fn read_sql(&self, plan: &Plan) -> Result<String> {
        let mut conds: Vec<String> = Vec::new();
        if let Some(l) = &plan.lower {
            conds.push(format!(
                "__s.{} >= {}",
                self.by_sql(),
                self.literal(l)
                    .map_err(|e| anyhow!("нижняя граница: {e}"))?
            ));
        }
        if let Some(h) = &plan.upper {
            conds.push(format!(
                "__s.{} <= {}",
                self.by_sql(),
                self.literal(h)
                    .map_err(|e| anyhow!("верхняя граница: {e}"))?
            ));
        }
        let where_sql = if conds.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conds.join(" AND "))
        };
        let mut order = Vec::new();
        if self.cursor_ty.is_some() {
            order.push(self.by.clone());
        }
        for name in [F_ID, F_REVISION] {
            if (name != F_REVISION || !self.batch_revision) && !order.iter().any(|x| x == name) {
                order.push(name.to_string());
            }
        }
        let order = order
            .iter()
            .map(|n| format!("__s.\"{}\"", n.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!(
            "SELECT * FROM {}{where_sql} ORDER BY {order}",
            self.from
        ))
    }

    fn read_in_tx(&mut self, plan: &Plan, sink: &mut dyn PageSink) -> Result<Bounds> {
        let sql = self
            .read_sql(plan)
            .map_err(|e| anyhow!("{}: {e}", self.label))?;
        self.client
            .batch_execute(&format!("DECLARE {CURSOR} NO SCROLL CURSOR FOR {sql}"))
            .map_err(|e| anyhow!("{}: курсор не открыт: {e}", self.label))?;
        let fetch = format!("FETCH FORWARD {} FROM {CURSOR}", self.read_rows);
        let fetch = self
            .client
            .prepare(&fetch)
            .map_err(|e| anyhow!("{}: FETCH не принят: {e}", self.label))?;
        let mut complete = false;
        loop {
            let rows = self
                .client
                .query(&fetch, &[])
                .map_err(|e| anyhow!("{}: чтение страницы: {e}", self.label))?;
            let got = rows.len();
            if got == 0 {
                complete = true;
                break;
            }
            let mut page = Vec::with_capacity(got);
            // Повторы внутри одного блока: прошлые блоки уже учтены `sink.known`.
            let mut local: PairSet = PairSet::default();
            for row in &rows {
                page.push(self.record(row, sink, &mut local)?);
            }
            if sink.page(page)? == Flow::Stop {
                break;
            }
            if got < self.read_rows {
                complete = true;
                break;
            }
        }
        Ok(Bounds {
            b: plan.fresh.clone(),
            h: plan.upper.clone().or_else(|| self.empty_h.clone()),
            offsets: BTreeMap::new(),
            complete,
        })
    }

    /// Ленивый разбор строки: сначала только `(id, revision)`. Нагрузку известной
    /// пары не трогаем совсем — повтор не должен падать из-за непригодного
    /// значения или двойного имени колонки. Повтор всё равно уходит движку:
    /// он считает его в `repeated`.
    fn record(&self, row: &Row, sink: &dyn PageSink, local: &mut PairSet) -> Result<Record> {
        let cols = row.columns();
        let find = |name: &str| cols.iter().position(|c| c.name() == name).unwrap();
        let id_i = find(F_ID);
        let rev_i = if self.batch_revision {
            None
        } else {
            Some(find(F_REVISION))
        };
        let mut keys = Map::new();
        keys.insert(
            F_ID.into(),
            key_value(
                decode(row, id_i, cols[id_i].type_(), F_ID)
                    .map_err(|e| anyhow!("{}: {e}", self.label))?,
            ),
        );
        keys.insert(
            F_REVISION.into(),
            if let Some(i) = rev_i {
                key_value(
                    decode(row, i, cols[i].type_(), F_REVISION)
                        .map_err(|e| anyhow!("{}: {e}", self.label))?,
                )
            } else {
                Value::from(self.generated.expect("batch revision"))
            },
        );
        let mut rec =
            Record::from_json(Value::Object(keys)).map_err(|e| anyhow!("{}: {e}", self.label))?;
        if let Id::Text(s) = &rec.id
            && s.trim().is_empty()
        {
            bail!("{}: пустой `id`", self.label);
        }
        let pair = rec.pair();
        if !self.batch_revision && (sink.known(&pair) || (!sink.full() && !local.insert(pair))) {
            return Ok(rec);
        }
        // Новая пара: только теперь разбираем полезные поля.
        if !self.dup_cols.is_empty() {
            bail!(
                "{}: неоднозначные имена колонок: {}; переименуйте их в проекции",
                self.label,
                self.dup_cols.join(", ")
            );
        }
        for (i, c) in cols.iter().enumerate() {
            if i == id_i || Some(i) == rev_i {
                continue;
            }
            rec.fields.insert(
                c.name().to_string(),
                decode(row, i, c.type_(), c.name()).map_err(|e| anyhow!("{}: {e}", self.label))?,
            );
        }
        Ok(rec)
    }
}

// ---------------------------------------------------------------------------
// Значения
// ---------------------------------------------------------------------------

/// Шкала курсора по типу колонки.
fn rev_scale(ty: &Type) -> Option<&'static str> {
    if [Type::INT2, Type::INT4, Type::INT8, Type::NUMERIC].contains(ty) {
        Some("number")
    } else if [Type::TIMESTAMP, Type::TIMESTAMPTZ].contains(ty) {
        Some("time")
    } else {
        None
    }
}

/// Ключ из `numeric(p, s)` приходит с объявленным масштабом (`10.00`). Целое
/// значение приводим к целой записи: дробную часть проверка среза уже запретила.
fn key_value(v: Value) -> Value {
    let Value::Number(n) = &v else {
        return v;
    };
    let s = n.to_string();
    if !s.contains('.') {
        return v;
    }
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    serde_json::from_str::<Value>(trimmed).unwrap_or(v)
}

/// Пригоден ли тип колонки `id`. Значение обязано дать целое или текст без
/// потери типа. Полезные колонки так не ограничиваются: их разбирает `decode`
/// и только для новой пары.
fn id_ty_ok(ty: &Type) -> bool {
    [
        Type::INT2,
        Type::INT4,
        Type::INT8,
        Type::NUMERIC,
        Type::TEXT,
        Type::VARCHAR,
        Type::BPCHAR,
        Type::NAME,
        Type::UUID,
    ]
    .contains(ty)
}

fn get<'a, T: FromSql<'a>>(row: &'a Row, i: usize, name: &str) -> Result<Option<T>> {
    row.try_get::<_, Option<T>>(i)
        .map_err(|e| anyhow!("колонка `{name}`: {e}"))
}

fn number(v: f64, name: &str) -> Result<Value> {
    serde_json::Number::from_f64(v)
        .map(Value::Number)
        .ok_or_else(|| anyhow!("колонка `{name}`: NaN и бесконечность не представимы"))
}

fn stamp(t: DateTime<Utc>) -> Value {
    Value::String(t.to_rfc3339_opts(SecondsFormat::Nanos, true))
}

fn decode(row: &Row, i: usize, ty: &Type, name: &str) -> Result<Value> {
    let v: Option<Value> = if *ty == Type::BOOL {
        get::<bool>(row, i, name)?.map(Value::Bool)
    } else if *ty == Type::CHAR {
        get::<i8>(row, i, name)?.map(|x| Value::from(x as i64))
    } else if *ty == Type::INT2 {
        get::<i16>(row, i, name)?.map(|x| Value::from(x as i64))
    } else if *ty == Type::INT4 {
        get::<i32>(row, i, name)?.map(|x| Value::from(x as i64))
    } else if *ty == Type::INT8 {
        get::<i64>(row, i, name)?.map(Value::from)
    } else if *ty == Type::OID {
        get::<u32>(row, i, name)?.map(|x| Value::from(x as i64))
    } else if *ty == Type::FLOAT4 {
        match get::<f32>(row, i, name)? {
            Some(x) => Some(number(x as f64, name)?),
            None => None,
        }
    } else if *ty == Type::FLOAT8 {
        match get::<f64>(row, i, name)? {
            Some(x) => Some(number(x, name)?),
            None => None,
        }
    } else if *ty == Type::NUMERIC {
        get::<PgNumeric>(row, i, name)?.map(|x| x.into_value())
    } else if [Type::TEXT, Type::VARCHAR, Type::BPCHAR, Type::NAME].contains(ty) {
        get::<String>(row, i, name)?.map(Value::String)
    } else if *ty == Type::UUID {
        get::<PgUuid>(row, i, name)?.map(|x| Value::String(x.0))
    } else if *ty == Type::TIMESTAMPTZ {
        get::<DateTime<Utc>>(row, i, name)?.map(stamp)
    } else if *ty == Type::TIMESTAMP {
        get::<NaiveDateTime>(row, i, name)?
            .map(|n| stamp(DateTime::<Utc>::from_naive_utc_and_offset(n, Utc)))
    } else if *ty == Type::DATE {
        get::<NaiveDate>(row, i, name)?.map(|d| Value::String(d.to_string()))
    } else if *ty == Type::TIME {
        // Через chrono `24:00:00` превратилось бы в `00:00:00`: читаем точно.
        get::<PgTime>(row, i, name)?.map(|t| Value::String(t.0))
    } else if *ty == Type::JSON || *ty == Type::JSONB {
        get::<Value>(row, i, name)?
    } else if *ty == Type::BYTEA {
        get::<Vec<u8>>(row, i, name)?.map(|b| {
            let mut s = String::with_capacity(2 + b.len() * 2);
            s.push_str("\\x");
            for x in b {
                s.push_str(&format!("{x:02x}"));
            }
            Value::String(s)
        })
    } else {
        bail!("колонка `{name}`: неподдерживаемый тип `{}`", ty.name());
    };
    Ok(v.unwrap_or(Value::Null))
}

/// `numeric` читаем точно: двоичное представление переводим в десятичную запись
/// и разбираем как число произвольной точности. Масштаб и нули сохраняются.
#[derive(Debug)]
struct PgNumeric(String);

impl PgNumeric {
    fn into_value(self) -> Value {
        match serde_json::from_str::<Value>(&self.0) {
            Ok(v @ Value::Number(_)) => v,
            // NaN и бесконечности числом JSON не представимы — сохраняем текстом.
            _ => Value::String(self.0),
        }
    }
}

impl<'a> FromSql<'a> for PgNumeric {
    fn from_sql(
        _: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(PgNumeric(numeric_text(raw)?))
    }
    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}

fn numeric_text(
    raw: &[u8],
) -> std::result::Result<String, Box<dyn std::error::Error + Sync + Send>> {
    if raw.len() < 8 {
        return Err("короткое значение numeric".into());
    }
    let i16_at = |o: usize| i16::from_be_bytes([raw[o], raw[o + 1]]);
    let ndigits = i16_at(0);
    let weight = i16_at(2) as i32;
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let dscale = u16::from_be_bytes([raw[6], raw[7]]) as usize;
    match sign {
        0x0000 | 0x4000 => {}
        0xC000 => return Ok("NaN".into()),
        0xD000 => return Ok("Infinity".into()),
        0xF000 => return Ok("-Infinity".into()),
        other => return Err(format!("неизвестный знак numeric: {other:#x}").into()),
    }
    if ndigits < 0 || raw.len() < 8 + ndigits as usize * 2 {
        return Err("повреждённое значение numeric".into());
    }
    let digits: Vec<i16> = (0..ndigits as usize).map(|k| i16_at(8 + k * 2)).collect();
    let mut out = String::new();
    if sign == 0x4000 {
        out.push('-');
    }
    if weight < 0 {
        out.push('0');
    } else {
        for k in 0..=weight {
            let d = digits.get(k as usize).copied().unwrap_or(0);
            if k == 0 {
                out.push_str(&d.to_string());
            } else {
                out.push_str(&format!("{d:04}"));
            }
        }
    }
    if dscale > 0 {
        out.push('.');
        let mut frac = String::new();
        let mut k = weight + 1;
        while frac.len() < dscale {
            let d = if k < 0 {
                0
            } else {
                digits.get(k as usize).copied().unwrap_or(0)
            };
            frac.push_str(&format!("{d:04}"));
            k += 1;
        }
        frac.truncate(dscale);
        out.push_str(&frac);
    }
    Ok(out)
}

/// `time` читаем из микросекунд от полуночи: PostgreSQL допускает `24:00:00`,
/// а `chrono::NaiveTime` такое значение не представляет.
#[derive(Debug)]
struct PgTime(String);

impl<'a> FromSql<'a> for PgTime {
    fn from_sql(
        _: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        if raw.len() != 8 {
            return Err("time: ожидается 8 байт".into());
        }
        let us = i64::from_be_bytes(raw.try_into().unwrap());
        if us < 0 {
            return Err(format!("time: отрицательное значение {us}").into());
        }
        let (h, m, s, frac) = (
            us / 3_600_000_000,
            us / 60_000_000 % 60,
            us / 1_000_000 % 60,
            us % 1_000_000,
        );
        let mut out = format!("{h:02}:{m:02}:{s:02}");
        if frac > 0 {
            out.push_str(format!(".{frac:06}").trim_end_matches('0'));
        }
        Ok(PgTime(out))
    }
    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIME
    }
}

/// `uuid` без дополнительной зависимости: 16 байт в каноническую запись.
#[derive(Debug)]
struct PgUuid(String);

impl<'a> FromSql<'a> for PgUuid {
    fn from_sql(
        _: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        if raw.len() != 16 {
            return Err("uuid: ожидается 16 байт".into());
        }
        let hex: String = raw.iter().map(|b| format!("{b:02x}")).collect();
        Ok(PgUuid(format!(
            "{}-{}-{}-{}-{}",
            &hex[0..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..32]
        )))
    }
    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn num(ndigits: i16, weight: i16, sign: u16, dscale: u16, digits: &[i16]) -> Vec<u8> {
        let mut v = Vec::new();
        v.extend_from_slice(&ndigits.to_be_bytes());
        v.extend_from_slice(&weight.to_be_bytes());
        v.extend_from_slice(&sign.to_be_bytes());
        v.extend_from_slice(&dscale.to_be_bytes());
        for d in digits {
            v.extend_from_slice(&d.to_be_bytes());
        }
        v
    }

    #[test]
    fn numeric_keeps_scale() {
        assert_eq!(
            numeric_text(&num(2, 0, 0, 4, &[123, 4500])).unwrap(),
            "123.4500"
        );
        assert_eq!(
            numeric_text(&num(1, -1, 0x4000, 4, &[1])).unwrap(),
            "-0.0001"
        );
        assert_eq!(numeric_text(&num(0, 0, 0, 0, &[])).unwrap(), "0");
        assert_eq!(numeric_text(&num(1, 1, 0, 0, &[1])).unwrap(), "10000");
    }

    #[test]
    fn names_are_checked() {
        assert!(table_source("").is_err());
        assert!(table_source("a.b.c").is_err());
        assert!(table_source("orders; drop table x").is_err());
        assert_eq!(
            table_source("public.orders").unwrap(),
            "public.orders AS __s"
        );
        assert_eq!(table_source("\"Orders\"").unwrap(), "\"Orders\" AS __s");
        assert!(query_source("  ").is_err());
        assert!(query_source("select 1; select 2").is_err());
        assert!(query_source("delete from orders").is_err());
        assert_eq!(query_source("SELECT 1;").unwrap(), "(SELECT 1) AS __s");
    }
}
