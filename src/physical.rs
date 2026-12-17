//! Физические строки черновика и `content_hash` части (протокол истории TypeQL v2).
//!
//! Модуль отвечает за три вещи.
//!
//! 1. Кодирование значений физической строки в текст по контракту протокола:
//!    `cell(tag, value)` → `row(r)` → сортировка хэшей строк → блоки по
//!    [`HASH_BLOCK_ROWS`] → `content_hash` части.
//! 2. Сборку блоков физических строк для черновика ([`block`]).
//! 3. Независимую локальную проверку переданного: [`check_row`], [`check_block`],
//!    [`part_content_hash`].
//!
//! Колонки физической строки — `_batch_id`, `id`, `revision` и поля ветви в
//! порядке [`BranchSchema::fields`]. Имена технические и регистрозависимые
//! ([`model::F_BATCH_ID`], [`model::F_ID`], [`model::F_REVISION`]); в Snowflake
//! их записывают в кавычках, чтобы сохранить регистр. Порядок хэширования —
//! по возрастанию байтов UTF-8 имён, он не совпадает с порядком записи:
//! для ветви с полем `NOTE` это `NOTE, _batch_id, id, revision`.
//!
//! ## Метки и профили
//!
//! Метка (`tag`) зависит только от значения и объявленного типа поля, но не от
//! профиля хранения, поэтому SQLite и Snowflake дают на одних и тех же данных
//! один и тот же `content_hash`. Профиль влияет только на физический тип
//! колонки ([`layout`]).
//!
//! | `FieldType` | `tag` | Snowflake | SQLite |
//! |---|---|---|---|
//! | `Int`, `Bool` | `INTEGER` | `NUMBER(38,0)`, `BOOLEAN` | `INTEGER` |
//! | `Text`, `Json` | `TEXT` | `VARCHAR` | `TEXT` |
//! | `Timestamp` | `TEXT` | `TIMESTAMP_TZ(9)` | `TEXT` |
//! | `Decimal` | `TEXT` | `VARCHAR` (точный текст) | `TEXT` |
//! | `Float` | `REAL` | — | `REAL` |
//!
//! `Float` пишется битами binary64 и в Snowflake не поддержан: тип `DOUBLE`
//! требует текста `TO_VARCHAR(x, 'TME')`, а `DECFLOAT` — `TO_VARCHAR(x)`.
//! Локально эти функции точно не воспроизводятся, поэтому [`layout`] для такой
//! колонки возвращает ошибку, и публикация в Snowflake останавливается.
//! `Decimal` хранится точным текстом; соответствие ему `NUMBER(p,s)` или
//! `DECFLOAT` — предмет согласования с разработчиками TypeQL (docs/typeql.md).
//!
//! ## Точность и полнота
//!
//! Кодирование значения всегда точное и воспроизводимое: числа берутся
//! литералом (`serde_json` с `arbitrary_precision`), время — с девятью знаками
//! доли секунды в UTC, текст — байт в байт без нормализации Unicode. Метка
//! следует фактическому классу значения, как в SQLite; объявленный тип задаёт
//! метку для `NULL` и выбирает точный текст для `Decimal` и `Timestamp`.
//! Поэтому [`row_hash`] не теряет точность и на записи, нарушающей контракт
//! ветви. Сам контракт проверяет отдельная строгая функция [`check_row`]:
//! хэш никогда не «чинит» данные молча, а нарушение видно явной ошибкой.

use crate::model::{
    self, BranchSchema, Field, FieldType, Id, PartBlock, PartSummary, PhysicalRow, Revision,
};
use anyhow::{Result, bail, ensure};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Размер блока хэшей строк в формуле `content_hash` протокола.
pub const HASH_BLOCK_ROWS: usize = 4096;

// ---------------------------------------------------------------------------
// Хэши протокола
// ---------------------------------------------------------------------------

fn hex32(d: [u8; 32]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = [0u8; 64];
    for (i, b) in d.iter().enumerate() {
        out[2 * i] = DIGITS[(b >> 4) as usize];
        out[2 * i + 1] = DIGITS[(b & 0x0f) as usize];
    }
    // Все байты из таблицы — ASCII, поэтому срез корректный UTF-8.
    String::from_utf8(out.to_vec()).expect("hex-цифры ASCII")
}

/// `H(s)`: SHA-256 от байтов UTF-8, 64 шестнадцатеричные цифры нижнего регистра.
fn h(s: &str) -> String {
    hex32(Sha256::digest(s.as_bytes()).into())
}

/// `cell(tag, NULL) = H(tag + ":-")`, `cell(tag, value) = H(tag + ":" + H(value))`.
fn cell(tag: Tag, value: Option<&str>) -> String {
    match value {
        None => h(&format!("{}:-", tag.as_str())),
        Some(v) => h(&format!("{}:{}", tag.as_str(), h(v))),
    }
}

/// `content_hash` по готовым хэшам строк части.
///
/// Сортировка по возрастанию ASCII с сохранением кратности, затем блоки по
/// [`HASH_BLOCK_ROWS`] записей (последний может быть неполным), `H` от склейки
/// каждого блока и `H` от склейки хэшей блоков. Пустая часть даёт `H("")`.
/// Порядок строк во входе значения не имеет — срез сортируется на месте.
pub fn part_hash(hashes: &mut [String]) -> String {
    hashes.sort_unstable();
    let mut outer = String::with_capacity(hashes.len().div_ceil(HASH_BLOCK_ROWS) * 64);
    for chunk in hashes.chunks(HASH_BLOCK_ROWS) {
        outer.push_str(&h(&chunk.concat()));
    }
    h(&outer)
}

/// Допустим ли текст как `BATCHES.content_hash`: ровно 64 символа `[0-9a-f]`.
/// Отсутствующее поле, `NULL`, пустая строка и верхний регистр приём блокируют.
pub fn is_content_hash(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

// ---------------------------------------------------------------------------
// Метки и кодирование значений
// ---------------------------------------------------------------------------

/// Метка типа ячейки в формуле хэша.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tag {
    Integer,
    Text,
    Real,
}

impl Tag {
    pub fn as_str(self) -> &'static str {
        match self {
            Tag::Integer => "INTEGER",
            Tag::Text => "TEXT",
            Tag::Real => "REAL",
        }
    }
}

/// Профиль физического хранения. На `content_hash` не влияет.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profile {
    Snowflake,
    Sqlite,
}

/// Метка колонки для `NULL`: предпочтительный тип колонки.
fn null_tag(ty: FieldType) -> Tag {
    match ty {
        FieldType::Int | FieldType::Bool => Tag::Integer,
        FieldType::Float => Tag::Real,
        FieldType::Decimal | FieldType::Text | FieldType::Timestamp | FieldType::Json => Tag::Text,
    }
}

/// Канонический десятичный текст целого: без ведущих нулей и плюса, ноль — `0`.
/// `None`, если текст не целое число.
fn canonical_int(s: &str) -> Option<String> {
    let (sign, digits) = match s.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", s.strip_prefix('+').unwrap_or(s)),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        return Some("0".to_string());
    }
    Some(format!("{sign}{trimmed}"))
}

/// Текст момента: `YYYY-MM-DDTHH:MM:SS.fffffffffZ` в UTC, девять знаков доли секунды.
fn utc_nanos(t: &chrono::DateTime<chrono::Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
}

/// Ячейка значения нагрузки. Метка следует фактическому классу значения,
/// объявленный тип задаёт метку `NULL` и точный текст для `Decimal`, `Json`
/// и `Timestamp`.
fn payload_cell(ty: FieldType, v: &Value) -> (Tag, Option<String>) {
    // Колонка JSON физически хранится текстом (`VARCHAR`), поэтому любое
    // непустое значение кодируется своим JSON-представлением. Иначе `true` и
    // `1` дали бы одну ячейку `INTEGER:1`, `{}` совпало бы со строкой `"{}"`,
    // а число могло бы округлиться до binary64. SQL `NULL` остаётся отдельным
    // значением: он не равен ни JSON-литералу `null`, ни пустой строке.
    if ty == FieldType::Json && !v.is_null() {
        return (Tag::Text, Some(json_text(v)));
    }
    match v {
        Value::Null => (null_tag(ty), None),
        Value::Bool(b) => (Tag::Integer, Some((if *b { "1" } else { "0" }).to_string())),
        Value::Number(n) => {
            let literal = n.to_string();
            if ty == FieldType::Decimal {
                // Десятичное хранится точным текстом: двоичное представление его исказило бы.
                return (Tag::Text, Some(literal));
            }
            match canonical_int(&literal) {
                Some(int) => (Tag::Integer, Some(int)),
                // Биты binary64, старший байт первым.
                None => match n.as_f64() {
                    Some(x) => (Tag::Real, Some(format!("{:016x}", x.to_bits()))),
                    None => (Tag::Text, Some(literal)),
                },
            }
        }
        Value::String(s) => {
            if ty == FieldType::Timestamp
                && let Ok(t) = chrono::DateTime::parse_from_rfc3339(s)
            {
                return (Tag::Text, Some(utc_nanos(&t.with_timezone(&chrono::Utc))));
            }
            // Точный текст, включая пробелы и нулевые байты, без нормализации Unicode.
            (Tag::Text, Some(s.clone()))
        }
        // Составное значение в колонке не-JSON: тот же канонический текст.
        other => (Tag::Text, Some(json_text(other))),
    }
}

/// Канонический текст значения JSON. Ключи объектов отсортированы на всех
/// уровнях вложенности (с `serde_json/preserve_order`, который транзитивно
/// включает `bson`, порядок иначе зависел бы от набора фич), числа берутся
/// литералом (`arbitrary_precision`), поэтому текст воспроизводим и точен.
pub(crate) fn json_text(v: &Value) -> String {
    let mut sorted = v.clone();
    sorted.sort_all_objects();
    sorted.to_string()
}

fn batch_cell(batch_id: &str) -> (Tag, Option<String>) {
    match canonical_int(batch_id) {
        Some(int) => (Tag::Integer, Some(int)),
        None => (Tag::Text, Some(batch_id.to_string())),
    }
}

fn id_cell(id: &Id) -> (Tag, Option<String>) {
    match id {
        Id::Int(i) => (Tag::Integer, Some(i.to_string())),
        Id::Text(s) => (Tag::Text, Some(s.clone())),
    }
}

fn revision_cell(rev: &Revision) -> (Tag, Option<String>) {
    match rev {
        Revision::Int(i) => (Tag::Integer, Some(i.to_string())),
        Revision::Time(t) => (Tag::Text, Some(utc_nanos(t))),
    }
}

/// Ячейки физической строки в порядке записи: `_batch_id`, `id`, `revision`, поля ветви.
/// Лишние значения строки сохраняются под синтетическими именами, чтобы расхождение
/// с раскладкой меняло хэш, а не исчезало молча; [`check_row`] такую строку отклоняет.
fn cells(schema: &BranchSchema, row: &PhysicalRow) -> Vec<(String, Tag, Option<String>)> {
    let mut out: Vec<(String, Tag, Option<String>)> = Vec::with_capacity(3 + row.values.len());
    let (tag, text) = batch_cell(&row.batch_id);
    out.push((model::F_BATCH_ID.to_string(), tag, text));
    let (tag, text) = id_cell(&row.id);
    out.push((model::F_ID.to_string(), tag, text));
    let (tag, text) = revision_cell(&row.revision);
    out.push((model::F_REVISION.to_string(), tag, text));
    for (i, v) in row.values.iter().enumerate() {
        match schema.fields.get(i) {
            Some(f) => {
                let (tag, text) = payload_cell(f.ty, v);
                out.push((f.name.clone(), tag, text));
            }
            None => {
                let (tag, text) = payload_cell(FieldType::Json, v);
                out.push((format!("?{i}"), tag, text));
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Физические строки и блоки
// ---------------------------------------------------------------------------

/// Одна физическая строка: `_batch_id`, `id`, `revision` и значения ветви
/// в порядке [`BranchSchema::fields`].
pub fn row(batch_id: &str, rec_id: &Id, rev: &Revision, values: Vec<Value>) -> PhysicalRow {
    PhysicalRow {
        batch_id: batch_id.to_string(),
        id: rec_id.clone(),
        revision: rev.clone(),
        values,
    }
}

/// `row(r)`: ячейки в порядке имён колонок, затем `H` от их склейки.
///
/// Возвращает `Result` ради единого интерфейса с вызывающими; кодирование
/// значений полное, поэтому ошибки здесь нет — контракт строки проверяет
/// [`check_row`].
pub fn row_hash(schema: &BranchSchema, row: &PhysicalRow) -> Result<String> {
    Ok(row_digest(schema, row))
}

fn row_digest(schema: &BranchSchema, row: &PhysicalRow) -> String {
    let mut cs = cells(schema, row);
    // Имена упорядочены по возрастанию байтов UTF-8 с учётом регистра.
    cs.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    let mut joined = String::with_capacity(cs.len() * 64);
    for (_, tag, text) in &cs {
        joined.push_str(&cell(*tag, text.as_deref()));
    }
    h(&joined)
}

/// `content_hash` части: по всем её физическим строкам с техническими полями,
/// включая `_batch_id`, с учётом кратности. Расчёт идёт до декодирования по
/// `columns`, проверки повторов и выбора последней ревизии.
pub fn content_hash(schema: &BranchSchema, rows: &[PhysicalRow]) -> String {
    let mut hashes: Vec<String> = rows.iter().map(|r| row_digest(schema, r)).collect();
    part_hash(&mut hashes)
}

/// Собрать блок строк для записи в черновик и посчитать его хэш.
///
/// Блок — единица записи черновика, а не единица протокола. Его `content_hash`
/// считается по той же формуле, что и у части, но только по строкам блока: он
/// проверяет целостность передачи этого блока. `content_hash` всей части
/// считается по всем её блокам ([`part_content_hash`]) — совпадения одного
/// блока недостаточно, чтобы принять часть.
pub fn block(schema: &BranchSchema, seq: u32, rows: Vec<PhysicalRow>) -> PartBlock {
    let content_hash = content_hash(schema, &rows);
    PartBlock {
        version: schema.version,
        schema_version: schema.schema_version,
        table: schema.table.clone(),
        seq,
        rows,
        content_hash,
    }
}

/// Передаваемый вид физической строки: именованные значения колонок в порядке
/// записи, как в [`layout`].
///
/// Это то, что уходит в целевую таблицу: `"_batch_id"` — целое, `"id"` и
/// `"revision"` — целое или текст по своему классу, дальше поля ветви. Значения
/// точно те же, по которым считался [`row_hash`]: целые передаются числом без
/// промежуточного округления, десятичные, JSON и моменты — текстом, `NULL`
/// остаётся `NULL`. Поэтому пакет можно проверить локально: по проекции
/// восстанавливается тот же хэш строки.
pub fn projection(schema: &BranchSchema, row: &PhysicalRow) -> Result<Vec<(String, Value)>> {
    check_row(schema, row)?;
    let mut out = Vec::with_capacity(3 + row.values.len());
    for (name, tag, text) in cells(schema, row) {
        let value = match (tag, text) {
            (_, None) => Value::Null,
            // Целое передаём числом: текст литерала разбирается без потери разрядов.
            (Tag::Integer, Some(t)) => serde_json::from_str(&t)
                .map_err(|e| anyhow::anyhow!("колонка {name}: целое `{t}` не передаётся: {e}"))?,
            // Биты binary64 восстанавливают ровно то же значение.
            (Tag::Real, Some(t)) => {
                let bits = u64::from_str_radix(&t, 16)
                    .map_err(|e| anyhow::anyhow!("колонка {name}: биты `{t}`: {e}"))?;
                serde_json::Number::from_f64(f64::from_bits(bits))
                    .map(Value::Number)
                    .ok_or_else(|| {
                        anyhow::anyhow!("колонка {name}: значение REAL не передаётся как число")
                    })?
            }
            (Tag::Text, Some(t)) => Value::String(t),
        };
        out.push((name, value));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Строгая проверка контракта
// ---------------------------------------------------------------------------

fn check_value(f: &Field, v: &Value) -> Result<()> {
    if v.is_null() {
        ensure!(
            f.nullable,
            "поле {}: NULL запрещён контрактом ветви",
            f.name
        );
        return Ok(());
    }
    ensure!(
        f.ty.accepts(v),
        "поле {}: значение {v} не подходит типу {:?}",
        f.name,
        f.ty
    );
    // Текст в десятичной колонке обязан быть числовым литералом — это
    // проверяет сам `FieldType::accepts`, повторной проверки здесь нет.
    Ok(())
}

/// Строгая проверка физической строки по контракту ветви.
///
/// `_batch_id` — десятичное целое, значений ровно столько же, сколько полей
/// ветви, `NULL` только в `nullable`, типы по `FieldType::accepts`.
/// `id` и `revision` не могут быть NULL по самим типам [`Id`] и [`Revision`].
pub fn check_row(schema: &BranchSchema, row: &PhysicalRow) -> Result<()> {
    ensure!(
        canonical_int(&row.batch_id).as_deref() == Some(row.batch_id.as_str()),
        "{} = `{}` не десятичное целое",
        model::F_BATCH_ID,
        row.batch_id
    );
    ensure!(
        row.values.len() == schema.fields.len(),
        "часть {}: в строке {} значений, в раскладке {} колонок",
        schema.table,
        row.values.len(),
        schema.fields.len()
    );
    for (f, v) in schema.fields.iter().zip(&row.values) {
        check_value(f, v)?;
    }
    Ok(())
}

/// Независимая проверка полученного блока: принадлежность части, единый
/// `_batch_id`, строгий контракт каждой строки и пересчитанный `content_hash`.
pub fn check_block(schema: &BranchSchema, block: &PartBlock) -> Result<()> {
    ensure!(
        block.version == schema.version
            && block.schema_version == schema.schema_version
            && block.table == schema.table,
        "блок {} части {} не соответствует закреплённому формату ветви {}",
        block.seq,
        block.table,
        schema.version
    );
    ensure!(
        is_content_hash(&block.content_hash),
        "блок {} части {}: хэш не является 64 символами [0-9a-f]",
        block.seq,
        block.table
    );
    for (n, r) in block.rows.iter().enumerate() {
        check_row(schema, r).map_err(|e| e.context(format!("блок {}, строка {n}", block.seq)))?;
        ensure!(
            r.batch_id == block.rows[0].batch_id,
            "блок {} части {}: строки разных поставок ({} и {})",
            block.seq,
            block.table,
            block.rows[0].batch_id,
            r.batch_id
        );
    }
    ensure!(
        content_hash(schema, &block.rows) == block.content_hash,
        "блок {} части {}: хэш не совпал с пересчитанным",
        block.seq,
        block.table
    );
    Ok(())
}

/// Пересчитать `content_hash` всей части по её блокам, ничего не принимая на
/// веру, кроме самих блоков.
///
/// Проверяет каждый блок, непрерывность и порядок `seq` с нуля и единый
/// `_batch_id` по всей части. Пустая часть (без блоков или с пустым блоком)
/// даёт `H("")`. Хэш считается по глобально отсортированным хэшам строк всей
/// части, поэтому разбиение на блоки записи на него не влияет.
pub fn part_content_hash(schema: &BranchSchema, blocks: &[PartBlock]) -> Result<String> {
    let mut hashes: Vec<String> = Vec::new();
    let mut batch: Option<&str> = None;
    for (n, b) in blocks.iter().enumerate() {
        ensure!(
            b.seq as usize == n,
            "часть {}: блок с seq {} на месте {n}",
            schema.table,
            b.seq
        );
        check_block(schema, b)?;
        for r in &b.rows {
            match batch {
                None => batch = Some(&r.batch_id),
                Some(expected) => ensure!(
                    expected == r.batch_id,
                    "часть {}: строки поставок {expected} и {}",
                    schema.table,
                    r.batch_id
                ),
            }
            hashes.push(row_hash(schema, r)?);
        }
    }
    Ok(part_hash(&mut hashes))
}

/// Пересчитать сведения о части по её блокам: состав, число строк и
/// `content_hash` всей части.
pub fn part_summary(schema: &BranchSchema, blocks: &[PartBlock]) -> Result<PartSummary> {
    let content_hash = part_content_hash(schema, blocks)?;
    Ok(PartSummary {
        version: schema.version,
        schema_version: schema.schema_version,
        table: schema.table.clone(),
        blocks: blocks.len() as u32,
        rows: blocks.iter().map(|b| b.rows.len()).sum(),
        content_hash,
    })
}

/// Сверить объявленную часть с пересчитанной по полученным блокам.
///
/// Объявленному `content_hash` не доверяем: часть пересчитывается целиком и
/// обязана совпасть с объявленной по всем полям. Пропуск блока, лишний блок,
/// другое число строк и недопустимый формат хэша блокируют приём части
/// целиком, даже если остальные блоки совпали.
pub fn check_part(
    schema: &BranchSchema,
    blocks: &[PartBlock],
    declared: &PartSummary,
) -> Result<()> {
    ensure!(
        is_content_hash(&declared.content_hash),
        "часть {}: content_hash не является 64 символами [0-9a-f]",
        declared.table
    );
    let computed = part_summary(schema, blocks)?;
    ensure!(
        computed == *declared,
        "часть {}: пересчитано {computed:?}, объявлено {declared:?}",
        declared.table
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Физическая раскладка
// ---------------------------------------------------------------------------

pub(crate) fn field_sql(ty: FieldType, profile: Profile) -> Result<&'static str> {
    Ok(match (profile, ty) {
        (Profile::Snowflake, FieldType::Int) => "NUMBER(38,0)",
        (Profile::Snowflake, FieldType::Bool) => "BOOLEAN",
        (Profile::Snowflake, FieldType::Timestamp) => "TIMESTAMP_TZ(9)",
        (Profile::Snowflake, FieldType::Text | FieldType::Json | FieldType::Decimal) => "VARCHAR",
        (Profile::Snowflake, FieldType::Float) => bail!(
            "колонка типа Float требует Snowflake DOUBLE с текстом TO_VARCHAR(x, 'TME'); \
             локально он не воспроизводится, публикация остановлена"
        ),
        (Profile::Sqlite, FieldType::Int | FieldType::Bool) => "INTEGER",
        (Profile::Sqlite, FieldType::Float) => "REAL",
        (
            Profile::Sqlite,
            FieldType::Text | FieldType::Json | FieldType::Decimal | FieldType::Timestamp,
        ) => "TEXT",
    })
}

/// Физическая раскладка части в порядке записи: имя колонки и её тип в профиле.
///
/// Типы `id` и `revision` берутся из образца строки: ключ бывает целым или
/// текстовым, курсор — целым или моментом. Имена возвращаются в точном
/// регистре; в Snowflake их пишут в кавычках.
pub fn layout(
    schema: &BranchSchema,
    sample: &PhysicalRow,
    profile: Profile,
) -> Result<Vec<(String, &'static str)>> {
    let int = field_sql(FieldType::Int, profile)?;
    let text = field_sql(FieldType::Text, profile)?;
    let ts = field_sql(FieldType::Timestamp, profile)?;
    let mut out = vec![
        (model::F_BATCH_ID.to_string(), int),
        (
            model::F_ID.to_string(),
            match sample.id {
                Id::Int(_) => int,
                Id::Text(_) => text,
            },
        ),
        (
            model::F_REVISION.to_string(),
            match sample.revision {
                Revision::Int(_) => int,
                Revision::Time(_) => ts,
            },
        ),
    ];
    for f in &schema.fields {
        out.push((f.name.clone(), field_sql(f.ty, profile)?));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Тесты
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::str::FromStr;

    const EMPTY_PART: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    fn field(name: &str, ty: FieldType, nullable: bool) -> Field {
        Field {
            name: name.to_string(),
            ty,
            nullable,
            default: None,
            aliases: Vec::new(),
        }
    }

    fn schema(version: i64, table: &str, fields: Vec<Field>) -> BranchSchema {
        BranchSchema {
            version,
            schema_version: version,
            table: table.to_string(),
            fields,
            ignore: Vec::new(),
            forbid: Vec::new(),
        }
    }

    /// Ветвь Deleted: только `_batch_id`, `id`, `revision`.
    fn deleted() -> BranchSchema {
        schema(0, "DEALS_DELETED", Vec::new())
    }

    /// Ветвь с текстовой колонкой: порядок хэширования `NOTE, _batch_id, id, revision`.
    fn noted() -> BranchSchema {
        schema(1, "DEALS_V1", vec![field("NOTE", FieldType::Text, true)])
    }

    fn r3(batch: &str, id: i64, rev: i64) -> PhysicalRow {
        row(batch, &Id::Int(id), &Revision::Int(rev), Vec::new())
    }

    fn r4(batch: &str, id: i64, rev: i64, note: Value) -> PhysicalRow {
        row(batch, &Id::Int(id), &Revision::Int(rev), vec![note])
    }

    // --- контрольный пример с целыми --------------------------------------

    #[test]
    fn reference_row_and_single_block() {
        // R из DEALS_DELETED: _batch_id, id, revision = 2, 17, 20.
        let rh = row_hash(&deleted(), &r3("2", 17, 20)).unwrap();
        assert_eq!(
            rh,
            "4bef4119b9f77578dc4ed8e6eeb978446aabe6ee9ee67c155a7c51a48682050c"
        );
        assert_eq!(
            h(&rh),
            "809587f82f1faf5d1fa6c686dbfdf28c6505b350259a3f951a87e1fc0698647a"
        );
    }

    #[test]
    fn reference_integer_part_hashes() {
        let s = deleted();
        let r = r3("2", 17, 20);
        let t = r3("2", 19, 21);
        assert_eq!(content_hash(&s, &[]), EMPTY_PART);
        assert_eq!(
            content_hash(&s, std::slice::from_ref(&r)),
            "e4a101c9bfeb7461c92516b368dc0ad15f5eccad3787d5999b6f2d6b06c7d87c"
        );
        assert_eq!(
            content_hash(&s, &[r3("2", 17, 21)]),
            "2aa6ad0f0cd1e375c9086ddf8008596229915bb19ca957ef0d41d6582f1bf5b0"
        );
        let two = "108b2957fccfb258a4e1bff750f2b92f0f2b3cff4e88627a62ac0050f86501c1";
        assert_eq!(content_hash(&s, &[r.clone(), t.clone()]), two);
        assert_eq!(content_hash(&s, &[t.clone(), r.clone()]), two);
        assert_eq!(
            content_hash(&s, &[r.clone(), r.clone(), t]),
            "7f3f1d372c6ca89fc58e68fd82b1b116304d13f079de84d8954d650f18c7708d"
        );
        assert_eq!(
            content_hash(&s, &vec![r.clone(); 4096]),
            "29339ab642260b2ae896fed232817552f0e69c8007de3b6ae28f09b5f1ebc9e2"
        );
        assert_eq!(
            content_hash(&s, &vec![r; 4097]),
            "cea4828424178b615e755543513c3e63671a9fdbc634738b45cdcfc1ca378e60"
        );
    }

    // --- контрольный пример с текстом и пропусками ------------------------

    fn abcd() -> [PhysicalRow; 4] {
        [
            r4("7", 17, 10, json!("ёж")),
            r4("7", 18, 20, Value::Null),
            r4("7", 18, 20, json!("")),
            row(
                "7",
                &Id::Int(-1),
                &Revision::Int(9007199254740993),
                vec![json!("a\u{0}b")],
            ),
        ]
    }

    #[test]
    fn reference_text_rows() {
        let s = noted();
        let [a, b, c, d] = abcd();
        // Отпечаток строки A до разбиения на блоки.
        assert_eq!(
            row_hash(&s, &a).unwrap(),
            "0ded8ce7435ede2e09ae65f345cf08b077b95ba5ae693d9a714be05345a2149c"
        );
        assert_eq!(
            h(&row_hash(&s, &a).unwrap()),
            "e048efd1a688dc1eea0c8df43e48bc190462aba0621ab1282e959f4aa4608631"
        );
        assert_eq!(content_hash(&s, &[]), EMPTY_PART);
        assert_eq!(
            content_hash(&s, std::slice::from_ref(&a)),
            "a2e9a0cbc03ce1ecc3d8153987f43a65a906184b58614029d94697eff1c6b413"
        );
        assert_eq!(
            content_hash(&s, std::slice::from_ref(&b)),
            "e065a69dde2992444ec60045fa183a09199f7cc9805f28eb003d7d4f52395c10"
        );
        assert_eq!(
            content_hash(&s, &[c]),
            "6ce1451435526a2129a57fb8b288f3b7f25eb495f723b8eed00f8c846fd5726b"
        );
        assert_eq!(
            content_hash(&s, &[d]),
            "6540128d9bc0ad575e92357f96e993033f8f0a3038de627a4d99bff89e16e1b0"
        );
        let ab = "43403101eaea4d7cbbbf0f2b4a4cd0be57f9d481136e1aaf23784eb4685b2236";
        assert_eq!(content_hash(&s, &[a.clone(), b.clone()]), ab);
        assert_eq!(content_hash(&s, &[b.clone(), a.clone()]), ab);
        assert_eq!(
            content_hash(&s, &[a.clone(), a.clone(), b]),
            "749ea98b039ac793b071f12bfffd22201b89124109b8ba1003d7db925d6bfa99"
        );
        assert_eq!(
            content_hash(&s, &vec![a; 4097]),
            "bfeee46e2210fb8e457f83e7d7dddb1b2f35e6fdd43da277c1b7b996b6a48c4e"
        );
    }

    #[test]
    fn hash_order_is_by_column_name_not_by_write_order() {
        let s = noted();
        let cs = {
            let mut cs = cells(&s, &r4("7", 17, 10, json!("ёж")));
            cs.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
            cs
        };
        let names: Vec<&str> = cs.iter().map(|c| c.0.as_str()).collect();
        assert_eq!(names, vec!["NOTE", "_batch_id", "id", "revision"]);
    }

    #[test]
    fn null_differs_from_empty_string_and_from_word_null() {
        let s = noted();
        let null = content_hash(&s, &[r4("7", 18, 20, Value::Null)]);
        let empty = content_hash(&s, &[r4("7", 18, 20, json!(""))]);
        let word = content_hash(&s, &[r4("7", 18, 20, json!("NULL"))]);
        assert_ne!(null, empty);
        assert_ne!(null, word);
        assert_ne!(empty, word);
    }

    #[test]
    fn multiplicity_matters() {
        let s = deleted();
        let r = r3("2", 17, 20);
        assert_ne!(
            content_hash(&s, std::slice::from_ref(&r)),
            content_hash(&s, &[r.clone(), r])
        );
    }

    #[test]
    fn every_technical_column_is_hashed() {
        let s = deleted();
        // Другой номер поставки — другой хэш части.
        assert_ne!(
            content_hash(&s, &[r3("2", 17, 20)]),
            content_hash(&s, &[r3("3", 17, 20)])
        );
    }

    // --- кодирование значений ---------------------------------------------

    fn one(ty: FieldType, nullable: bool, v: Value) -> (Tag, Option<String>) {
        let s = schema(1, "T", vec![field("V", ty, nullable)]);
        let r = r4("1", 1, 1, v);
        let cs = cells(&s, &r);
        let c = cs.into_iter().find(|c| c.0 == "V").unwrap();
        (c.1, c.2)
    }

    #[test]
    fn value_encoding() {
        let text = |ty, v| one(ty, true, v).1.unwrap();
        // Целое: десятичная запись, ноль — `0`.
        assert_eq!(text(FieldType::Int, json!(0)), "0");
        assert_eq!(text(FieldType::Int, json!(-1)), "-1");
        assert_eq!(
            text(FieldType::Int, json!(9007199254740993i64)),
            "9007199254740993"
        );
        assert_eq!(one(FieldType::Int, true, json!(17)).0, Tag::Integer);
        // Логическое: 0 и 1 с меткой INTEGER.
        assert_eq!(
            one(FieldType::Bool, true, json!(false)),
            (Tag::Integer, Some("0".into()))
        );
        assert_eq!(
            one(FieldType::Bool, true, json!(true)),
            (Tag::Integer, Some("1".into()))
        );
        // Текст точный, без нормализации.
        assert_eq!(text(FieldType::Text, json!(" a\u{0}b ")), " a\u{0}b ");
        // Момент: девять знаков доли секунды в UTC.
        assert_eq!(
            text(
                FieldType::Timestamp,
                json!("2026-01-02T06:04:05.000000006+03:00")
            ),
            "2026-01-02T03:04:05.000000006Z"
        );
        assert_eq!(
            text(FieldType::Timestamp, json!("2026-01-02T03:04:05Z")),
            "2026-01-02T03:04:05.000000000Z"
        );
        // Десятичное — точным текстом, без двоичного представления.
        let big = "0.10000000000000000000000000001";
        let v: Value = serde_json::from_str(big).unwrap();
        assert_eq!(
            one(FieldType::Decimal, true, v),
            (Tag::Text, Some(big.into()))
        );
        assert_eq!(
            one(FieldType::Decimal, true, json!("12.50")),
            (Tag::Text, Some("12.50".into()))
        );
        // Float — биты binary64, старший байт первым.
        assert_eq!(
            one(FieldType::Float, true, json!(1.0f64)),
            (Tag::Real, Some("3ff0000000000000".into()))
        );
        assert_ne!(
            one(FieldType::Float, true, json!(0.0f64)),
            one(FieldType::Float, true, json!(-0.0f64))
        );
        // JSON — канонический текст с отсортированными ключами.
        assert_eq!(
            text(FieldType::Json, json!({"b": 1, "a": [1, null]})),
            r#"{"a":[1,null],"b":1}"#
        );
    }

    /// Канонизация обходит все уровни: порядок ключей во входной нагрузке
    /// не влияет ни на текст колонки JSON, ни на `content_hash` блока.
    #[test]
    fn nested_object_keys_are_canonical() {
        let direct = json!({"b": {"y": 1, "x": [{"q": 1, "p": 2}]}, "a": 0});
        let other = json!({"a": 0, "b": {"x": [{"p": 2, "q": 1}], "y": 1}});
        let text = |v| one(FieldType::Json, true, v).1.unwrap();
        assert_eq!(
            text(direct.clone()),
            r#"{"a":0,"b":{"x":[{"p":2,"q":1}],"y":1}}"#
        );
        assert_eq!(text(direct.clone()), text(other.clone()));
        // Составное значение в не-JSON колонке канонизируется так же.
        assert_eq!(
            one(FieldType::Text, true, direct.clone()),
            one(FieldType::Text, true, other.clone())
        );
        // `content_hash` блока не зависит от порядка ключей нагрузки.
        let s = schema(1, "V1", vec![field("PAYLOAD", FieldType::Json, true)]);
        assert_eq!(
            content_hash(&s, &[r4("1", 1, 1, direct)]),
            content_hash(&s, &[r4("1", 1, 1, other)])
        );
    }

    #[test]
    fn null_tag_follows_declared_type() {
        for (ty, tag) in [
            (FieldType::Int, Tag::Integer),
            (FieldType::Bool, Tag::Integer),
            (FieldType::Float, Tag::Real),
            (FieldType::Decimal, Tag::Text),
            (FieldType::Text, Tag::Text),
            (FieldType::Timestamp, Tag::Text),
            (FieldType::Json, Tag::Text),
        ] {
            assert_eq!(one(ty, true, Value::Null), (tag, None), "{ty:?}");
        }
        // NULL в колонках разных типов — разные ячейки.
        assert_ne!(
            one(FieldType::Int, true, Value::Null).0,
            one(FieldType::Text, true, Value::Null).0
        );
    }

    #[test]
    fn id_and_revision_tags_follow_their_class() {
        let s = deleted();
        let text_id = row("2", &Id::Text("17".into()), &Revision::Int(20), Vec::new());
        // Текстовый ключ `"17"` и целый 17 — разные состояния и разные хэши.
        assert_ne!(
            row_hash(&s, &text_id).unwrap(),
            row_hash(&s, &r3("2", 17, 20)).unwrap()
        );
        let t = Revision::parse_time("2026-01-02T03:04:05.000000006Z").unwrap();
        let by_time = row("2", &Id::Int(17), &t, Vec::new());
        assert_ne!(
            row_hash(&s, &by_time).unwrap(),
            row_hash(&s, &r3("2", 17, 20)).unwrap()
        );
        // Одно и то же время в другой зоне даёт ту же строку.
        let same = Revision::parse_time("2026-01-02T06:04:05.000000006+03:00").unwrap();
        assert_eq!(
            row_hash(&s, &row("2", &Id::Int(17), &same, Vec::new())).unwrap(),
            row_hash(&s, &by_time).unwrap()
        );
    }

    #[test]
    fn precision_is_kept_for_big_numbers() {
        // 2^53 + 1 не представимо в f64: текст обязан остаться точным.
        let v: Value = serde_json::from_str("9007199254740993").unwrap();
        assert_eq!(
            one(FieldType::Int, true, v),
            (Tag::Integer, Some("9007199254740993".into()))
        );
        let huge = "123456789012345678901234567890";
        let v: Value = serde_json::from_str(huge).unwrap();
        assert_eq!(
            one(FieldType::Int, true, v),
            (Tag::Integer, Some(huge.into()))
        );
    }

    // --- строгая проверка контракта ---------------------------------------

    #[test]
    fn check_row_accepts_valid_row() {
        check_row(&noted(), &r4("7", 17, 10, json!("ёж"))).unwrap();
        check_row(&deleted(), &r3("2", 17, 20)).unwrap();
    }

    #[test]
    fn check_row_rejects_contract_violations() {
        let s = noted();
        // Лишнее значение.
        assert!(
            check_row(
                &s,
                &row(
                    "7",
                    &Id::Int(1),
                    &Revision::Int(1),
                    vec![json!("a"), json!("b")]
                )
            )
            .is_err()
        );
        // Нехватка значений.
        assert!(check_row(&s, &r3("7", 1, 1)).is_err());
        // Неверный тип.
        assert!(check_row(&s, &r4("7", 1, 1, json!(5))).is_err());
        // NULL в non-nullable.
        let strict = schema(1, "T", vec![field("NOTE", FieldType::Text, false)]);
        assert!(check_row(&strict, &r4("7", 1, 1, Value::Null)).is_err());
        check_row(&s, &r4("7", 1, 1, Value::Null)).unwrap();
        // `_batch_id` не десятичное целое.
        for bad in ["", "007", "+7", "7a", "7.0"] {
            assert!(check_row(&s, &r4(bad, 1, 1, json!("x"))).is_err(), "{bad}");
        }
    }

    #[test]
    fn hash_stays_exact_on_contract_violation() {
        // Нарушение контракта не «чинится» молча: хэш различает такие строки,
        // а отбраковывает их check_row.
        let s = noted();
        let bad = r4("7", 1, 1, json!(5));
        assert!(check_row(&s, &bad).is_err());
        assert_ne!(
            row_hash(&s, &bad).unwrap(),
            row_hash(&s, &r4("7", 1, 1, json!("5"))).unwrap()
        );
    }

    // --- блоки и независимая проверка части -------------------------------

    fn blocks_of(s: &BranchSchema, rows: &[PhysicalRow], write: usize) -> Vec<PartBlock> {
        rows.chunks(write)
            .enumerate()
            .map(|(i, c)| block(s, i as u32, c.to_vec()))
            .collect()
    }

    #[test]
    fn part_hash_is_independent_of_block_split() {
        let s = noted();
        let rows = abcd().to_vec();
        let whole = content_hash(&s, &rows);
        for write in [1, 2, 3, 4, 1000] {
            let bs = blocks_of(&s, &rows, write);
            assert_eq!(
                part_content_hash(&s, &bs).unwrap(),
                whole,
                "write = {write}"
            );
        }
        // Последний неполный блок записан.
        let bs = blocks_of(&s, &rows, 3);
        assert_eq!(bs.len(), 2);
        assert_eq!(bs[1].rows.len(), 1);
    }

    #[test]
    fn empty_part_is_h_of_empty_string() {
        let s = noted();
        assert_eq!(part_content_hash(&s, &[]).unwrap(), EMPTY_PART);
        let empty_block = block(&s, 0, Vec::new());
        assert_eq!(empty_block.content_hash, EMPTY_PART);
        assert_eq!(
            part_content_hash(&s, std::slice::from_ref(&empty_block)).unwrap(),
            EMPTY_PART
        );
        // Пустая часть дельты: ни одного блока, но часть объявлена.
        let summary = part_summary(&s, &[]).unwrap();
        assert_eq!((summary.blocks, summary.rows), (0, 0));
        assert_eq!(summary.content_hash, EMPTY_PART);
        check_part(&s, &[], &summary).unwrap();
    }

    #[test]
    fn block_carries_fixed_branch_format() {
        let s = noted();
        let b = block(&s, 3, vec![r4("7", 17, 10, json!("ёж"))]);
        assert_eq!((b.version, b.schema_version, b.seq), (1, 1, 3));
        assert_eq!(b.table, "DEALS_V1");
        assert!(is_content_hash(&b.content_hash));
        check_block(&s, &b).unwrap();
        // Чужая ветвь в том же блоке не принимается.
        assert!(check_block(&deleted(), &b).is_err());
    }

    #[test]
    fn declared_part_must_match_received_blocks() {
        let s = noted();
        let rows = abcd().to_vec();
        let blocks = blocks_of(&s, &rows, 2);
        let declared = part_summary(&s, &blocks).unwrap();
        assert_eq!(declared.content_hash, content_hash(&s, &rows));
        assert_eq!((declared.blocks, declared.rows), (2, 4));
        check_part(&s, &blocks, &declared).unwrap();
        // Пропуск блока блокирует приём всей части, хотя первый блок совпал.
        assert!(check_part(&s, &blocks[..1], &declared).is_err());
        // Лишний блок — тоже расхождение состава.
        let mut extra = blocks.clone();
        extra.push(block(&s, 2, vec![r4("7", 20, 30, json!("x"))]));
        assert!(check_part(&s, &extra, &declared).is_err());
        // Подмена числа строк в сводке.
        let mut wrong = declared.clone();
        wrong.rows = 1;
        assert!(check_part(&s, &blocks, &wrong).is_err());
        // Недопустимый формат объявленного хэша.
        let mut empty = declared;
        empty.content_hash = String::new();
        assert!(check_part(&s, &blocks, &empty).is_err());
    }

    #[test]
    fn tampered_block_is_detected() {
        let s = noted();
        let rows = abcd().to_vec();
        let mut bs = blocks_of(&s, &rows, 2);
        let good = content_hash(&s, &rows);

        // Подмена значения ловится собственным хэшем блока.
        let mut tampered = bs.clone();
        tampered[1].rows[0].values[0] = json!("подмена");
        assert!(check_block(&s, &tampered[1]).is_err());
        assert!(part_content_hash(&s, &tampered).is_err());

        // Даже с пересчитанным хэшем блока расходится хэш всей части.
        let fixed = block(&s, 1, tampered[1].rows.clone());
        tampered[1] = fixed;
        assert_ne!(part_content_hash(&s, &tampered).unwrap(), good);

        // Потерянный блок: состав частей не сходится с объявленным хэшем.
        let mut lost = bs.clone();
        lost.pop();
        assert_ne!(part_content_hash(&s, &lost).unwrap(), good);

        // Переставленные блоки: нарушен порядок seq.
        let mut swapped = bs.clone();
        swapped.swap(0, 1);
        assert!(part_content_hash(&s, &swapped).is_err());

        // Повторная передача блока: seq дублируется.
        let mut doubled = bs.clone();
        doubled.push(bs[1].clone());
        assert!(part_content_hash(&s, &doubled).is_err());

        // Строка чужой поставки внутри части.
        bs[0].rows[0].batch_id = "8".to_string();
        bs[0] = block(&s, 0, bs[0].rows.clone());
        assert!(part_content_hash(&s, &bs).is_err());
    }

    #[test]
    fn content_hash_format_is_checked() {
        assert!(is_content_hash(EMPTY_PART));
        assert!(!is_content_hash(""));
        assert!(!is_content_hash(&EMPTY_PART.to_uppercase()));
        assert!(!is_content_hash(&EMPTY_PART[..63]));
        assert!(!is_content_hash("NULL"));
        let s = noted();
        let mut b = block(&s, 0, vec![r4("7", 17, 10, json!("ёж"))]);
        b.content_hash = String::new();
        assert!(check_block(&s, &b).is_err());
    }

    // --- колонка JSON ------------------------------------------------------

    #[test]
    fn json_column_is_text_and_never_collides() {
        // Колонка JSON физически VARCHAR: каждое значение кодируется своим
        // JSON-текстом, иначе true и 1 дали бы одну ячейку, а {} совпало бы
        // со строкой "{}".
        let cases = [
            json!(true),
            json!(1),
            json!("1"),
            json!("true"),
            json!({}),
            json!("{}"),
            json!([]),
            json!(""),
            json!(null),
            json!({"a": 1}),
            json!([1]),
        ];
        let mut seen: Vec<(Tag, Option<String>)> = Vec::new();
        for v in &cases {
            let c = one(FieldType::Json, true, v.clone());
            assert!(!seen.contains(&c), "ячейка повторилась на {v}");
            seen.push(c);
        }
        assert_eq!(
            one(FieldType::Json, true, json!(true)),
            (Tag::Text, Some("true".into()))
        );
        assert_eq!(
            one(FieldType::Json, true, json!({"b": 1, "a": 2})),
            (Tag::Text, Some(r#"{"a":2,"b":1}"#.into()))
        );
        // SQL NULL отличается и от JSON-литерала null, и от пустой строки.
        assert_eq!(one(FieldType::Json, true, Value::Null), (Tag::Text, None));
        assert_eq!(
            one(FieldType::Json, true, json!("")),
            (Tag::Text, Some(r#""""#.into()))
        );
    }

    #[test]
    fn json_numbers_keep_exact_literals() {
        // Число в колонке JSON не проходит через binary64: сохраняются все
        // разряды и порядок. Текст — канонический JSON от `serde_json`, он
        // отличается от входного литерала только записью порядка
        // (`1e400` -> `1e+400`), значение и точность те же.
        for (literal, canonical) in [
            ("9007199254740993", "9007199254740993"),
            ("0.1", "0.1"),
            ("1.0", "1.0"),
            ("1e400", "1e+400"),
            ("-1.2E-500", "-1.2e-500"),
            (
                "123456789012345678901234567890",
                "123456789012345678901234567890",
            ),
        ] {
            let v: Value = serde_json::from_str(literal).unwrap();
            assert_eq!(
                one(FieldType::Json, true, v),
                (Tag::Text, Some(canonical.to_string())),
                "{literal}"
            );
        }

        // Округления нет: binary64 расплющил бы эти значения, а ячейки разные.
        let cell_of = |literal: &str| {
            one(
                FieldType::Json,
                true,
                serde_json::from_str::<Value>(literal).unwrap(),
            )
        };
        assert_ne!(cell_of("9007199254740993"), cell_of("9007199254740992"));
        assert_ne!(
            cell_of("0.1"),
            cell_of("0.1000000000000000055511151231257827")
        );
        // Порядок за пределами binary64 не превращается в inf и не теряется.
        assert_eq!(f64::from_str("1e400").unwrap(), f64::INFINITY);
        assert_ne!(cell_of("1e400"), cell_of("1e500"));
        assert_eq!(cell_of("1e400"), (Tag::Text, Some("1e+400".to_string())));
    }

    // --- десятичные --------------------------------------------------------

    #[test]
    fn decimal_text_must_be_a_decimal_literal() {
        let s = schema(1, "T", vec![field("AMOUNT", FieldType::Decimal, true)]);
        for good in ["0", "-0.00", "12.50", "+1", "1e9", "1.5E-3"] {
            check_row(&s, &r4("7", 1, 1, json!(good))).expect(good);
        }
        for bad in [
            "", "abc", "12,50", "1 000", "1.2.3", "1e", "e9", "NULL", "0x10", ".5", "100.",
        ] {
            assert!(check_row(&s, &r4("7", 1, 1, json!(bad))).is_err(), "{bad}");
        }
        // Число в десятичной колонке остаётся точным текстом.
        let v: Value = serde_json::from_str("0.10000000000000000000000000001").unwrap();
        check_row(&s, &r4("7", 1, 1, v.clone())).unwrap();
        assert_eq!(
            one(FieldType::Decimal, true, v),
            (
                Tag::Text,
                Some("0.10000000000000000000000000001".to_string())
            )
        );
        // Текст и число с одним литералом дают одну ячейку: это одно значение.
        assert_eq!(
            one(FieldType::Decimal, true, json!("12.50")),
            one(
                FieldType::Decimal,
                true,
                serde_json::from_str::<Value>("12.50").unwrap()
            )
        );
    }

    // --- передаваемый пакет ------------------------------------------------

    /// Ветвь с полным набором поддержанных Snowflake типов.
    fn snowflake_branch() -> BranchSchema {
        schema(
            2,
            "DEALS_V2",
            vec![
                field("AMOUNT", FieldType::Decimal, false),
                field("DISCOUNT", FieldType::Int, true),
                field("PAID", FieldType::Bool, false),
                field("NOTE", FieldType::Text, true),
                field("PAYLOAD", FieldType::Json, true),
                field("UPDATED_AT", FieldType::Timestamp, false),
            ],
        )
    }

    fn snowflake_row(id: i64, note: Value, payload: Value) -> PhysicalRow {
        row(
            "12",
            &Id::Int(id),
            &Revision::Int(15),
            vec![
                json!("10.50"),
                json!(0),
                json!(true),
                note,
                payload,
                json!("2026-01-02T06:04:05+03:00"),
            ],
        )
    }

    #[test]
    fn projection_is_a_named_packet_matching_the_layout() {
        let s = snowflake_branch();
        let r = snowflake_row(7, json!("ёж"), json!({"b": 1, "a": 2}));
        let packet = projection(&s, &r).unwrap();
        assert_eq!(
            packet,
            vec![
                // Технические колонки в точном регистре; `_batch_id` — целое.
                ("_batch_id".to_string(), json!(12)),
                ("id".to_string(), json!(7)),
                ("revision".to_string(), json!(15)),
                ("AMOUNT".to_string(), json!("10.50")),
                ("DISCOUNT".to_string(), json!(0)),
                // BOOLEAN передаётся как 0/1 — ровно то, что попало в хэш.
                ("PAID".to_string(), json!(1)),
                ("NOTE".to_string(), json!("ёж")),
                ("PAYLOAD".to_string(), json!(r#"{"a":2,"b":1}"#)),
                // Момент приведён к UTC с девятью знаками доли секунды.
                (
                    "UPDATED_AT".to_string(),
                    json!("2026-01-02T03:04:05.000000000Z")
                ),
            ]
        );
        // Имена и порядок пакета совпадают с физической раскладкой Snowflake.
        let cols = layout(&s, &r, Profile::Snowflake).unwrap();
        assert_eq!(
            packet.iter().map(|c| c.0.clone()).collect::<Vec<_>>(),
            cols.iter().map(|c| c.0.clone()).collect::<Vec<_>>()
        );
        assert_eq!(
            cols.iter().map(|c| c.1).collect::<Vec<_>>(),
            vec![
                "NUMBER(38,0)",
                "NUMBER(38,0)",
                "NUMBER(38,0)",
                "VARCHAR",
                "NUMBER(38,0)",
                "BOOLEAN",
                "VARCHAR",
                "VARCHAR",
                "TIMESTAMP_TZ(9)"
            ]
        );
        // NULL остаётся NULL и не превращается в пустую строку.
        let with_nulls = snowflake_row(8, Value::Null, Value::Null);
        let packet = projection(&s, &with_nulls).unwrap();
        assert_eq!(packet[6], ("NOTE".to_string(), Value::Null));
        assert_eq!(packet[7], ("PAYLOAD".to_string(), Value::Null));
        // Строка, нарушающая контракт ветви, не проецируется.
        assert!(projection(&s, &r4("12", 1, 1, json!("x"))).is_err());
    }

    #[test]
    fn transferred_block_is_verifiable_from_its_packet() {
        let s = snowflake_branch();
        let rows = vec![
            snowflake_row(7, json!("ёж"), json!({"b": 1, "a": 2})),
            snowflake_row(8, Value::Null, Value::Null),
            snowflake_row(9, json!(""), json!("")),
        ];
        let b = block(&s, 0, rows.clone());
        check_block(&s, &b).unwrap();

        // Передача: блок уходит текстом и возвращается без потерь.
        let wire = serde_json::to_string(&b).unwrap();
        let back: PartBlock = serde_json::from_str(&wire).unwrap();
        check_block(&s, &back).unwrap();
        let received = std::slice::from_ref(&back);
        let declared = part_summary(&s, received).unwrap();
        assert_eq!(declared.content_hash, content_hash(&s, &rows));
        check_part(&s, received, &declared).unwrap();

        // Пакет каждой строки восстанавливается одинаково на обоих концах.
        for (sent, received) in rows.iter().zip(&back.rows) {
            assert_eq!(
                projection(&s, sent).unwrap(),
                projection(&s, received).unwrap()
            );
        }

        // Подмена значения в переданном пакете меняет и пакет, и хэш строки.
        let mut changed = rows[0].clone();
        changed.values[3] = json!("еж");
        assert_ne!(
            projection(&s, &changed).unwrap(),
            projection(&s, &rows[0]).unwrap()
        );
        assert_ne!(
            row_hash(&s, &changed).unwrap(),
            row_hash(&s, &rows[0]).unwrap()
        );
    }

    #[test]
    fn projection_keeps_big_integers_and_text_keys() {
        let s = deleted();
        let r = row(
            "12",
            &Id::Text("A-1".into()),
            &Revision::Int(i64::MAX),
            Vec::new(),
        );
        assert_eq!(
            projection(&s, &r).unwrap(),
            vec![
                ("_batch_id".to_string(), json!(12)),
                ("id".to_string(), json!("A-1")),
                ("revision".to_string(), json!(i64::MAX)),
            ]
        );
        // Целое передаётся числом, а не текстом, и без округления.
        let revision = projection(&s, &r).unwrap()[2].1.clone();
        assert_eq!(revision.to_string(), i64::MAX.to_string());
    }

    // --- раскладка ---------------------------------------------------------

    #[test]
    fn layout_example_for_both_profiles() {
        let s = schema(
            2,
            "DEALS_V2",
            vec![
                field("AMOUNT", FieldType::Decimal, false),
                field("DISCOUNT", FieldType::Int, true),
                field("UPDATED_AT", FieldType::Timestamp, false),
            ],
        );
        let sample = row(
            "12",
            &Id::Int(7),
            &Revision::Int(15),
            vec![json!("10.50"), json!(0), json!("2026-01-02T03:04:05Z")],
        );
        assert_eq!(
            layout(&s, &sample, Profile::Snowflake).unwrap(),
            vec![
                ("_batch_id".to_string(), "NUMBER(38,0)"),
                ("id".to_string(), "NUMBER(38,0)"),
                ("revision".to_string(), "NUMBER(38,0)"),
                ("AMOUNT".to_string(), "VARCHAR"),
                ("DISCOUNT".to_string(), "NUMBER(38,0)"),
                ("UPDATED_AT".to_string(), "TIMESTAMP_TZ(9)"),
            ]
        );
        assert_eq!(
            layout(&s, &sample, Profile::Sqlite).unwrap(),
            vec![
                ("_batch_id".to_string(), "INTEGER"),
                ("id".to_string(), "INTEGER"),
                ("revision".to_string(), "INTEGER"),
                ("AMOUNT".to_string(), "TEXT"),
                ("DISCOUNT".to_string(), "INTEGER"),
                ("UPDATED_AT".to_string(), "TEXT"),
            ]
        );
        // Профиль на хэш не влияет: метки ячеек у обоих одинаковы.
        check_row(&s, &sample).unwrap();
        assert!(is_content_hash(&content_hash(&s, &[sample])));
    }

    #[test]
    fn layout_follows_key_and_cursor_class() {
        let s = deleted();
        let by_text = row(
            "1",
            &Id::Text("A-1".into()),
            &Revision::parse_time("2026-01-02T03:04:05Z").unwrap(),
            Vec::new(),
        );
        assert_eq!(
            layout(&s, &by_text, Profile::Snowflake).unwrap(),
            vec![
                ("_batch_id".to_string(), "NUMBER(38,0)"),
                ("id".to_string(), "VARCHAR"),
                ("revision".to_string(), "TIMESTAMP_TZ(9)"),
            ]
        );
    }

    #[test]
    fn float_column_stops_snowflake_publication() {
        let s = schema(1, "T", vec![field("X", FieldType::Float, false)]);
        let sample = r4("1", 1, 1, json!(1.5));
        assert!(layout(&s, &sample, Profile::Snowflake).is_err());
        assert_eq!(
            layout(&s, &sample, Profile::Sqlite)
                .unwrap()
                .last()
                .unwrap(),
            &("X".to_string(), "REAL")
        );
    }
}
