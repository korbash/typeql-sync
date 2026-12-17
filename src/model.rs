//! Общие типы загрузчика: единственный источник правды об интерфейсах между
//! модулями (config, routing, local, physical, source/*, engine).

use anyhow::{Result, anyhow, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;

/// Обязательные имена колонок входа. Точный регистр, без NULL.
pub const F_ID: &str = "id";
pub const F_REVISION: &str = "revision";
/// Необязательная явная метка ветви из источника.
pub const F_VERSION: &str = "_version";
/// Необязательная явная метка удаления (`true` -> ветвь [`DELETED_VERSION`]).
pub const F_DELETED: &str = "_deleted";
/// Техническое поле физической строки протокола TypeQL.
pub const F_BATCH_ID: &str = "_batch_id";
/// Техническая логическая метка явного Deleted.
pub const DELETED_VERSION: i64 = 0;

// ---------------------------------------------------------------------------
// Идентичность состояния: (id, revision)
// ---------------------------------------------------------------------------

/// Ключ состояния. Целое или текст, без потери типа.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(untagged)]
pub enum Id {
    Int(i64),
    Text(String),
}

impl<'de> Deserialize<'de> for Id {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Self::parse(&Value::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

impl Id {
    pub fn parse(v: &Value) -> Result<Id> {
        match v {
            Value::Number(n) => n
                .as_i64()
                .map(Id::Int)
                .ok_or_else(|| anyhow!("id: допустимо только целое число, получено {n}")),
            Value::String(s) => Ok(Id::Text(s.clone())),
            Value::Null => bail!("id: NULL запрещён"),
            other => bail!("id: допустимы целое или текст, получено {other}"),
        }
    }
    pub fn to_value(&self) -> Value {
        match self {
            Id::Int(i) => Value::from(*i),
            Id::Text(s) => Value::from(s.clone()),
        }
    }
}

impl std::fmt::Display for Id {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Id::Int(i) => write!(f, "{i}"),
            Id::Text(s) => write!(f, "{s}"),
        }
    }
}

/// Сколько знаков доли секунды записано во входном времени.
fn fraction_digits(s: &str) -> usize {
    match s.split_once('.') {
        None => 0,
        Some((_, rest)) => rest.chars().take_while(|c| c.is_ascii_digit()).count(),
    }
}

/// RFC 3339 без потери точности. Больше девяти знаков доли секунды chrono
/// отбрасывает молча: два разных времени слились бы в одну пару `(id, revision)`.
/// Такое время отклоняем, а не усекаем.
fn rfc3339_exact(s: &str) -> Result<DateTime<Utc>> {
    let digits = fraction_digits(s);
    if digits > 9 {
        bail!("время {s}: {digits} знаков доли секунды, допустимо не больше 9 (наносекунды)");
    }
    let t = DateTime::parse_from_rfc3339(s).map_err(|e| anyhow!("не время RFC3339 ({s}): {e}"))?;
    Ok(t.with_timezone(&Utc))
}

/// Курсор истории. Целое или время с точностью наносекунд. Шкалы не смешиваются.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(untagged)]
pub enum Revision {
    Int(i64),
    Time(DateTime<Utc>),
}

impl<'de> Deserialize<'de> for Revision {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Self::parse(&Value::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

impl Revision {
    pub fn parse(v: &Value) -> Result<Revision> {
        match v {
            Value::Number(n) => n
                .as_i64()
                .map(Revision::Int)
                .ok_or_else(|| anyhow!("revision: допустимо только целое число, получено {n}")),
            Value::String(s) => Revision::parse_time(s),
            Value::Null => bail!("revision: NULL запрещён"),
            other => bail!("revision: допустимы целое или время, получено {other}"),
        }
    }

    /// RFC 3339 с сохранением наносекунд.
    pub fn parse_time(s: &str) -> Result<Revision> {
        let t = rfc3339_exact(s).map_err(|e| anyhow!("revision: {e}"))?;
        Ok(Revision::Time(t))
    }

    pub fn scale(&self) -> &'static str {
        match self {
            Revision::Int(_) => "number",
            Revision::Time(_) => "time",
        }
    }

    /// Сравнение только в одной шкале. Смешение единиц — ошибка входа.
    pub fn cmp_checked(&self, other: &Revision) -> Result<Ordering> {
        match (self, other) {
            (Revision::Int(a), Revision::Int(b)) => Ok(a.cmp(b)),
            (Revision::Time(a), Revision::Time(b)) => Ok(a.cmp(b)),
            _ => bail!(
                "несовместимые шкалы revision: {} и {}",
                self.scale(),
                other.scale()
            ),
        }
    }

    pub fn max_of(a: Option<Revision>, b: Revision) -> Result<Revision> {
        Ok(match a {
            None => b,
            Some(a) => {
                if a.cmp_checked(&b)? == Ordering::Less {
                    b
                } else {
                    a
                }
            }
        })
    }

    pub fn to_value(&self) -> Value {
        match self {
            Revision::Int(i) => Value::from(*i),
            Revision::Time(t) => Value::from(t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)),
        }
    }

    /// B = H − overlap. Только для числового и временного перекрытия.
    /// Перекрытие неотрицательно. Нулевое перекрытие любого вида применимо
    /// к любой шкале: оно означает «включить всю граничную группу», B = H.
    pub fn minus(&self, overlap: &Overlap) -> Result<Revision> {
        match overlap {
            Overlap::Num(d) if *d < 0 => bail!("перекрытие отрицательно: {d}"),
            Overlap::Nanos(ns) if *ns < 0 => bail!("перекрытие отрицательно: {ns} нс"),
            _ => {}
        }
        if matches!(
            overlap,
            Overlap::Zero | Overlap::Rows(_) | Overlap::Num(0) | Overlap::Nanos(0)
        ) {
            return Ok(self.clone());
        }
        match (self, overlap) {
            (Revision::Int(h), Overlap::Num(d)) => h
                .checked_sub(*d)
                .map(Revision::Int)
                .ok_or_else(|| anyhow!("переполнение нижней границы: {h} − {d}")),
            (Revision::Time(h), Overlap::Nanos(ns)) => {
                let ns = i64::try_from(*ns)
                    .map_err(|_| anyhow!("перекрытие {ns} нс вне допустимого диапазона"))?;
                h.checked_sub_signed(chrono::Duration::nanoseconds(ns))
                    .map(Revision::Time)
                    .ok_or_else(|| anyhow!("переполнение нижней границы: {h} − {ns} нс"))
            }
            (Revision::Int(_), Overlap::Nanos(_)) => {
                bail!("перекрытие в секундах неприменимо к числовому курсору")
            }
            (Revision::Time(_), Overlap::Num(_)) => {
                bail!("числовое перекрытие неприменимо к временному курсору")
            }
            // Zero и Rows обработаны выше.
            (_, Overlap::Zero) | (_, Overlap::Rows(_)) => Ok(self.clone()),
        }
    }
}

impl std::fmt::Display for Revision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Revision::Int(i) => write!(f, "{i}"),
            Revision::Time(t) => {
                write!(
                    f,
                    "{}",
                    t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
                )
            }
        }
    }
}

/// Принятая пара состояния. Единственный ключ дедупликации.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Pair {
    pub id: Id,
    pub revision: Revision,
}

impl Pair {
    pub fn new(id: Id, revision: Revision) -> Pair {
        Pair { id, revision }
    }
}

/// Окно принятых пар. Храним только `(id, revision)`, не нагрузку.
pub type PairSet = HashSet<Pair>;

// ---------------------------------------------------------------------------
// Входная запись
// ---------------------------------------------------------------------------

/// Одна прочитанная запись источника. Разбираются только `id` и `revision`:
/// известную пару пропускаем до разбора нагрузки. Технические метки
/// `_version` и `_deleted` остаются в `fields`, пока движок не вызовет
/// [`Record::take_labels`] — и делает он это только для новой пары.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Record {
    pub id: Id,
    pub revision: Revision,
    pub fields: Map<String, Value>,
    /// Явная метка ветви из источника. Заполняется [`Record::take_labels`].
    pub version_hint: Option<i64>,
    /// Явный Deleted. Заполняется [`Record::take_labels`].
    pub deleted: bool,
    /// Первый повторившийся ключ верхнего уровня, кроме `id` и `revision`.
    /// Нагрузка такой записи неоднозначна, но известную пару это не касается:
    /// повтор сообщает [`Record::take_labels`], то есть только для новой пары.
    pub duplicate_field: Option<String>,
}

/// Объект верхнего уровня, разобранный с учётом повторов ключей.
/// `serde_json::Value` оставил бы от дубля только последнее значение молча.
struct RawObject {
    fields: Map<String, Value>,
    duplicate: Option<String>,
}

struct RawObjectVisitor<'a> {
    by: &'a str,
}

impl<'de> serde::de::Visitor<'de> for RawObjectVisitor<'_> {
    type Value = RawObject;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("объект JSON с полями записи")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<RawObject, A::Error> {
        let mut fields = Map::new();
        let mut duplicate: Option<String> = None;
        // Значения берём как `Value`: точность чисел сохраняет сам serde_json.
        while let Some(key) = map.next_key::<String>()? {
            let value = map.next_value::<Value>()?;
            if fields.insert(key.clone(), value).is_some() {
                if key == F_ID || key == F_REVISION || key == self.by {
                    // Ключ состояния обязан быть однозначным: отклоняем сразу.
                    return Err(serde::de::Error::custom(format!(
                        "поле `{key}` встречается больше одного раза"
                    )));
                }
                if duplicate.is_none() {
                    duplicate = Some(key);
                }
            }
        }
        Ok(RawObject { fields, duplicate })
    }
}

impl Record {
    /// Строгий разбор ключа состояния. Отсутствие свойства и явный `null`
    /// для `id`/`revision` — ошибка. Остальные свойства сохраняются как есть:
    /// отсутствие, `null`, `0`, `""` и `false` различимы и не проверяются здесь.
    pub fn from_json(value: Value) -> Result<Record> {
        let Value::Object(obj) = value else {
            bail!("запись должна быть объектом JSON, получено {value}");
        };
        Record::from_object(obj, None)
    }

    /// Единый разбор записи из байтов для JSONL и Kafka. В отличие от
    /// `serde_json::Value`, повтор ключа верхнего уровня не теряется молча:
    /// `id` и `revision` отклоняются сразу, остальные поля — на новой паре.
    /// Хвост после записи считается ошибкой.
    pub fn from_bytes(bytes: &[u8]) -> Result<Record> {
        Self::from_cursor_bytes(bytes, F_REVISION, None)
    }

    pub fn from_batch_bytes(bytes: &[u8], revision: i64) -> Result<Record> {
        Self::from_cursor_bytes(bytes, F_REVISION, Some(revision))
    }

    /// Проверить дубли выбранного курсора до отбора или дедупликации записи.
    pub fn from_cursor_bytes(bytes: &[u8], by: &str, batch: Option<i64>) -> Result<Record> {
        let mut de = serde_json::Deserializer::from_slice(bytes);
        let mut raw = serde::de::Deserializer::deserialize_map(&mut de, RawObjectVisitor { by })
            .map_err(|e| anyhow!("запись не разбирается как объект JSON: {e}"))?;
        de.end()
            .map_err(|e| anyhow!("лишние данные после записи: {e}"))?;
        if let Some(revision) = batch {
            if raw.fields.contains_key(F_REVISION) {
                bail!("поле `revision` конфликтует с revision = batch");
            }
            raw.fields
                .insert(F_REVISION.to_string(), Value::from(revision));
        }
        Record::from_object(raw.fields, raw.duplicate)
    }

    fn from_object(mut obj: Map<String, Value>, duplicate: Option<String>) -> Result<Record> {
        let id = Id::parse(
            &obj.remove(F_ID)
                .ok_or_else(|| anyhow!("запись без обязательного поля `{F_ID}`"))?,
        )?;
        let revision = Revision::parse(
            &obj.remove(F_REVISION)
                .ok_or_else(|| anyhow!("запись {id} без обязательного поля `{F_REVISION}`"))?,
        )?;
        Ok(Record {
            id,
            revision,
            fields: obj,
            version_hint: None,
            deleted: false,
            duplicate_field: duplicate,
        })
    }

    /// Снять и проверить технические метки. Вызывать **только** для новой пары:
    /// неверная метка на уже принятой паре не должна останавливать вход.
    pub fn take_labels(&mut self) -> Result<()> {
        // Неоднозначная нагрузка видна только здесь: известную пару мы уже пропустили.
        if let Some(name) = self.duplicate_field.take() {
            bail!("поле `{name}` встречается в записи больше одного раза: нагрузка неоднозначна");
        }
        let version_hint = match self.fields.remove(F_VERSION) {
            None | Some(Value::Null) => None,
            Some(Value::Number(n)) => Some(
                n.as_i64()
                    .ok_or_else(|| anyhow!("`{F_VERSION}` должен быть целым"))?,
            ),
            Some(other) => bail!("`{F_VERSION}` должен быть целым, получено {other}"),
        };
        let deleted = match self.fields.remove(F_DELETED) {
            None | Some(Value::Null) => false,
            Some(Value::Bool(b)) => b,
            Some(other) => bail!("`{F_DELETED}` должен быть логическим, получено {other}"),
        };
        if deleted {
            if let Some(v) = version_hint
                && v != DELETED_VERSION
            {
                bail!("`{F_DELETED}` = true конфликтует с `{F_VERSION}` = {v}");
            }
            self.version_hint = Some(DELETED_VERSION);
        } else {
            self.version_hint = version_hint;
        }
        self.deleted = deleted;
        Ok(())
    }

    pub fn pair(&self) -> Pair {
        Pair::new(self.id.clone(), self.revision.clone())
    }
}

// ---------------------------------------------------------------------------
// Схема ветви (локальный контракт синтетического TypeQL)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldType {
    Int,
    Float,
    Decimal,
    Text,
    Bool,
    Timestamp,
    Json,
}

impl FieldType {
    /// Проверка значения по типу. `null` здесь не проверяется — его разбирает вызывающий.
    pub fn accepts(&self, v: &Value) -> bool {
        match (self, v) {
            (_, Value::Null) => true,
            (FieldType::Int, Value::Number(n)) => n.as_i64().is_some(),
            (FieldType::Float, Value::Number(_)) => true,
            // точность не теряем: десятичное приходит числом или строкой,
            // но строка обязана быть числовым литералом — иначе текст занял бы
            // место десятичного и увёл выбор ветви.
            (FieldType::Decimal, Value::Number(_)) => true,
            (FieldType::Decimal, Value::String(s)) => is_decimal_literal(s),
            (FieldType::Text, Value::String(_)) => true,
            (FieldType::Bool, Value::Bool(_)) => true,
            // Доля секунды длиннее наносекунд была бы молча усечена — такое время не принимаем.
            (FieldType::Timestamp, Value::String(s)) => rfc3339_exact(s).is_ok(),
            (FieldType::Json, _) => true,
            _ => false,
        }
    }
}

/// Десятичный литерал без потери точности: `-?цифры[.цифры][eE[+-]цифры]`.
/// Проверяем только синтаксис и не переводим значение в `f64`, поэтому
/// `"150.00"` и длинные точные десятичные сохраняются как есть. Пробелы,
/// разделители разрядов и произвольный текст не принимаются.
fn is_decimal_literal(s: &str) -> bool {
    let rest = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (mantissa, exponent) = match rest.split_once(['e', 'E']) {
        Some((m, e)) => (m, Some(e)),
        None => (rest, None),
    };
    let (int, frac) = match mantissa.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (mantissa, None),
    };
    let digits = |p: &str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit());
    if !digits(int) || frac.is_some_and(|f| !digits(f)) {
        return false;
    }
    match exponent {
        None => true,
        Some(e) => digits(e.strip_prefix(['-', '+']).unwrap_or(e)),
    }
}

/// Колонка нагрузки ветви с явными правилами.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Field {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: FieldType,
    /// Разрешён ли явный `null` во входе и NULL в физической строке.
    #[serde(default)]
    pub nullable: bool,
    /// Значение для отсутствующего свойства. Без него отсутствие свойства
    /// исключает ветвь — молчаливой потери поля нет.
    #[serde(default)]
    pub default: Option<Value>,
    /// Входные имена-синонимы, приводимые к зарегистрированной раскладке.
    #[serde(default)]
    pub aliases: Vec<String>,
}

/// Логическая ветвь + её зарегистрированная физическая раскладка.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BranchSchema {
    /// Логическая метка ветви. 0 — явный Deleted.
    pub version: i64,
    pub schema_version: i64,
    /// Имя физической таблицы части.
    pub table: String,
    #[serde(default)]
    pub fields: Vec<Field>,
    /// Технические и исключённые входные поля: не попадают в физическую строку
    /// и не мешают выбору ветви.
    #[serde(default)]
    pub ignore: Vec<String>,
    /// Наличие любого из этих входных полей исключает ветвь.
    #[serde(default)]
    pub forbid: Vec<String>,
}

impl BranchSchema {
    pub fn is_deleted(&self) -> bool {
        self.version == DELETED_VERSION
    }
    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == name)
    }
}

/// Типизированное логическое состояние без параметров физической раскладки.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct LogicalState {
    version: i64,
    fields: BTreeMap<String, (FieldType, Value)>,
}

impl LogicalState {
    pub fn new(schema: &BranchSchema, values: &[Value]) -> Result<Self> {
        Self::from_stored(schema, schema, values)
    }

    pub fn from_stored(
        original: &BranchSchema,
        current: &BranchSchema,
        values: &[Value],
    ) -> Result<Self> {
        if original.version != current.version || original.fields.len() != values.len() {
            bail!("несовместимая ветвь или число полей сохранённого состояния");
        }
        let mut fields = BTreeMap::new();
        for (field, value) in original.fields.iter().zip(values) {
            let matches: Vec<_> = current
                .fields
                .iter()
                .filter(|f| f.name == field.name || f.aliases.contains(&field.name))
                .collect();
            if matches.len() > 1 {
                bail!("неоднозначный alias поля `{}`", field.name);
            }
            let target = matches.first().copied().unwrap_or(field);
            if target.ty != field.ty {
                bail!("изменился тип поля `{}`", field.name);
            }
            if value.is_null() && !field.nullable {
                bail!("NULL в поле `{}`", field.name);
            }
            if !field.ty.accepts(value) {
                bail!("неверный тип поля `{}`", field.name);
            }
            let normalized = normalize_logical(field.ty, value)?;
            if fields
                .insert(target.name.clone(), (field.ty, normalized))
                .is_some()
            {
                bail!("неоднозначное отображение поля `{}`", target.name);
            }
        }
        Ok(Self {
            version: original.version,
            fields,
        })
    }
}

fn normalize_logical(ty: FieldType, value: &Value) -> Result<Value> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    match ty {
        FieldType::Timestamp => Ok(Value::String(
            rfc3339_exact(value.as_str().ok_or_else(|| anyhow!("неверное время"))?)?
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        )),
        FieldType::Decimal => {
            let text = match value {
                Value::String(s) => s.clone(),
                _ => value.to_string(),
            };
            let negative = text.starts_with('-');
            let text = text.trim_start_matches(['-', '+']);
            let (mantissa, exp) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
            let exponent: i128 = exp
                .parse()
                .map_err(|_| anyhow!("порядок decimal вне диапазона"))?;
            let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
            let digits = format!("{int}{frac}");
            let digits = digits.trim_start_matches('0');
            if digits.is_empty() {
                return Ok(Value::String("0".into()));
            }
            let trimmed = digits.trim_end_matches('0');
            let trailing = digits.len() - trimmed.len();
            let exponent = exponent
                .checked_sub(frac.len() as i128)
                .and_then(|e| e.checked_add(trailing as i128))
                .ok_or_else(|| anyhow!("порядок decimal вне диапазона"))?;
            Ok(Value::String(format!(
                "{}{trimmed}e{exponent}",
                if negative { "-" } else { "" }
            )))
        }
        FieldType::Float => {
            let n = value
                .as_f64()
                .filter(|n| n.is_finite())
                .ok_or_else(|| anyhow!("неверное число float"))?;
            Ok(Value::String(if n == 0.0 {
                "0".into()
            } else {
                format!("{:016x}", n.to_bits())
            }))
        }
        FieldType::Json => Ok(Value::String(crate::physical::json_text(value))),
        _ => Ok(value.clone()),
    }
}

/// Файл контрактов рядом с Lua: `<stem>.contracts.json`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Contracts {
    #[serde(default)]
    pub entries: BTreeMap<String, EntryContract>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct EntryContract {
    /// Владелец подтверждает отсутствие истории прежних поколений семьи.
    #[serde(default)]
    pub first_generation: Option<bool>,
    /// Непрозрачный идентификатор от владельца области, обязателен для HTTP.
    #[serde(default)]
    pub publication_generation: Option<String>,
    /// Поколение входа. Для каждого поколения своя история и позиция.
    #[serde(default)]
    pub generation: u64,
    #[serde(default)]
    pub branches: Vec<BranchSchema>,
}

impl Contracts {
    pub fn load(path: &std::path::Path) -> Result<Contracts> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow!("контракты {}: {e}", path.display()))?;
        serde_json::from_str(&text).map_err(|e| anyhow!("контракты {}: {e}", path.display()))
    }

    /// Путь контрактов по пути конфигурации: `examples/sync.lua` -> `examples/sync.contracts.json`.
    pub fn path_for(config: &std::path::Path) -> PathBuf {
        config.with_extension("contracts.json")
    }

    pub fn entry(&self, entry: &str) -> Result<&EntryContract> {
        self.entries
            .get(entry)
            .ok_or_else(|| anyhow!("нет локального контракта для входа `{entry}`"))
    }
}

// ---------------------------------------------------------------------------
// Конфигурация задания
// ---------------------------------------------------------------------------

/// Перекрытие повторного чтения. Единицы не смешиваются с чужой шкалой курсора.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum Overlap {
    #[default]
    Zero,
    /// Расстояние по числовому курсору.
    Num(i64),
    /// `sync.seconds(n)` — наносекунды.
    Nanos(i128),
    /// `sync.rows(n)` — ревизия N-й строки с конца.
    Rows(u64),
}

/// Верхняя граница опроса.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Upper {
    #[default]
    Max,
    Now,
}

/// Режим чтения источника. Независим от вида поставки.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Mode {
    Full,
    Incremental { overlap: Overlap, upper: Upper },
}

impl Default for Mode {
    fn default() -> Self {
        Mode::Incremental {
            overlap: Overlap::Zero,
            upper: Upper::Max,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Batch {
    /// Размер страницы чтения, строк.
    pub read: usize,
    /// Размер физического блока записи, строк.
    pub write: usize,
    /// Предел блока записи в байтах. Если задан, а `write` явно не указан,
    /// строковый предел снимается (`usize::MAX`) и блок режет только размер.
    #[serde(default)]
    pub bytes: Option<usize>,
}

impl Default for Batch {
    fn default() -> Self {
        Batch {
            read: 1000,
            write: 100_000,
            bytes: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchMode {
    #[default]
    Latest,
    Strict,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownMode {
    #[default]
    Create,
    Stop,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct VersionOpts {
    pub match_mode: MatchMode,
    pub unknown: UnknownMode,
}

/// Описание источника. Секреты сюда не попадают: имя подключения разрешается
/// через ENV `TYPEQL_SYNC_<ИМЯ В ВЕРХНЕМ РЕГИСТРЕ>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceSpec {
    /// Локальный поток JSON Lines.
    Json {
        path: PathBuf,
    },
    PgTable {
        conn: String,
        table: String,
    },
    PgQuery {
        conn: String,
        sql: String,
    },
    Kafka {
        conn: String,
        topic: String,
    },
    Mongo {
        conn: String,
        database: String,
        collection: String,
    },
    /// Произвольный API на Lua. `script` — весь текст конфигурации: источник
    /// выполняет его заново в песочнице и берёт `_callback` своего входа.
    Connector {
        conn: String,
        script: String,
    },
}

impl SourceSpec {
    pub fn conn(&self) -> Option<&str> {
        match self {
            SourceSpec::Json { .. } => None,
            SourceSpec::PgTable { conn, .. }
            | SourceSpec::PgQuery { conn, .. }
            | SourceSpec::Kafka { conn, .. }
            | SourceSpec::Mongo { conn, .. }
            | SourceSpec::Connector { conn, .. } => Some(conn),
        }
    }
}

/// Куда дополнительно записывается черновик поставки. По умолчанию — только
/// локальный черновик TypeQL. Строки подключения здесь не хранятся.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum Target {
    #[default]
    Local,
    Snowflake {
        conn: String,
        table: String,
    },
    ClickHouse {
        conn: String,
        table: String,
    },
}

/// ENV для имени подключения: `shop` -> `TYPEQL_SYNC_SHOP`.
pub fn conn_env_name(conn: &str) -> String {
    let norm: String = conn
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    format!("TYPEQL_SYNC_{}", norm.to_uppercase())
}

/// DSN PostgreSQL или `bootstrap.servers` Kafka.
pub fn conn_value(conn: &str) -> Result<String> {
    let key = conn_env_name(conn);
    std::env::var(&key)
        .map_err(|_| anyhow!("не задана переменная окружения {key} для подключения `{conn}`"))
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputOptions {
    #[serde(default)]
    pub by: Option<String>,
    #[serde(default)]
    pub batch_revision: bool,
    #[serde(default)]
    pub keep_missing: bool,
    /// Доля живых ключей, для которых full может вывести Deleted по отсутствию.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_missing_percent: Option<u8>,
}

impl InputOptions {
    pub fn missing_limit(&self) -> u8 {
        self.max_missing_percent.unwrap_or(10)
    }
    pub fn by(&self) -> &str {
        self.by.as_deref().unwrap_or(F_REVISION)
    }
    pub fn validate(&self, source: &SourceSpec, mode: &Mode) -> Result<()> {
        if let Some(percent) = self.max_missing_percent
            && (!matches!(mode, Mode::Full) || !self.batch_revision || percent > 100)
        {
            bail!("max_missing_percent требует full с revision = batch и целое число от 0 до 100")
        }
        if self.keep_missing && (!matches!(mode, Mode::Full) || self.batch_revision) {
            bail!("missing = keep доступно только при full с готовой ревизией");
        }
        let supported = matches!(
            source,
            SourceSpec::Json { .. } | SourceSpec::PgTable { .. } | SourceSpec::PgQuery { .. }
        );
        if let Some(by) = &self.by {
            // Те же правила, что у `check_name` в config.lua: пустая строка и
            // строка целиком из пробельных символов — не имя. NUL дополнительно
            // отвергаем, он не может быть частью идентификатора.
            let blank = by
                .bytes()
                .all(|b| b.is_ascii_whitespace() || b == 0x0b || b == 0x0c);
            if blank || by.contains('\0') {
                bail!("недопустимое имя курсора by");
            }
            if !supported || !matches!(mode, Mode::Incremental { .. }) {
                bail!("by доступен только для incremental PostgreSQL/JSONL");
            }
        }
        if self.batch_revision {
            if !supported {
                bail!("revision = batch доступен только для PostgreSQL/JSONL");
            }
            if matches!(mode, Mode::Incremental { .. })
                && (self.by.is_none() || self.by() == F_REVISION)
            {
                bail!("revision = batch в incremental требует явный by, отличный от revision");
            }
        }
        Ok(())
    }
}

/// Одно независимое задание: вход TypeQL + источник + режим.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    /// Постоянный адрес входа TypeQL, например `raw.ORDERS`.
    pub entry: String,
    pub source: SourceSpec,
    #[serde(default)]
    pub input: InputOptions,
    #[serde(default)]
    pub mode: Mode,
    #[serde(default)]
    pub batch: Batch,
    #[serde(default)]
    pub versions: VersionOpts,
    #[serde(default)]
    pub target: Target,
}

impl Job {
    /// Привязка принятой позиции: к чему именно она относится. Только
    /// конфигурация охвата — коннектор, имя подключения, объект и режим опроса.
    /// Данных, строк подключения и секретов здесь нет. `batch`, `versions`
    /// на смысл позиции не влияют и не входят в привязку.
    pub fn binding(&self) -> String {
        let (kind, conn, object) = match &self.source {
            SourceSpec::Json { path } => ("json", String::new(), path.display().to_string()),
            SourceSpec::PgTable { conn, table } => ("pg-table", conn.clone(), table.clone()),
            // Текст запроса берём как есть: нормализация пробелов склеила бы
            // разные запросы (`label='a  b'` и `label='a b'`) в одну привязку.
            SourceSpec::PgQuery { conn, sql } => ("pg-query", conn.clone(), sql.clone()),
            SourceSpec::Kafka { conn, topic, .. } => ("kafka", conn.clone(), topic.clone()),
            SourceSpec::Mongo {
                conn,
                database,
                collection,
            } => ("mongo", conn.clone(), format!("{database}.{collection}")),
            // Текст скрипта в привязку не входит: он меняется вместе со всей
            // конфигурацией. Областью служит подключение и имя входа.
            SourceSpec::Connector { conn, .. } => ("connector", conn.clone(), self.entry.clone()),
        };
        let mode = match &self.mode {
            Mode::Full => "full".to_string(),
            Mode::Incremental { overlap, upper } => {
                let o = match overlap {
                    Overlap::Zero => "zero".to_string(),
                    Overlap::Num(d) => format!("num:{d}"),
                    Overlap::Nanos(ns) => format!("nanos:{ns}"),
                    Overlap::Rows(n) => format!("rows:{n}"),
                };
                format!("incremental overlap={o} upper={upper:?}")
            }
        };
        // Однозначная запись кортежа: JSON-массив строк экранирует разделители,
        // поэтому разным кортежам соответствуют разные привязки.
        let mut tuple = vec![
            Value::String(kind.to_string()),
            Value::String(conn),
            Value::String(object),
            Value::String(mode),
        ];
        // Прежние привязки заданий без назначения остаются как есть.
        match &self.target {
            Target::Local => {}
            Target::Snowflake { conn, table } | Target::ClickHouse { conn, table } => {
                let kind = match &self.target {
                    Target::Snowflake { .. } => "snowflake",
                    _ => "clickhouse",
                };
                tuple.push(Value::String(kind.to_string()));
                tuple.push(Value::String(conn.clone()));
                tuple.push(Value::String(table.clone()));
            }
        }
        if self.input.by() != F_REVISION || self.input.batch_revision {
            tuple.push(Value::String("input-options-v1".into()));
            tuple.push(Value::String(self.input.by().into()));
            tuple.push(Value::Bool(self.input.batch_revision));
        }
        // missing = keep меняет только реакцию на отсутствие в полном срезе.
        // После остановки пользователь может уточнить гарантию без сброса позиции.
        Value::Array(tuple).to_string()
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Config {
    /// Порядок повторяем: задания отсортированы по адресу входа.
    pub jobs: Vec<Job>,
}

impl Config {
    pub fn job(&self, entry: &str) -> Result<&Job> {
        self.jobs
            .iter()
            .find(|j| j.entry == entry)
            .ok_or_else(|| anyhow!("в конфигурации нет входа `{entry}`"))
    }
}

// ---------------------------------------------------------------------------
// Позиция, поставка и физические части
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CursorState {
    #[serde(default)]
    pub by: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub observations: Vec<Observation>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Observation {
    pub at: DateTime<Utc>,
    pub high: i64,
}

pub fn next_batch_revision(prev: Option<&Position>) -> Result<i64> {
    match prev {
        None => Ok(1),
        Some(position) => position
            .batch_revision
            .ok_or_else(|| {
                anyhow!(
                    "существующая позиция без синтетической ревизии несовместима с revision = batch"
                )
            })?
            .checked_add(1)
            .ok_or_else(|| anyhow!("переполнение синтетической ревизии")),
    }
}

/// Принятая позиция входа. Загрузчик фиксирует её после сверки квитанции.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Position {
    /// При восстановлении только из префикса квитанции у загрузчика нет.
    #[serde(default)]
    pub receipt: Option<Box<crate::protocol::Receipt>>,
    /// История выше максимума доступного среза. Для проверки отката
    /// источника используем именно наблюдение, пока тот не догонит H.
    #[serde(default)]
    pub recovery_high: Option<Box<RecoveryHigh>>,
    #[serde(default)]
    pub publication_generation: Option<String>,
    #[serde(default)]
    pub cursor: CursorState,
    #[serde(default)]
    pub batch_revision: Option<i64>,
    /// Сохранённое начало повторного чтения (B прошлого принятого опроса).
    #[serde(default)]
    pub b: Option<Revision>,
    /// Зафиксированная верхняя граница прошлого принятого опроса.
    #[serde(default)]
    pub h: Option<Revision>,
    /// Kafka: следующее смещение по каждой партиции. Отдельный курсор от `revision`.
    #[serde(default)]
    pub offsets: BTreeMap<i32, i64>,
    /// Номер принятой поставки в серии.
    #[serde(default)]
    pub batches: u64,
    /// К чему относится позиция: [`Job::binding`]. Пустая строка — позиция
    /// сохранена до появления привязки и принимается как есть один раз.
    #[serde(default)]
    pub binding: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RecoveryHigh {
    pub source: Option<Revision>,
}

/// Физическая строка протокола TypeQL: технические поля + id + revision + нагрузка.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PhysicalRow {
    pub batch_id: String,
    pub id: Id,
    pub revision: Revision,
    /// Значения колонок ветви в порядке `BranchSchema::fields`.
    pub values: Vec<Value>,
}

/// Один записанный блок части. Блок — единица записи черновика, а не единица
/// протокола: его `content_hash` проверяет только целостность передачи этого
/// блока. `content_hash` всей части считается по всем её строкам при публикации.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PartBlock {
    pub version: i64,
    pub schema_version: i64,
    pub table: String,
    /// Порядковый номер блока внутри части (с 0).
    pub seq: u32,
    pub rows: Vec<PhysicalRow>,
    /// Хэш строк этого блока по правилам части — проверка передачи блока.
    /// Хэш всей части считает принимающая сторона по всем её блокам.
    pub content_hash: String,
}

impl PartBlock {
    /// Сводка по одному блоку. Состав части собирается из таких сводок.
    pub fn summary(&self) -> PartSummary {
        PartSummary {
            version: self.version,
            schema_version: self.schema_version,
            table: self.table.clone(),
            blocks: 1,
            rows: self.rows.len(),
            content_hash: self.content_hash.clone(),
        }
    }
}

/// Сведения об одной физической части для публикации. Одна часть на ветвь в поставке.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartSummary {
    pub version: i64,
    pub schema_version: i64,
    pub table: String,
    /// Сколько блоков записано в эту часть. У пустой части — 0.
    pub blocks: u32,
    pub rows: usize,
    /// `content_hash` всей части по протоколу истории v2.
    pub content_hash: String,
}

// ---------------------------------------------------------------------------
// Доступ к истории и черновикам

/// Какую часть принятой истории нужно вернуть в окне.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowScope {
    /// Пары от сохранённой B включительно до прошлой H включительно (дельта).
    /// Такое сужение допустимо только при обычном курсоре `revision` с готовой
    /// ревизией поставщика: границы окна и ревизии лежат на одной шкале. При
    /// `by`, отличном от `revision`, и при генерации ревизии поставки
    /// ограничение истории по `revision BETWEEN B AND H` ошибочно — нужен
    /// `All` или проверка пар по ключам.
    FromB,
    /// Все принятые пары по всем ветвям (полное чтение, Kafka, восстановление).
    All,
}

/// Хранилищу нужны только границы диапазона ревизий, без позиции загрузчика.
#[derive(Clone, Copy, Debug)]
pub enum HistoryQuery<'a> {
    /// Только реестр. Для полного среза с готовой ревизией пары читает staging.
    Prefix,
    AllPairs,
    Between {
        lower: Option<&'a Revision>,
        upper: &'a Revision,
    },
    /// Синтетическая ревизия. Сами состояния читаются отдельно по ключам.
    MaxRevision,
    /// Обычный инкремент batch. Последняя непустая поставка задаёт общую R.
    BatchTail,
}

#[derive(Clone, Debug)]
pub struct Window {
    pub generation: u64,
    pub branches: Vec<BranchSchema>,
    pub batches: u64,
    pub pairs: PairSet,
    pub max_revision: Option<Revision>,
}

#[derive(Clone, Debug)]
pub struct PrepareRequest {
    pub entry: String,
    pub generation: u64,
    pub batch_id: u64,
    pub batch_revision: Option<i64>,
    pub branches: Vec<i64>,
}

#[derive(Clone, Debug)]
pub struct Prepared {
    pub attempt_id: String,
    /// Значение технического поля `_batch_id` физических строк.
    pub batch_id: String,
    /// Разрешённое место записи черновика.
    pub root: PathBuf,
    /// Закреплённые форматы ветвей на эту попытку.
    pub formats: Vec<BranchSchema>,
}

/// Контекст публикации. В HTTP-тело попадает только manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishRequest {
    pub attempt_id: String,
    pub manifest: crate::protocol::Manifest,
    pub parts: Vec<PartSummary>,
}

impl PublishRequest {
    pub fn new(
        entry: &str,
        generation: impl ToString,
        batch_id: u64,
        attempt_id: String,
        parts: Vec<PartSummary>,
    ) -> Result<Self> {
        let manifest = crate::protocol::Manifest {
            source: entry.into(),
            generation: generation.to_string(),
            batch_id: batch_id.try_into()?,
            breaking: false,
            parts: parts
                .iter()
                .map(|p| {
                    Ok(crate::protocol::Part {
                        version: p.version,
                        schema_version: p.schema_version,
                        expected_rows: p.rows.try_into()?,
                    })
                })
                .collect::<Result<_>>()?,
        };
        crate::protocol::check_manifest(&manifest)?;
        Ok(Self {
            attempt_id,
            manifest,
            parts,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Refusal {
    Conflict(String),
    Rejected(String),
    Duplicate(Pair),
    ConfirmedDuplicates(Vec<Pair>),
    /// Внутри одной поставки окно истории значения не имеет.
    RepeatedInBatch(Pair),
    /// В 422 указаны эти пары. Причина ещё не установлена.
    Violations(Vec<Pair>),
}

#[derive(Clone, Debug)]
pub enum Publication {
    Published(crate::protocol::Receipt),
    Checking { operation_id: String },
    Refused(Refusal),
    OperationMissing,
}

/// Таймаут именно отправленного оператора, независимо от настроек рестарта.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TransferIntent {
    pub recorded_at: DateTime<Utc>,
    pub timeout_secs: u64,
    pub not_executed: bool,
}

impl TransferIntent {
    pub fn check_retry(&self, now: DateTime<Utc>) -> Result<()> {
        const MARGIN_SECS: u64 = 30;
        if !self.not_executed {
            let delay = self
                .timeout_secs
                .checked_add(MARGIN_SECS)
                .and_then(|secs| i64::try_from(secs).ok())
                .and_then(chrono::Duration::try_seconds)
                .and_then(|d| self.recorded_at.checked_add_signed(d))
                .ok_or_else(|| anyhow!("некорректный срок INSERT"))?;
            if self.timeout_secs == 0 || now < delay {
                bail!(
                    "исход INSERT неизвестен, повтор разрешён не раньше {delay}. Повторите запуск после сверки"
                )
            }
        }
        Ok(())
    }
}

/// До POST можно отбросить собственный черновик. После — только сверять исход.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Pending {
    Draft {
        attempt_id: String,
    },
    Frozen(Box<Frozen>),
    Transfer {
        frozen: Box<Frozen>,
        part: usize,
        // Для старой попытки без времени разрешена только сверка.
        #[serde(default)]
        intent: Option<TransferIntent>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Coverage {
    AllPairs,
    Between {
        lower: Option<Revision>,
        upper: Revision,
    },
}

impl From<HistoryQuery<'_>> for Coverage {
    fn from(query: HistoryQuery<'_>) -> Self {
        match query {
            HistoryQuery::Between { lower, upper } => Self::Between {
                lower: lower.cloned(),
                upper: upper.clone(),
            },
            _ => Self::AllPairs,
        }
    }
}

impl Coverage {
    pub fn contains(&self, revision: &Revision) -> Result<bool> {
        match self {
            Self::AllPairs => Ok(true),
            Self::Between { lower, upper } => Ok(!revision.cmp_checked(upper)?.is_gt()
                && match lower {
                    Some(b) => !revision.cmp_checked(b)?.is_lt(),
                    None => true,
                }),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Frozen {
    pub coverage: Coverage,
    pub respond_async: bool,
    pub request: PublishRequest,
    pub proposed: Position,
    pub operation_id: Option<String>,
    pub refusal: Option<Refusal>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    // Оба ключа обязательны даже при null. Потеря поля pending не должна
    // превращать неизвестный исход в разрешение на новое чтение.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub position: Option<Position>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub pending: Option<Pending>,
}

#[derive(Debug)]
pub struct GuaranteeViolation(pub Pair);
impl std::fmt::Display for GuaranteeViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "нарушена гарантия конфигурации: пара ({}, {}) уже принята",
            self.0.id, self.0.revision
        )
    }
}
impl std::error::Error for GuaranteeViolation {}

#[derive(Debug)]
pub struct CheckedDuplicate(pub Pair);
impl std::fmt::Display for CheckedDuplicate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "повтор в проверенной области: дефект загрузчика или второй писатель, пара ({}, {})",
            self.0.id, self.0.revision
        )
    }
}
impl std::error::Error for CheckedDuplicate {}

/// Исход попытки.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Outcome {
    /// Вход принят, позиция сохранена.
    Accepted(Position),
    /// Опубликовано, идёт длительная проверка. Исход — через `status`.
    Checking { attempt_id: String },
    /// Отказ. Прогресс не продвигается.
    Rejected { attempt_id: String, reason: String },
}

/// Предложение формата для неизвестной формы (`unknown = "create"`).
#[derive(Clone, Debug)]
pub struct FormatProposal {
    pub entry: String,
    pub generation: u64,
    /// Предполагаемая логическая ветвь, если она известна.
    pub version: Option<i64>,
    /// Наблюдённая форма записи: имя поля -> выведенный тип.
    pub shape: Vec<(String, FieldType)>,
}

#[derive(Clone, Debug)]
pub enum RegisterOutcome {
    /// Подтверждённое совместимое отображение: можно продолжать автоматически.
    Registered(BranchSchema),
    /// Нужна новая ветвь или ручное объявление. Вход останавливается.
    Declined(String),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TransferState {
    Complete,
    Missing,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TransferMode {
    First,
    Resume,
    VerifyOnly,
}

/// Чтение только опубликованного префикса, включая ещё не обработанные поставки.
/// При неполном чтении обязательно возвращать ошибку.
pub trait InputStore: Send + Sync {
    fn generation(&self, entry: &str) -> Result<u64>;
    /// Только локальные имитации используют номер каталога как поколение.
    fn publication_generation(&self, entry: &str) -> Result<String> {
        Ok(self.generation(entry)?.to_string())
    }
    fn stage(
        &self,
        job: &Job,
        _: &Prepared,
        _: HistoryQuery<'_>,
    ) -> Result<Option<Box<dyn crate::stage::Stage + '_>>> {
        if matches!(job.mode, Mode::Full) {
            bail!("хранилище не поддерживает полную выгрузку")
        }
        Ok(None)
    }
    fn transfer_timeout_secs(&self) -> u64 {
        0
    }
    /// Missing допустим только при VerifyOnly для полностью отсутствующей части.
    /// Частичное совпадение всегда ошибка, включая повтор перед POST.
    fn transfer(&self, _: &PublishRequest, _: usize, _: TransferMode) -> Result<TransferState> {
        bail!("перенос в удалённое хранилище не поддерживается")
    }
    fn cleanup(&self, _: &str) -> Result<()> {
        Ok(())
    }
    fn remote(&self) -> bool {
        false
    }
    fn duplicates(&self, _: &PublishRequest, _: &[Pair]) -> Result<Vec<Pair>> {
        Ok(Vec::new())
    }
    fn preflight(&self, _: &str) -> Result<()> {
        Ok(())
    }
    /// Без checkpoint исход предыдущей попытки неизвестен. При следах
    /// незавершённой записи за префиксом (включая N+1) обязательно остановиться.
    /// При AllPairs, BatchTail и MaxRevision вернуть также максимум опубликованной истории.
    fn history(&self, entry: &str, generation: u64, query: HistoryQuery<'_>) -> Result<Window>;
    fn authorize_retry(&self, _: &PublishRequest) -> Result<()> {
        Ok(())
    }
    /// Проверить отсутствие публикации и строк во всех ветвях. Строки не удалять.
    fn confirm_cleared(&self, _: &PublishRequest) -> Result<()> {
        bail!("хранилище не умеет подтверждать очистку черновика")
    }
    fn begin(&self, req: &PrepareRequest) -> Result<Prepared>;
    fn states(&self, attempt_id: &str, ids: &[Id]) -> Result<HashMap<Id, Option<LogicalState>>>;
    fn write_part(&self, attempt_id: &str, block: &PartBlock) -> Result<()>;
    fn abort(&self, attempt_id: &str) -> Result<()>;
    fn register(&self, proposal: &FormatProposal) -> Result<RegisterOutcome>;
}

/// Писатель владеет блокировкой до выхода из опроса, включая обработку ошибок.
pub trait CheckpointStore: Send + Sync {
    fn lock(&self, entry: &str) -> Result<Box<dyn Send>>;
    fn read(&self, entry: &str, generation: u64) -> Result<Checkpoint>;
    fn save(&self, entry: &str, generation: u64, checkpoint: &Checkpoint) -> Result<()>;
}

/// Err означает неизвестный исход. Отказы 409 и 422 — окончательные ответы.
pub trait Publisher: Send + Sync {
    fn respond_async(&self) -> bool {
        false
    }
    fn post_with_mode(&self, request: &PublishRequest, _: bool) -> Result<Publication> {
        self.post(request)
    }
    fn post(&self, request: &PublishRequest) -> Result<Publication>;
    fn poll(&self, request: &PublishRequest, operation_id: &str) -> Result<Publication>;
}

pub trait Backend: Send + Sync {
    fn input(&self) -> &dyn InputStore;
    fn checkpoints(&self) -> &dyn CheckpointStore;
    fn publisher(&self) -> &dyn Publisher;
}

/// Воспроизводимые отказы для проверки восстановления.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Faults {
    /// Отказать поставке, если в ней есть часть этой ветви.
    #[serde(default)]
    pub reject_version: Option<i64>,
    /// Сколько вызовов `poll` вернут `Checking` до исхода (долгая проверка).
    #[serde(default)]
    pub slow_check: u32,
    /// Имитация принимает POST, но возвращает ошибку связи (потеря ответа).
    #[serde(default)]
    pub drop_response: bool,
    /// Ошибка записи после N успешных блоков (сбой после блока).
    #[serde(default)]
    pub fail_after_blocks: Option<u32>,
}

// ---------------------------------------------------------------------------
// Итоги опроса
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stats {
    /// Число непустых страниц источника.
    #[serde(default)]
    pub pages: u64,
    /// Прочитано записей, включая повторы страниц.
    pub read: u64,
    /// Пропущено как известная пара (окно загрузчика или повтор внутри попытки).
    pub repeated: u64,
    /// Новых состояний отобрано.
    pub new: u64,
    /// Отклонено: форма не подходит ни одной ветви или нарушен контракт.
    pub rejected: u64,
    /// Записано физических блоков.
    pub blocks: u64,
    /// Новых состояний по логическим ветвям.
    pub per_version: BTreeMap<i64, u64>,
}

impl Stats {
    pub fn line(&self) -> String {
        let v: Vec<String> = self
            .per_version
            .iter()
            .map(|(k, n)| format!("v{k}={n}"))
            .collect();
        format!(
            "read={} repeated={} new={} rejected={} blocks={} [{}]",
            self.read,
            self.repeated,
            self.new,
            self.rejected,
            self.blocks,
            v.join(" ")
        )
    }
}

/// Итог одного задания.
#[derive(Clone, Debug)]
pub struct JobReport {
    pub entry: String,
    pub stats: Stats,
    pub outcome: Outcome,
    /// Поставки не было: новых состояний нет и смещения не изменились.
    pub skipped: bool,
}

#[cfg(test)]
mod incremental_model_tests {
    use super::*;
    use serde_json::json;

    fn field(name: &str, ty: FieldType) -> Field {
        Field {
            name: name.into(),
            ty,
            nullable: false,
            default: None,
            aliases: vec![],
        }
    }
    fn schema(fields: Vec<Field>) -> BranchSchema {
        BranchSchema {
            version: 1,
            schema_version: 1,
            table: "old".into(),
            fields,
            ignore: vec![],
            forbid: vec![],
        }
    }

    #[test]
    fn state_ignores_layout_and_normalizes_typed_values() {
        let old = schema(vec![
            field("old_price", FieldType::Decimal),
            field("at", FieldType::Timestamp),
            field("data", FieldType::Json),
        ]);
        let mut price = field("price", FieldType::Decimal);
        price.aliases.push("old_price".into());
        let mut current = schema(vec![
            field("data", FieldType::Json),
            field("at", FieldType::Timestamp),
            price,
        ]);
        current.schema_version = 2;
        current.table = "new".into();
        let a = LogicalState::from_stored(
            &old,
            &current,
            &[
                json!("150.00"),
                json!("2026-01-01T01:00:00+01:00"),
                json!({"b":2,"a":1}),
            ],
        )
        .unwrap();
        let b = LogicalState::new(
            &current,
            &[
                json!({"a":1,"b":2}),
                json!("2026-01-01T00:00:00Z"),
                json!("1.5e2"),
            ],
        )
        .unwrap();
        assert_eq!(a, b);
        current.version = 0;
        assert!(
            LogicalState::from_stored(
                &old,
                &current,
                &[json!("150"), json!("2026-01-01T00:00:00Z"), json!({})]
            )
            .is_err()
        );
    }

    #[test]
    fn batch_revision_input_and_old_position() {
        assert!(Record::from_batch_bytes(br#"{"id":1,"revision":1}"#, 2).is_err());
        assert_eq!(
            Record::from_batch_bytes(br#"{"id":1,"x":3}"#, 2)
                .unwrap()
                .revision,
            Revision::Int(2)
        );
        let p: Position = serde_json::from_str("{}").unwrap();
        assert_eq!(p.cursor, CursorState::default());
        assert!(next_batch_revision(Some(&p)).is_err());
        assert_eq!(next_batch_revision(None).unwrap(), 1);
        assert!(
            next_batch_revision(Some(&Position {
                batch_revision: Some(i64::MAX),
                ..p
            }))
            .is_err()
        );
    }

    #[test]
    fn input_validation() {
        let source = SourceSpec::Json {
            path: "test".into(),
        };
        let incremental = Mode::default();
        let mut options = InputOptions {
            by: Some("field \"name".into()),
            batch_revision: true,
            keep_missing: false,
            max_missing_percent: None,
        };
        assert!(options.validate(&source, &incremental).is_ok());
        options.by = Some("revision".into());
        assert!(options.validate(&source, &incremental).is_err());
        options.by = Some("x\0y".into());
        assert!(options.validate(&source, &incremental).is_err());
        options.by = None;
        assert!(options.validate(&source, &Mode::Full).is_ok());
    }
    #[test]
    fn cursor_duplicates_are_rejected_even_after_other_duplicate() {
        let data = br#"{"id":1,"revision":2,"x":1,"x":2,"cursor":3,"cursor":4}"#;
        assert!(Record::from_cursor_bytes(data, "cursor", None).is_err());
        let data = br#"{"id":1,"x":1,"x":2,"cursor":3,"cursor":4}"#;
        assert!(Record::from_cursor_bytes(data, "cursor", Some(1)).is_err());
        let data = br#"{"id":1,"x":1,"x":2,"cursor":3}"#;
        let mut record = Record::from_cursor_bytes(data, "cursor", Some(1)).unwrap();
        assert!(record.take_labels().is_err());
    }

    #[test]
    fn input_names_remain_exact_and_default_binding_is_unchanged() {
        let source = SourceSpec::Json {
            path: "test".into(),
        };
        let mode = Mode::default();
        let mut job = Job {
            entry: "test".into(),
            source,
            mode,
            input: InputOptions::default(),
            batch: Batch::default(),
            versions: VersionOpts::default(),
            target: Target::default(),
        };
        let old = job.binding();
        job.input.by = Some("revision".into());
        assert!(job.input.validate(&job.source, &job.mode).is_ok());
        assert_eq!(job.binding(), old);
        // Строка из одних пробелов — не имя поля, как и в `check_name` Lua.
        job.input.by = Some(" ".into());
        assert!(job.input.validate(&job.source, &job.mode).is_err());
        job.input.by = Some(" \t\r\n".into());
        assert!(job.input.validate(&job.source, &job.mode).is_err());
        job.input.by = Some(String::new());
        assert!(job.input.validate(&job.source, &job.mode).is_err());
        job.input.by = Some("\0".into());
        assert!(job.input.validate(&job.source, &job.mode).is_err());

        // Осмысленное имя с пробелами и кавычками остаётся без изменений.
        let spaced = "order \"id\" no";
        job.input.by = Some(spaced.into());
        assert!(job.input.validate(&job.source, &job.mode).is_ok());
        assert_eq!(job.input.by(), spaced);
        assert_ne!(job.binding(), old);
    }
}
