//! Локальная имитация сервиса поставки TypeQL (`model::Typeql`) на синтетике.
//!
//! Движка TypeQL здесь нет и второй БД прогресса не появляется: имитация хранит
//! ровно то, что по контракту принадлежит стороне сервиса — принятую позицию,
//! принятую историю пар и неизменяемых блоков, черновики и исходы попыток.
//! Успех этой имитации ничего не говорит о реальном приёме в TypeQL.
//!
//! Три состояния поставки разделены:
//!
//! * **черновик** — `prepare` + `write_part`, блоки лежат в `drafts/<attempt>/`;
//! * **публикация** — `finish` одной атомарной записью переводит попытку в `published`;
//! * **приём** — проверка прошла, блоки перенесены в историю, позиция сохранена.
//!
//! Единственный источник правды о попытке — её файл `attempts/<id>.json`; каждое
//! состояние появляется там одной атомарной заменой. `current.json` хранит только
//! идентификатор ведущей попытки входа. Решение держится до выдачи: пока исход не
//! отдан вызывающему, попытка видна в `overlap` как незавершённая, и `prepare`
//! нового батча не начинается. Поэтому опубликованный отказ переживает рестарт,
//! а потеря ответа не даёт ни повторной публикации, ни потери приёма.
//!
//! Точка фиксации приёма ровно одна — атомарная замена `accepted.json`. Сбой до
//! неё не меняет ничего; сбой после распознаётся по записи поставки и доводится
//! до конца при следующем `status`.
//!
//! Раскладка каталога состояния (`--state <dir>`):
//!
//! ```text
//! locks/<вход>.lock                              блокировка входа (flock)
//! entries/<вход>/g<поколение>/accepted.json      принятая позиция и состав истории
//! entries/<вход>/g<поколение>/current.json       идентификатор ведущей попытки
//! entries/<вход>/g<поколение>/batches/<n>/batch.json   сводки частей и пары
//! entries/<вход>/g<поколение>/batches/<n>/blocks/      неизменяемые блоки
//! entries/<вход>/g<поколение>/formats.json       незакрытые запросы регистрации
//! attempts/<attempt_id>.json                     состояние и исход попытки
//! drafts/<attempt_id>/v<ветвь>-s<формат>-b<seq>.json   блоки черновика
//! ```

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow, bail};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::model::{
    BatchKind, BranchSchema, Contracts, Faults, FinishRequest, FormatProposal, Id, LogicalState,
    Outcome, OverlapRequest, Pair, PairSet, PartBlock, PartSummary, PendingAttempt, PhysicalRow,
    Position, PrepareRequest, Prepared, RegisterOutcome, Revision, Typeql, Window, WindowScope,
};
use crate::physical;

// ---------------------------------------------------------------------------
// Файлы состояния
// ---------------------------------------------------------------------------

/// Запись файла целиком: временный файл рядом и атомарная замена. Полупрочитанного
/// состояния после сбоя не остаётся.
fn store<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| anyhow!("нет каталога для {}", path.display()))?;
    fs::create_dir_all(dir)?;
    let text = serde_json::to_vec_pretty(value)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(&text)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)
        .map_err(|e| anyhow!("не удалось заменить {}: {e}", path.display()))?;
    Ok(())
}

fn load<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(Some(serde_json::from_str(&text).map_err(|e| {
            anyhow!("состояние {} повреждено: {e}", path.display())
        })?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(anyhow!("не удалось прочитать {}: {e}", path.display())),
    }
}

/// Инъективное имя каталога по адресу входа: буквы, цифры, `_`, `-` и внутренние
/// точки остаются, любой другой байт UTF-8 кодируется как `%XX`. Разные адреса
/// никогда не дают одно имя, `.` и `..` не появляются. Длинные адреса
/// укорачиваются с отпечатком — он и сохраняет различимость.
fn key(entry: &str) -> String {
    let mut out = String::with_capacity(entry.len());
    for (i, b) in entry.bytes().enumerate() {
        let keep = b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || (b == b'.' && i > 0);
        if keep {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    if out.len() > 96 {
        let digest = hex(&Sha256::digest(entry.as_bytes()));
        out.truncate(80);
        out.push('-');
        out.push_str(&digest[..16]);
    }
    out
}

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}

// ---------------------------------------------------------------------------
// Кодирование `Id` и `Revision`
// ---------------------------------------------------------------------------
//
// `serde_json` собран с `arbitrary_precision`, а он ломает `#[serde(untagged)]`:
// число при буферизации превращается в служебную карту, и `Id`/`Revision` не
// читаются обратно. Поэтому сериализуем структуры обычным `serde` (ни одно поле
// не теряется, включая новые), а при чтении сами разбираем только те поля, где
// есть untagged-типы. Неизвестное поле блока или строки — явная ошибка: значит
// модель изменилась и local.rs надо обновить.

fn rev_opt(v: &Value) -> Result<Option<Revision>> {
    if v.is_null() {
        Ok(None)
    } else {
        Ok(Some(Revision::parse(v)?))
    }
}

fn pos_to_json(p: &Position) -> Result<Value> {
    serde_json::to_value(p).map_err(|e| anyhow!("позиция не сериализуется: {e}"))
}

/// Разбор позиции: `b` и `h` читаем вручную, остальные поля — `serde`, чтобы
/// любое новое поле `Position` (например привязка задания) сохранялось само.
fn pos_from_json(v: &Value) -> Result<Position> {
    let mut obj = v.clone();
    let (b, h) = (
        obj.get("b").cloned().unwrap_or(Value::Null),
        obj.get("h").cloned().unwrap_or(Value::Null),
    );
    match &mut obj {
        Value::Object(m) => {
            m.insert("b".to_string(), Value::Null);
            m.insert("h".to_string(), Value::Null);
        }
        other => bail!("позиция повреждена: ожидался объект, получено {other}"),
    }
    let mut pos: Position =
        serde_json::from_value(obj).map_err(|e| anyhow!("позиция повреждена: {e}"))?;
    pos.b = rev_opt(&b)?;
    pos.h = rev_opt(&h)?;
    Ok(pos)
}

fn pos_opt(v: &Value) -> Result<Option<Position>> {
    if v.is_null() {
        Ok(None)
    } else {
        Ok(Some(pos_from_json(v)?))
    }
}

fn pair_to_json(p: &Pair) -> Value {
    json!({ "id": p.id.to_value(), "revision": p.revision.to_value() })
}

fn pair_from_json(v: &Value) -> Result<Pair> {
    let id = v
        .get("id")
        .ok_or_else(|| anyhow!("в паре нет `id`"))
        .and_then(Id::parse)?;
    let rev = v
        .get("revision")
        .ok_or_else(|| anyhow!("в паре нет `revision`"))
        .and_then(Revision::parse)?;
    Ok(Pair::new(id, rev))
}

const ROW_KEYS: [&str; 4] = ["batch_id", "id", "revision", "values"];
const BLOCK_KEYS: [&str; 6] = [
    "version",
    "schema_version",
    "table",
    "seq",
    "rows",
    "content_hash",
];

fn known_keys(v: &Value, keys: &[&str], what: &str) -> Result<()> {
    let obj = v
        .as_object()
        .ok_or_else(|| anyhow!("{what}: ожидался объект"))?;
    for k in obj.keys() {
        if !keys.contains(&k.as_str()) {
            bail!("{what}: неизвестное поле `{k}` — модель изменилась, обновите local.rs");
        }
    }
    Ok(())
}

fn row_from_json(v: &Value) -> Result<PhysicalRow> {
    known_keys(v, &ROW_KEYS, "физическая строка")?;
    Ok(PhysicalRow {
        batch_id: v
            .get("batch_id")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("физическая строка: нет `batch_id`"))?
            .to_string(),
        id: Id::parse(v.get("id").ok_or_else(|| anyhow!("строка без `id`"))?)?,
        revision: Revision::parse(
            v.get("revision")
                .ok_or_else(|| anyhow!("строка без `revision`"))?,
        )?,
        values: match v.get("values") {
            Some(Value::Array(a)) => a.clone(),
            _ => bail!("физическая строка: `values` должно быть массивом"),
        },
    })
}

fn block_from_json(v: &Value) -> Result<PartBlock> {
    known_keys(v, &BLOCK_KEYS, "блок части")?;
    let num = |k: &str| -> Result<i64> {
        v.get(k)
            .and_then(Value::as_i64)
            .ok_or_else(|| anyhow!("блок части: `{k}` должно быть целым"))
    };
    Ok(PartBlock {
        version: num("version")?,
        schema_version: num("schema_version")?,
        table: v
            .get("table")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("блок части: нет `table`"))?
            .to_string(),
        seq: num("seq")? as u32,
        rows: match v.get("rows") {
            Some(Value::Array(a)) => a.iter().map(row_from_json).collect::<Result<_>>()?,
            _ => bail!("блок части: `rows` должно быть массивом"),
        },
        content_hash: v
            .get("content_hash")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("блок части: нет `content_hash`"))?
            .to_string(),
    })
}

fn read_block(path: &Path) -> Result<PartBlock> {
    let v: Value = load(path)?.ok_or_else(|| anyhow!("блок {} не найден", path.display()))?;
    block_from_json(&v).map_err(|e| anyhow!("{}: {e}", path.display()))
}

fn block_file(version: i64, schema_version: i64, seq: u32) -> String {
    format!("v{version}-s{schema_version}-b{seq:06}.json")
}

// ---------------------------------------------------------------------------
// Записи состояния
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    /// Черновик: блоки принимаются, манифеста ещё нет.
    Open,
    /// Манифест опубликован, исход не определён.
    Published,
    /// Решение принято: вход принят.
    Accepted,
    /// Решение принято: отказ.
    Rejected,
    /// Неопубликованный черновик отброшен.
    Aborted,
}

/// Единственный источник правды о попытке. Любое изменение — одна атомарная замена.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Attempt {
    id: String,
    entry: String,
    generation: u64,
    key: String,
    /// Значение `_batch_id` физических строк: десятичный номер поставки.
    batch_id: String,
    phase: Phase,
    /// Исход уже отдан вызывающему. До выдачи попытка остаётся незавершённой.
    #[serde(default)]
    delivered: bool,
    #[serde(default)]
    reason: Option<String>,
    /// Ожидаемая принятая позиция на момент `prepare` (JSON `Position`).
    #[serde(default)]
    expected: Value,
    /// Предложенная, а после приёма — сохранённая позиция (JSON `Position`).
    #[serde(default)]
    position: Value,
    /// Ревизия, закреплённая до чтения среза.
    #[serde(default)]
    batch_revision: Option<i64>,
    #[serde(default)]
    kind: BatchKind,
    /// Закреплённые форматы ветвей: один формат на ветвь на всю попытку.
    #[serde(default)]
    formats: Vec<BranchSchema>,
    /// Состав частей из `finish`.
    #[serde(default)]
    manifest: Vec<PartSummary>,
    /// Сколько блоков записано в каждую часть. Номер следующего блока части.
    #[serde(default)]
    blocks: BTreeMap<i64, u32>,
    /// Сколько ещё вызовов `status` ответят «проверка идёт».
    #[serde(default)]
    checks_left: u32,
}

impl Attempt {
    /// Исход попытки, если решение уже принято.
    fn outcome(&self) -> Result<Option<Outcome>> {
        Ok(match self.phase {
            Phase::Accepted => Some(Outcome::Accepted(pos_from_json(&self.position)?)),
            Phase::Rejected => Some(Outcome::Rejected {
                attempt_id: self.id.clone(),
                reason: self
                    .reason
                    .clone()
                    .unwrap_or_else(|| "отказ без причины".to_string()),
            }),
            _ => None,
        })
    }

    fn total_blocks(&self) -> u32 {
        self.blocks.values().sum()
    }
}

/// Отказ неопубликованного или отброшенного черновика.
fn not_published(att: &Attempt) -> Outcome {
    Outcome::Rejected {
        attempt_id: att.id.clone(),
        reason: att
            .reason
            .clone()
            .unwrap_or_else(|| "попытка не была опубликована".to_string()),
    }
}

/// Принятое состояние входа. Пары и строки хранятся в поставках, здесь — состав.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct AcceptedState {
    entry: String,
    generation: u64,
    /// Принятая позиция (JSON `Position`).
    position: Value,
    /// Номера принятых поставок по порядку приёма.
    #[serde(default)]
    batches: Vec<String>,
    /// Тип ключа всей истории: `int` или `text`. Смешение меняет физическую схему.
    #[serde(default)]
    id_kind: Option<String>,
    /// Шкала курсора всей истории: `number` или `time`.
    #[serde(default)]
    scale: Option<String>,
}

/// Принятая поставка: сводки частей, пары и ссылка на неизменяемые блоки.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct BatchRecord {
    batch_id: String,
    attempt_id: String,
    entry: String,
    generation: u64,
    kind: BatchKind,
    accepted_at: String,
    parts: Vec<PartSummary>,
    /// Принятая позиция этой поставки (JSON `Position`).
    position: Value,
    /// Принятые пары `(id, revision)` по всем ветвям, включая Deleted.
    pairs: Vec<Value>,
    /// Каталог неизменяемых блоков относительно записи поставки.
    blocks_dir: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Current {
    attempt_id: String,
}

/// Принятая история входа.
#[derive(Default)]
struct History {
    pairs: PairSet,
    ids: HashSet<Id>,
    id_kind: Option<String>,
    scale: Option<String>,
}

fn id_kind(id: &Id) -> &'static str {
    match id {
        Id::Int(_) => "int",
        Id::Text(_) => "text",
    }
}

/// Итог потоковой проверки черновика: пары и ключи, без нагрузки.
struct Verified {
    pairs: Vec<Pair>,
    ids: HashSet<Id>,
    id_kind: Option<String>,
    scale: Option<String>,
}

// ---------------------------------------------------------------------------
// Сервис
// ---------------------------------------------------------------------------

struct StoredLatest {
    schema: Arc<BranchSchema>,
    row: PhysicalRow,
}

/// Последние принятые состояния закреплённого среза попытки.
type LatestSnapshot = HashMap<Id, StoredLatest>;
/// Ячейка кэша одной попытки: срез читается один раз под своей блокировкой.
type LatestSlot = Arc<Mutex<Option<LatestSnapshot>>>;

pub struct Local {
    root: PathBuf,
    contracts: Contracts,
    /// Воспроизводимые отказы по адресу входа.
    faults: HashMap<String, Faults>,
    /// Захваченные блокировки входов. Файл держится открытым, flock снимает ОС.
    locks: Mutex<HashMap<String, File>>,
    latest_cache: Mutex<HashMap<String, LatestSlot>>,
}

impl Local {
    /// `state_dir` — из CLI `--state <dir>`. Контракты — из `<config>.contracts.json`.
    pub fn open(state_dir: &Path, contracts: Contracts) -> Result<Local> {
        fs::create_dir_all(state_dir)
            .map_err(|e| anyhow!("каталог состояния {}: {e}", state_dir.display()))?;
        Ok(Local {
            root: state_dir.to_path_buf(),
            contracts,
            faults: HashMap::new(),
            locks: Mutex::new(HashMap::new()),
            latest_cache: Mutex::new(HashMap::new()),
        })
    }

    /// Воспроизводимые отказы для тестов.
    pub fn with_faults(mut self, entry: &str, faults: Faults) -> Local {
        self.faults.insert(entry.to_string(), faults);
        self
    }

    fn faults(&self, entry: &str) -> Faults {
        self.faults.get(entry).cloned().unwrap_or_default()
    }

    /// Поколение входа задаёт контракт: смена поколения — другое состояние и
    /// обязательный новый начальный снимок.
    fn generation(&self, entry: &str) -> Result<u64> {
        Ok(self.contracts.entry(entry)?.generation)
    }

    fn branches(&self, entry: &str) -> Result<Vec<BranchSchema>> {
        Ok(self.contracts.entry(entry)?.branches.clone())
    }

    // -- пути ---------------------------------------------------------------

    fn entry_dir(&self, key: &str, generation: u64) -> PathBuf {
        self.root
            .join("entries")
            .join(key)
            .join(format!("g{generation}"))
    }
    fn accepted_path(&self, key: &str, generation: u64) -> PathBuf {
        self.entry_dir(key, generation).join("accepted.json")
    }
    fn current_path(&self, key: &str, generation: u64) -> PathBuf {
        self.entry_dir(key, generation).join("current.json")
    }
    fn batch_dir(&self, key: &str, generation: u64, batch_id: &str) -> PathBuf {
        self.entry_dir(key, generation)
            .join("batches")
            .join(crate::local::key(batch_id))
    }
    fn attempt_path(&self, attempt_id: &str) -> PathBuf {
        self.root
            .join("attempts")
            .join(format!("{}.json", key(attempt_id)))
    }
    fn draft_dir(&self, attempt_id: &str) -> PathBuf {
        self.root.join("drafts").join(key(attempt_id))
    }

    // -- взаимное исключение писателей --------------------------------------

    /// Захватить вход за этим процессом. Блокировка — `flock` на постоянно
    /// открытом файле: её снимает ОС при закрытии файла или гибели процесса,
    /// поэтому «мёртвых» блокировок и гонок за чужой файл не бывает.
    fn lock_entry(&self, entry: &str) -> Result<()> {
        let mut held = self.locks.lock().map_err(|_| anyhow!("замок отравлен"))?;
        if held.contains_key(entry) {
            return Ok(());
        }
        let path = self.root.join("locks").join(format!("{}.lock", key(entry)));
        fs::create_dir_all(path.parent().expect("каталог блокировок"))?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .map_err(|e| anyhow!("блокировка входа `{entry}`: {e}"))?;
        match file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => bail!(
                "вход `{entry}` уже ведёт другой писатель: двух писателей на один вход быть не должно"
            ),
            Err(e) => bail!("блокировка входа `{entry}`: {e}"),
        }
        held.insert(entry.to_string(), file);
        Ok(())
    }

    /// Снять блокировку входа: исход попытки доведён до вызывающего.
    fn release_entry(&self, entry: &str) {
        if let Ok(mut held) = self.locks.lock() {
            held.remove(entry);
        }
    }

    // -- принятое состояние -------------------------------------------------

    fn accepted_state(
        &self,
        entry: &str,
        key: &str,
        generation: u64,
    ) -> Result<Option<AcceptedState>> {
        let st: Option<AcceptedState> = load(&self.accepted_path(key, generation))?;
        if let Some(st) = &st
            && st.entry != entry
        {
            bail!(
                "состояние каталога принадлежит входу `{}`, а запрошен `{entry}`",
                st.entry
            );
        }
        Ok(st)
    }

    fn position_of(&self, entry: &str, key: &str, generation: u64) -> Result<Option<Position>> {
        match self.accepted_state(entry, key, generation)? {
            Some(st) => Ok(Some(pos_from_json(&st.position)?)),
            None => Ok(None),
        }
    }

    /// Номер поставки (`_batch_id`) для новой попытки. Отдельного счётчика нет:
    /// под блокировкой входа номер однозначно выводится из последней попытки.
    ///
    /// * попытка была отброшена или ещё не публиковалась — её номер свободен и
    ///   берётся снова, поэтому пропущенный опрос не рвёт нумерацию;
    /// * у попытки есть опубликованный исход (приём или отказ) — её номер занят
    ///   навсегда, берётся следующий;
    /// * попытки нет — номер продолжает принятые поставки позиции.
    fn next_batch_id(&self, last: Option<&Attempt>, position: Option<&Position>) -> Result<String> {
        let n = match last {
            Some(att) => {
                let used: u64 = att.batch_id.parse().map_err(|_| {
                    anyhow!("номер поставки `{}` не десятичное целое", att.batch_id)
                })?;
                match att.phase {
                    // Номер неопубликованной попытки свободен.
                    Phase::Open | Phase::Aborted => used,
                    // Опубликованный номер второй раз не используется даже при отказе.
                    _ => used + 1,
                }
            }
            None => position.map(|p| p.batches).unwrap_or(0) + 1,
        };
        Ok(n.to_string())
    }

    fn batch_record(
        &self,
        key: &str,
        generation: u64,
        batch_id: &str,
    ) -> Result<Option<BatchRecord>> {
        load(&self.batch_dir(key, generation, batch_id).join("batch.json"))
    }

    /// Принятая история: пары по всем ветвям, включая Deleted и заменённые ревизии.
    /// Читаются только пары — нагрузка принятых блоков не поднимается.
    fn history(&self, entry: &str, key: &str, generation: u64) -> Result<History> {
        let mut h = History::default();
        let Some(st) = self.accepted_state(entry, key, generation)? else {
            return Ok(h);
        };
        h.id_kind = st.id_kind.clone();
        h.scale = st.scale.clone();
        for batch_id in &st.batches {
            let rec = self
                .batch_record(key, generation, batch_id)?
                .ok_or_else(|| anyhow!("принятая поставка {batch_id} входа `{entry}` потеряна"))?;
            if rec.entry != entry {
                bail!("поставка {batch_id} принадлежит входу `{}`", rec.entry);
            }
            for p in &rec.pairs {
                let pair = pair_from_json(p)?;
                h.ids.insert(pair.id.clone());
                h.pairs.insert(pair);
            }
        }
        Ok(h)
    }

    // -- попытки ------------------------------------------------------------

    fn load_attempt(&self, attempt_id: &str) -> Result<Attempt> {
        let path = self.attempt_path(attempt_id);
        let att: Attempt = load(&path)?
            .ok_or_else(|| anyhow!("неизвестная попытка `{attempt_id}`: записи нет"))?;
        if att.id != attempt_id {
            bail!(
                "попытка `{attempt_id}`: запись принадлежит попытке `{}`",
                att.id
            );
        }
        Ok(att)
    }

    fn save_attempt(&self, att: &Attempt) -> Result<()> {
        store(&self.attempt_path(&att.id), att)
    }

    fn current(&self, key: &str, generation: u64) -> Result<Option<String>> {
        let c: Option<Current> = load(&self.current_path(key, generation))?;
        Ok(c.map(|c| c.attempt_id))
    }

    fn owns_entry(&self, att: &Attempt) -> Result<bool> {
        Ok(self.current(&att.key, att.generation)?.as_deref() == Some(att.id.as_str()))
    }

    /// Держит ли этот процесс файловую блокировку входа.
    fn holds_entry(&self, entry: &str) -> bool {
        self.locks
            .lock()
            .map(|held| held.contains_key(entry))
            .unwrap_or(false)
    }

    /// Снять блокировку входа, только если вход не ведёт уже другая попытка.
    /// Иначе прошлая попытка отпустила бы замок с чужого активного черновика.
    fn release_owned(&self, att: &Attempt) {
        match self.current(&att.key, att.generation) {
            Ok(Some(id)) if id != att.id => {}
            _ => self.release_entry(&att.entry),
        }
    }

    /// Перед изменением состояния попытки убедиться, что вход действительно за
    /// нами: сразу после рестарта без overlap в этом процессе замка ещё нет.
    /// После захвата `current` перечитывается — владелец мог смениться.
    fn lock_for_mutation(&self, att: &Attempt) -> Result<bool> {
        if !self.holds_entry(&att.entry) {
            self.lock_entry(&att.entry)?;
        }
        self.owns_entry(att)
    }

    /// Взять замок входа и перечитать запись попытки. Любое решение попытки —
    /// мутация, а сразу после рестарта без overlap замка в этом процессе нет.
    /// Перечитывание обязательно: устаревшие поля не должны затирать свежие.
    fn reload_for_mutation(&self, att: &Attempt) -> Result<Attempt> {
        if !self.holds_entry(&att.entry) {
            self.lock_entry(&att.entry)?;
        }
        self.load_attempt(&att.id)
    }

    /// Выдать исход вызывающему: отметить решение доставленным и снять блокировку.
    /// Уже доставленный исход возвращается как есть, без записи и без замка.
    /// Недоставленный исход пишется под замком входа — его берёт вызывающий.
    fn deliver(&self, att: &mut Attempt, outcome: Outcome) -> Result<Outcome> {
        if att.delivered {
            return Ok(outcome);
        }
        debug_assert!(
            self.holds_entry(&att.entry),
            "запись исхода без замка входа"
        );
        att.delivered = true;
        self.save_attempt(att)?;
        self.latest_cache
            .lock()
            .map_err(|_| anyhow!("кэш среза недоступен"))?
            .remove(&att.id);
        self.release_owned(att);
        Ok(outcome)
    }

    fn abort_draft(&self, att: &mut Attempt, reason: &str) -> Result<()> {
        att.phase = Phase::Aborted;
        att.reason = Some(reason.to_string());
        att.delivered = true;
        self.save_attempt(att)?;
        let _ = fs::remove_dir_all(self.draft_dir(&att.id));
        self.latest_cache
            .lock()
            .map_err(|_| anyhow!("кэш среза недоступен"))?
            .remove(&att.id);
        Ok(())
    }

    // -- проверка -----------------------------------------------------------

    /// Потоковая проверка черновика: каждый блок читается отдельно, в памяти
    /// остаются только пары и хэши строк. Возвращает либо причину отказа, либо
    /// пары поставки.
    fn verify(
        &self,
        att: &Attempt,
        blocks_dir: &Path,
    ) -> Result<std::result::Result<Verified, String>> {
        macro_rules! reject {
            ($($arg:tt)*) => { return Ok(Err(format!($($arg)*))) };
        }

        let mut seen_versions: HashSet<i64> = HashSet::new();
        let mut expected_files: HashSet<String> = HashSet::new();
        let mut out = Verified {
            pairs: Vec::new(),
            ids: HashSet::new(),
            id_kind: None,
            scale: None,
        };
        let mut delivered: HashSet<Pair> = HashSet::new();

        for part in &att.manifest {
            if !seen_versions.insert(part.version) {
                reject!("ветвь {}: в поставке две части одной ветви", part.version);
            }
            let Some(schema) = att
                .formats
                .iter()
                .find(|f| f.version == part.version && f.schema_version == part.schema_version)
            else {
                reject!(
                    "за попыткой не закреплён формат {} ветви {}",
                    part.schema_version,
                    part.version
                );
            };
            if part.table != schema.table {
                reject!(
                    "ветвь {}: часть `{}` вместо закреплённой `{}`",
                    part.version,
                    part.table,
                    schema.table
                );
            }
            let mut hashes: Vec<String> = Vec::with_capacity(part.rows);
            for seq in 0..part.blocks {
                let name = block_file(part.version, part.schema_version, seq);
                let path = blocks_dir.join(&name);
                if !path.exists() {
                    reject!(
                        "ветвь {}: блок {seq} не записан, состав части неполон",
                        part.version
                    );
                }
                expected_files.insert(name);
                let block = match read_block(&path) {
                    Ok(b) => b,
                    Err(e) => reject!("ветвь {}: {e:#}", part.version),
                };
                if block.seq != seq {
                    reject!(
                        "ветвь {}: в файле блока {seq} лежит блок {}",
                        part.version,
                        block.seq
                    );
                }
                // Отпечаток блока, контракт колонок и типы пересчитывает физика.
                if let Err(e) = physical::check_block(schema, &block) {
                    reject!("ветвь {}: {e:#}", part.version);
                }
                for row in &block.rows {
                    if row.batch_id != att.batch_id {
                        reject!(
                            "ветвь {}: строка {} помечена поставкой `{}`, у попытки `{}`",
                            part.version,
                            row.id,
                            row.batch_id,
                            att.batch_id
                        );
                    }
                    if let Some(r) = att.batch_revision
                        && row.revision != Revision::Int(r)
                    {
                        reject!("строка {}: ревизия отличается от закреплённой {r}", row.id);
                    }
                    let kind = id_kind(&row.id).to_string();
                    match &out.id_kind {
                        Some(k) if *k != kind => reject!(
                            "в поставке разные типы ключа: {k} и {kind} (ключ {})",
                            row.id
                        ),
                        Some(_) => {}
                        None => out.id_kind = Some(kind),
                    }
                    let scale = row.revision.scale().to_string();
                    match &out.scale {
                        Some(s) if *s != scale => reject!(
                            "в поставке разные шкалы revision: {s} и {scale} (ключ {})",
                            row.id
                        ),
                        Some(_) => {}
                        None => out.scale = Some(scale),
                    }
                    let pair = Pair::new(row.id.clone(), row.revision.clone());
                    if !delivered.insert(pair.clone()) {
                        reject!(
                            "ветвь {}: пара ({}, {}) передана в поставке дважды",
                            part.version,
                            row.id,
                            row.revision
                        );
                    }
                    if att.kind == BatchKind::Snapshot && !out.ids.insert(row.id.clone()) {
                        reject!("в снимке больше одного состояния ключа {}", row.id);
                    }
                    if att.kind != BatchKind::Snapshot {
                        out.ids.insert(row.id.clone());
                    }
                    match physical::row_hash(schema, row) {
                        Ok(h) => hashes.push(h),
                        Err(e) => reject!("ветвь {}: {e:#}", part.version),
                    }
                    out.pairs.push(pair);
                }
            }
            if hashes.len() != part.rows {
                reject!(
                    "ветвь {}: записано строк {}, в сводке части {}",
                    part.version,
                    hashes.len(),
                    part.rows
                );
            }
            let computed = physical::part_hash(&mut hashes);
            if computed != part.content_hash {
                reject!(
                    "ветвь {}: content_hash части не сошёлся (пересчитан {computed}, заявлен {})",
                    part.version,
                    part.content_hash
                );
            }
        }

        // Записанного вне состава поставки быть не должно: ни лишнего блока,
        // ни блока ветви, которой нет в манифесте.
        match fs::read_dir(blocks_dir) {
            Ok(rd) => {
                for e in rd {
                    let e = e?;
                    let name = e.file_name().to_string_lossy().to_string();
                    if !expected_files.contains(&name) {
                        reject!("в черновике лишний блок `{name}`: состав поставки не сходится");
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if !att.manifest.iter().all(|p| p.blocks == 0) {
                    reject!("черновик попытки потерян: блоки не записаны");
                }
            }
            Err(e) => bail!("черновик {}: {e}", blocks_dir.display()),
        }

        Ok(Ok(out))
    }

    /// Смысловые правила поставки поверх проверенного черновика.
    fn judge(
        &self,
        att: &Attempt,
        v: &Verified,
        proposed: &Position,
    ) -> Result<std::result::Result<(), String>> {
        macro_rules! reject {
            ($($arg:tt)*) => { return Ok(Err(format!($($arg)*))) };
        }

        let faults = self.faults(&att.entry);
        if let Some(version) = faults.reject_version
            && att.manifest.iter().any(|p| p.version == version)
        {
            reject!("проверка отклонила часть ветви {version}");
        }
        if att.manifest.is_empty() {
            reject!("в поставке нет ни одной части");
        }

        let prev = self.position_of(&att.entry, &att.key, att.generation)?;
        if prev != pos_opt(&att.expected)? {
            reject!("принятая позиция изменилась во время попытки");
        }
        if let Some(r) = att.batch_revision
            && proposed.batch_revision != Some(r)
        {
            reject!("позиция не содержит закреплённую ревизию {r}");
        }
        if att.batch_revision.is_none()
            && proposed.batch_revision != prev.as_ref().and_then(|p| p.batch_revision)
        {
            reject!("обычная поставка не может менять синтетическую ревизию");
        }
        let snapshot_done = prev.as_ref().map(|p| p.snapshot_done).unwrap_or(false);
        if !snapshot_done && att.kind != BatchKind::Snapshot {
            reject!("первая поставка поколения должна быть полным снимком");
        }

        let history = self.history(&att.entry, &att.key, att.generation)?;

        // Тип ключа и шкала курсора у всей истории входа одни: иначе у ветви
        // разъезжается физическая схема, а курсор становится несравнимым.
        if let (Some(old), Some(new)) = (&history.id_kind, &v.id_kind)
            && old != new
        {
            reject!("тип ключа истории {old}, в поставке {new}");
        }
        if let (Some(old), Some(new)) = (&history.scale, &v.scale)
            && old != new
        {
            reject!("шкала revision истории {old}, в поставке {new}");
        }

        match att.kind {
            BatchKind::Delta => {
                for pair in &v.pairs {
                    if history.pairs.contains(pair) {
                        reject!(
                            "повторная публикация принятой пары ({}, {})",
                            pair.id,
                            pair.revision
                        );
                    }
                }
            }
            BatchKind::Snapshot => {
                // Снимок охватывает все объявленные ветви, в том числе пустыми частями.
                let mut declared: Vec<i64> = self
                    .branches(&att.entry)?
                    .iter()
                    .map(|b| b.version)
                    .collect();
                declared.sort_unstable();
                declared.dedup();
                for version in declared {
                    if !att.manifest.iter().any(|p| p.version == version) {
                        reject!(
                            "в снимке нет части объявленной ветви {version}: пустая часть обязательна"
                        );
                    }
                }
                // По одному состоянию на каждый известный ключ, включая удалённые.
                for id in &history.ids {
                    if !v.ids.contains(id) {
                        reject!("в снимке нет известного ключа {id}");
                    }
                }
            }
        }

        // Позиция не уходит назад: ни граница, ни смещение журнала.
        if let Some(prev) = &prev {
            if let (Some(old), Some(new)) = (&prev.h, &proposed.h)
                && old.cmp_checked(new)? == std::cmp::Ordering::Greater
            {
                reject!("откат верхней границы: принятая H {old} выше предложенной {new}");
            }
            for (part, old) in &prev.offsets {
                if let Some(new) = proposed.offsets.get(part)
                    && new < old
                {
                    reject!("партиция {part}: смещение уходит назад ({old} -> {new})");
                }
            }
        }
        if let (Some(b), Some(h)) = (&proposed.b, &proposed.h)
            && b.cmp_checked(h)? == std::cmp::Ordering::Greater
        {
            reject!("предложенная B {b} выше H {h}");
        }
        Ok(Ok(()))
    }

    // -- решение и приём ----------------------------------------------------

    /// Определить исход опубликованной попытки. Повторный вызов ничего не
    /// публикует и не принимает заново.
    fn resolve(&self, att: &mut Attempt) -> Result<Outcome> {
        if let Some(out) = att.outcome()? {
            return Ok(out);
        }
        if att.phase != Phase::Published {
            bail!("попытка {}: исхода нет, манифест не опубликован", att.id);
        }

        // Приём мог быть зафиксирован раньше: сбой между переносом блоков,
        // заменой accepted.json и записью исхода. Доводим до конца, не повторяя.
        if let Some(rec) = self.batch_record(&att.key, att.generation, &att.batch_id)? {
            if rec.attempt_id != att.id {
                let reason = format!(
                    "номер поставки {} уже занят попыткой {}",
                    att.batch_id, rec.attempt_id
                );
                return self.reject(att, reason);
            }
            // Запись поставки доверия сама по себе не даёт: перед финализацией
            // заново пересчитываем фактические блоки (черновик или уже
            // перенесённые) и сверяем их с манифестом и записанными парами.
            // Если блоки пропали, приём не завершается и позиция стоит.
            self.recheck(att, &rec)?;
            return self.finish_commit(att, &rec);
        }

        let proposed = pos_from_json(&att.position)?;
        let verified = match self.verify(att, &self.draft_dir(&att.id))? {
            Ok(v) => v,
            Err(reason) => return self.reject(att, reason),
        };
        if let Err(reason) = self.judge(att, &verified, &proposed)? {
            return self.reject(att, reason);
        }
        self.commit(att, verified, proposed)
    }

    /// Восстановление после сбоя: пересчитать фактические блоки поставки и
    /// сверить их с её записью. Ошибка здесь не решает исход — попытка остаётся
    /// опубликованной и незавершённой, прогресс не двигается.
    fn recheck(&self, att: &Attempt, rec: &BatchRecord) -> Result<()> {
        let draft = self.draft_dir(&att.id);
        let moved = self
            .batch_dir(&att.key, att.generation, &att.batch_id)
            .join(&rec.blocks_dir);
        let dir = if draft.exists() { draft } else { moved };
        let empty = rec.parts.iter().all(|p| p.blocks == 0);
        if !dir.exists() && !empty {
            bail!(
                "поставка {} входа `{}`: блоки потеряны, восстановить состав нечем; \
                 приём не завершается и позиция не двигается",
                att.batch_id,
                att.entry
            );
        }
        let verified = match self.verify(att, &dir)? {
            Ok(v) => v,
            Err(reason) => bail!(
                "поставка {} входа `{}` после сбоя не сходится: {reason}; \
                 приём не завершается и позиция не двигается",
                att.batch_id,
                att.entry
            ),
        };
        let recorded: HashSet<Pair> = rec
            .pairs
            .iter()
            .map(pair_from_json)
            .collect::<Result<HashSet<Pair>>>()?;
        let found: HashSet<Pair> = verified.pairs.iter().cloned().collect();
        if verified.pairs.len() != rec.pairs.len() || found != recorded {
            bail!(
                "поставка {} входа `{}`: в блоках {} пар, в записи поставки {}; \
                 приём не завершается и позиция не двигается",
                att.batch_id,
                att.entry,
                verified.pairs.len(),
                rec.pairs.len()
            );
        }
        Ok(())
    }

    fn reject(&self, att: &mut Attempt, reason: String) -> Result<Outcome> {
        att.phase = Phase::Rejected;
        att.reason = Some(reason.clone());
        att.delivered = false;
        self.save_attempt(att)?;
        let _ = fs::remove_dir_all(self.draft_dir(&att.id));
        Ok(Outcome::Rejected {
            attempt_id: att.id.clone(),
            reason,
        })
    }

    /// Фиксация приёма. Порядок шагов таков, что сбой на любом из них виден и
    /// доводится до конца: запись поставки → перенос блоков → замена `accepted.json`.
    fn commit(&self, att: &mut Attempt, v: Verified, proposed: Position) -> Result<Outcome> {
        let prev_state = self.accepted_state(&att.entry, &att.key, att.generation)?;
        let prev = match &prev_state {
            Some(st) => pos_from_json(&st.position)?,
            None => Position::default(),
        };

        // Позиция приходит от загрузчика целиком: ни одно её поле не теряется,
        // сервис ведёт только номер поставки и факт начального снимка.
        let mut position = proposed;
        position.batches = prev.batches + 1;
        position.snapshot_done = prev.snapshot_done || att.kind == BatchKind::Snapshot;

        let record = BatchRecord {
            batch_id: att.batch_id.clone(),
            attempt_id: att.id.clone(),
            entry: att.entry.clone(),
            generation: att.generation,
            kind: att.kind,
            accepted_at: now(),
            parts: att.manifest.clone(),
            position: pos_to_json(&position)?,
            pairs: v.pairs.iter().map(pair_to_json).collect(),
            blocks_dir: "blocks".to_string(),
        };
        // 1. Запись поставки. Пока её нет в accepted.json, поставка не принята.
        store(
            &self
                .batch_dir(&att.key, att.generation, &att.batch_id)
                .join("batch.json"),
            &record,
        )?;
        self.finish_commit(att, &record)
    }

    /// Довести фиксацию до конца: перенести блоки и заменить `accepted.json`.
    /// Шаги идемпотентны, поэтому повтор после сбоя безопасен.
    fn finish_commit(&self, att: &mut Attempt, rec: &BatchRecord) -> Result<Outcome> {
        let dir = self.batch_dir(&att.key, att.generation, &att.batch_id);
        let blocks = dir.join(&rec.blocks_dir);
        // 2. Неизменяемые блоки переезжают в историю одним переименованием.
        if !blocks.exists() {
            let draft = self.draft_dir(&att.id);
            if draft.exists() {
                fs::create_dir_all(&dir)?;
                fs::rename(&draft, &blocks)
                    .map_err(|e| anyhow!("перенос блоков поставки {}: {e}", att.batch_id))?;
            } else if rec.parts.iter().all(|p| p.blocks == 0) {
                // Поставка целиком из пустых частей: переносить нечего.
                fs::create_dir_all(&blocks)?;
            } else {
                bail!(
                    "поставка {} входа `{}`: блоков нет ни в черновике, ни в истории; \
                     приём не завершается и позиция не двигается",
                    att.batch_id,
                    att.entry
                );
            }
        }

        let position = pos_from_json(&rec.position)?;
        if let Some(r) = att.batch_revision
            && position.batch_revision != Some(r)
        {
            bail!(
                "поставка {}: сохранённая ревизия не совпадает с закреплённой",
                att.batch_id
            );
        }
        let existing = self.accepted_state(&att.entry, &att.key, att.generation)?;
        let already_accepted = existing
            .as_ref()
            .is_some_and(|s| s.batches.contains(&att.batch_id));
        if !already_accepted
            && self.position_of(&att.entry, &att.key, att.generation)? != pos_opt(&att.expected)?
        {
            bail!("поставка {}: позиция изменилась до фиксации", att.batch_id);
        }
        if already_accepted
            && existing
                .as_ref()
                .is_some_and(|s| s.position != rec.position)
        {
            bail!(
                "поставка {}: зафиксированная позиция не совпадает с записью",
                att.batch_id
            );
        }
        let mut state = self
            .accepted_state(&att.entry, &att.key, att.generation)?
            .unwrap_or(AcceptedState {
                entry: att.entry.clone(),
                generation: att.generation,
                position: Value::Null,
                batches: Vec::new(),
                id_kind: None,
                scale: None,
            });
        if !state.batches.iter().any(|b| b == &att.batch_id) {
            state.batches.push(att.batch_id.clone());
        }
        state.position = rec.position.clone();
        if let Some(p) = rec.pairs.first() {
            let pair = pair_from_json(p)?;
            state
                .id_kind
                .get_or_insert_with(|| id_kind(&pair.id).to_string());
            state
                .scale
                .get_or_insert_with(|| pair.revision.scale().to_string());
        }
        // 3. Точка фиксации приёма: одна атомарная замена.
        store(&self.accepted_path(&att.key, att.generation), &state)?;

        // 4. Исход попытки. Сбой до этой записи распознаётся по записи поставки.
        att.phase = Phase::Accepted;
        att.position = rec.position.clone();
        att.delivered = false;
        self.save_attempt(att)?;
        let _ = fs::remove_dir_all(self.draft_dir(&att.id));
        Ok(Outcome::Accepted(position))
    }
}

impl Local {
    fn prepare_inner(&self, req: &PrepareRequest, batch_revision: Option<i64>) -> Result<Prepared> {
        self.lock_entry(&req.entry)?;
        let generation = self.generation(&req.entry)?;
        if req.generation != generation {
            bail!(
                "вход `{}`: поколение {} не совпадает с объявленным {generation}",
                req.entry,
                req.generation
            );
        }
        let k = key(&req.entry);

        // Незавершённая попытка решается до новой поставки. Её же запись задаёт
        // следующий номер поставки.
        let mut last: Option<Attempt> = None;
        if let Some(id) = self.current(&k, generation)? {
            let mut att = self.load_attempt(&id)?;
            match att.phase {
                // Черновик без манифеста: его можно отбросить и перечитать диапазон.
                Phase::Open => self.abort_draft(&mut att, "черновик отброшен новым prepare")?,
                Phase::Published => bail!(
                    "вход `{}`: попытка {} опубликована, исход неизвестен; \
                     узнайте его через status до новой поставки",
                    req.entry,
                    att.id
                ),
                _ if !att.delivered => bail!(
                    "вход `{}`: исход попытки {} ещё не получен; \
                     спросите status, прежде чем начинать новую поставку",
                    req.entry,
                    att.id
                ),
                _ => {}
            }
            last = Some(att);
        }

        // Один писатель: ожидаемая позиция обязана совпасть с принятой.
        let position = self.position_of(&req.entry, &k, generation)?;
        if position != req.expected {
            bail!(
                "вход `{}`: принятая позиция не та, что ожидал писатель \
                 (ожидалась {:?}, принята {:?})",
                req.entry,
                req.expected,
                position
            );
        }

        if let Some(r) = batch_revision {
            let expected_r = crate::model::next_batch_revision(position.as_ref())?;
            if r != expected_r {
                bail!("ожидалась синтетическая ревизия {expected_r}, получена {r}");
            }
        }

        // Один формат на ветвь на всю попытку: берём наибольший schema_version.
        let declared = self.branches(&req.entry)?;
        let mut versions: Vec<i64> = req.branches.clone();
        versions.sort_unstable();
        versions.dedup();
        let mut formats: Vec<BranchSchema> = Vec::new();
        for v in &versions {
            // Действующий формат ветви выбирает сторона TypeQL — здесь это
            // наибольший объявленный `schema_version`. Прежние раскладки
            // остаются в истории и в окне, но в новую поставку не идут:
            // на ветвь в поставке закрепляется ровно один формат.
            let best = declared
                .iter()
                .filter(|b| b.version == *v)
                .max_by_key(|b| b.schema_version)
                .ok_or_else(|| anyhow!("вход `{}`: ветвь {v} не объявлена", req.entry))?;
            formats.push(best.clone());
        }

        // Номер поставки выводится из последней попытки под блокировкой входа.
        let batch_id = self.next_batch_id(last.as_ref(), position.as_ref())?;
        let id = format!(
            "{k}-g{generation}-b{batch_id}-{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        );
        let root = self.draft_dir(&id);
        fs::create_dir_all(&root)?;

        let att = Attempt {
            id: id.clone(),
            entry: req.entry.clone(),
            generation,
            key: k.clone(),
            batch_id: batch_id.clone(),
            phase: Phase::Open,
            delivered: false,
            reason: None,
            expected: match &req.expected {
                Some(p) => pos_to_json(p)?,
                None => Value::Null,
            },
            position: Value::Null,
            batch_revision,
            kind: BatchKind::default(),
            formats: formats.clone(),
            manifest: Vec::new(),
            blocks: BTreeMap::new(),
            checks_left: 0,
        };
        self.save_attempt(&att)?;
        store(
            &self.current_path(&k, generation),
            &Current {
                attempt_id: id.clone(),
            },
        )?;

        Ok(Prepared {
            attempt_id: id,
            batch_id,
            root,
            formats,
        })
    }

    fn latest_snapshot(&self, att: &Attempt) -> Result<HashMap<Id, StoredLatest>> {
        let mut states: HashMap<Id, StoredLatest> = HashMap::new();
        let Some(st) = self.accepted_state(&att.entry, &att.key, att.generation)? else {
            return Ok(states);
        };
        let position = pos_from_json(&st.position)?;
        if st.batches.len() as u64 != position.batches
            || st.batches.is_empty()
            || st.batches.iter().collect::<HashSet<_>>().len() != st.batches.len()
            || Some(position.clone()) != pos_opt(&att.expected)?
        {
            bail!("состав принятой истории не совпадает с позицией");
        }
        for (index, batch) in st.batches.iter().enumerate() {
            let rec = self
                .batch_record(&att.key, att.generation, batch)?
                .ok_or_else(|| anyhow!("принятая поставка {batch} потеряна"))?;
            if rec.entry != att.entry || rec.generation != att.generation || rec.batch_id != *batch
            {
                bail!("принятая поставка принадлежит другому входу");
            }
            let rec_position = pos_from_json(&rec.position)?;
            if rec_position.batches != index as u64 + 1
                || (index + 1 == st.batches.len() && rec_position != position)
            {
                bail!("принятая поставка {batch}: позиция не совпадает с составом истории");
            }
            let origin = self.load_attempt(&rec.attempt_id)?;
            if origin.entry != rec.entry
                || origin.generation != rec.generation
                || origin.batch_id != rec.batch_id
                || origin.manifest != rec.parts
                || origin.kind != rec.kind
                || origin.position != rec.position
            {
                bail!("принятая поставка {batch}: манифест не совпадает с исходной попыткой");
            }
            let dir = self
                .batch_dir(&att.key, att.generation, batch)
                .join(&rec.blocks_dir);
            let verified = self
                .verify(&origin, &dir)?
                .map_err(|e| anyhow!("принятая поставка {batch}: {e}"))?;
            let recorded = rec
                .pairs
                .iter()
                .map(pair_from_json)
                .collect::<Result<HashSet<_>>>()?;
            let found: HashSet<_> = verified.pairs.iter().cloned().collect();
            if verified.pairs.len() != rec.pairs.len() || recorded != found {
                bail!("принятая поставка {batch}: пары не совпадают с записью");
            }
            for part in &rec.parts {
                let original = origin
                    .formats
                    .iter()
                    .find(|f| f.version == part.version && f.schema_version == part.schema_version)
                    .ok_or_else(|| anyhow!("исходный формат ветви {} потерян", part.version))?;
                let original = Arc::new(original.clone());
                for seq in 0..part.blocks {
                    let path = dir.join(block_file(part.version, part.schema_version, seq));
                    for row in read_block(&path)?.rows {
                        let replace = match states.get(&row.id) {
                            Some(old) => {
                                row.revision.cmp_checked(&old.row.revision)?
                                    == std::cmp::Ordering::Greater
                            }
                            None => true,
                        };
                        if replace {
                            states.insert(
                                row.id.clone(),
                                StoredLatest {
                                    schema: Arc::clone(&original),
                                    row,
                                },
                            );
                        }
                    }
                }
            }
        }
        Ok(states)
    }
}

impl Typeql for Local {
    fn overlap(&self, req: &OverlapRequest) -> Result<Window> {
        // Взаимное исключение по входу берётся здесь и держится до исхода.
        self.lock_entry(&req.entry)?;
        let generation = self.generation(&req.entry)?;
        // Явно запрошенное поколение обязано совпасть с объявленным: позиция
        // чужого поколения не переиспользуется, молча подменять её нельзя.
        if let Some(asked) = req.generation
            && asked != generation
        {
            bail!(
                "вход `{}`: запрошено поколение {asked}, объявлено {generation}; \
                     у каждого поколения своя принятая позиция и свой начальный снимок",
                req.entry
            );
        }
        let k = key(&req.entry);
        let position = self.position_of(&req.entry, &k, generation)?;
        let history = self.history(&req.entry, &k, generation)?;

        // В окно входят только принятые пары: от сохранённой B до прошлой H.
        let pairs: PairSet = match (req.scope, &position) {
            (WindowScope::All, _) | (WindowScope::FromB, None) => history.pairs,
            (WindowScope::FromB, Some(p))
                if p.cursor.by.is_some() || p.batch_revision.is_some() =>
            {
                history.pairs
            }
            (WindowScope::FromB, Some(p)) => {
                let mut out = PairSet::new();
                for pair in history.pairs {
                    let above = match &p.b {
                        Some(b) => pair.revision.cmp_checked(b)? != std::cmp::Ordering::Less,
                        None => true,
                    };
                    let below = match &p.h {
                        Some(h) => pair.revision.cmp_checked(h)? != std::cmp::Ordering::Greater,
                        None => true,
                    };
                    if above && below {
                        out.insert(pair);
                    }
                }
                out
            }
        };

        // Незавершённой считается и попытка с решением, которое ещё не выдано:
        // опубликованный отказ не должен потеряться при рестарте.
        let pending = match self.current(&k, generation)? {
            Some(id) => {
                let att = self.load_attempt(&id)?;
                match att.phase {
                    Phase::Open => Some(PendingAttempt {
                        attempt_id: att.id,
                        published: false,
                    }),
                    Phase::Published => Some(PendingAttempt {
                        attempt_id: att.id,
                        published: true,
                    }),
                    _ if !att.delivered => Some(PendingAttempt {
                        attempt_id: att.id,
                        published: true,
                    }),
                    _ => None,
                }
            }
            None => None,
        };

        Ok(Window {
            entry: req.entry.clone(),
            generation,
            position,
            pairs,
            // Локальная имитация отдаёт срез целиком и подтверждает его конец.
            complete: true,
            branches: self.branches(&req.entry)?,
            pending,
        })
    }

    fn prepare(&self, req: &PrepareRequest) -> Result<Prepared> {
        self.prepare_inner(req, None)
    }

    fn prepare_batch(&self, req: &PrepareRequest, revision: i64) -> Result<Prepared> {
        self.prepare_inner(req, Some(revision))
    }

    fn latest(&self, attempt_id: &str, ids: &[Id]) -> Result<HashMap<Id, Option<LogicalState>>> {
        let att = self.load_attempt(attempt_id)?;
        if att.phase != Phase::Open
            || att.batch_revision.is_none()
            || !self.holds_entry(&att.entry)
            || !self.owns_entry(&att)?
        {
            bail!("попытка {attempt_id}: закреплённый срез недоступен");
        }
        if self.position_of(&att.entry, &att.key, att.generation)? != pos_opt(&att.expected)? {
            bail!("попытка {attempt_id}: принятая позиция изменилась");
        }
        // Общий замок кэша снимаем до чтения истории: срез попытки читается под
        // её собственной блокировкой, остальные попытки не ждут.
        let slot: LatestSlot = {
            let mut cache = self
                .latest_cache
                .lock()
                .map_err(|_| anyhow!("кэш среза недоступен"))?;
            Arc::clone(cache.entry(attempt_id.to_owned()).or_default())
        };
        let mut snapshot = slot.lock().map_err(|_| anyhow!("кэш попытки недоступен"))?;
        if snapshot.is_none() {
            *snapshot = Some(self.latest_snapshot(&att)?);
        }
        let states = snapshot.as_ref().expect("срез создан");
        ids.iter()
            .map(|id| {
                let state = match states.get(id) {
                    None => None,
                    Some(stored) => {
                        let current = att
                            .formats
                            .iter()
                            .find(|f| f.version == stored.schema.version)
                            .ok_or_else(|| {
                                anyhow!(
                                    "текущий формат ветви {} не закреплён",
                                    stored.schema.version
                                )
                            })?;
                        Some(LogicalState::from_stored(
                            &stored.schema,
                            current,
                            &stored.row.values,
                        )?)
                    }
                };
                Ok((id.clone(), state))
            })
            .collect()
    }

    fn write_part(&self, attempt_id: &str, block: &PartBlock) -> Result<()> {
        let mut att = self.load_attempt(attempt_id)?;
        if att.phase != Phase::Open {
            bail!("попытка {attempt_id}: черновик закрыт, блоки больше не принимаются");
        }
        // Запись в черновик — мутация: замок входа должен быть за нами.
        if !self.lock_for_mutation(&att)? {
            bail!(
                "попытка {attempt_id}: вход `{}` ведёт другая попытка",
                att.entry
            );
        }
        let schema = att
            .formats
            .iter()
            .find(|f| f.version == block.version)
            .ok_or_else(|| anyhow!("ветвь {} не заявлена в попытке {attempt_id}", block.version))?
            .clone();
        if schema.schema_version != block.schema_version || schema.table != block.table {
            bail!(
                "ветвь {}: за попыткой закреплён формат {} `{}`, пришёл {} `{}`",
                block.version,
                schema.schema_version,
                schema.table,
                block.schema_version,
                block.table
            );
        }
        for row in &block.rows {
            if row.batch_id != att.batch_id {
                bail!(
                    "строка {}: `_batch_id` = `{}`, у попытки `{}`",
                    row.id,
                    row.batch_id,
                    att.batch_id
                );
            }
        }
        // Контракт колонок и отпечаток блока проверяет физика. При приёме всё
        // пересчитывается заново, но писателю ошибка нужна сразу.
        physical::check_block(&schema, block)
            .map_err(|e| anyhow!("попытка {attempt_id}: {e:#}"))?;

        let next = att.blocks.get(&block.version).copied().unwrap_or(0);
        if block.seq != next {
            bail!(
                "попытка {attempt_id}: ветвь {} ждёт блок {next}, пришёл {}",
                block.version,
                block.seq
            );
        }
        let path = self.draft_dir(attempt_id).join(block_file(
            block.version,
            block.schema_version,
            block.seq,
        ));
        if path.exists() {
            bail!(
                "попытка {attempt_id}: блок {} ветви {} уже записан, перезапись запрещена",
                block.seq,
                block.version
            );
        }
        store(&path, block)?;
        att.blocks.insert(block.version, next + 1);
        self.save_attempt(&att)?;

        // Воспроизводимый сбой после успешно записанного блока: черновик остаётся,
        // манифеста нет, позиция не двигается.
        if let Some(n) = self.faults(&att.entry).fail_after_blocks
            && att.total_blocks() > n
        {
            bail!("сбой записи после {n} блоков (воспроизводимый отказ попытки {attempt_id})");
        }
        Ok(())
    }

    fn finish(&self, req: &FinishRequest) -> Result<Outcome> {
        let mut att = self.load_attempt(&req.attempt_id)?;
        // Повтор после потери ответа ничего не публикует заново.
        if let Some(out) = att.outcome()? {
            return self.deliver(&mut att, out);
        }
        match att.phase {
            Phase::Aborted => bail!("попытка {} отброшена, публиковать нечего", att.id),
            Phase::Published => return self.status(&att.id),
            Phase::Open => {}
            _ => unreachable!("исход уже возвращён выше"),
        }

        // Публикация — мутация: сначала сам замок входа, затем проверка владельца.
        if !self.lock_for_mutation(&att)? {
            bail!(
                "попытка {}: вход `{}` ведёт другая попытка, публикация отменена",
                att.id,
                att.entry
            );
        }
        // Позиция не должна была измениться с момента prepare (один писатель).
        let expected = pos_opt(&att.expected)?;
        if self.position_of(&att.entry, &att.key, att.generation)? != expected {
            bail!(
                "вход `{}`: принятая позиция изменилась во время попытки {}; публикация отменена",
                att.entry,
                att.id
            );
        }
        // Номер поставки одноразовый: принятую поставку не переписывают.
        if self
            .batch_record(&att.key, att.generation, &att.batch_id)?
            .is_some()
        {
            bail!(
                "вход `{}`: поставка {} уже принята, повторная публикация номера запрещена",
                att.entry,
                att.batch_id
            );
        }

        let faults = self.faults(&att.entry);
        // Публикация манифеста: одна атомарная запись состояния попытки.
        att.phase = Phase::Published;
        att.kind = req.kind;
        att.manifest = req.parts.clone();
        att.position = pos_to_json(&req.position)?;
        att.checks_left = faults.slow_check;
        att.delivered = false;
        self.save_attempt(&att)?;

        // Потеря ответа: манифест опубликован, ответа вызывающий не получил.
        if faults.drop_response {
            bail!(
                "связь потеряна после публикации попытки {}: исход узнают через status",
                att.id
            );
        }
        if faults.slow_check > 0 {
            return Ok(Outcome::Checking {
                attempt_id: att.id.clone(),
            });
        }
        let out = self.resolve(&mut att)?;
        self.deliver(&mut att, out)
    }

    fn status(&self, attempt_id: &str) -> Result<Outcome> {
        let att = self.load_attempt(attempt_id)?;
        // Уже доставленный исход, включая отброшенный черновик, возвращаем как
        // есть: ни замка, ни записи, ни снятия чужой блокировки.
        if att.delivered {
            if let Some(out) = att.outcome()? {
                return Ok(out);
            }
            if att.phase == Phase::Aborted {
                return Ok(not_published(&att));
            }
        }
        // Дальше любой ответ требует записи: берём замок входа и перечитываем
        // попытку, чтобы решать по свежему состоянию, а не по устаревшему.
        let mut att = self.reload_for_mutation(&att)?;
        if let Some(out) = att.outcome()? {
            return self.deliver(&mut att, out);
        }
        match att.phase {
            // Неопубликованный черновик исхода не имеет и прогресс не двигает.
            Phase::Open | Phase::Aborted => {
                // Мутируем черновик, только если вход ведёт именно он.
                if att.phase == Phase::Open && self.owns_entry(&att)? {
                    self.abort_draft(&mut att, "попытка не была опубликована")?;
                }
                self.release_owned(&att);
                Ok(not_published(&att))
            }
            Phase::Published => {
                if att.checks_left > 0 {
                    // Долгая проверка: отвечаем «идёт», ничего не публикуя и не принимая.
                    att.checks_left -= 1;
                    self.save_attempt(&att)?;
                    return Ok(Outcome::Checking {
                        attempt_id: att.id.clone(),
                    });
                }
                let out = self.resolve(&mut att)?;
                self.deliver(&mut att, out)
            }
            _ => unreachable!("исход уже возвращён выше"),
        }
    }

    fn abort(&self, attempt_id: &str) -> Result<()> {
        let mut att = self.load_attempt(attempt_id)?;
        match att.phase {
            Phase::Published => bail!(
                "попытка {attempt_id} опубликована: прервать её нельзя, \
                 узнайте исход через status"
            ),
            Phase::Open => {
                if self.lock_for_mutation(&att)? {
                    self.abort_draft(&mut att, "попытка прервана писателем")?;
                    self.release_owned(&att);
                }
                // Вход уже ведёт другая попытка: чужой черновик и замок не трогаем.
                Ok(())
            }
            // Решённая или уже отброшенная попытка: повторный abort ничего не меняет.
            _ => Ok(()),
        }
    }

    /// Локальная имитация не объявляет ветвей и не заводит форматы в обход TypeQL.
    /// Запрос сохраняется как список недостающего, вход останавливается с причиной.
    fn register(&self, proposal: &FormatProposal) -> Result<RegisterOutcome> {
        let shape: Vec<String> = proposal
            .shape
            .iter()
            .map(|(n, t)| format!("{n}:{t:?}"))
            .collect();
        let known: Vec<i64> = self
            .branches(&proposal.entry)?
            .iter()
            .map(|b| b.version)
            .collect();
        let path = self
            .entry_dir(&key(&proposal.entry), self.generation(&proposal.entry)?)
            .join("formats.json");
        let mut requests: Vec<Value> = load(&path)?.unwrap_or_default();
        let request = json!({
            "asked_at": now(),
            "entry": proposal.entry,
            "version": proposal.version,
            "shape": shape,
        });
        if !requests.iter().any(|r| {
            r.get("shape") == request.get("shape") && r.get("version") == request.get("version")
        }) {
            requests.push(request);
            store(&path, &requests)?;
        }
        Ok(RegisterOutcome::Declined(format!(
            "вход `{}` поколение {}: форма [{}] не отображается ни в одну объявленную ветвь \
             (объявлены {known:?}); объявление ветви и регистрация формата — операция TypeQL, \
             локальная имитация их не выполняет. Запрос записан в {}",
            proposal.entry,
            proposal.generation,
            shape.join(", "),
            path.display()
        )))
    }
}

// ---------------------------------------------------------------------------
// Чтение принятого состояния для проверок
// ---------------------------------------------------------------------------

/// Принятая поставка без нагрузки и пар — для отчёта `--accepted`.
#[derive(Clone, Debug, serde::Serialize)]
pub struct Delivery {
    pub entry: String,
    pub generation: u64,
    pub attempt_id: String,
    pub batch_id: String,
    pub rows: usize,
    pub blocks: u32,
}

/// Заголовок записи поставки: пары и каталог блоков не поднимаются.
#[derive(serde::Deserialize)]
struct BatchHead {
    batch_id: String,
    attempt_id: String,
    entry: String,
    generation: u64,
    parts: Vec<PartSummary>,
}

/// Зафиксированные поставки входа в поколении контракта. Только принятые:
/// черновики и отказы в состав `accepted.json` не входят. Данные не читаются.
pub fn deliveries(state_dir: &Path, entry: &str, generation: u64) -> Result<Vec<Delivery>> {
    let Some(st) = state_of(state_dir, entry, generation)? else {
        return Ok(Vec::new());
    };
    if st.entry != entry {
        bail!("состояние каталога принадлежит входу `{}`", st.entry);
    }
    let dir = state_dir
        .join("entries")
        .join(key(entry))
        .join(format!("g{generation}"))
        .join("batches");
    let mut out = Vec::new();
    for id in &st.batches {
        let path = dir.join(key(id)).join("batch.json");
        let head: BatchHead = load(&path)?.ok_or_else(|| {
            anyhow!(
                "принятая поставка {id} входа `{entry}` потеряна: {}",
                path.display()
            )
        })?;
        if head.entry != entry || head.generation != generation || &head.batch_id != id {
            bail!("поставка {id} входа `{entry}`: запись принадлежит другой поставке");
        }
        out.push(Delivery {
            entry: head.entry,
            generation: head.generation,
            attempt_id: head.attempt_id,
            batch_id: head.batch_id,
            rows: head.parts.iter().map(|p| p.rows).sum(),
            blocks: head.parts.iter().map(|p| p.blocks).sum(),
        });
    }
    Ok(out)
}

/// Поколения входа с принятым состоянием, по возрастанию.
fn generations(state_dir: &Path, entry: &str) -> Vec<u64> {
    let dir = state_dir.join("entries").join(key(entry));
    let mut out = Vec::new();
    let Ok(rd) = fs::read_dir(&dir) else {
        return out;
    };
    for e in rd.flatten() {
        if let Some(g) = e
            .file_name()
            .to_str()
            .and_then(|n| n.strip_prefix('g'))
            .and_then(|n| n.parse::<u64>().ok())
        {
            out.push(g);
        }
    }
    out.sort_unstable();
    out
}

fn state_of(state_dir: &Path, entry: &str, generation: u64) -> Result<Option<AcceptedState>> {
    load(
        &state_dir
            .join("entries")
            .join(key(entry))
            .join(format!("g{generation}"))
            .join("accepted.json"),
    )
}

/// Принятая позиция входа последнего поколения — для проверок в тестах.
pub fn position(state_dir: &Path, entry: &str) -> Result<Option<Position>> {
    let Some(g) = generations(state_dir, entry).pop() else {
        return Ok(None);
    };
    match state_of(state_dir, entry, g)? {
        Some(st) => Ok(Some(pos_from_json(&st.position)?)),
        None => Ok(None),
    }
}

/// Все принятые пары входа по всем ветвям — для проверок в тестах.
pub fn accepted(state_dir: &Path, entry: &str) -> Result<Vec<Pair>> {
    let mut out = Vec::new();
    for g in generations(state_dir, entry) {
        for rec in batches(state_dir, entry, g)? {
            for p in &rec.pairs {
                out.push(pair_from_json(p)?);
            }
        }
    }
    Ok(out)
}

/// Сводки частей принятых поставок поколения — для проверок в тестах.
pub fn accepted_parts(state_dir: &Path, entry: &str, generation: u64) -> Result<Vec<PartSummary>> {
    let mut out = Vec::new();
    for rec in batches(state_dir, entry, generation)? {
        out.extend(rec.parts);
    }
    Ok(out)
}

/// Принятые физические строки ветви — для проверок в тестах. Блоки истории
/// неизменяемы, поэтому читаются прямо из каталога поставки.
pub fn accepted_rows(state_dir: &Path, entry: &str, version: i64) -> Result<Vec<PhysicalRow>> {
    let mut out = Vec::new();
    for g in generations(state_dir, entry) {
        let dir = state_dir
            .join("entries")
            .join(key(entry))
            .join(format!("g{g}"))
            .join("batches");
        for rec in batches(state_dir, entry, g)? {
            for part in rec.parts.iter().filter(|p| p.version == version) {
                for seq in 0..part.blocks {
                    let path = dir
                        .join(key(&rec.batch_id))
                        .join(&rec.blocks_dir)
                        .join(block_file(part.version, part.schema_version, seq));
                    out.extend(read_block(&path)?.rows);
                }
            }
        }
    }
    Ok(out)
}

fn batches(state_dir: &Path, entry: &str, generation: u64) -> Result<Vec<BatchRecord>> {
    let Some(st) = state_of(state_dir, entry, generation)? else {
        return Ok(Vec::new());
    };
    let dir = state_dir
        .join("entries")
        .join(key(entry))
        .join(format!("g{generation}"))
        .join("batches");
    let mut out = Vec::new();
    for id in &st.batches {
        if let Some(rec) = load::<BatchRecord>(&dir.join(key(id)).join("batch.json"))? {
            out.push(rec);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod batch_latest_tests {
    use super::*;

    const ENTRY: &str = "raw.TEST";

    fn contracts(versions: &[i64]) -> Contracts {
        let branches: Vec<Value> = versions
            .iter()
            .map(|v| {
                json!({
                    "version": v, "schema_version": 1, "table": format!("V{v}"),
                    "fields": [{"name": "amount", "type": "int"}]
                })
            })
            .collect();
        serde_json::from_value(json!({"entries": {ENTRY: {"generation": 0, "branches": branches}}}))
            .unwrap()
    }

    fn snapshot(tq: &Local, branches: Vec<i64>, populated_second: bool) -> Position {
        let p = tq
            .prepare_batch(
                &PrepareRequest {
                    entry: ENTRY.into(),
                    generation: 0,
                    expected: None,
                    branches,
                },
                1,
            )
            .unwrap();
        let mut parts = Vec::new();
        for schema in &p.formats {
            let blocks = if schema.version == 1 {
                vec![physical::block(
                    schema,
                    0,
                    vec![physical::row(
                        &p.batch_id,
                        &Id::Int(1),
                        &Revision::Int(1),
                        vec![json!(10)],
                    )],
                )]
            } else if schema.version == 2 && populated_second {
                vec![physical::block(
                    schema,
                    0,
                    vec![physical::row(
                        &p.batch_id,
                        &Id::Int(2),
                        &Revision::Int(1),
                        vec![json!(20)],
                    )],
                )]
            } else {
                Vec::new()
            };
            for block in &blocks {
                tq.write_part(&p.attempt_id, block).unwrap();
            }
            parts.push(physical::part_summary(schema, &blocks).unwrap());
        }
        let position = Position {
            batch_revision: Some(1),
            ..Position::default()
        };
        match tq
            .finish(&FinishRequest {
                attempt_id: p.attempt_id,
                kind: BatchKind::Snapshot,
                parts,
                position,
            })
            .unwrap()
        {
            Outcome::Accepted(p) => p,
            other => panic!("не принят снимок: {other:?}"),
        }
    }

    fn next(tq: &Local, position: Position, branches: Vec<i64>) -> Prepared {
        tq.prepare_batch(
            &PrepareRequest {
                entry: ENTRY.into(),
                generation: 0,
                expected: Some(position),
                branches,
            },
            2,
        )
        .unwrap()
    }

    #[test]
    fn corruption_in_accepted_block_stops_latest_before_finish() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let position = snapshot(&tq, vec![1], false);
        drop(tq);
        let path = dir
            .path()
            .join("entries")
            .join(key(ENTRY))
            .join("g0/batches/1/blocks/v1-s1-b000000.json");
        let mut block: Value = load(&path).unwrap().unwrap();
        block["rows"][0]["values"][0] = json!(11);
        store(&path, &block).unwrap();
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let p = next(&tq, position.clone(), vec![1]);
        assert!(tq.latest(&p.attempt_id, &[Id::Int(1)]).is_err());
        assert_eq!(
            tq.position_of(ENTRY, &key(ENTRY), 0).unwrap(),
            Some(position)
        );
        tq.abort(&p.attempt_id).unwrap();
    }

    #[test]
    fn removed_empty_branch_does_not_block_requested_state_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1, 2])).unwrap();
        let position = snapshot(&tq, vec![1, 2], false);
        drop(tq);
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let p = next(&tq, position, vec![1]);
        let result = tq.latest(&p.attempt_id, &[Id::Int(1), Id::Int(2)]).unwrap();
        assert!(result[&Id::Int(1)].is_some());
        assert_eq!(result[&Id::Int(2)], None);
        tq.abort(&p.attempt_id).unwrap();
    }
    #[test]
    fn removed_unrequested_branch_does_not_block_requested_state() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1, 2])).unwrap();
        let position = snapshot(&tq, vec![1, 2], true);
        drop(tq);
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let p = next(&tq, position, vec![1]);
        assert!(tq.latest(&p.attempt_id, &[Id::Int(1)]).unwrap()[&Id::Int(1)].is_some());
        assert!(tq.latest(&p.attempt_id, &[Id::Int(2)]).is_err());
        tq.abort(&p.attempt_id).unwrap();
    }
    #[test]
    fn changed_cursor_recovers_pending_before_binding_error() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let prepare = |tq: &Local, expected: Option<Position>| {
            tq.prepare(&PrepareRequest {
                entry: ENTRY.into(),
                generation: 0,
                expected,
                branches: vec![1],
            })
            .unwrap()
        };
        let position = Position {
            b: Some(Revision::parse(&json!("2026-01-01T00:00:00Z")).unwrap()),
            h: Some(Revision::parse(&json!("2026-01-01T00:00:00Z")).unwrap()),
            cursor: crate::model::CursorState {
                by: Some("event_time".into()),
                ..Default::default()
            },
            binding: "previous-binding".into(),
            ..Default::default()
        };
        let publish = |tq: &Local, p: Prepared, id: i64, kind: BatchKind, pos: Position| {
            let schema = &p.formats[0];
            let block = physical::block(
                schema,
                0,
                vec![physical::row(
                    &p.batch_id,
                    &Id::Int(id),
                    &Revision::Int(id),
                    vec![json!(id)],
                )],
            );
            tq.write_part(&p.attempt_id, &block).unwrap();
            let parts = vec![physical::part_summary(schema, &[block]).unwrap()];
            tq.finish(&FinishRequest {
                attempt_id: p.attempt_id,
                kind,
                parts,
                position: pos,
            })
        };
        let first = prepare(&tq, None);
        let accepted = match publish(&tq, first, 1, BatchKind::Snapshot, position).unwrap() {
            Outcome::Accepted(p) => p,
            other => panic!("{other:?}"),
        };
        drop(tq);
        let tq = Local::open(dir.path(), contracts(&[1]))
            .unwrap()
            .with_faults(
                ENTRY,
                Faults {
                    drop_response: true,
                    ..Default::default()
                },
            );
        let pending = prepare(&tq, Some(accepted.clone()));
        let pending_id = pending.attempt_id.clone();
        assert!(publish(&tq, pending, 2, BatchKind::Delta, accepted).is_err());
        drop(tq);
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let config = crate::config::from_source(
            "return { ['raw.TEST'] = sync.json('does-not-exist.jsonl'):incremental() }",
            "test",
        )
        .unwrap();
        let error = crate::engine::run(&tq, &config.jobs[0]).unwrap_err();
        assert!(format!("{error:#}").contains("привязк"), "{error:#}");
        let attempt = tq.load_attempt(&pending_id).unwrap();
        assert_eq!(attempt.phase, Phase::Accepted);
        assert!(attempt.delivered);
        let accepted = tq.position_of(ENTRY, &key(ENTRY), 0).unwrap().unwrap();
        assert_eq!(accepted.batches, 2);
        assert_eq!(accepted.cursor.by.as_deref(), Some("event_time"));
    }
    #[test]
    fn damaged_accepted_batch_list_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let position = snapshot(&tq, vec![1], false);
        drop(tq);
        let path = dir
            .path()
            .join("entries")
            .join(key(ENTRY))
            .join("g0/accepted.json");
        let mut state: Value = load(&path).unwrap().unwrap();
        state["batches"] = json!([]);
        store(&path, &state).unwrap();
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let p = next(&tq, position.clone(), vec![1]);
        assert!(tq.latest(&p.attempt_id, &[Id::Int(1)]).is_err());
        assert_eq!(
            tq.position_of(ENTRY, &key(ENTRY), 0).unwrap(),
            Some(position)
        );
        tq.abort(&p.attempt_id).unwrap();
    }
}
