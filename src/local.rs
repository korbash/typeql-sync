//! Файловая имитация входных таблиц и сервера публикации на синтетике.
//! published.json — реестр только опубликованных поставок. Позиция загрузчика
//! живёт отдельно в checkpoint.json. Это не интеграция с TypeQL или Snowflake.
mod checkpoint;
mod server;
pub use checkpoint::FileCheckpointStore;
pub use server::SimulatedPublisher;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow, bail};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::model::*;
use crate::physical;

// ---------------------------------------------------------------------------
// Файлы состояния
// ---------------------------------------------------------------------------

/// После первого mkdir закрепляем запись о каталоге в его родителе.
fn durable_dir(dir: &Path) -> Result<()> {
    if dir.as_os_str().is_empty() || dir.is_dir() {
        return Ok(());
    }
    let parent = dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    durable_dir(parent)?;
    match fs::create_dir(dir) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && dir.is_dir() => (),
        Err(e) => return Err(e.into()),
    }
    File::open(parent)?.sync_all()?;
    Ok(())
}

fn absent_or_empty(dir: &Path) -> Result<bool> {
    match fs::read_dir(dir) {
        Ok(mut entries) => Ok(entries.next().transpose()?.is_none()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(e.into()),
    }
}

/// Запись файла целиком: временный файл рядом и атомарная замена. Полупрочитанного
/// состояния после сбоя не остаётся.
fn store<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| anyhow!("нет каталога для {}", path.display()))?;
    durable_dir(dir)?;
    let text = serde_json::to_vec_pretty(value)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(&text)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)
        .map_err(|e| anyhow!("не удалось заменить {}: {e}", path.display()))?;
    File::open(dir)?.sync_all()?;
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
    /// POST уже отправлен.
    Frozen,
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

    refusal: Option<Refusal>,
    /// Ревизия, закреплённая до чтения среза.
    #[serde(default)]
    batch_revision: Option<i64>,
    /// Закреплённые форматы ветвей: один формат на ветвь на всю попытку.
    #[serde(default)]
    formats: Vec<BranchSchema>,
    /// Состав частей из манифеста.
    #[serde(default)]
    manifest: Vec<PartSummary>,
    /// Сколько блоков записано в каждую часть. Номер следующего блока части.
    #[serde(default)]
    blocks: BTreeMap<i64, u32>,
    /// Сколько ещё вызовов `poll` ответят «проверка идёт».
    #[serde(default)]
    checks_left: u32,
}

impl Attempt {
    fn total_blocks(&self) -> u32 {
        self.blocks.values().sum()
    }
}

/// Принятое состояние входа. Пары и строки хранятся в поставках, здесь — состав.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct AcceptedState {
    entry: String,
    generation: u64,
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
    accepted_at: String,
    parts: Vec<PartSummary>,

    formats: Vec<BranchSchema>,
    /// Для небольших поставок дублируем пары в сводке. Полный источник — блоки.
    pairs: Vec<Pair>,
    /// Каталог неизменяемых блоков относительно записи поставки.
    blocks_dir: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Current {
    attempt_id: String,
}

fn id_kind(id: &Id) -> &'static str {
    match id {
        Id::Int(_) => "int",
        Id::Text(_) => "text",
    }
}

/// Итог потоковой проверки черновика: пары и ключи, без нагрузки.
struct Verified {
    delivered: rusqlite::Connection,
    pairs: Vec<Pair>,
    id_kind: Option<String>,
    scale: Option<String>,
}

// ---------------------------------------------------------------------------
// Имитация хранилища
// ---------------------------------------------------------------------------

struct StoredLatest {
    schema: Arc<BranchSchema>,
    row: PhysicalRow,
}

/// Последние принятые состояния закреплённого среза попытки.
type LatestSnapshot = HashMap<Id, StoredLatest>;
/// Ячейка кэша одной попытки: срез читается один раз под своей блокировкой.
type LatestSlot = Arc<Mutex<Option<LatestSnapshot>>>;

/// Связка двух имитаций и файлового хранилища позиции.
pub struct Local {
    checkpoints: FileCheckpointStore,
    publisher: SimulatedPublisher,
}
impl Backend for Local {
    fn input(&self) -> &dyn InputStore {
        &self.publisher.0
    }
    fn publisher(&self) -> &dyn Publisher {
        &self.publisher
    }
    fn checkpoints(&self) -> &dyn CheckpointStore {
        &self.checkpoints
    }
}
impl Local {
    pub fn open(state_dir: &Path, contracts: Contracts) -> Result<Self> {
        durable_dir(state_dir)?;
        let input = SimulatedInputStore {
            root: state_dir.to_path_buf(),
            contracts,
            faults: HashMap::new(),
            latest_cache: Mutex::new(HashMap::new()),
        };
        Ok(Self {
            checkpoints: FileCheckpointStore::new(state_dir),
            publisher: SimulatedPublisher(input),
        })
    }
    /// Явное решение оператора в имитации после снятия тестового отказа 422.
    /// Повторяется только прежний POST. Ни блоки, ни номер не меняются.
    pub fn allow_retry_after_rejection(&self, entry: &str) -> Result<()> {
        let _writer = self.checkpoints.lock(entry)?;
        let input = &self.publisher.0;
        let generation = input.generation(entry)?;
        let mut cp = self.checkpoints.read(entry, generation)?;
        let Some(Pending::Frozen(frozen)) = &mut cp.pending else {
            bail!("нет остановленной публикации")
        };
        if !matches!(frozen.refusal, Some(Refusal::Rejected(_)))
            || frozen.request.manifest.source != entry
        {
            bail!("повтор публикации не разрешён")
        }
        input.authorize_retry(&frozen.request)?;
        frozen.refusal = None;
        frozen.operation_id = None;
        self.checkpoints.save(entry, generation, &cp)
    }

    pub fn with_faults(mut self, entry: &str, faults: Faults) -> Self {
        self.publisher.0.faults.insert(entry.into(), faults);
        self
    }
}

pub struct SimulatedInputStore {
    root: PathBuf,
    contracts: Contracts,
    faults: HashMap<String, Faults>,
    latest_cache: Mutex<HashMap<String, LatestSlot>>,
}
impl SimulatedInputStore {
    fn faults(&self, entry: &str) -> Faults {
        self.faults.get(entry).cloned().unwrap_or_default()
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
        self.entry_dir(key, generation).join("published.json")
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
    fn batch_record(
        &self,
        key: &str,
        generation: u64,
        batch_id: &str,
    ) -> Result<Option<BatchRecord>> {
        load(&self.batch_dir(key, generation, batch_id).join("batch.json"))
    }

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

    fn registry(&self, entry: &str, generation: u64) -> Result<AcceptedState> {
        let st = state_of(&self.root, entry, generation)?.unwrap_or_else(|| AcceptedState {
            entry: entry.into(),
            generation,
            ..Default::default()
        });
        if st.entry != entry
            || st.generation != generation
            || st
                .batches
                .iter()
                .enumerate()
                .any(|(i, id)| *id != (i + 1).to_string())
        {
            bail!("повреждён опубликованный префикс входа {entry}");
        }
        Ok(st)
    }

    fn check_idle(&self, entry: &str, generation: u64, count: u64) -> Result<()> {
        let k = key(entry);
        let next = count + 1;
        if self
            .batch_dir(&k, generation, &next.to_string())
            .try_exists()?
        {
            bail!("нет подтверждения публикации номера {next}, требуется сверка черновика");
        }
        if let Some(id) = self.current(&k, generation)? {
            let att = self.load_attempt(&id)?;
            if att.entry != entry || att.generation != generation {
                bail!("чужой черновик")
            }
            if att.batch_id.parse::<u64>()? > count && att.phase != Phase::Aborted {
                if att.phase == Phase::Open
                    && att.blocks.is_empty()
                    && absent_or_empty(&self.draft_dir(&id))?
                {
                    self.abort(&id)?;
                } else {
                    bail!(
                        "черновик {} без подтверждения публикации, исход попытки {id} неизвестен, требуется сверка",
                        att.batch_id
                    );
                }
            }
        }
        Ok(())
    }

    fn visit(
        &self,
        st: &AcceptedState,
        mut visit: impl FnMut(&BranchSchema, &PhysicalRow) -> Result<()>,
    ) -> Result<()> {
        for batch in &st.batches {
            let k = key(&st.entry);
            let rec = self
                .batch_record(&k, st.generation, batch)?
                .ok_or_else(|| anyhow!("потеряна опубликованная поставка {batch}"))?;
            if rec.entry != st.entry
                || rec.generation != st.generation
                || rec.batch_id != *batch
                || rec.blocks_dir != "blocks"
            {
                bail!("неполная или чужая история поставки {batch}");
            }
            let dir = self
                .batch_dir(&k, st.generation, batch)
                .join(&rec.blocks_dir);
            let mut index = 0;
            for part in &rec.parts {
                let schema = rec
                    .formats
                    .iter()
                    .find(|f| f.version == part.version && f.schema_version == part.schema_version)
                    .ok_or_else(|| anyhow!("потерян формат ветви {}", part.version))?;
                let hashes = crate::stage::HashSpool::new()?;
                let mut count = 0;
                for seq in 0..part.blocks {
                    let block =
                        read_block(&dir.join(block_file(part.version, part.schema_version, seq)))?;
                    physical::check_block(schema, &block)?;
                    for row in &block.rows {
                        if row.batch_id != *batch
                            || (!rec.pairs.is_empty()
                                && rec.pairs.get(index)
                                    != Some(&Pair::new(row.id.clone(), row.revision.clone())))
                        {
                            bail!("принятая поставка {batch}: пары не совпадают с записью");
                        }
                        hashes.push(&physical::row_hash(schema, row)?)?;
                        index += 1;
                        count += 1;
                        visit(schema, row)?;
                    }
                }
                if count != part.rows || hashes.finish()? != part.content_hash {
                    bail!("повреждена принятая поставка {batch}")
                }
            }
            if !rec.pairs.is_empty() && rec.pairs.len() != index {
                bail!("неполная история поставки {batch}")
            }
        }
        Ok(())
    }

    fn pairs(
        &self,
        st: &AcceptedState,
        query: HistoryQuery<'_>,
    ) -> Result<(PairSet, Option<Revision>)> {
        let mut pairs = PairSet::new();
        if matches!(query, HistoryQuery::Prefix) {
            return Ok((pairs, None));
        }
        let mut max = None;
        self.visit(st, |_, row| {
            match query {
                HistoryQuery::Between { lower, upper } => {
                    if let Some(b) = lower
                        && row.revision.cmp_checked(b)?.is_lt()
                    {
                        return Ok(());
                    }
                    if row.revision.cmp_checked(upper)?.is_gt() {
                        return Ok(());
                    }
                }
                HistoryQuery::MaxRevision | HistoryQuery::BatchTail => {
                    max = Some(Revision::max_of(max.take(), row.revision.clone())?);
                    return Ok(());
                }
                HistoryQuery::AllPairs => {
                    max = Some(Revision::max_of(max.take(), row.revision.clone())?);
                }
                HistoryQuery::Prefix => unreachable!(),
            }
            if !pairs.insert(Pair::new(row.id.clone(), row.revision.clone())) {
                bail!("в опубликованной истории повтор пары")
            }
            Ok(())
        })?;
        Ok((pairs, max))
    }

    fn verify(
        &self,
        att: &Attempt,
        blocks_dir: &Path,
    ) -> Result<std::result::Result<Verified, Refusal>> {
        macro_rules! reject {
            ($($arg:tt)*) => { return Ok(Err(Refusal::Rejected(format!($($arg)*)))) };
        }

        let mut seen_versions: HashSet<i64> = HashSet::new();
        let mut expected_files = 0usize;
        let delivered = crate::stage::disk()?;
        delivered.execute_batch("CREATE TABLE delivered(pair TEXT PRIMARY KEY)")?;
        let small = att.manifest.iter().map(|p| p.rows).sum::<usize>() <= 1024;
        let mut out = Verified {
            delivered,
            pairs: Vec::new(),
            id_kind: None,
            scale: None,
        };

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
            let hashes = crate::stage::HashSpool::new()?;
            let mut count = 0;
            for seq in 0..part.blocks {
                let name = block_file(part.version, part.schema_version, seq);
                let path = blocks_dir.join(&name);
                if !path.exists() {
                    reject!(
                        "ветвь {}: блок {seq} не записан, состав части неполон",
                        part.version
                    );
                }
                expected_files += 1;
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
                    if out.delivered.execute(
                        "INSERT OR IGNORE INTO delivered VALUES(?)",
                        [serde_json::to_string(&pair)?],
                    )? == 0
                    {
                        return Ok(Err(Refusal::RepeatedInBatch(pair)));
                    }
                    match physical::row_hash(schema, row) {
                        Ok(h) => hashes.push(&h)?,
                        Err(e) => reject!("ветвь {}: {e:#}", part.version),
                    }
                    count += 1;
                    if small {
                        out.pairs.push(pair);
                    }
                }
            }
            if count != part.rows {
                reject!(
                    "ветвь {}: записано строк {}, в сводке части {}",
                    part.version,
                    count,
                    part.rows
                );
            }
            let computed = hashes.finish()?;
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
                let mut files = 0;
                for entry in rd {
                    entry?;
                    files += 1;
                }
                if files != expected_files {
                    reject!("в черновике лишний блок: состав поставки не сходится")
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

    fn latest_snapshot(&self, att: &Attempt) -> Result<LatestSnapshot> {
        let mut states = LatestSnapshot::new();
        let st = self.registry(&att.entry, att.generation)?;
        if att.batch_id != (st.batches.len() + 1).to_string() {
            bail!("состав истории изменился")
        }
        for batch in &st.batches {
            let rec = self
                .batch_record(&att.key, att.generation, batch)?
                .ok_or_else(|| anyhow!("принятая поставка {batch} потеряна"))?;
            if rec.entry != att.entry || rec.generation != att.generation || rec.batch_id != *batch
            {
                bail!("чужая поставка")
            }
            let origin = Attempt {
                batch_id: batch.clone(),
                formats: rec.formats.clone(),
                manifest: rec.parts.clone(),
                batch_revision: None,
                ..att.clone()
            };
            let dir = self
                .batch_dir(&att.key, att.generation, batch)
                .join(&rec.blocks_dir);
            let verified = self
                .verify(&origin, &dir)?
                .map_err(|e| anyhow!("принятая поставка {batch}: {e:?}"))?;
            let recorded = rec.pairs.iter().cloned().collect::<HashSet<_>>();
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

impl InputStore for SimulatedInputStore {
    fn preflight(&self, entry: &str) -> Result<()> {
        let c = self.contracts.entry(entry)?;
        if c.first_generation == Some(false)
            || generations(&self.root, entry)
                .into_iter()
                .filter(|&g| g != c.generation)
                .any(|g| !matches!(state_of(&self.root, entry, g), Ok(None)))
        {
            bail!("есть другое поколение семьи, требуется проверенный перенос истории и ревизий")
        }
        Ok(())
    }
    fn generation(&self, entry: &str) -> Result<u64> {
        Ok(self.contracts.entry(entry)?.generation)
    }

    fn publication_generation(&self, entry: &str) -> Result<String> {
        let c = self.contracts.entry(entry)?;
        Ok(c.publication_generation
            .clone()
            .unwrap_or_else(|| c.generation.to_string()))
    }

    fn authorize_retry(&self, req: &PublishRequest) -> Result<()> {
        let mut att = self.load_attempt(&req.attempt_id)?;
        if att.entry != req.manifest.source
            || att.batch_id != req.manifest.batch_id.to_string()
            || att.generation != self.generation(&att.entry)?
            || !self.owns_entry(&att)?
            || att.phase == Phase::Aborted
            || (att.phase == Phase::Frozen && att.manifest != req.parts)
        {
            bail!("повтор публикации не разрешён")
        }
        att.refusal = None;
        self.save_attempt(&att)
    }

    fn confirm_cleared(&self, req: &PublishRequest) -> Result<()> {
        let mut att = self.load_attempt(&req.attempt_id)?;
        let n = req.manifest.batch_id;
        if att.entry != req.manifest.source
            || att.generation != self.generation(&att.entry)?
            || att.batch_id != n.to_string()
            || !self.owns_entry(&att)?
            || self.registry(&att.entry, att.generation)?.batches.len() as i64 != n - 1
            || self
                .batch_dir(&att.key, att.generation, &att.batch_id)
                .try_exists()?
            || !absent_or_empty(&self.draft_dir(&att.id))?
        {
            bail!("очистка номера {n} не доказана: проверьте реестр и строки черновика")
        }
        att.phase = Phase::Aborted;
        self.save_attempt(&att)
    }

    fn history(&self, entry: &str, generation: u64, query: HistoryQuery<'_>) -> Result<Window> {
        if self.generation(entry)? != generation {
            bail!("поколение входа изменилось")
        }
        let st = self.registry(entry, generation)?;
        let batches = st.batches.len() as u64;
        self.check_idle(entry, generation, batches)?;
        let (pairs, max_revision) = self.pairs(&st, query)?;
        Ok(Window {
            generation,
            branches: self.branches(entry)?,
            batches,
            pairs,
            max_revision,
        })
    }

    fn stage(
        &self,
        job: &Job,
        p: &Prepared,
        _: HistoryQuery<'_>,
    ) -> Result<Option<Box<dyn crate::stage::Stage + '_>>> {
        if !matches!(job.mode, Mode::Full) {
            return Ok(None);
        }
        let att = self.load_attempt(&p.attempt_id)?;
        let stage = crate::stage::SqliteStage::empty(p, att.batch_revision, &job.input)?;
        let st = self.registry(&job.entry, att.generation)?;
        self.visit(&st, |original, row| {
            let current = att
                .formats
                .iter()
                .find(|f| f.version == original.version)
                .unwrap_or(original);
            stage.history(original, current, row)
        })?;
        Ok(Some(Box::new(stage)))
    }

    fn begin(&self, req: &PrepareRequest) -> Result<Prepared> {
        let k = key(&req.entry);
        let generation = self.generation(&req.entry)?;
        let st = self.registry(&req.entry, generation)?;
        self.check_idle(&req.entry, generation, st.batches.len() as u64)?;
        if generation != req.generation || req.batch_id != st.batches.len() as u64 + 1 {
            bail!("конфликт поколения или номера поставки");
        }
        let batch_id = req.batch_id.to_string();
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

        let id = format!(
            "{k}-g{generation}-b{batch_id}-{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        );
        let root = self.draft_dir(&id);
        durable_dir(&root)?;

        let att = Attempt {
            id: id.clone(),
            entry: req.entry.clone(),
            generation,
            key: k.clone(),
            batch_id: batch_id.clone(),
            phase: Phase::Open,
            refusal: None,
            batch_revision: req.batch_revision,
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

    fn states(&self, attempt_id: &str, ids: &[Id]) -> Result<HashMap<Id, Option<LogicalState>>> {
        let att = self.load_attempt(attempt_id)?;
        if att.phase != Phase::Open || att.batch_revision.is_none() || !self.owns_entry(&att)? {
            bail!("попытка {attempt_id}: закреплённый срез недоступен");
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
        if !self.owns_entry(&att)? {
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

    fn abort(&self, attempt_id: &str) -> Result<()> {
        let mut att = self.load_attempt(attempt_id)?;
        if att.phase != Phase::Aborted && (att.phase != Phase::Open || !self.owns_entry(&att)?) {
            bail!("черновик чужой или уже заморожен, прервать нельзя")
        }
        att.phase = Phase::Aborted;
        self.save_attempt(&att)?;
        self.latest_cache.lock().unwrap().remove(attempt_id);
        let dir = self.draft_dir(attempt_id);
        if dir.try_exists()? {
            fs::remove_dir_all(&dir)?;
            File::open(dir.parent().unwrap())?.sync_all()?;
        }
        Ok(())
    }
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
/// черновики и отказы в состав `published.json` не входят. Данные не читаются.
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
    let dir = state_dir
        .join("entries")
        .join(key(entry))
        .join(format!("g{generation}"));
    if dir.join("accepted.json").try_exists()? {
        bail!("старый формат локальной имитации, требуется отдельный каталог или перенос истории");
    }
    load(&dir.join("published.json"))
}

/// Принятая позиция входа последнего поколения — для проверок в тестах.
pub fn position(state_dir: &Path, entry: &str) -> Result<Option<Position>> {
    let Some(g) = generations(state_dir, entry).pop() else {
        return Ok(None);
    };
    Ok(FileCheckpointStore::new(state_dir).read(entry, g)?.position)
}
/// Все принятые пары входа по всем ветвям — для проверок в тестах.
pub fn accepted(state_dir: &Path, entry: &str) -> Result<Vec<Pair>> {
    let mut out = Vec::new();
    for g in generations(state_dir, entry) {
        for rec in batches(state_dir, entry, g)? {
            let dir = state_dir
                .join("entries")
                .join(key(entry))
                .join(format!("g{g}"))
                .join("batches")
                .join(&rec.batch_id)
                .join(rec.blocks_dir);
            for part in rec.parts {
                for seq in 0..part.blocks {
                    for row in
                        read_block(&dir.join(block_file(part.version, part.schema_version, seq)))?
                            .rows
                    {
                        out.push(Pair::new(row.id, row.revision));
                    }
                }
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

    fn first_delta(tq: &Local, branches: Vec<i64>, populated_second: bool) -> Position {
        let p = tq
            .input()
            .begin(&PrepareRequest {
                entry: ENTRY.into(),
                generation: 0,
                batch_id: 1,
                batch_revision: Some(1),
                branches,
            })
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
                tq.input().write_part(&p.attempt_id, block).unwrap();
            }
            parts.push(physical::part_summary(schema, &blocks).unwrap());
        }
        let position = Position {
            batch_revision: Some(1),
            ..Position::default()
        };
        let request = PublishRequest::new(ENTRY, 0, 1, p.attempt_id, parts).unwrap();
        let receipt = match tq.publisher().post(&request).unwrap() {
            Publication::Published(r) => r,
            other => panic!("{other:?}"),
        };
        crate::protocol::check_receipt(&receipt, &request.manifest).unwrap();
        let position = Position {
            batches: 1,
            ..position
        };
        tq.checkpoints()
            .save(
                ENTRY,
                0,
                &Checkpoint {
                    position: Some(position.clone()),
                    pending: None,
                },
            )
            .unwrap();
        position
    }

    fn next(tq: &Local, position: Position, branches: Vec<i64>) -> Prepared {
        tq.input()
            .begin(&PrepareRequest {
                entry: ENTRY.into(),
                generation: 0,
                batch_id: position.batches + 1,
                batch_revision: Some(2),
                branches,
            })
            .unwrap()
    }

    #[test]
    fn corruption_in_accepted_block_stops_latest_before_finish() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let position = first_delta(&tq, vec![1], false);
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
        assert!(tq.input().states(&p.attempt_id, &[Id::Int(1)]).is_err());
        assert_eq!(
            tq.checkpoints().read(ENTRY, 0).unwrap().position,
            Some(position)
        );
        tq.input().abort(&p.attempt_id).unwrap();
    }

    #[test]
    fn removed_empty_branch_does_not_block_requested_state_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1, 2])).unwrap();
        let position = first_delta(&tq, vec![1, 2], false);
        drop(tq);
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let p = next(&tq, position, vec![1]);
        let result = tq
            .input()
            .states(&p.attempt_id, &[Id::Int(1), Id::Int(2)])
            .unwrap();
        assert!(result[&Id::Int(1)].is_some());
        assert_eq!(result[&Id::Int(2)], None);
        tq.input().abort(&p.attempt_id).unwrap();
    }
    #[test]
    fn removed_unrequested_branch_does_not_block_requested_state() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1, 2])).unwrap();
        let position = first_delta(&tq, vec![1, 2], true);
        drop(tq);
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let p = next(&tq, position, vec![1]);
        assert!(tq.input().states(&p.attempt_id, &[Id::Int(1)]).unwrap()[&Id::Int(1)].is_some());
        assert!(tq.input().states(&p.attempt_id, &[Id::Int(2)]).is_err());
        tq.input().abort(&p.attempt_id).unwrap();
    }
    #[test]
    fn changed_cursor_recovers_pending_before_binding_error() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let accepted = first_delta(&tq, vec![1], false);
        let p = next(&tq, accepted.clone(), vec![1]);
        let schema = &p.formats[0];
        let block = physical::block(
            schema,
            0,
            vec![physical::row(
                &p.batch_id,
                &Id::Int(1),
                &Revision::Int(2),
                vec![json!(20)],
            )],
        );
        tq.input().write_part(&p.attempt_id, &block).unwrap();
        let parts = vec![physical::part_summary(schema, &[block]).unwrap()];
        let proposed = Position {
            batches: 2,
            batch_revision: Some(2),
            cursor: CursorState {
                by: Some("event_time".into()),
                ..Default::default()
            },
            binding: "previous-binding".into(),
            ..Default::default()
        };
        let request = PublishRequest::new(ENTRY, 0, 2, p.attempt_id, parts).unwrap();
        tq.checkpoints()
            .save(
                ENTRY,
                0,
                &Checkpoint {
                    position: Some(accepted),
                    pending: Some(Pending::Frozen(Box::new(Frozen {
                        coverage: Coverage::AllPairs,
                        respond_async: false,
                        request,
                        proposed,
                        operation_id: None,
                        refusal: None,
                    }))),
                },
            )
            .unwrap();
        drop(tq);
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let config = crate::config::from_source(
            "return { ['raw.TEST'] = sync.json('does-not-exist.jsonl'):incremental() }",
            "test",
        )
        .unwrap();
        let error = crate::engine::run(&tq, &config.jobs[0]).unwrap_err();
        assert!(format!("{error:#}").contains("привязк"), "{error:#}");
        let cp = tq.checkpoints().read(ENTRY, 0).unwrap();
        assert!(cp.pending.is_none());
        let accepted = cp.position.unwrap();
        assert_eq!(accepted.batches, 2);
        assert_eq!(accepted.cursor.by.as_deref(), Some("event_time"));
    }
    #[test]
    fn damaged_accepted_batch_list_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        let position = first_delta(&tq, vec![1], false);
        drop(tq);
        let path = dir
            .path()
            .join("entries")
            .join(key(ENTRY))
            .join("g0/published.json");
        let mut state: Value = load(&path).unwrap().unwrap();
        state["batches"] = json!([]);
        store(&path, &state).unwrap();
        let tq = Local::open(dir.path(), contracts(&[1])).unwrap();
        assert!(
            tq.input()
                .history(ENTRY, 0, HistoryQuery::AllPairs)
                .is_err()
        );
        assert_eq!(
            tq.checkpoints().read(ENTRY, 0).unwrap().position,
            Some(position)
        );
    }
}
