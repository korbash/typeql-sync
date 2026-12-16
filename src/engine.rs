//! Движок одного опроса: окно принятых пар, дедупликация, выбор ветви,
//! запись блоков и приём поставки. Своего хранилища прогресса у движка нет.

use crate::destination::{self, Destination};
use crate::model::*;
use crate::physical;
use crate::routing::{Routed, Router};
use crate::source::{self, Flow, PageSink, Source};
use anyhow::{Context, Result, bail};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

/// Сколько раз опрашиваем долгую проверку, прежде чем оставить исход неизвестным.
const STATUS_POLLS: u32 = 200;
const STATUS_PAUSE: Duration = Duration::from_millis(5);

// ---------------------------------------------------------------------------
// Накопление частей
// ---------------------------------------------------------------------------

struct Part {
    schema: BranchSchema,
    /// Строки, ещё не вошедшие в записанный блок.
    pending: Vec<PhysicalRow>,
    /// Хэши строк всей части. Нагрузка в памяти не удерживается: только 64 байта
    /// на строку, чтобы посчитать `content_hash` части потоком.
    hashes: Vec<String>,
    blocks: u32,
    /// Оценка памяти строк в `pending` + ёмкость самого вектора. Считается
    /// один раз при добавлении строки, при сбросе блока просто обнуляется.
    bytes: usize,
}

/// Узел `BTreeMap` вмещает до 11 пар и занимает место целиком даже под один
/// ключ: объект оцениваем по полным узлам, а не по числу ключей. С
/// `preserve_order` (его включает bson в сборке с mongo) под объектом лежит
/// `IndexMap`: там место занимает вектор пар плюс таблица хэшей, поэтому берём
/// большую из двух оценок.
const MAP_FANOUT: usize = 11;

/// Динамическая часть строки: ёмкости её строк и вложенные `Value`. Сама
/// `PhysicalRow` живёт в ячейке вектора части и считается отдельно, по росту
/// его ёмкости. Отдельной сериализации для подсчёта нет.
fn row_bytes(row: &PhysicalRow) -> usize {
    let mut n = row.batch_id.capacity();
    if let Id::Text(s) = &row.id {
        n = n.saturating_add(s.capacity());
    }
    n = n.saturating_add(row.values.capacity().saturating_mul(size_of::<Value>()));
    for v in &row.values {
        n = n.saturating_add(value_bytes(v));
    }
    n
}

fn value_bytes(v: &Value) -> usize {
    match v {
        Value::Null | Value::Bool(_) => 0,
        // При `arbitrary_precision` число хранится строкой как есть.
        Value::Number(n) => size_of::<String>().saturating_add(n.as_str().len()),
        Value::String(s) => s.capacity(),
        Value::Array(a) => a
            .capacity()
            .saturating_mul(size_of::<Value>())
            .saturating_add(a.iter().map(value_bytes).fold(0, usize::saturating_add)),
        Value::Object(o) => {
            let pair = size_of::<String>() + size_of::<Value>();
            // Узлы BTreeMap либо вектор пар с таблицей IndexMap — берём большее.
            let nodes = o
                .len()
                .div_ceil(MAP_FANOUT)
                .max(1)
                .saturating_mul(MAP_FANOUT);
            let indexed = o.len().max(1).next_power_of_two();
            let slots = nodes.max(indexed).saturating_mul(pair);
            o.iter()
                .map(|(k, v)| k.capacity().saturating_add(value_bytes(v)))
                .fold(slots, usize::saturating_add)
        }
    }
}

/// Обработчик страниц: дедупликация, маршрутизация, запись блоков.
struct Collector<'a> {
    tq: &'a dyn Typeql,
    entry: String,
    generation: u64,
    attempt: String,
    batch_id: String,
    write: usize,
    /// Предел выходного буфера в байтах. Общий на вход, а не на каждую ветвь.
    bytes: Option<usize>,
    /// Сколько байт сейчас лежит в непрослушанных блоках всех частей.
    buffered: usize,
    /// Дополнительное назначение черновика. `None` — только TypeQL.
    dest: Option<&'a dyn Destination>,
    unknown: UnknownMode,
    opts: VersionOpts,
    branches: Vec<BranchSchema>,
    router: Router,
    parts: BTreeMap<i64, Part>,
    /// Принятые пары окна + уже отобранные в этой попытке, включая сброшенные блоки.
    seen: PairSet,
    batch_revision: Option<i64>,
    batch_seen: HashMap<Id, LogicalState>,
    batch_latest: HashMap<Id, Option<LogicalState>>,
    stats: Stats,
    /// Причина остановки входа. Молчаливой потери записи не допускаем.
    halt: Option<String>,
}

impl<'a> Collector<'a> {
    /// Часть ветви в выбранной физической раскладке. На всю попытку у ветви
    /// один формат: подмена `schema_version` внутри поставки останавливает вход.
    fn part(&mut self, version: i64, schema_version: Option<i64>) -> Result<&mut Part> {
        match self.parts.get(&version) {
            Some(p) => {
                if let Some(sv) = schema_version
                    && p.schema.schema_version != sv
                {
                    bail!(
                        "ветвь {version}: в попытке закреплён формат schema_version={}, \
                             запись отнесена к {sv}",
                        p.schema.schema_version
                    );
                }
            }
            None => {
                let mut fits = self
                    .branches
                    .iter()
                    .filter(|b| b.version == version)
                    .filter(|b| schema_version.is_none_or(|sv| b.schema_version == sv));
                let schema = fits
                    .next()
                    .cloned()
                    .with_context(|| format!("нет закреплённого формата ветви {version}"))?;
                if schema_version.is_none() && fits.next().is_some() {
                    bail!(
                        "ветвь {version}: объявлено несколько физических форматов, \
                         для части поставки не выбран ни один"
                    );
                }
                self.parts.insert(
                    version,
                    Part {
                        schema,
                        pending: Vec::new(),
                        hashes: Vec::new(),
                        blocks: 0,
                        bytes: 0,
                    },
                );
            }
        }
        Ok(self.parts.get_mut(&version).expect("часть создана"))
    }

    fn push_row(&mut self, version: i64, schema_version: i64, row: PhysicalRow) -> Result<()> {
        let write = self.write;
        if let Some(limit) = self.bytes {
            // Нагрузку строки считаем один раз за вставку.
            let dyn_bytes = row_bytes(&row);
            // Прирост ёмкости известен заранее: свободная ячейка — ноль, иначе
            // ровно `cap.max(1)` ячеек (`reserve_exact`), то есть 1, 2, 4, 8…
            // Копирований столько же, сколько при обычном росте вектора.
            let need = {
                let p = self.part(version, Some(schema_version))?;
                let cap = p.pending.capacity();
                let grow = if p.pending.len() == cap {
                    cap.max(1).saturating_mul(size_of::<PhysicalRow>())
                } else {
                    0
                };
                dyn_bytes.saturating_add(grow)
            };
            // Строку, которая переполнит буфер, не принимаем молча: сначала
            // отправляем уже набранное. Строка крупнее предела идёт одна.
            if need >= limit || self.buffered.saturating_add(need) > limit {
                self.flush_all()?;
            }
            let grown = {
                let p = self.part(version, Some(schema_version))?;
                let cap = p.pending.capacity();
                // После возможного сброса ёмкость уже другая: шаг считаем здесь заново.
                if p.pending.len() == cap {
                    p.pending.reserve_exact(cap.max(1));
                }
                let cells = p
                    .pending
                    .capacity()
                    .saturating_sub(cap)
                    .saturating_mul(size_of::<PhysicalRow>());
                let grown = dyn_bytes.saturating_add(cells);
                p.bytes = p.bytes.saturating_add(grown);
                grown
            };
            self.buffered = self.buffered.saturating_add(grown);
        }
        let full = {
            let part = self.part(version, Some(schema_version))?;
            part.hashes.push(physical::row_hash(&part.schema, &row)?);
            part.pending.push(row);
            part.pending.len() >= write
        };
        // Объём достигнут — отправляем сразу, не дожидаясь конца чтения, и
        // именно все ветви: предел общий, а `flush` одной версии оставил бы
        // строки соседней в буфере.
        if self.bytes.is_some_and(|limit| self.buffered >= limit) {
            self.flush_all()?;
        } else if full {
            self.flush(version)?;
        }
        Ok(())
    }

    /// Отправить набранное по всем ветвям: предел буфера общий на вход.
    fn flush_all(&mut self) -> Result<()> {
        let versions: Vec<i64> = self.parts.keys().copied().collect();
        for v in versions {
            self.flush(v)?;
        }
        Ok(())
    }

    /// Записать накопленный блок. Последний неполный блок пишется так же.
    fn flush(&mut self, version: i64) -> Result<()> {
        let (block, schema, freed) = {
            let part = self.part(version, None)?;
            if part.pending.is_empty() {
                return Ok(());
            }
            let rows = std::mem::take(&mut part.pending);
            let block = physical::block(&part.schema, part.blocks, rows);
            part.blocks += 1;
            let freed = std::mem::take(&mut part.bytes);
            (block, part.schema.clone(), freed)
        };
        self.buffered = self.buffered.saturating_sub(freed);
        self.tq.write_part(&self.attempt, &block)?;
        // Назначение пишется только после успешной записи черновика TypeQL и
        // всегда до finish. Ошибка любого блока прерывает попытку.
        if let Some(dest) = self.dest {
            dest.write(&self.entry, self.generation, &self.attempt, &schema, &block)
                .with_context(|| {
                    format!(
                        "назначение: блок {} части {} попытки {}",
                        block.seq, block.version, self.attempt
                    )
                })?;
        }
        self.stats.blocks += 1;
        Ok(())
    }

    fn take(&mut self, mut rec: Record) -> Result<()> {
        self.stats.read += 1;
        if let Some(revision) = self.batch_revision
            && rec.revision != Revision::Int(revision)
        {
            bail!("источник вернул ревизию, отличную от закреплённой ревизии batch");
        }
        let pair = rec.pair();
        // Известную пару пропускаем ДО разбора нагрузки и выбора ветви.
        if self.batch_revision.is_none() && self.seen.contains(&pair) {
            self.stats.repeated += 1;
            return Ok(());
        }
        // Новая пара: только теперь разбираем технические метки и полезные поля.
        if let Err(e) = rec.take_labels() {
            self.reject(&pair, &e.to_string());
            return Ok(());
        }
        let mut routed = self.router.route(&rec);
        if let Routed::Unknown(reason) = &routed
            && self.unknown == UnknownMode::Create
        {
            let proposal = FormatProposal {
                entry: self.entry.clone(),
                generation: self.generation,
                version: rec.version_hint,
                shape: self.router.shape(&rec),
            };
            match self.tq.register(&proposal)? {
                RegisterOutcome::Registered(schema) => {
                    self.branches.retain(|b| {
                        b.version != schema.version || b.schema_version != schema.schema_version
                    });
                    self.branches.push(schema);
                    self.router = Router::new(self.branches.clone(), self.opts);
                    routed = self.router.route(&rec);
                }
                RegisterOutcome::Declined(why) => {
                    routed = Routed::Unknown(format!("{reason}; регистрация отклонена: {why}"));
                }
            }
        }
        match routed {
            Routed::Ok {
                version,
                schema_version,
                values,
            } => {
                if self.batch_revision.is_some() {
                    let schema = self
                        .branches
                        .iter()
                        .find(|b| b.version == version && b.schema_version == schema_version)
                        .context("не найден формат для сравнения состояния")?;
                    let state = LogicalState::new(schema, &values)?;
                    if let Some(old) = self.batch_seen.get(&rec.id) {
                        if old != &state {
                            bail!("разные состояния одного ID в одном срезе");
                        }
                        self.stats.repeated += 1;
                        return Ok(());
                    }
                    // Сравниваем до перемещения состояния в учёт `batch_seen`:
                    // копия всего `LogicalState` для этого не нужна.
                    let unchanged = self
                        .batch_latest
                        .get(&rec.id)
                        .context("неполный ответ latest")?
                        .as_ref()
                        == Some(&state);
                    self.batch_seen.insert(rec.id.clone(), state);
                    if unchanged {
                        self.stats.repeated += 1;
                        return Ok(());
                    }
                }
                let row = PhysicalRow {
                    batch_id: self.batch_id.clone(),
                    id: rec.id.clone(),
                    revision: rec.revision.clone(),
                    values,
                };
                self.push_row(version, schema_version, row)?;
                // В режиме batch повторы отсекает учёт по `id`, пары не нужны:
                // множество не растёт на всю поставку.
                if self.batch_revision.is_none() {
                    self.seen.insert(pair);
                }
                self.stats.new += 1;
                *self.stats.per_version.entry(version).or_insert(0) += 1;
            }
            Routed::Unknown(why) => self.reject(&pair, &format!("неизвестная форма: {why}")),
            Routed::Ambiguous { versions, reason } => self.reject(
                &pair,
                &format!("неоднозначная форма (ветви {versions:?}): {reason}"),
            ),
            Routed::Invalid(why) => self.reject(&pair, &format!("нарушен контракт полей: {why}")),
        }
        Ok(())
    }

    fn reject(&mut self, pair: &Pair, why: &str) {
        self.stats.rejected += 1;
        if self.halt.is_none() {
            self.halt = Some(format!(
                "запись (id={}, revision={}): {why}",
                pair.id, pair.revision
            ));
        }
    }
}

impl<'a> PageSink for Collector<'a> {
    fn known(&self, pair: &Pair) -> bool {
        self.batch_revision.is_none() && self.seen.contains(pair)
    }

    fn page(&mut self, rows: Vec<Record>) -> Result<Flow> {
        if !rows.is_empty() {
            self.stats.pages += 1;
        }
        if self.batch_revision.is_some() {
            let ids: Vec<Id> = rows.iter().map(|r| r.id.clone()).collect();
            let latest = self.tq.latest(&self.attempt, &ids)?;
            for id in &ids {
                if !latest.contains_key(id) {
                    bail!("неполный ответ latest");
                }
            }
            self.batch_latest = latest;
        }
        for rec in rows {
            self.take(rec)?;
            if self.halt.is_some() {
                return Ok(Flow::Stop);
            }
        }
        Ok(Flow::Continue)
    }
}

// ---------------------------------------------------------------------------
// Опрос
// ---------------------------------------------------------------------------

/// Один опрос одного входа. Ошибка возвращается этому заданию и не затрагивает другие.
pub fn run(tq: &dyn Typeql, job: &Job) -> Result<JobReport> {
    run_inner(tq, job, None).with_context(|| format!("вход {}", job.entry))
}

/// Тот же опрос со своим назначением, встроенным из Rust. `dest_id` —
/// устойчивое имя назначения: оно входит в привязку позиции, поэтому подмена
/// получателя не продолжается по чужой позиции. Штатный `run` не затрагивается.
pub fn run_with_destination(
    tq: &dyn Typeql,
    job: &Job,
    dest: &dyn Destination,
    dest_id: &str,
) -> Result<JobReport> {
    if dest_id.trim().is_empty() {
        bail!("встроенное назначение требует непустого идентификатора для привязки позиции");
    }
    // Явно заданное назначение задания тихо не подменяем.
    if job.target != Target::Local {
        bail!(
            "у входа {} задано назначение {:?}: встроенное назначение `{dest_id}` подменило бы его",
            job.entry,
            job.target
        );
    }
    run_inner(tq, job, Some((dest, dest_id))).with_context(|| format!("вход {}", job.entry))
}

/// Привязка позиции с учётом встроенного назначения.
fn binding_of(job: &Job, dest_id: Option<&str>) -> String {
    match dest_id {
        None => job.binding(),
        Some(id) => format!("{} + embedded:{id}", job.binding()),
    }
}

fn run_inner(
    tq: &dyn Typeql,
    job: &Job,
    embedded: Option<(&dyn Destination, &str)>,
) -> Result<JobReport> {
    job.input.validate(&job.source, &job.mode)?;
    let dest_id = embedded.map(|(_, id)| id);
    // Охват окна решается здесь, а не коннектором: полное чтение и Kafka сверяют
    // пары со всей принятой историей, иначе уже принятое состояние ушло бы повторно.
    let scope = match (&job.mode, &job.source) {
        _ if job.input.batch_revision || job.input.by() != "revision" => WindowScope::All,
        (Mode::Full, _) | (_, SourceSpec::Kafka { .. }) => WindowScope::All,
        _ => WindowScope::FromB,
    };
    let req = OverlapRequest {
        entry: job.entry.clone(),
        // Поколение входа задаёт сторона TypeQL по своему контракту.
        generation: None,
        scope,
    };
    let mut win = tq.overlap(&req)?;

    // 1. Незавершённая попытка прошлого запуска решается до новой поставки
    //    и до открытия источника: подключаться к данным раньше исхода нечего.
    if let Some(pending) = win.pending.clone() {
        if pending.published {
            let out = settle(tq, &pending.attempt_id, tq.status(&pending.attempt_id)?)?;
            match out {
                Outcome::Accepted(_) => win = tq.overlap(&req)?,
                other => {
                    return Ok(JobReport {
                        entry: job.entry.clone(),
                        stats: Stats::default(),
                        outcome: other,
                        skipped: true,
                    });
                }
            }
        } else {
            // Черновик без манифеста: очищаем и продолжаем.
            tq.abort(&pending.attempt_id)?;
            win = tq.overlap(&req)?;
        }
    }
    // 2. Привязка позиции. Смена источника, объекта, подключения или охвата
    //    делает прежние B, H и смещения бессмысленными: продолжать по ним —
    //    значит потерять данные. Пустая привязка — позиция прежних версий.
    let binding = binding_of(job, dest_id);
    if let Some(pos) = &win.position {
        let saved_by = pos.cursor.by.as_deref().filter(|by| *by != "revision");
        let current_by = (job.input.by() != "revision").then_some(job.input.by());
        let binding_differs = pos.binding != binding
            && (!pos.binding.is_empty() || job.input.batch_revision || current_by.is_some());
        if binding_differs
            || saved_by != current_by
            || pos.batch_revision.is_some() != job.input.batch_revision
        {
            bail!(
                "принятая позиция поколения {} сохранена для другой привязки или режима; продолжение невозможно",
                win.generation
            );
        }
    }

    // В режиме batch новизну определяет сравнение состояний по `id`, пары окна
    // в отборе не участвуют. Освобождаем их сразу после разбора позиции, не
    // удерживая всю поставку.
    if job.input.batch_revision {
        drop(std::mem::take(&mut win.pairs));
    }
    if !job.input.batch_revision && !win.complete {
        bail!("окно принятых пар отдано не полностью: считать отсутствующие пары новыми нельзя");
    }
    if win.branches.is_empty() {
        bail!("для входа не объявлено ни одной ветви");
    }

    // 3. Границы опроса. Источник открываем только после разбора незавершённой
    //    попытки и проверки привязки.
    let mut src = source::open(job)?;
    let plan = src.plan(win.position.as_ref())?;
    let prev = win.position.clone().unwrap_or_default();

    // Назначение открываем здесь же: раньше, до разбора незавершённой попытки,
    // его отказ не дал бы рестарту узнать исход прошлой попытки через `status`.
    let owned = match embedded {
        Some(_) => None,
        None => destination::open(&job.target)?,
    };
    let dest: Option<&dyn Destination> = match embedded {
        Some((d, _)) => Some(d),
        None => owned.as_deref(),
    };

    // 4. Попытка: идентификатор известен до записи и до finish.
    let batch_revision = if job.input.batch_revision {
        Some(next_batch_revision(win.position.as_ref())?)
    } else {
        None
    };
    let prepare_request = PrepareRequest {
        entry: job.entry.clone(),
        generation: win.generation,
        expected: win.position.clone(),
        branches: win.branches.iter().map(|b| b.version).collect(),
    };
    let prepared = match batch_revision {
        Some(r) => tq.prepare_batch(&prepare_request, r)?,
        None => tq.prepare(&prepare_request)?,
    };

    let branches = if prepared.formats.is_empty() {
        win.branches.clone()
    } else {
        prepared.formats.clone()
    };
    let mut col = Collector {
        tq,
        entry: job.entry.clone(),
        generation: win.generation,
        attempt: prepared.attempt_id.clone(),
        batch_id: prepared.batch_id.clone(),
        write: job.batch.write.max(1),
        bytes: job.batch.bytes.filter(|b| *b > 0),
        buffered: 0,
        dest,
        unknown: job.versions.unknown,
        opts: job.versions,
        router: Router::new(branches.clone(), job.versions),
        branches,
        parts: BTreeMap::new(),
        seen: std::mem::take(&mut win.pairs),
        batch_revision,
        batch_seen: HashMap::new(),
        batch_latest: HashMap::new(),
        stats: Stats::default(),
        halt: None,
    };

    // 5. Чтение страницами.
    let read = src.read(&plan, &mut col);
    let bounds = match read {
        Ok(b) => b,
        Err(e) => {
            let _ = tq.abort(&prepared.attempt_id);
            return Err(e.context("чтение источника"));
        }
    };
    if let Some(reason) = col.halt.clone() {
        let stats = col.stats.clone();
        tq.abort(&prepared.attempt_id)?;
        return Ok(JobReport {
            entry: job.entry.clone(),
            stats,
            outcome: Outcome::Rejected {
                attempt_id: prepared.attempt_id,
                reason,
            },
            skipped: true,
        });
    }
    // Оборванное чтение окна: зачищаем непубликованный черновик и останавливаем вход.
    // Правило общее для всех источников — неполное окно нельзя выдать за поставку.
    if !bounds.complete {
        tq.abort(&prepared.attempt_id)?;
        bail!(
            "чтение окна оборвано до конца среза ({}): поставка не формируется, вход остановлен",
            src.label()
        );
    }

    // 6. Позиция следующего опроса. Отсутствие H (ничего не прочитано) и открытая
    // граница B — разные вещи: открытую B сохраняем как есть, иначе поздняя запись
    // ниже прежней B больше не попадёт в окно.
    let empty_poll = bounds.h.is_none() && col.stats.read == 0;
    let next_b = if empty_poll {
        prev.b.clone()
    } else {
        bounds.b.clone()
    };
    let next_h = match (&job.mode, &bounds.h) {
        // Полное чтение не обязано видеть прежний максимум: строка могла уйти из
        // выборки, а принятая история остаётся (окно сверяется по всем парам).
        // Верхняя граница от этого назад не едет.
        (Mode::Full, Some(h)) => Some(Revision::max_of(prev.h.clone(), h.clone())?),
        (_, Some(h)) => Some(h.clone()),
        (_, None) => prev.h.clone(),
    };
    let next_offsets = if bounds.offsets.is_empty() {
        prev.offsets.clone()
    } else {
        bounds.offsets.clone()
    };

    // 7. Нужна ли поставка. Снимок отправляем всегда, в том числе пустой.
    // Пустую дельту создаёт только движение позиции журнала (смещения Kafka) или
    // новые состояния. Ход часов источника сам по себе батча не создаёт: H и B
    // просто остаются прежними, и то же окно будет перечитано на следующем опросе.
    let deliver =
        plan.kind == BatchKind::Snapshot || col.stats.new > 0 || next_offsets != prev.offsets;
    if !deliver {
        let stats = col.stats.clone();
        tq.abort(&prepared.attempt_id)?;
        return Ok(JobReport {
            entry: job.entry.clone(),
            stats,
            outcome: Outcome::Accepted(prev),
            skipped: true,
        });
    }

    // 8. Хвосты частей. У снимка — все объявленные ветви, включая пустые части.
    let mut wanted: Vec<i64> = col.parts.keys().copied().collect();
    if plan.kind == BatchKind::Snapshot {
        wanted = col.branches.iter().map(|b| b.version).collect();
        wanted.sort_unstable();
        wanted.dedup();
    } else if wanted.is_empty() {
        // Пустая дельта: одна пустая зарегистрированная часть.
        wanted.push(col.branches.iter().map(|b| b.version).min().unwrap_or(0));
    }
    // Сбой записи хвостового блока: черновик не публикуем и освобождаем попытку.
    let parts = match close_parts(&mut col, &wanted) {
        Ok(p) => p,
        Err(e) => {
            let _ = tq.abort(&prepared.attempt_id);
            return Err(e.context("запись хвостовых блоков"));
        }
    };

    // 9. Публикация и приём.
    let mut cursor = src.cursor_state();
    cursor.by = (job.input.by() != "revision").then(|| job.input.by().to_owned());
    let position = Position {
        b: next_b,
        h: next_h,
        offsets: next_offsets,
        batches: prev.batches + 1,
        snapshot_done: true,
        binding,
        cursor,
        batch_revision,
    };
    let fin = FinishRequest {
        attempt_id: prepared.attempt_id.clone(),
        kind: plan.kind,
        parts,
        position,
    };
    let stats = col.stats.clone();
    let out = match tq.finish(&fin) {
        Ok(o) => o,
        // Потеря ответа: исход определяем по идентификатору попытки, он известен.
        Err(e) => tq.status(&prepared.attempt_id).with_context(|| {
            format!("потерян ответ finish попытки {}: {e}", prepared.attempt_id)
        })?,
    };
    let outcome = settle(tq, &prepared.attempt_id, out)?;
    Ok(JobReport {
        entry: job.entry.clone(),
        stats,
        outcome,
        skipped: false,
    })
}

/// Закрыть части: последний неполный блок и `content_hash` всей части.
fn close_parts(col: &mut Collector, wanted: &[i64]) -> Result<Vec<PartSummary>> {
    let mut out = Vec::new();
    for version in wanted {
        col.part(*version, None)?;
        col.flush(*version)?;
        let Part {
            schema,
            pending: _,
            mut hashes,
            blocks,
            bytes: _,
        } = col.parts.remove(version).expect("часть создана");
        out.push(PartSummary {
            version: schema.version,
            schema_version: schema.schema_version,
            table: schema.table.clone(),
            blocks,
            rows: hashes.len(),
            content_hash: physical::part_hash(&mut hashes),
        });
    }
    out.sort_by_key(|p| p.version);
    Ok(out)
}

/// Дождаться исхода длительной проверки. Повторное чтение ничего не публикует.
fn settle(tq: &dyn Typeql, attempt_id: &str, mut out: Outcome) -> Result<Outcome> {
    for poll in 0..=STATUS_POLLS {
        match &out {
            Outcome::Checking { attempt_id: id } | Outcome::Rejected { attempt_id: id, .. }
                if id != attempt_id =>
            {
                bail!("ответ относится к другой попытке")
            }
            Outcome::Checking { .. } if poll < STATUS_POLLS => {
                std::thread::sleep(STATUS_PAUSE);
                out = tq.status(attempt_id)?;
            }
            _ => return Ok(out),
        }
    }
    unreachable!()
}

/// Независимые входы: поток на вход. Отказ одного не останавливает другие.
pub fn run_all(tq: &dyn Typeql, jobs: &[Job]) -> Vec<(String, Result<JobReport>)> {
    std::thread::scope(|scope| {
        let handles: Vec<_> = jobs
            .iter()
            .map(|job| (job.entry.clone(), scope.spawn(move || run(tq, job))))
            .collect();
        handles
            .into_iter()
            .map(|(entry, h)| {
                let r = match h.join() {
                    Ok(r) => r,
                    Err(_) => Err(anyhow::anyhow!("поток входа {entry} завершился аварийно")),
                };
                (entry, r)
            })
            .collect()
    })
}

/// Доступно тестам: открыть коннектор задания.
pub fn open_source(job: &Job) -> Result<Box<dyn Source>> {
    source::open(job)
}

// ---------------------------------------------------------------------------
// Тесты
// ---------------------------------------------------------------------------

/// Точный предел буфера считается по той же формуле, что и движок, поэтому
/// проверка живёт здесь, рядом с `row_bytes`.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::local::{self, Local};
    use std::path::Path;
    use std::sync::Mutex;

    const ENTRY: &str = "raw.ORDERS";

    /// Поставка: V2, V1, V1, V2. Мелкая ветвь идёт первой и не набирает `write`.
    const ROWS: [&str; 4] = [
        r#"{"id":101,"revision":1,"amount":1}"#,
        r#"{"id":1,"revision":2,"note":"aaaaaaaaaaaaaaaaaaaaaaaa"}"#,
        r#"{"id":2,"revision":3,"note":"bbbbbbbbbbbbbbbbbbbbbbbb"}"#,
        r#"{"id":102,"revision":4,"amount":2}"#,
    ];

    #[derive(Default)]
    struct Recorder {
        seen: Mutex<Vec<(i64, usize)>>,
    }

    impl Destination for Recorder {
        fn write(
            &self,
            _entry: &str,
            _generation: u64,
            _attempt: &str,
            _schema: &BranchSchema,
            block: &PartBlock,
        ) -> Result<()> {
            self.seen
                .lock()
                .expect("журнал")
                .push((block.version, block.rows.len()));
            Ok(())
        }
    }

    fn contracts() -> Contracts {
        serde_json::from_value(serde_json::json!({
            "entries": { ENTRY: { "generation": 0, "branches": [
                { "version": 1, "schema_version": 1, "table": "V1",
                  "fields": [{ "name": "note", "type": "text" }], "forbid": ["amount"] },
                { "version": 2, "schema_version": 1, "table": "V2",
                  "fields": [{ "name": "amount", "type": "int" }], "forbid": ["note"] }
            ] } }
        }))
        .expect("контракты")
    }

    fn job(path: &Path, bytes: Option<usize>) -> Job {
        Job {
            entry: ENTRY.to_string(),
            source: SourceSpec::Json {
                path: path.to_path_buf(),
            },
            mode: Mode::Full,
            input: Default::default(),
            batch: Batch {
                read: 2,
                write: 1000,
                bytes,
            },
            versions: VersionOpts::default(),
            target: Target::Local,
        }
    }

    /// Свой каталог на запуск: источник и состояние.
    fn case(dir: &Path, name: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let file = dir.join(format!("{name}.jsonl"));
        std::fs::write(&file, ROWS.join("\n") + "\n").expect("срез");
        (file, dir.join(name))
    }

    /// Предел, которого хватает ровно на первые три строки поставки.
    fn budget_for_three(dir: &Path) -> usize {
        let (file, state) = case(dir, "probe");
        let tq = Local::open(&state, contracts()).expect("локальный TypeQL");
        run(&tq, &job(&file, None)).expect("опрос без предела");
        let v1 = local::accepted_rows(&state, ENTRY, 1).expect("строки V1");
        let v2 = local::accepted_rows(&state, ENTRY, 2).expect("строки V2");
        assert_eq!((v1.len(), v2.len()), (2, 2));
        // Ячейки: V2 — первая (1), V1 — первая и вторая (1 + 1).
        row_bytes(&v2[0]) + row_bytes(&v1[0]) + row_bytes(&v1[1]) + 3 * size_of::<PhysicalRow>()
    }

    #[test]
    fn shared_budget_flushes_both_branches_at_the_limit() {
        let dir = tempfile::tempdir().expect("каталог");
        let limit = budget_for_three(dir.path());

        let (file, state) = case(dir.path(), "exact");
        let tq = Local::open(&state, contracts()).expect("локальный TypeQL");
        let rec = Recorder::default();
        run_with_destination(&tq, &job(&file, Some(limit)), &rec, "staging").expect("опрос");
        let seen = rec.seen.lock().expect("журнал").clone();
        // Предел достигнут на третьей строке: уходят обе ветви сразу, а не
        // по своим `write`. Последняя строка V2 попадает в отдельный блок.
        assert_eq!(seen, vec![(1, 2), (2, 1), (2, 1)], "{seen:?}");

        // Контроль: с запасом по объёму обе строки V2 были бы в одном блоке.
        let (file2, state2) = case(dir.path(), "wide");
        let tq2 = Local::open(&state2, contracts()).expect("локальный TypeQL");
        let rec2 = Recorder::default();
        run_with_destination(&tq2, &job(&file2, Some(limit * 10)), &rec2, "staging")
            .expect("опрос");
        let wide = rec2.seen.lock().expect("журнал").clone();
        assert_eq!(wide, vec![(1, 2), (2, 2)], "{wide:?}");
    }
}
