//! Движок одного опроса: окно принятых пар, дедупликация, выбор ветви,
//! запись блоков и приём поставки. Позиция хранится отдельно от истории.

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
    hashes: crate::stage::HashSpool,
    rows: usize,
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
    input: &'a dyn InputStore,
    stage: Option<Box<dyn crate::stage::Stage + 'a>>,
    full: bool,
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
                        hashes: crate::stage::HashSpool::new()?,
                        rows: 0,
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
        if self.input.remote() {
            // В Snowflake строки уже лежат в таблице дельты. Для квитанции
            // достаточно хеша, второй буфер физической части не нужен.
            let part = self.part(version, Some(schema_version))?;
            part.hashes.push(&physical::row_hash(&part.schema, &row)?)?;
            part.rows += 1;
            if part.rows == 1 {
                part.blocks = 1;
                self.stats.blocks += 1;
            }
            return Ok(());
        }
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
            part.hashes.push(&physical::row_hash(&part.schema, &row)?)?;
            part.rows += 1;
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
        self.input.write_part(&self.attempt, &block)?;
        // Назначение пишется только после успешной записи черновика TypeQL и
        // всегда до POST. Ошибка любого блока прерывает попытку.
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

    fn take(&mut self, mut rec: Record, classified: Option<bool>) -> Result<()> {
        if let Some(revision) = self.batch_revision
            && rec.revision != Revision::Int(revision)
        {
            bail!("источник вернул ревизию, отличную от закреплённой ревизии batch");
        }
        let pair = rec.pair();
        // Известную пару пропускаем ДО разбора нагрузки и выбора ветви.
        if self.batch_revision.is_none() && classified.unwrap_or_else(|| self.seen.contains(&pair))
        {
            if let Some(stage) = &mut self.stage {
                stage.append(
                    None,
                    PhysicalRow {
                        batch_id: self.batch_id.clone(),
                        id: rec.id,
                        revision: rec.revision,
                        values: vec![],
                    },
                )?;
            }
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
            match self.input.register(&proposal)? {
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
                if let Some(stage) = &mut self.stage {
                    let schema = self
                        .branches
                        .iter()
                        .find(|f| f.version == version && f.schema_version == schema_version)
                        .context("неизвестный формат staging")?;
                    let row = PhysicalRow {
                        batch_id: self.batch_id.clone(),
                        id: rec.id,
                        revision: rec.revision,
                        values,
                    };
                    physical::check_row(schema, &row)?;
                    stage.append(Some(schema), row)?;
                    return Ok(());
                }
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
                        .context("неполный ответ о последних состояниях")?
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
        self.batch_revision.is_none()
            && (self.seen.contains(pair)
                || self
                    .stage
                    .as_ref()
                    .is_some_and(|s| s.known(pair).unwrap_or(false)))
    }
    fn full(&self) -> bool {
        self.full
    }

    fn page(&mut self, rows: Vec<Record>) -> Result<Flow> {
        if !rows.is_empty() {
            self.stats.pages += 1;
        }
        if let Some(stage) = &mut self.stage {
            if stage.defer(&rows)? {
                self.stats.read += rows.len() as u64;
                return Ok(Flow::Continue);
            }
            if self.batch_revision.is_none() {
                bail!("хранилище не приняло кандидатов для сверки")
            }
        } else if self.batch_revision.is_some() {
            let ids: Vec<Id> = rows.iter().map(|r| r.id.clone()).collect();
            let latest = self.input.states(&self.attempt, &ids)?;
            for id in &ids {
                if !latest.contains_key(id) {
                    bail!("неполный ответ о последних состояниях");
                }
            }
            self.batch_latest = latest;
        }
        for rec in rows {
            self.stats.read += 1;
            self.take(rec, None)?;
            if self.halt.is_some() {
                return Ok(Flow::Stop);
            }
        }
        if let Some(stage) = &mut self.stage {
            stage.flush()?;
        }
        Ok(Flow::Continue)
    }
}

// ---------------------------------------------------------------------------
// Опрос
// ---------------------------------------------------------------------------

/// Один опрос одного входа. Ошибка возвращается этому заданию и не затрагивает другие.
pub fn run(backend: &dyn Backend, job: &Job) -> Result<JobReport> {
    run_inner(backend, job, None, None).with_context(|| format!("вход {}", job.entry))
}

/// Тот же опрос со своим назначением, встроенным из Rust. `dest_id` —
/// устойчивое имя назначения: оно входит в привязку позиции, поэтому подмена
/// получателя не продолжается по чужой позиции. Штатный `run` не затрагивается.
pub fn run_with_destination(
    backend: &dyn Backend,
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
    run_inner(backend, job, Some((dest, dest_id)), None)
        .with_context(|| format!("вход {}", job.entry))
}

/// Привязка позиции с учётом встроенного назначения.
fn binding_of(job: &Job, dest_id: Option<&str>) -> String {
    match dest_id {
        None => job.binding(),
        Some(id) => format!("{} + embedded:{id}", job.binding()),
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Recovery {
    Cold,
    Retry,
    DiscardCleared(u64),
}

fn run_inner(
    backend: &dyn Backend,
    job: &Job,
    embedded: Option<(&dyn Destination, &str)>,
    recovery: Option<Recovery>,
) -> Result<JobReport> {
    job.input.validate(&job.source, &job.mode)?;
    let dest_id = embedded.map(|(_, id)| id);
    let input = backend.input();
    let checkpoints = backend.checkpoints();
    let _writer = checkpoints.lock(&job.entry)?;
    let generation = input.generation(&job.entry)?;
    let publication_generation = input.publication_generation(&job.entry)?;
    let mut checkpoint = checkpoints.read(&job.entry, generation)?;
    let binding = binding_of(job, dest_id);
    let mut retry_read = false;
    if let Some(pos) = &checkpoint.position
        && pos
            .publication_generation
            .as_ref()
            .is_some_and(|g| g != &publication_generation)
    {
        bail!("сменилось поколение публикации, требуется отдельное поколение позиции")
    }
    let confirm_cold = matches!(recovery, Some(Recovery::Cold));
    if confirm_cold
        && (!job.input.batch_revision
            || checkpoint.position.is_some()
            || checkpoint.pending.is_some())
    {
        bail!("recover cold требует утраченной позиции batch без незавершённой попытки")
    }
    if let Some(action) = recovery.filter(|_| !confirm_cold) {
        let f = match &mut checkpoint.pending {
            Some(Pending::Frozen(f)) if f.refusal.is_some() => f,
            Some(Pending::Transfer { frozen, .. })
                if matches!(action, Recovery::DiscardCleared(_))
                    && frozen.refusal.is_none()
                    && frozen.operation_id.is_none()
                    && input.remote() =>
            {
                frozen
            }
            _ => bail!("нет окончательного отказа или прерванного переноса для этого действия"),
        };
        if f.proposed.binding != binding {
            bail!("нет окончательного отказа для этой привязки")
        }
        verify_pending(
            &job.entry,
            &publication_generation,
            checkpoint.position.as_ref(),
            f,
        )?;
        match action {
            Recovery::Cold => unreachable!(),
            Recovery::Retry => {
                if input.remote() {
                    input.preflight(&job.entry)?;
                    verify_parts(input, &f.request, f.request.parts.len()).context(
                        "retry: черновик не подтверждён. При расхождении после разрешённой очистки используйте recover discard и перечитайте источник")?;
                }
                input.authorize_retry(&f.request)?;
                f.refusal = None;
                f.operation_id = None;
                // settle сохраняет намерение повторить POST до выхода в сеть.
            }
            Recovery::DiscardCleared(n) => {
                if n != f.proposed.batches {
                    bail!("подтверждение очистки относится к другому номеру")
                }
                input.confirm_cleared(&f.request)?;
                input.cleanup(&f.request.attempt_id)?;
                checkpoint.pending = None;
                checkpoints.save(&job.entry, generation, &checkpoint)?;
                retry_read = true;
            }
        }
    }
    match checkpoint.pending.take() {
        Some(Pending::Transfer {
            frozen,
            part,
            intent,
        }) => {
            if !input.remote() || binding != frozen.proposed.binding {
                bail!("нельзя завершить перенос в другое назначение")
            }
            transfer(
                backend,
                &job.entry,
                generation,
                &checkpoint.position,
                &frozen,
                Some((part, intent)),
            )?;
            let outcome = settle(
                backend,
                &job.entry,
                generation,
                checkpoint.position,
                *frozen,
            )?;
            return Ok(JobReport {
                entry: job.entry.clone(),
                stats: Stats::default(),
                outcome,
                skipped: true,
            });
        }
        Some(Pending::Frozen(frozen)) => {
            if input.remote() && binding != frozen.proposed.binding {
                bail!("восстановите привязку незавершённой публикации Snowflake")
            }
            // До нового чтения и даже при изменённой конфигурации завершаем
            // только прежнюю попытку. Никогда не опрашиваем источник второй раз.
            let outcome = settle(
                backend,
                &job.entry,
                generation,
                checkpoint.position,
                *frozen,
            )?;
            if let Outcome::Accepted(p) = &outcome
                && p.binding != binding
            {
                bail!("прошлая поставка подтверждена для другой привязки");
            }
            return Ok(JobReport {
                entry: job.entry.clone(),
                stats: Stats::default(),
                outcome,
                skipped: true,
            });
        }
        Some(Pending::Draft { attempt_id }) => {
            input.abort(&attempt_id)?;
            checkpoints.save(&job.entry, generation, &checkpoint)?;
            retry_read = true;
        }
        None => {}
    }
    // 2. Привязка позиции. Смена источника, объекта, подключения или охвата
    //    делает прежние B, H и смещения бессмысленными: продолжать по ним —
    //    значит потерять данные. Пустая привязка — позиция прежних версий.
    if let Some(pos) = &checkpoint.position {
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
                generation
            );
        }
    }

    input.preflight(&job.entry)?;
    let mut src = source::open(job)?;
    let query = match &checkpoint.position {
        Some(_) if job.input.batch_revision && matches!(job.mode, Mode::Incremental { .. }) => {
            HistoryQuery::BatchTail
        }
        _ if job.input.batch_revision => HistoryQuery::MaxRevision,
        None if matches!(job.mode, Mode::Full) => HistoryQuery::MaxRevision,
        _ if matches!(job.mode, Mode::Full) => HistoryQuery::Prefix,
        Some(p)
            if !retry_read
                && job.input.by() == F_REVISION
                && matches!(job.mode, Mode::Incremental { .. })
                && src.window_scope() == WindowScope::FromB =>
        {
            match &p.h {
                Some(h) => HistoryQuery::Between {
                    lower: p.b.as_ref(),
                    upper: h,
                },
                None => HistoryQuery::AllPairs,
            }
        }
        _ => HistoryQuery::AllPairs,
    };
    let win = input.history(&job.entry, generation, query)?;
    if win.generation != generation || win.branches.is_empty() {
        bail!("неверное поколение или для входа не объявлено ни одной ветви");
    }
    let cold = checkpoint.position.is_none() && win.batches != 0;
    if confirm_cold && !cold {
        bail!("нет опубликованной истории для recover cold")
    }
    if cold && job.input.batch_revision && !confirm_cold {
        bail!(
            "утрачена позиция batch: проверьте неизменность источника, режима и охвата, затем выполните recover cold с --confirm-same-source"
        )
    }
    let mut prev = checkpoint.position.clone().unwrap_or_default();
    if cold {
        // В истории нет ни границ чтения, ни наблюдений, ни смещений.
        prev.batches = win.batches;
        prev.binding = binding.clone();
        if job.input.batch_revision {
            prev.batch_revision = Some(match &win.max_revision {
                None => 0,
                Some(Revision::Int(n)) if *n > 0 => *n,
                _ => bail!("невозможно восстановить синтетическую ревизию из истории"),
            });
        }
    }
    if prev.batches != win.batches {
        bail!("позиция не совпадает с опубликованным префиксом, требуется сверка");
    }
    if job.input.batch_revision && prev.batches > 0 {
        let expected = match &win.max_revision {
            Some(Revision::Int(n)) => *n,
            None => 0,
            _ => bail!("неверная шкала ревизии batch"),
        };
        if prev.batch_revision != Some(expected) {
            bail!("синтетическая ревизия позиции не совпадает с опубликованной")
        }
    }
    let previous = (prev.batches != 0).then_some(&prev);
    let mut observed = prev.clone();
    if let Some(high) = &prev.recovery_high {
        observed.h = high.source.clone();
    }
    let plan = src.plan(if cold && matches!(job.source, SourceSpec::Kafka { .. }) {
        None
    } else {
        previous.map(|_| &observed)
    })?;
    if cold && plan.offsets.values().any(|(low, _)| *low != 0) {
        bail!("позиция Kafka потеряна и начало журнала недоступно, восстановление не доказано");
    }
    let number = prev
        .batches
        .checked_add(1)
        .context("переполнение номера поставки")?;
    // Назначение открываем здесь же: раньше, до разбора незавершённой попытки,
    // его отказ не дал бы рестарту узнать исход прошлой попытки через публикацию или опрос операции.
    let owned = match embedded {
        Some(_) => None,
        None if input.remote() => None,
        None if matches!(job.target, Target::Snowflake { .. }) => {
            bail!("для Snowflake требуется SnowflakeInputStore")
        }
        None => destination::open(&job.target)?,
    };
    let dest: Option<&dyn Destination> = match embedded {
        Some((d, _)) => Some(d),
        None => owned.as_deref(),
    };

    // 4. Попытка: идентификатор известен до записи и до POST.
    let batch_revision = if job.input.batch_revision {
        Some(next_batch_revision(previous)?)
    } else {
        None
    };
    let prepare_request = PrepareRequest {
        entry: job.entry.clone(),
        generation: win.generation,
        batch_id: number,
        batch_revision,
        branches: win.branches.iter().map(|b| b.version).collect(),
    };
    let prepared = input.begin(&prepare_request)?;
    if prepared.batch_id != number.to_string() {
        bail!("черновик относится к другому номеру поставки");
    }
    checkpoint.pending = Some(Pending::Draft {
        attempt_id: prepared.attempt_id.clone(),
    });
    checkpoints.save(&job.entry, generation, &checkpoint)?;
    let abort = || -> Result<()> {
        input.abort(&prepared.attempt_id)?;
        checkpoints.save(
            &job.entry,
            generation,
            &Checkpoint {
                position: checkpoint.position.clone(),
                pending: None,
            },
        )
    };

    let branches = if prepared.formats.is_empty() {
        win.branches.clone()
    } else {
        prepared.formats.clone()
    };
    let mut col = Collector {
        input,
        stage: input.stage(job, &prepared, query)?,
        full: matches!(job.mode, Mode::Full),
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
        seen: win.pairs,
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
            let _ = abort();
            return Err(e.context("чтение источника"));
        }
    };
    // Оборванное чтение окна: зачищаем непубликованный черновик и останавливаем вход.
    // Правило общее для всех источников — неполное окно нельзя выдать за поставку.
    if !bounds.complete && col.halt.is_none() {
        abort()?;
        bail!(
            "чтение окна оборвано до конца среза ({}): поставка не формируется, вход остановлен",
            src.label()
        );
    }

    let classify = (|| -> Result<()> {
        while let Some(stage) = &mut col.stage {
            let Some(page) = stage.classified(col.stats.read)? else {
                break;
            };
            for (record, known) in page {
                col.take(record, Some(known))?;
                if col.halt.is_some() {
                    return Ok(());
                }
            }
        }
        Ok(())
    })();
    if let Err(e) = classify {
        abort()?;
        return Err(e.context("сверка кандидатов staging"));
    }
    if let Some(reason) = col.halt.clone() {
        let stats = col.stats.clone();
        abort()?;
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
    if let Some(mut stage) = col.stage.take() {
        let mut repeated = col.stats.read;
        let result = stage.finish(col.stats.read.try_into()?, &mut |v, sv, row, absent| {
            if !absent {
                repeated = repeated.checked_sub(1).context("дельта больше среза")?
            }
            if batch_revision.is_some_and(|r| row.revision != Revision::Int(r)) {
                bail!("ревизия дельты не совпадает с закреплённой")
            }
            col.push_row(v, sv, row)?;
            col.stats.new += 1;
            *col.stats.per_version.entry(v).or_default() += 1;
            Ok(())
        });
        if let Err(e) = result {
            abort()?;
            return Err(e.context("сверка staging"));
        }
        col.stats.repeated = repeated;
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
    let mut next_h = match (&job.mode, &bounds.h) {
        // Полное чтение не обязано видеть прежний максимум: строка могла уйти из
        // выборки, а принятая история остаётся (окно сверяется по всем парам).
        // Верхняя граница от этого назад не едет.
        (Mode::Full, Some(h)) => Some(Revision::max_of(prev.h.clone(), h.clone())?),
        (_, Some(h)) => Some(h.clone()),
        (_, None) => prev.h.clone(),
    };
    // H ограничивает сверку пар. Не смешиваем шкалы Kafka, by и revision.
    let floor = if cold
        && !job.input.batch_revision
        && job.input.by() == F_REVISION
        && !matches!(job.source, SourceSpec::Kafka { .. })
    {
        win.max_revision.as_ref()
    } else if prev.recovery_high.is_some() {
        prev.h.as_ref()
    } else {
        None
    };
    let mut recovery_high = None;
    if let Some(high) = floor {
        let actual = bounds.h.clone().or(observed.h);
        if actual
            .as_ref()
            .map(|h| h.cmp_checked(high))
            .transpose()?
            .is_none_or(|o| o.is_lt())
        {
            recovery_high = Some(Box::new(RecoveryHigh { source: actual }));
        }
        next_h = Some(Revision::max_of(next_h, high.clone())?);
    }
    let next_offsets = if bounds.offsets.is_empty() {
        prev.offsets.clone()
    } else {
        bounds.offsets.clone()
    };

    // 7. Нужна ли поставка. Первая дельта может быть пустой.
    // Пустую дельту создаёт только движение позиции журнала (смещения Kafka) или
    // новые состояния. Ход часов источника сам по себе батча не создаёт: H и B
    // просто остаются прежними, и то же окно будет перечитано на следующем опросе.
    let deliver = prev.batches == 0 || col.stats.new > 0 || next_offsets != prev.offsets;
    let mut cursor = src.cursor_state();
    cursor.by = (job.input.by() != "revision").then(|| job.input.by().to_owned());
    if !deliver {
        let stats = col.stats.clone();
        abort()?;
        if cold {
            // Реестр уже доказал этот номер, новых строк и смещений нет.
            prev.b = next_b;
            prev.h = next_h;
            prev.recovery_high = recovery_high;
            prev.cursor = cursor;
            prev.publication_generation = Some(publication_generation);
            validate_progress(&Position::default(), &prev)?;
            checkpoints.save(
                &job.entry,
                generation,
                &Checkpoint {
                    position: Some(prev.clone()),
                    pending: None,
                },
            )?;
        }
        return Ok(JobReport {
            entry: job.entry.clone(),
            stats,
            outcome: Outcome::Accepted(prev),
            skipped: true,
        });
    }

    // 8. Хвосты частей.
    let mut wanted: Vec<i64> = col.parts.keys().copied().collect();
    if wanted.is_empty() {
        // Пустая дельта: одна пустая зарегистрированная часть.
        wanted.push(col.branches.iter().map(|b| b.version).min().unwrap_or(0));
    }
    // Сбой записи хвостового блока: черновик не публикуем и освобождаем попытку.
    let parts = match close_parts(&mut col, &wanted) {
        Ok(p) => p,
        Err(e) => {
            let _ = abort();
            return Err(e.context("запись хвостовых блоков"));
        }
    };

    // 9. Публикация и приём.
    let position = Position {
        receipt: None,
        recovery_high,
        publication_generation: Some(publication_generation.clone()),
        b: next_b,
        h: next_h,
        offsets: next_offsets,
        batches: number,
        binding,
        cursor,
        batch_revision: if col.stats.new == 0 {
            batch_revision.map(|r| r - 1)
        } else {
            batch_revision
        },
    };
    validate_progress(&prev, &position)?;
    let request = PublishRequest::new(
        &job.entry,
        publication_generation,
        number,
        prepared.attempt_id,
        parts,
    )?;
    let stats = col.stats;
    let frozen = Frozen {
        coverage: query.into(),
        respond_async: backend.publisher().respond_async(),
        request,
        proposed: position,
        operation_id: None,
        refusal: None,
    };
    if input.remote() {
        transfer(
            backend,
            &job.entry,
            generation,
            &checkpoint.position,
            &frozen,
            None,
        )?;
    }
    let outcome = settle(backend, &job.entry, generation, checkpoint.position, frozen)?;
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
            hashes,
            rows,
            blocks,
            bytes: _,
        } = col.parts.remove(version).expect("часть создана");
        out.push(PartSummary {
            version: schema.version,
            schema_version: schema.schema_version,
            table: schema.table.clone(),
            blocks,
            rows,
            content_hash: hashes.finish()?,
        });
    }
    out.sort_by_key(|p| p.version);
    Ok(out)
}

fn validate_progress(prev: &Position, next: &Position) -> Result<()> {
    if let (Some(old), Some(new)) = (&prev.h, &next.h)
        && old.cmp_checked(new)?.is_gt()
    {
        bail!("откат верхней границы: принятая H {old} выше предложенной {new}");
    }
    if let (Some(b), Some(h)) = (&next.b, &next.h)
        && b.cmp_checked(h)?.is_gt()
    {
        bail!("предложенная B {b} выше H {h}");
    }
    for (part, old) in &prev.offsets {
        if next.offsets.get(part).is_none_or(|v| v < old) {
            bail!("партиция {part}: смещение уходит назад");
        }
    }
    Ok(())
}

fn verify_pending(
    entry: &str,
    generation: &str,
    old: Option<&Position>,
    frozen: &Frozen,
) -> Result<()> {
    let req = &frozen.request;
    let attempt_id = req.attempt_id.clone();
    if frozen
        .proposed
        .publication_generation
        .as_deref()
        .is_some_and(|g| g != generation)
        || req
            != &PublishRequest::new(
                entry,
                generation,
                frozen.proposed.batches,
                attempt_id.clone(),
                req.parts.clone(),
            )?
    {
        bail!("сохранённый манифест относится к другой попытке");
    }
    if let Some(p) = old {
        validate_progress(p, &frozen.proposed)?;
        if p.batches.checked_add(1) != Some(frozen.proposed.batches) {
            bail!("нарушена последовательность поставок");
        }
    }
    Ok(())
}

// Намерение записываем до каждого INSERT. После перезапуска исход этой
// части разрешает только сверка. Следующие части ещё не отправлялись.
fn verify_parts(input: &dyn InputStore, req: &PublishRequest, count: usize) -> Result<()> {
    for index in 0..count {
        if input.transfer(req, index, TransferMode::VerifyOnly)? != TransferState::Complete {
            bail!("нет ранее перенесённой части {index}, остановка до POST")
        }
    }
    Ok(())
}

fn transfer(
    backend: &dyn Backend,
    entry: &str,
    generation: u64,
    old: &Option<Position>,
    f: &Frozen,
    resume: Option<(usize, Option<TransferIntent>)>,
) -> Result<()> {
    verify_pending(
        entry,
        &backend.input().publication_generation(entry)?,
        old.as_ref(),
        f,
    )?;
    let input = backend.input();
    let req = &f.request;
    let count = req.parts.len();
    if resume.as_ref().is_some_and(|(i, _)| *i >= count)
        || f.operation_id.is_some()
        || f.refusal.is_some()
    {
        bail!("недопустимое состояние переноса дельты")
    }
    let mut first = 0;
    let mut mode = TransferMode::First;
    if let Some((index, intent)) = resume {
        input.preflight(entry)?;
        verify_parts(input, req, index)?;
        first = index;
        if req.parts[index].rows == 0 {
            // Отметка пустой поставки в staging могла ещё не сохраниться.
            mode = TransferMode::Resume;
        } else if input.transfer(req, index, TransferMode::VerifyOnly)? == TransferState::Complete {
            first += 1;
        } else {
            intent
                .context(
                    "нет времени намерения INSERT, требуется проверка оператора и recover discard",
                )?
                .check_retry(chrono::Utc::now())?;
            mode = TransferMode::Resume;
        }
    }
    for part in first..count {
        let save = |intent| {
            backend.checkpoints().save(
                entry,
                generation,
                &Checkpoint {
                    position: old.clone(),
                    pending: Some(Pending::Transfer {
                        frozen: Box::new(f.clone()),
                        part,
                        intent: Some(intent),
                    }),
                },
            )
        };
        let mut intent = TransferIntent {
            recorded_at: chrono::Utc::now(),
            timeout_secs: input.transfer_timeout_secs(),
            not_executed: false,
        };
        save(intent.clone())?;
        match input.transfer(req, part, mode) {
            Ok(TransferState::Complete) => (),
            Ok(TransferState::Missing) => bail!("не подтверждена вставка части {part}"),
            Err(e) => {
                if e.is::<crate::destination::NotExecuted>() {
                    intent.not_executed = true;
                    save(intent)?;
                }
                return Err(e);
            }
        }
        mode = TransferMode::First;
    }
    // Не переводим Transfer в Frozen, пока не сверены все части вместе
    // с уже записанными на предыдущих шагах или в предыдущем процессе.
    verify_parts(input, req, count)
}

/// До первого POST записываем неизменяемый запрос и предполагаемую позицию.
/// Только сверенное подтверждение заменяет старую позицию и снимает pending.
fn settle(
    backend: &dyn Backend,
    entry: &str,
    generation: u64,
    old: Option<Position>,
    mut frozen: Frozen,
) -> Result<Outcome> {
    let store = backend.checkpoints();
    let publisher = backend.publisher();
    let save = |f: &Frozen| {
        store.save(
            entry,
            generation,
            &Checkpoint {
                position: old.clone(),
                pending: Some(Pending::Frozen(Box::new(f.clone()))),
            },
        )
    };
    verify_pending(
        entry,
        &backend.input().publication_generation(entry)?,
        old.as_ref(),
        &frozen,
    )?;
    let req = &frozen.request;
    let attempt_id = req.attempt_id.clone();
    let mut reply = if let Some(reason) = frozen.refusal.clone() {
        Publication::Refused(reason)
    } else if let Some(id) = &frozen.operation_id {
        publisher.poll(req, id)?
    } else {
        save(&frozen)?;
        publisher
            .post_with_mode(req, frozen.respond_async)
            .or_else(|_| publisher.post_with_mode(req, frozen.respond_async))
            .context("исход POST неизвестен, сохранён исходный манифест")?
    };
    let mut restarted = false;
    for poll in 0..=STATUS_POLLS {
        match reply {
            Publication::OperationMissing => {
                if frozen.operation_id.take().is_none() {
                    bail!("неожиданный ответ об отсутствующей операции")
                }
                save(&frozen)?;
                if restarted || poll == STATUS_POLLS {
                    bail!("сервер повторно потерял операцию, исход POST неизвестен")
                }
                restarted = true;
                reply = publisher.post_with_mode(req, frozen.respond_async)?;
            }
            Publication::Published(receipt) => {
                crate::protocol::check_receipt(&receipt, &req.manifest)?;
                if receipt.content_hash != crate::protocol::batch_hash(&req.parts) {
                    bail!("квитанция: content_hash не совпадает с записанными блоками");
                }
                let mut position = frozen.proposed;
                position.receipt = Some(Box::new(receipt));
                store.save(
                    entry,
                    generation,
                    &Checkpoint {
                        position: Some(position.clone()),
                        pending: None,
                    },
                )?;
                if backend.input().cleanup(&attempt_id).is_err() {
                    eprintln!(
                        "предупреждение: {entry}: публикация подтверждена, очистка staging отложена до следующего опроса"
                    );
                }
                return Ok(Outcome::Accepted(position));
            }
            Publication::Refused(refusal) => {
                if frozen.refusal.is_none() {
                    frozen.refusal = Some(refusal.clone());
                    save(&frozen)?;
                }
                let mut refusal = refusal;
                if let Refusal::Violations(pairs) = &refusal {
                    let found = backend.input().duplicates(req, pairs)?;
                    refusal = if found.is_empty() {
                        Refusal::Rejected(
                            "сервер отклонил поставку, совпадение с историей не доказано".into(),
                        )
                    } else {
                        Refusal::ConfirmedDuplicates(found)
                    };
                    frozen.refusal = Some(refusal.clone());
                    save(&frozen)?;
                }
                // Отклонённая дельта нужна для повторной диагностики после retry.
                let reason = match refusal {
                    Refusal::Conflict(why) => format!("409 conflict: {why}, требуется сверка"),
                    Refusal::Rejected(why) => {
                        format!("422 rejected: {why}, требуется решение оператора")
                    }
                    Refusal::Violations(_) => unreachable!(),
                    Refusal::ConfirmedDuplicates(pairs) => {
                        for p in &pairs {
                            if frozen.coverage.contains(&p.revision)? {
                                return Err(CheckedDuplicate(p.clone()).into());
                            }
                        }
                        return Err(GuaranteeViolation(
                            pairs
                                .into_iter()
                                .next()
                                .context("нет подтверждённых повторов")?,
                        )
                        .into());
                    }
                    Refusal::RepeatedInBatch(pair) => return Err(CheckedDuplicate(pair).into()),
                    Refusal::Duplicate(pair) => {
                        if frozen.coverage.contains(&pair.revision)? {
                            return Err(CheckedDuplicate(pair).into());
                        }
                        return Err(GuaranteeViolation(pair).into());
                    }
                };
                return Ok(Outcome::Rejected { attempt_id, reason });
            }
            Publication::Checking { operation_id } => {
                if operation_id.trim().is_empty()
                    || frozen
                        .operation_id
                        .as_ref()
                        .is_some_and(|id| id != &operation_id)
                {
                    bail!("ответ относится к другой операции");
                }
                if frozen.operation_id.is_none() {
                    frozen.operation_id = Some(operation_id.clone());
                    save(&frozen)?;
                }
                if poll == STATUS_POLLS {
                    return Ok(Outcome::Checking { attempt_id });
                }
                std::thread::sleep(STATUS_PAUSE);
                reply = publisher.poll(req, &operation_id)?;
            }
        }
    }
    unreachable!()
}

/// Независимые входы: поток на вход. Отказ одного не останавливает другие.
pub fn run_all(backend: &dyn Backend, jobs: &[Job]) -> Vec<(String, Result<JobReport>)> {
    run_jobs(jobs, |job| run(backend, job))
}

/// Обычная команда. Для Snowflake имитация не открывается.
pub fn run_configured(
    state: &std::path::Path,
    contracts: &Contracts,
    jobs: &[Job],
) -> Vec<(String, Result<JobReport>)> {
    run_configured_action(state, contracts, jobs, None)
}

pub fn run_configured_action(
    state: &std::path::Path,
    contracts: &Contracts,
    jobs: &[Job],
    action: Option<Recovery>,
) -> Vec<(String, Result<JobReport>)> {
    run_jobs(jobs, |job| {
        if action.is_some() && jobs.len() != 1 {
            bail!("восстановление требует один вход")
        }
        let execute = |backend: &dyn Backend| {
            run_inner(backend, job, None, action).with_context(|| format!("вход {}", job.entry))
        };
        if matches!(job.target, Target::Snowflake { .. }) {
            #[cfg(feature = "http")]
            return execute(&crate::snowflake::Runtime::from_env(state, job, contracts)?);
            #[cfg(not(feature = "http"))]
            bail!("для Snowflake требуется сборка с http");
        }
        execute(&crate::local::Local::open(state, contracts.clone())?)
    })
}
fn run_jobs(
    jobs: &[Job],
    poll: impl Fn(&Job) -> Result<JobReport> + Sync,
) -> Vec<(String, Result<JobReport>)> {
    let poll = &poll;
    std::thread::scope(|scope| {
        let handles: Vec<_> = jobs
            .iter()
            .map(|job| (job.entry.clone(), scope.spawn(move || poll(job))))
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
            mode: Mode::default(),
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
        let backend = Local::open(&state, contracts()).expect("локальный TypeQL");
        run(&backend, &job(&file, None)).expect("опрос без предела");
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
        let backend = Local::open(&state, contracts()).expect("локальный TypeQL");
        let rec = Recorder::default();
        run_with_destination(&backend, &job(&file, Some(limit)), &rec, "staging").expect("опрос");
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
