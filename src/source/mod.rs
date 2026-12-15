//! Интерфейс коннекторов. Коннектор фиксирует границы опроса и передаёт
//! страницы обработчику. Нагрузку всей таблицы в памяти он не держит.

use crate::model::*;
use anyhow::{Result, bail};
use std::collections::{BTreeMap, VecDeque};

#[cfg(feature = "http")]
pub mod connector;
pub mod json;
#[cfg(feature = "kafka")]
pub mod kafka;
#[cfg(feature = "mongo")]
pub mod mongo;
#[cfg(feature = "pg")]
pub mod postgres;

/// Зафиксированные границы одного опроса.
#[derive(Clone, Debug, Default)]
pub struct Plan {
    pub kind: BatchKind,
    /// L — нижняя граница чтения включительно. `None` — открыта до начала данных.
    pub lower: Option<Revision>,
    /// B — начало свежей части, предлагаемая следующая L.
    pub fresh: Option<Revision>,
    /// H — верхняя граница включительно.
    pub upper: Option<Revision>,
    /// Kafka: партиция -> [от включительно, до исключительно).
    pub offsets: BTreeMap<i32, (i64, i64)>,
}

impl Plan {
    /// Попадает ли ревизия в окно `L ≤ revision ≤ H`.
    pub fn contains(&self, rev: &Revision) -> Result<bool> {
        if let Some(l) = &self.lower
            && l.cmp_checked(rev)? == std::cmp::Ordering::Greater
        {
            return Ok(false);
        }
        if let Some(h) = &self.upper
            && rev.cmp_checked(h)? == std::cmp::Ordering::Greater
        {
            return Ok(false);
        }
        Ok(true)
    }
}

/// Фактические границы по итогам чтения. Передаются в предлагаемую позицию.
#[derive(Clone, Debug, Default)]
pub struct Bounds {
    pub b: Option<Revision>,
    pub h: Option<Revision>,
    /// Kafka: следующее смещение по партициям.
    pub offsets: BTreeMap<i32, i64>,
    /// Коннектор прочитал окно полностью.
    pub complete: bool,
}

/// Ответ обработчика страницы.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Stop,
}

/// Обработчик страниц. Реализуется движком.
pub trait PageSink {
    fn page(&mut self, rows: Vec<Record>) -> Result<Flow>;

    /// Известна ли пара `(id, revision)` движку уже сейчас. Позволяет коннектору
    /// не разбирать нагрузку повтора: у принятой пары она может быть непригодной
    /// (новый тип колонки, `NaN`, неоднозначное имя) и не должна останавливать вход.
    /// Повтор всё равно передаётся страницей — движок считает его в `repeated`.
    fn known(&self, _pair: &Pair) -> bool {
        false
    }
}

/// Коннектор одного входа. Синхронный, работает в своём потоке.
pub trait Source: Send {
    /// Человекочитаемое имя для диагностики.
    fn label(&self) -> String;

    /// Какая часть принятой истории нужна для сверки пар.
    fn window_scope(&self) -> WindowScope {
        WindowScope::FromB
    }

    /// Зафиксировать H и вычислить B по принятой позиции. Срез фиксируется один раз.
    fn plan(&mut self, prev: Option<&Position>) -> Result<Plan>;

    /// Прочитать окно страницами по `batch.read` строк, передавая их обработчику.
    fn read(&mut self, plan: &Plan, sink: &mut dyn PageSink) -> Result<Bounds>;
}

/// Общее вычисление границ для источников с курсором `revision`.
///
/// * `h` — зафиксированный `MAX(revision)` по тому же запросу (или время источника).
/// * `rows_bound` — ревизия N-й строки с конца для `sync.rows(N)`; `None` оставляет
///   нижнюю границу свежей части открытой (строк меньше N).
pub fn revision_plan(
    mode: &Mode,
    prev: Option<&Position>,
    h: Option<Revision>,
    rows_bound: Option<Revision>,
) -> Result<Plan> {
    let snapshot = prev.map(|p| !p.snapshot_done).unwrap_or(true);
    let kind = if snapshot {
        BatchKind::Snapshot
    } else {
        BatchKind::Delta
    };
    // Полное чтение и начальный снимок читают всё; дельта — от принятой B.
    let lower = match (snapshot, mode) {
        (true, _) | (_, Mode::Full) => None,
        _ => prev.and_then(|p| p.b.clone()),
    };
    let prev_b = prev.and_then(|p| p.b.as_ref());
    let prev_h = prev.and_then(|p| p.h.as_ref());
    // Несовместимая смена шкалы требует диагностики: заново с другой шкалой нельзя.
    if let Some(hh) = &h {
        for (name, prev_rev) in [("B", prev_b), ("H", prev_h)] {
            let Some(r) = prev_rev else { continue };
            if r.scale() != hh.scale() {
                bail!(
                    "несовместимая смена шкалы revision: прошлая {name} = {r} ({}), текущая H = {hh} ({})",
                    r.scale(),
                    hh.scale()
                );
            }
        }
    }
    // Откат максимума проверяем только для инкремента. Пустой источник (H = None)
    // и полное чтение сами по себе допускают уход текущего максимума.
    if let (Mode::Incremental { .. }, Some(hh)) = (mode, &h) {
        for (name, prev_rev) in [("H", prev_h), ("нижняя граница", prev_b)] {
            let Some(r) = prev_rev else { continue };
            if r.cmp_checked(hh)? == std::cmp::Ordering::Greater {
                bail!("откат максимума revision: принятая {name} {r} выше текущей H {hh}");
            }
        }
    }
    let fresh = match mode {
        Mode::Full => h.clone(),
        Mode::Incremental { overlap, .. } => match overlap {
            Overlap::Rows(_) => rows_bound,
            o => match &h {
                Some(hh) => Some(hh.minus(o)?),
                None => None,
            },
        },
    };
    Ok(Plan {
        kind,
        lower,
        fresh,
        upper: h,
        offsets: BTreeMap::new(),
    })
}

/// Кольцо последних N ревизий для `sync.rows(N)`.
/// Держит только ревизии, не нагрузку.
pub struct RowsWindow {
    cap: usize,
    buf: VecDeque<Revision>,
}

impl RowsWindow {
    pub fn new(n: u64) -> RowsWindow {
        RowsWindow {
            cap: n as usize,
            buf: VecDeque::new(),
        }
    }
    /// Ревизии подаются в возрастающем порядке среди строк с `revision ≤ H`.
    pub fn push(&mut self, rev: Revision) {
        if self.cap == 0 {
            return;
        }
        if self.buf.len() == self.cap {
            self.buf.pop_front();
        }
        self.buf.push_back(rev);
    }
    /// B для `rows(N)`. При N = 0 — сам H. При строках меньше N — `None` (граница открыта).
    pub fn bound(&self, h: Option<&Revision>) -> Option<Revision> {
        if self.cap == 0 {
            return h.cloned();
        }
        if self.buf.len() < self.cap {
            return None;
        }
        self.buf.front().cloned()
    }
}

/// Открыть коннектор по описанию источника.
pub fn open(job: &Job) -> Result<Box<dyn Source>> {
    match &job.source {
        SourceSpec::Json { path } => Ok(Box::new(json::JsonSource::new(path.clone(), job)?)),
        #[cfg(feature = "pg")]
        SourceSpec::PgTable { .. } | SourceSpec::PgQuery { .. } => postgres::open(job),
        #[cfg(not(feature = "pg"))]
        SourceSpec::PgTable { .. } | SourceSpec::PgQuery { .. } => {
            bail!("сборка без PostgreSQL: пересоберите с `--features pg`")
        }
        #[cfg(feature = "kafka")]
        SourceSpec::Kafka { .. } => kafka::open(job),
        #[cfg(not(feature = "kafka"))]
        SourceSpec::Kafka { .. } => bail!("сборка без Kafka: пересоберите с `--features kafka`"),
        #[cfg(feature = "mongo")]
        SourceSpec::Mongo { .. } => mongo::open(job),
        #[cfg(not(feature = "mongo"))]
        SourceSpec::Mongo { .. } => bail!("сборка без MongoDB: пересоберите с `--features mongo`"),
        #[cfg(feature = "http")]
        SourceSpec::Connector { .. } => connector::open(job),
        #[cfg(not(feature = "http"))]
        SourceSpec::Connector { .. } => {
            bail!("сборка без HTTP-коннектора: пересоберите с `--features http`")
        }
    }
}
