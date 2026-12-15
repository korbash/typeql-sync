//! Локальный поток JSON Lines: одна запись на строку.
//! Нужен для воспроизводимой проверки всего пути обработки без внешних систем.
//!
//! Файл синтетический и маленький, поэтому срез замораживается один раз за опрос:
//! `plan` и `read` работают по одному и тому же списку записей. Так граница H,
//! граница `rows(N)` и само чтение не могут разъехаться из-за правки файла.

use super::{Bounds, Flow, PageSink, Plan, RowsWindow, Source, revision_plan};
use crate::model::*;
use anyhow::{Context, Result, anyhow, bail};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

pub struct JsonSource {
    path: PathBuf,
    mode: Mode,
    read: usize,
    /// Замороженный срез опроса. Заполняется один раз, до вычисления границ.
    frozen: Option<Vec<Record>>,
}

impl JsonSource {
    pub fn new(path: PathBuf, job: &Job) -> Result<JsonSource> {
        Ok(JsonSource {
            path,
            mode: job.mode,
            read: job.batch.read.max(1),
            frozen: None,
        })
    }

    /// Прочитать файл один раз и закрепить срез на весь опрос.
    fn freeze(&mut self) -> Result<()> {
        if self.frozen.is_some() {
            return Ok(());
        }
        let file =
            File::open(&self.path).with_context(|| format!("источник {}", self.path.display()))?;
        let mut rows = Vec::new();
        for (n, line) in BufReader::new(file).lines().enumerate() {
            let no = n + 1;
            let line = line.map_err(|e| anyhow!("чтение строки {no}: {e}"))?;
            if line.trim().is_empty() {
                continue;
            }
            rows.push(parse(&self.path, no, &line)?);
        }
        self.frozen = Some(rows);
        Ok(())
    }

    fn rows(&self) -> &[Record] {
        self.frozen.as_deref().unwrap_or(&[])
    }
}

fn parse(path: &Path, no: usize, line: &str) -> Result<Record> {
    // Общий разбор из байтов: повтор `id`/`revision` и мусор в хвосте строки
    // отклоняются сразу, повтор остальных полей всплывёт на новой паре.
    Record::from_bytes(line.as_bytes()).with_context(|| format!("{}:{no}", path.display()))
}

/// B для `rows(N)` по замороженному срезу: ревизия N-й строки с конца среди `revision ≤ H`.
fn rows_bound(rows: &[Record], h: Option<&Revision>, n: u64) -> Result<Option<Revision>> {
    let mut revs: Vec<Revision> = Vec::new();
    for rec in rows {
        if let Some(hh) = h
            && rec.revision.cmp_checked(hh)? == std::cmp::Ordering::Greater
        {
            continue;
        }
        revs.push(rec.revision.clone());
    }
    // Шкала уже сверена через cmp_checked выше: сортируем по ней же.
    let mut err = None;
    revs.sort_by(|a, b| match a.cmp_checked(b) {
        Ok(o) => o,
        Err(e) => {
            err = Some(e);
            std::cmp::Ordering::Equal
        }
    });
    if let Some(e) = err {
        return Err(e);
    }
    let mut win = RowsWindow::new(n);
    for r in revs {
        win.push(r);
    }
    Ok(win.bound(h))
}

impl Source for JsonSource {
    fn label(&self) -> String {
        format!("json {}", self.path.display())
    }

    fn plan(&mut self, prev: Option<&Position>) -> Result<Plan> {
        let mode = self.mode;
        if let Mode::Incremental {
            upper: Upper::Now, ..
        } = mode
        {
            bail!(
                "источник {}: upper = \"now\" неприменим к JSONL — у файла нет часов источника, \
                 используйте upper = \"max\"",
                self.path.display()
            );
        }
        self.freeze()?;
        let rows = self.rows();
        let mut h: Option<Revision> = None;
        for rec in rows {
            h = Some(Revision::max_of(h, rec.revision.clone())?);
        }
        let bound = match mode {
            Mode::Incremental {
                overlap: Overlap::Rows(n),
                ..
            } => rows_bound(rows, h.as_ref(), n)?,
            _ => None,
        };
        revision_plan(&mode, prev, h, bound)
    }

    fn read(&mut self, plan: &Plan, sink: &mut dyn PageSink) -> Result<Bounds> {
        // Тот же срез, по которому вычислены границы.
        self.freeze()?;
        let read = self.read;
        // Порядок файла сохраняем как есть: V1 и V2 приходят вперемешку,
        // поздняя запись с меньшим id встречается в любом месте окна.
        let mut page: Vec<Record> = Vec::with_capacity(read);
        let mut complete = true;
        for rec in self.rows() {
            if !plan.contains(&rec.revision)? {
                continue;
            }
            page.push(rec.clone());
            if page.len() >= read {
                let batch = std::mem::replace(&mut page, Vec::with_capacity(read));
                if sink.page(batch)? == Flow::Stop {
                    complete = false;
                    page.clear();
                    break;
                }
            }
        }
        if !page.is_empty() && complete {
            // Последняя неполная страница тоже уходит обработчику.
            if sink.page(page)? == Flow::Stop {
                complete = false;
            }
        }
        Ok(Bounds {
            b: plan.fresh.clone(),
            h: plan.upper.clone(),
            offsets: Default::default(),
            complete,
        })
    }
}
