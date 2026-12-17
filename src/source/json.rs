//! Локальный поток JSON Lines: одна запись на строку.
//! Нужен для воспроизводимой проверки всего пути обработки без внешних систем.
//!
//! Полное чтение фиксирует файл на диске. Инкрементальный пример работает
//! по замороженному списку записей. Так граница H,
//! граница `rows(N)` и само чтение не могут разъехаться из-за правки файла.

use super::{Bounds, Flow, PageSink, Plan, RowsWindow, Source, observed_plan, revision_plan};
use crate::model::*;
use anyhow::{Context, Result, anyhow, bail};
use std::fs::File;
use std::io::{BufRead, BufReader, Seek};
use std::path::PathBuf;

pub struct JsonSource {
    path: PathBuf,
    mode: Mode,
    read: usize,
    /// Замороженный срез опроса. Заполняется один раз, до вычисления границ.
    spool: Option<File>,
    frozen: Option<Vec<(Record, Option<Revision>)>>,
    by: String,
    batch_revision: bool,
    revision: Option<i64>,
    cursor: CursorState,
}

impl JsonSource {
    pub fn new(path: PathBuf, job: &Job) -> Result<JsonSource> {
        job.input.validate(&job.source, &job.mode)?;
        Ok(JsonSource {
            path,
            mode: job.mode,
            read: job.batch.read.max(1),
            frozen: None,
            spool: None,
            by: job.input.by().to_owned(),
            batch_revision: job.input.batch_revision,
            revision: None,
            cursor: CursorState::default(),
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
            let rec = Record::from_cursor_bytes(line.as_bytes(), &self.by, self.revision)
                .with_context(|| format!("{}:{no}", self.path.display()))?;
            let cursor = if matches!(self.mode, Mode::Full) && self.batch_revision {
                None
            } else {
                Some(match self.by.as_str() {
                    "revision" => rec.revision.clone(),
                    "id" => Revision::parse(&rec.id.to_value())?,
                    field => Revision::parse(
                        rec.fields
                            .get(field)
                            .ok_or_else(|| anyhow!("нет поля курсора `{field}`"))?,
                    )?,
                })
            };
            rows.push((rec, cursor));
        }
        self.frozen = Some(rows);
        Ok(())
    }

    fn rows(&self) -> &[(Record, Option<Revision>)] {
        self.frozen.as_deref().unwrap_or(&[])
    }
}

/// B для `rows(N)` по замороженному срезу: курсор N-й строки с конца среди `курсор ≤ H`.
fn rows_bound(
    rows: &[(Record, Option<Revision>)],
    h: Option<&Revision>,
    n: u64,
) -> Result<Option<Revision>> {
    let mut revs: Vec<Revision> = Vec::new();
    for (_, cursor) in rows {
        let rec = cursor.as_ref().expect("cursor");
        if let Some(hh) = h
            && rec.cmp_checked(hh)? == std::cmp::Ordering::Greater
        {
            continue;
        }
        revs.push(rec.clone());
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

    fn window_scope(&self) -> WindowScope {
        if self.by == "revision" && !self.batch_revision && !matches!(self.mode, Mode::Full) {
            WindowScope::FromB
        } else {
            WindowScope::All
        }
    }

    fn plan(&mut self, prev: Option<&Position>) -> Result<Plan> {
        let mode = self.mode;
        self.frozen = None;
        self.revision = None;
        self.cursor = CursorState::default();
        if matches!(
            mode,
            Mode::Incremental {
                upper: Upper::Now,
                ..
            }
        ) {
            bail!("источник JSONL не имеет часов источника: upper = now неприменим");
        }
        let at = chrono::Utc::now();
        if self.batch_revision {
            self.revision = Some(next_batch_revision(prev)?);
        }
        let mut h = None;
        if matches!(mode, Mode::Full) {
            let mut file = File::open(&self.path)
                .with_context(|| format!("источник {}", self.path.display()))?;
            let mut spool = tempfile::tempfile()?;
            std::io::copy(&mut file, &mut spool)?;
            spool.rewind()?;
            if !self.batch_revision {
                for line in BufReader::new(&spool).lines() {
                    let line = line?;
                    if !line.trim().is_empty() {
                        let rec = Record::from_cursor_bytes(line.as_bytes(), &self.by, None)?;
                        h = Some(Revision::max_of(h, rec.revision)?);
                    }
                }
            }
            self.spool = Some(spool);
        } else {
            self.freeze()?;
        }
        for (_, cursor) in self.rows() {
            h = Some(Revision::max_of(
                h,
                cursor.as_ref().expect("cursor").clone(),
            )?);
        }
        if let Some(ref high) = h {
            let kind = high.scale().to_owned();
            if prev
                .and_then(|p| p.cursor.kind.as_ref())
                .is_some_and(|k| k != &kind)
            {
                bail!("несовместимая смена шкалы курсора");
            }
            self.cursor.kind = Some(kind);
        }
        if h.is_none() {
            self.cursor.kind = prev.and_then(|p| p.cursor.kind.clone());
        }
        let bound = match mode {
            Mode::Incremental {
                overlap: Overlap::Rows(n),
                ..
            } => rows_bound(self.rows(), h.as_ref(), n)?,
            _ => None,
        };
        if matches!(mode, Mode::Incremental { overlap: Overlap::Nanos(n), .. } if n > 0)
            && self.cursor.kind.as_deref() == Some("number")
        {
            let (plan, obs) = observed_plan(&mode, prev, h, at)?;
            self.cursor.observations = obs;
            Ok(plan)
        } else {
            revision_plan(&mode, prev, h, bound)
        }
    }

    fn cursor_state(&self) -> CursorState {
        self.cursor.clone()
    }

    fn read(&mut self, plan: &Plan, sink: &mut dyn PageSink) -> Result<Bounds> {
        if let Some(spool) = &mut self.spool {
            spool.rewind()?;
            let mut page = Vec::new();
            let mut complete = true;
            for line in BufReader::new(spool).lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                page.push(Record::from_cursor_bytes(
                    line.as_bytes(),
                    &self.by,
                    self.revision,
                )?);
                if page.len() == self.read && sink.page(std::mem::take(&mut page))? == Flow::Stop {
                    complete = false;
                    break;
                }
            }
            if !page.is_empty() {
                complete = sink.page(page)? == Flow::Continue
            }
            return Ok(Bounds {
                b: plan.fresh.clone(),
                h: plan.upper.clone(),
                offsets: Default::default(),
                complete,
            });
        }
        // Тот же срез, по которому вычислены границы.
        self.freeze()?;
        let read = self.read;
        // Порядок файла сохраняем как есть: V1 и V2 приходят вперемешку,
        // поздняя запись с меньшим id встречается в любом месте окна.
        let mut page: Vec<Record> = Vec::with_capacity(read);
        let mut complete = true;
        for (rec, cursor) in self.rows() {
            if let Some(cursor) = cursor
                && !plan.contains(cursor)?
            {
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

#[cfg(test)]
mod incremental_tests {
    use super::*;

    struct Collect(Vec<Record>);
    impl PageSink for Collect {
        fn page(&mut self, rows: Vec<Record>) -> Result<Flow> {
            self.0.extend(rows);
            Ok(Flow::Continue)
        }
    }

    #[test]
    fn batch_reads_by_payload_and_keeps_late_lower_id() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.jsonl");
        std::fs::write(
            &path,
            "{\"id\":10,\"seq\":100,\"value\":1}\n{\"id\":2,\"seq\":100,\"value\":2}\n",
        )
        .unwrap();
        let job = Job {
            entry: "test".into(),
            source: SourceSpec::Json { path: path.clone() },
            input: InputOptions {
                by: Some("seq".into()),
                batch_revision: true,
                keep_missing: false,
                max_missing_percent: None,
            },
            mode: Mode::Incremental {
                overlap: Overlap::Zero,
                upper: Upper::Max,
            },
            batch: Default::default(),
            versions: Default::default(),
            target: Default::default(),
        };
        let full_job = Job {
            mode: Mode::Full,
            input: InputOptions::default(),
            ..job.clone()
        };
        let full_source = JsonSource::new(path.clone(), &full_job).unwrap();
        assert_eq!(full_source.window_scope(), WindowScope::All);
        let prev = Position {
            b: Some(Revision::Int(100)),
            h: Some(Revision::Int(100)),
            batch_revision: Some(1),
            ..Default::default()
        };
        let mut source = JsonSource::new(path.clone(), &job).unwrap();
        let plan = source.plan(Some(&prev)).unwrap();
        let mut out = Collect(vec![]);
        source.read(&plan, &mut out).unwrap();
        assert_eq!(out.0.len(), 2);
        assert!(
            out.0
                .iter()
                .all(|r| r.revision == Revision::Int(2) && r.fields.contains_key("seq"))
        );
        assert_eq!(plan.fresh, Some(Revision::Int(100)));
        std::fs::write(&path, "{\"id\":3,\"seq\":101,\"value\":3}\n").unwrap();
        let next = Position {
            batch_revision: Some(2),
            b: plan.fresh,
            h: plan.upper,
            cursor: source.cursor_state(),
            ..Default::default()
        };
        let plan2 = source.plan(Some(&next)).unwrap();
        let mut out2 = Collect(vec![]);
        source.read(&plan2, &mut out2).unwrap();
        assert_eq!(out2.0.len(), 1);
        assert_eq!(out2.0[0].revision, Revision::Int(3));
        assert_eq!(plan2.upper, Some(Revision::Int(101)));
        for line in [
            r#"{"id":1,"seq":1,"seq":2}"#,
            r#"{"id":1,"value":1,"value":2,"seq":1,"seq":2}"#,
        ] {
            std::fs::write(&path, line).unwrap();
            assert!(source.plan(Some(&next)).is_err());
        }
        std::fs::write(&path, "").unwrap();
        source.plan(Some(&next)).unwrap();
        assert_eq!(source.cursor_state().kind.as_deref(), Some("number"));
    }
}
