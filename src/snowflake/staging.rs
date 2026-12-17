use super::sql::Scope;
use super::*;
use crate::destination::SF_MAX_BODY;

pub(super) struct Snapshot<'a> {
    store: &'a SnowflakeInputStore,
    attempt: String,
    batch: String,
    prefix: String,
    full: bool,
    synthetic: bool,
    keep: bool,
    missing_limit: u8,
    window: Option<(Option<Revision>, Revision)>,
    write: usize,
    limit: usize,
    seq: u64,
    phase: &'static str,
    classified_rows: u64,
    pending: Vec<Value>,
    bytes: usize,
}

pub(super) fn revision(r: &Revision) -> String {
    match r {
        Revision::Int(i) => i.to_string(),
        Revision::Time(t) => t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
    }
}

impl<'a> Snapshot<'a> {
    pub fn new(
        store: &'a SnowflakeInputStore,
        job: &Job,
        p: &Prepared,
        query: HistoryQuery<'_>,
    ) -> Result<Self> {
        let window = match query {
            HistoryQuery::Between { lower, upper } => Some((lower.cloned(), upper.clone())),
            _ => None,
        };
        let prefix = (p.batch_id.parse::<u64>()? - 1).to_string();
        Ok(Self {
            store,
            attempt: p.attempt_id.clone(),
            batch: p.batch_id.clone(),
            prefix,
            full: matches!(job.mode, Mode::Full),
            synthetic: job.input.batch_revision,
            keep: job.input.keep_missing,
            missing_limit: job.input.missing_limit(),
            window,
            write: job.batch.write.clamp(1, 1000),
            limit: job.batch.bytes.unwrap_or(SF_MAX_BODY).min(SF_MAX_BODY / 2),
            seq: 0,
            phase: if job.input.batch_revision { "S" } else { "C" },
            classified_rows: 0,
            pending: vec![],
            bytes: 0,
        })
    }
    fn args(&self) -> [&str; 4] {
        [
            &self.store.entry,
            &self.prefix,
            &self.store.entry,
            &self.attempt,
        ]
    }

    fn push(&mut self, item: Value) -> Result<()> {
        let cost = serde_json::to_string(&item.to_string())?.len();
        if !self.pending.is_empty() && self.bytes + cost > self.limit {
            self.flush()?
        }
        self.pending.push(item);
        self.bytes += cost;
        if self.pending.len() >= self.write || self.bytes >= self.limit {
            self.flush()?
        }
        Ok(())
    }

    fn verify_count(&self, phase: &str, read: u64) -> Result<()> {
        let raw = self.store.staged(phase);
        let counts=self.store.sql(&format!("SELECT COUNT(*),COUNT(DISTINCT seq),COALESCE(MIN(seq),0),COALESCE(MAX(seq),0) FROM ({raw}) a"),&self.args()[2..])?;
        ensure!(
            number(&counts, 0)? == read
                && number(&counts, 1)? == read
                && number(&counts, 2)? == u64::from(read > 0)
                && number(&counts, 3)? == read,
            "неполная запись staging {phase}"
        );
        Ok(())
    }

    fn scope(&self) -> Scope {
        if self.full {
            Scope::Prefix
        } else {
            Scope::ReadKeys
        }
    }
    fn scoped_args(&self) -> Vec<&str> {
        let mut args = self.args().to_vec();
        if !self.full {
            args.extend_from_slice(&self.args()[2..])
        }
        args
    }
    fn latest(&self) -> Result<()> {
        // Для инкремента ограничиваем историю ключами S до оконного расчёта.
        number(
            &self.store.sql(
                &self.store.materialize_latest(self.scope())?,
                &self.scoped_args(),
            )?,
            0,
        )?;
        Ok(())
    }

    fn classify(&self, read: u64) -> Result<()> {
        let s = self.store;
        self.verify_count("C", read)?;
        let mut bind: Vec<String> = vec![s.entry.clone()];
        let history = if self.full {
            self.latest()?;
            bind.push(self.attempt.clone());
            format!("hist AS ({})", s.staged("L"))
        } else {
            bind.push(self.prefix.clone());
            s.history_sql(false)?
        };
        bind.extend([s.entry.clone(), self.attempt.clone()]);
        let query = match &self.window {
            Some((lo, hi)) => HistoryQuery::Between {
                lower: lo.as_ref(),
                upper: hi,
            },
            None => HistoryQuery::AllPairs,
        };
        let filter = s.filter_window(query, &mut bind);
        let marked = marked_candidates(&s.staged("C"), self.full, &filter);
        let sql=format!("INSERT INTO {} (entry,generation,attempt_id,phase,seq,k,r,v,sv,p)
            WITH {history}, {marked}
            SELECT ?,{},?,'A',seq,k,TO_VARCHAR(r),seen,NULL,CASE WHEN seen=0 THEN p END FROM marked",
            s.table,s.contract.generation);
        bind.extend([s.entry.clone(), self.attempt.clone()]);
        let args = bind.iter().map(String::as_str).collect::<Vec<_>>();
        ensure!(
            number(&s.sql(&sql, &args)?, 0)? == read,
            "неполная сверка кандидатов staging"
        );
        Ok(())
    }

    fn prepare(&self, read: usize, r: Option<i64>) -> Result<u64> {
        let s = self.store;
        let args = self.args();
        ensure!(
            s.prefix()?.to_string() == self.prefix,
            "опубликованный префикс изменился"
        );
        let raw = s.staged("S");
        self.verify_count("S", read as u64)?;
        let (ctes, mut delta) = if self.full || self.synthetic {
            let ctes = format!("WITH {}", s.snapshot()?);
            let checks = s.sql(
                &format!("{ctes} SELECT ({CONFLICT}),({LATE}),(SELECT COUNT(*) FROM missing),(SELECT COUNT(*) FROM snap),({LIVE_COUNT})"),
                &[args[2], args[3], args[2], args[3]],
            )?;
            ensure!(
                number(&checks, 0)? == 0,
                "разные состояния одного ID в одном срезе"
            );
            ensure!(
                number(&checks, 3)? == read as u64,
                "число сравниваемых строк не совпадает со staging S, проверьте версии и раскладки"
            );
            let missing = number(&checks, 2)?;
            if self.synthetic && self.full {
                check_missing(missing, number(&checks, 4)?, self.missing_limit)?;
            }
            if self.synthetic {
                let mut sql = CHANGED.to_owned();
                if self.full && missing > 0 {
                    let sv = s
                        .current(0)
                        .context("нет ветви Deleted для исчезнувших ключей")?
                        .schema_version;
                    let r = r.context("не закреплена ревизия batch")?;
                    sql.push_str(&format!(
                        " UNION ALL SELECT NULL,k,{r},0,{sv},NULL FROM missing"
                    ));
                }
                (ctes, sql)
            } else {
                ensure!(
                    number(&checks, 1)? == 0,
                    "поздняя ревизия в полном срезе, используйте incremental"
                );
                ensure!(
                    self.keep || missing == 0,
                    "исчез живой ключ, используйте revision = \"batch\" или missing = \"keep\""
                );
                (ctes, NEW.to_owned())
            }
        } else {
            // A уже содержит признак известной пары и повтора внутри страницы или между ними.
            (
                format!("WITH snap AS ({raw})"),
                "SELECT * FROM snap WHERE v IS NOT NULL".into(),
            )
        };
        let snapshot = self.full || self.synthetic;
        let staged = [args[2], args[3], args[2], args[3]];
        let params = if snapshot { &staged[..] } else { &args[2..] };
        let expected = number(
            &s.sql(
                &format!("{ctes} SELECT COUNT(*) FROM ({delta}) changeset"),
                params,
            )?,
            0,
        )?;
        delta=format!("INSERT INTO {} (entry,generation,attempt_id,phase,seq,k,r,v,sv,p) {ctes}, changeset AS ({delta})
        SELECT ?,{},?,'D',ROW_NUMBER() OVER(ORDER BY k,r),k,TO_VARCHAR(r),v,sv,p FROM changeset",s.table,s.contract.generation);
        let mut bind = params.to_vec();
        bind.extend_from_slice(&args[2..]);
        ensure!(
            number(&s.sql(&delta, &bind)?, 0)? == expected,
            "неполная материализация дельты"
        );
        let d = s.staged("D");
        let data = if snapshot {
            let integrity = if self.full {
                ""
            } else {
                ",(SELECT COUNT(*)-COUNT(DISTINCT k,r) FROM hist)"
            };
            let check = format!(
                "WITH {},delta AS ({d}) SELECT COUNT(*),({DUP}),({REPEAT}){integrity} FROM delta",
                s.history_in(false, self.scope())?
            );
            let data = s.sql(&check, &self.scoped_args())?;
            if !self.full {
                ensure!(
                    number(&data, 3)? == 0,
                    "в истории прочитанных ключей повтор пары или NULL"
                );
            }
            data
        } else {
            s.sql(
                &format!("WITH delta AS ({d}) SELECT COUNT(*),({DUP}),0 FROM delta"),
                params,
            )?
        };
        ensure!(
            number(&data, 0)? == expected && number(&data, 1)? == 0 && number(&data, 2)? == 0,
            "расхождение числа строк или повтор пары в дельте"
        );
        Ok(expected)
    }
}

impl Stage for Snapshot<'_> {
    fn known(&self, _: &Pair) -> Result<bool> {
        Ok(false)
    }
    fn defer(&mut self, rows: &[Record]) -> Result<bool> {
        if self.synthetic {
            return Ok(false);
        }
        for rec in rows {
            ensure!(
                matches!(rec.id, Id::Text(_)) == self.store.text_id
                    && matches!(rec.revision, Revision::Time(_)) == self.store.time,
                "id или revision не соответствует профилю Snowflake"
            );
            self.seq += 1;
            self.push(json!([
                self.seq,
                rec.id.to_value().to_string(),
                revision(&rec.revision),
                null,
                null,
                serde_json::to_string(rec)?
            ]))?;
        }
        self.flush()?;
        Ok(true)
    }

    fn classified(&mut self, read: u64) -> Result<Option<Vec<(Record, bool)>>> {
        if self.synthetic {
            return Ok(None);
        }
        if self.phase == "C" {
            self.classify(read)?;
            self.phase = "S";
            self.seq = 0;
        }
        if self.classified_rows == read {
            return Ok(None);
        }
        let sql = format!(
            "SELECT seq,k,r,v,p FROM ({}) a WHERE seq>{} ORDER BY seq LIMIT {}",
            self.store.staged("A"),
            self.classified_rows,
            self.write
        );
        let page = self.store.sql(&sql, &self.args()[2..])?;
        ensure!(!page.is_empty(), "кандидаты staging не дочитаны");
        let mut result = Vec::with_capacity(page.len());
        for row in page {
            let cell = |i: usize| {
                row.get(i)
                    .and_then(Option::as_deref)
                    .context("нет колонки кандидата")
            };
            self.classified_rows += 1;
            let known = match cell(3)? {
                "1" => true,
                "0" => false,
                _ => bail!("нет результата сверки пары"),
            };
            let id: Id = serde_json::from_str(cell(1)?)?;
            let rec: Record = if known {
                // У известной пары после сверки больше не запрашиваем нагрузку.
                let rev = if self.store.time {
                    json!(cell(2)?)
                } else {
                    json!(cell(2)?.parse::<i64>()?)
                };
                Record::from_json(json!({"id":id,"revision":rev}))?
            } else {
                serde_json::from_str(cell(4)?)?
            };
            ensure!(
                cell(0)?.parse::<u64>()? == self.classified_rows
                    && self.classified_rows <= read
                    && id == rec.id
                    && cell(2)? == revision(&rec.revision),
                "неверная строка кандидата"
            );
            result.push((rec, known));
        }
        Ok(Some(result))
    }

    fn append(&mut self, schema: Option<&BranchSchema>, row: PhysicalRow) -> Result<()> {
        ensure!(
            matches!(row.id, Id::Text(_)) == self.store.text_id
                && matches!(row.revision, Revision::Time(_)) == self.store.time,
            "id или revision не соответствует профилю Snowflake"
        );
        let p = if let Some(f) = schema {
            let cells = physical::projection(f, &row)?
                .into_iter()
                .skip(3)
                .map(|(_, x)| x)
                .collect::<Vec<_>>();
            Some(json!({"row":serde_json::to_string(&row)?,"cells":cells}).to_string())
        } else {
            None
        };
        self.seq += 1;
        let item = json!([
            self.seq,
            row.id.to_value().to_string(),
            revision(&row.revision),
            schema.map(|f| f.version),
            schema.map(|f| f.schema_version),
            p
        ]);
        self.push(item)
    }
    fn flush(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let s = self.store;
        let sql=format!("INSERT INTO {} (entry,generation,attempt_id,phase,seq,k,r,v,sv,p)
            SELECT ?,{},?,'{}',f.value[0]::NUMBER,TO_JSON(PARSE_JSON(f.value[1]::VARCHAR)),f.value[2]::VARCHAR,
            STRIP_NULL_VALUE(f.value[3])::NUMBER,STRIP_NULL_VALUE(f.value[4])::NUMBER,STRIP_NULL_VALUE(f.value[5])::VARCHAR
            FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(?))) f",s.table,s.contract.generation,self.phase);
        let data = s.sql(
            &sql,
            &[
                &s.entry,
                &self.attempt,
                &serde_json::to_string(&self.pending)?,
            ],
        )?;
        ensure!(
            number(&data, 0)? == self.pending.len() as u64,
            "не все строки блока подтверждены в staging"
        );
        self.pending.clear();
        self.bytes = 0;
        Ok(())
    }
    fn finish(&mut self, read: usize, emit: &mut Emit<'_>) -> Result<()> {
        self.flush()?;
        let s = self.store;
        if self.synthetic {
            self.latest()?;
        }
        // В инкременте L не содержит всех ID. R уже закреплена движком
        // в каждой строке S. Отдельная R нужна только для отсутствующих ID.
        let r = if self.synthetic && self.full {
            let sql = format!("SELECT COALESCE(MAX(r),0)+1 FROM ({}) l", s.staged("L"));
            Some(i64::try_from(number(&s.sql(&sql, &self.args()[2..])?, 0)?)?)
        } else {
            None
        };
        let count = self.prepare(read, r)?;
        // Для локального content_hash читаем только готовую дельту страницами.
        // Перенос в таблицы входа выполняется серверным INSERT SELECT.
        let d = s.staged("D");
        let args = self.args();
        let mut offset = 0;
        while offset < count {
            let sql = format!(
                "SELECT seq,k,r,v,sv,GET(PARSE_JSON(p),'row')::VARCHAR FROM ({d}) a WHERE seq>{offset} ORDER BY seq LIMIT {}",
                self.write
            );
            let page = s.sql(&sql, &args[2..])?;
            ensure!(!page.is_empty(), "дельта не дочитана");
            for row in page {
                let cell = |i: usize| {
                    row.get(i)
                        .and_then(Option::as_deref)
                        .context("нет колонки дельты")
                };
                offset += 1;
                ensure!(
                    cell(0)?.parse::<u64>()? == offset && offset <= count && row.len() == 6,
                    "неполная страница дельты"
                );
                let v = cell(3)?.parse()?;
                let sv = cell(4)?.parse()?;
                let id: Id = serde_json::from_str(cell(1)?)?;
                let absent = row[5].is_none();
                let physical: PhysicalRow = if let Some(p) = &row[5] {
                    serde_json::from_str(p)?
                } else {
                    ensure!(v == 0 && self.full && self.synthetic, "нет строки дельты");
                    PhysicalRow {
                        batch_id: self.batch.clone(),
                        id: id.clone(),
                        revision: Revision::Int(cell(2)?.parse()?),
                        values: vec![],
                    }
                };
                ensure!(
                    physical.id == id
                        && revision(&physical.revision) == cell(2)?
                        && physical.batch_id == self.batch
                        && r.is_none_or(|n| physical.revision == Revision::Int(n))
                        && s.current(v)?.schema_version == sv,
                    "изменились данные дельты"
                );
                physical::check_row(s.current(v)?, &physical)?;
                emit(v, sv, physical, absent)?;
            }
        }
        Ok(())
    }
}
