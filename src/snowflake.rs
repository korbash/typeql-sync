//! Входные таблицы Snowflake, открытый реестр и собственная staging-зона.
//! Один экземпляр на один вход. Состояние между SQL-запросами не зависит от сессии.
mod sql;
mod staging;

use crate::{
    destination::{Snowflake, check_table},
    local::FileCheckpointStore,
    model::*,
    physical,
    publish::HttpPublisher,
    stage::*,
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
};

type Data = Vec<Vec<Option<String>>>;

fn number(data: &Data, col: usize) -> Result<u64> {
    ensure!(data.len() == 1, "Snowflake: ожидалась одна строка");
    Ok(data[0]
        .get(col)
        .and_then(Option::as_ref)
        .context("Snowflake: отсутствует счётчик")?
        .parse()?)
}

pub struct Runtime {
    store: SnowflakeInputStore,
    checkpoints: FileCheckpointStore,
    publisher: HttpPublisher,
}
impl Runtime {
    pub fn from_env(state: &Path, job: &Job, contracts: &Contracts) -> Result<Self> {
        let Target::Snowflake { conn, table } = &job.target else {
            bail!("нужно назначение Snowflake")
        };
        let key = conn_env_name(conn);
        let setting = |suffix: &str| {
            std::env::var(format!("{key}_{suffix}"))
                .with_context(|| format!("нужна переменная {key}_{suffix}"))
        };
        let registry = setting("BATCHES")?;
        let text_id = match setting("ID_TYPE")?.as_str() {
            "int" => false,
            "text" => true,
            _ => bail!("нужен ID_TYPE int или text"),
        };
        let time = match setting("REVISION_TYPE")?.as_str() {
            "int" => false,
            "time" => true,
            _ => bail!("нужен REVISION_TYPE int или time"),
        };
        ensure!(
            !time || !job.input.batch_revision,
            "для batch требуется целая ревизия"
        );
        let store = SnowflakeInputStore {
            client: Snowflake::from_env(conn, table)?,
            entry: job.entry.clone(),
            table: table.clone(),
            registry,
            schemas: setting("SCHEMAS")?,
            contract: contracts.entry(&job.entry)?.clone(),
            current: BTreeMap::new(),
            text_id,
            time,
        }
        .validate()?;
        Ok(Self {
            store,
            publisher: HttpPublisher::from_env()?,
            checkpoints: FileCheckpointStore::new(state),
        })
    }
}
impl Backend for Runtime {
    fn input(&self) -> &dyn InputStore {
        &self.store
    }
    fn publisher(&self) -> &dyn Publisher {
        &self.publisher
    }
    fn checkpoints(&self) -> &dyn CheckpointStore {
        &self.checkpoints
    }
}

pub struct SnowflakeInputStore {
    client: Snowflake,
    entry: String,
    table: String,
    registry: String,
    schemas: String,
    contract: EntryContract,
    current: BTreeMap<i64, BranchSchema>,
    text_id: bool,
    time: bool,
}

impl SnowflakeInputStore {
    fn validate(mut self) -> Result<Self> {
        let mut names = HashSet::new();
        let mut versions = HashSet::new();
        for table in [&self.registry, &self.schemas, &self.table]
            .into_iter()
            .chain(self.contract.branches.iter().map(|b| &b.table))
        {
            check_table(table, 3)?;
            ensure!(
                names.insert(table.to_ascii_uppercase()),
                "Snowflake: таблицы реестра, staging и раскладок должны различаться"
            );
        }
        for f in &self.contract.branches {
            ensure!(
                versions.insert((f.version, f.schema_version))
                    && f.version >= 0
                    && f.schema_version > 0,
                "неверный или повторный формат"
            );
            ensure!(
                !f.is_deleted() || f.fields.is_empty(),
                "Deleted должен быть без нагрузки"
            );
            if self
                .current
                .get(&f.version)
                .is_none_or(|a| a.schema_version < f.schema_version)
            {
                self.current.insert(f.version, f.clone());
            }
        }
        ensure!(!self.current.is_empty(), "не объявлены раскладки Snowflake");
        self.history_sql(true)?;
        Ok(self)
    }
    fn current(&self, v: i64) -> Result<&BranchSchema> {
        self.current
            .get(&v)
            .context("не объявлена раскладка ветви Snowflake")
    }
    fn sql(&self, sql: &str, args: &[&str]) -> Result<Data> {
        self.client.sql(sql, args)
    }
    fn layouts(&self) -> Result<()> {
        let rows = self.sql(
            &format!(
                "SELECT version,schema_version,input_table,layout FROM {} WHERE source=?",
                self.schemas
            ),
            &[&self.entry],
        )?;
        let mut expected = self
            .contract
            .branches
            .iter()
            .map(|f| (f.version, f.schema_version, f.table.to_ascii_uppercase()))
            .collect::<HashSet<_>>();
        for row in rows {
            let get = |i: usize| {
                row.get(i)
                    .and_then(Option::as_ref)
                    .context("неполная строка SCHEMAS")
            };
            let version = get(0)?.parse()?;
            let schema = get(1)?.parse()?;
            let table = get(2)?.to_ascii_uppercase();
            let f = self
                .contract
                .branches
                .iter()
                .find(|f| f.version == version && f.schema_version == schema)
                .context("неизвестная раскладка SCHEMAS")?;
            ensure!(
                table == f.table.to_ascii_uppercase() && expected.remove(&(version, schema, table)),
                "неизвестная или повторная раскладка SCHEMAS"
            );
            self.check_layout(f, get(3)?)?;
        }
        ensure!(
            expected.is_empty(),
            "SCHEMAS не подтверждает все раскладки входа"
        );
        Ok(())
    }
    fn check_layout(&self, f: &BranchSchema, layout: &str) -> Result<()> {
        #[derive(serde::Deserialize)]
        struct Column {
            r#type: String,
            nullable: bool,
        }
        let mut cols: BTreeMap<String, Column> =
            serde_json::from_str(layout).context("неверный SCHEMAS.LAYOUT")?;
        let mut check = |name: &str, ty: &str, nullable: bool| -> Result<()> {
            let col = cols
                .remove(name)
                .with_context(|| format!("SCHEMAS.LAYOUT: нет колонки {}.{name}", f.table))?;
            ensure!(
                col.r#type.to_ascii_uppercase().replace(' ', "") == ty && col.nullable == nullable,
                "SCHEMAS.LAYOUT: для {}.{name} ожидается {ty}, nullable={nullable}",
                f.table
            );
            Ok(())
        };
        check("_batch_id", "NUMBER(38,0)", false)?;
        check(
            "id",
            if self.text_id {
                "VARCHAR"
            } else {
                "NUMBER(38,0)"
            },
            false,
        )?;
        check(
            "revision",
            if self.time {
                "TIMESTAMP_TZ(9)"
            } else {
                "NUMBER(38,0)"
            },
            false,
        )?;
        for field in &f.fields {
            let ty = physical::field_sql(field.ty, physical::Profile::Snowflake)?;
            check(&field.name, ty, field.nullable)?;
        }
        ensure!(
            cols.is_empty(),
            "SCHEMAS.LAYOUT: не описаны все колонки {}",
            f.table
        );
        Ok(())
    }
    fn filter_window(&self, query: HistoryQuery<'_>, args: &mut Vec<String>) -> String {
        if let HistoryQuery::Between { lower, upper } = query {
            args.push(staging::revision(upper));
            if let Some(lo) = lower {
                args.push(staging::revision(lo))
            }
        }
        revision_filter(query, &self.rev("?"))
    }
    fn prefix(&self) -> Result<u64> {
        let sql = format!(
            "SELECT COUNT(DISTINCT batch_id),COUNT(*)-COUNT(batch_id),
                   COALESCE(MIN(batch_id),0),COALESCE(MAX(batch_id),0)
                 FROM {} WHERE source=?",
            self.registry
        );
        let data = self.sql(&sql, &[&self.entry])?;
        let n = number(&data, 0)?;
        ensure!(
            number(&data, 1)? == 0
                && n == number(&data, 3)?
                && number(&data, 2)? == u64::from(n != 0),
            "Snowflake: нарушена непрерывность BATCHES"
        );
        Ok(n)
    }
    // Только хвост вне префикса. Проверку незакрытой пустой публикации
    // выполняем до любой уборки. Явный discard сверяет входные таблицы сам.
    fn idle(&self, n: u64, discard: Option<&str>) -> Result<()> {
        let union = self
            .contract
            .branches
            .iter()
            .map(|f| format!(r#"SELECT 1 AS hit FROM {} WHERE "_batch_id">{n}"#, f.table))
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        let mut args = vec![self.entry.as_str()];
        let except = if let Some(id) = discard {
            args.push(id);
            " AND attempt_id<>?"
        } else {
            ""
        };
        let sql = format!(
            "WITH own AS (SELECT phase,seq,attempt_id FROM {} WHERE entry=? AND generation={})
            SELECT (SELECT COUNT(*) FROM (SELECT hit FROM ({union}) d LIMIT 1) drafts),
                   (SELECT COUNT(*) FROM own WHERE phase='E' AND seq>{n}{except}),
                   (SELECT COUNT(*) FROM (SELECT 1 FROM own LIMIT 1) stale)",
            self.table, self.contract.generation
        );
        let counts = self.sql(&sql, &args)?;
        ensure!(
            number(&counts, 0)? == 0,
            "Snowflake: есть строки черновика за опубликованным префиксом {n}, исход попытки не доказан"
        );
        ensure!(
            number(&counts, 1)? == 0,
            "Snowflake: не подтверждён исход пустой дельты после номера {n}, проверьте операцию у владельца"
        );
        if discard.is_none() && number(&counts, 2)? > 0 {
            self.clean(None)?;
        }
        Ok(())
    }
    fn clean(&self, id: Option<&str>) -> Result<()> {
        let mut sql = format!(
            "DELETE FROM {} WHERE entry=? AND generation={}",
            self.table, self.contract.generation
        );
        let mut args = vec![self.entry.as_str()];
        if let Some(id) = id {
            sql.push_str(" AND attempt_id=?");
            args.push(id)
        }
        number(&self.sql(&sql, &args)?, 0)?;
        Ok(())
    }
}

impl InputStore for SnowflakeInputStore {
    fn remote(&self) -> bool {
        true
    }
    fn generation(&self, entry: &str) -> Result<u64> {
        ensure!(entry == self.entry, "чужой вход Snowflake");
        Ok(self.contract.generation)
    }
    fn publication_generation(&self, entry: &str) -> Result<String> {
        self.generation(entry)?;
        ensure!(
            self.contract.first_generation == Some(true),
            "для Snowflake требуется подтверждение first_generation=true только для первой истории семьи. Для следующего поколения нужен перенос прежних пар и состояний"
        );
        let g = self
            .contract
            .publication_generation
            .as_deref()
            .context("Snowflake: нужен publication_generation от владельца области")?;
        ensure!(
            !g.is_empty() && g.trim() == g && !g.chars().any(char::is_control),
            "недопустимый publication_generation"
        );
        Ok(g.to_owned())
    }
    fn confirm_cleared(&self, req: &PublishRequest) -> Result<()> {
        self.layouts()?;
        let n = self.prefix()?;
        ensure!(
            req.manifest.source == self.entry
                && n.checked_add(1) == Some(req.manifest.batch_id as u64),
            "номер опубликован или не следует за префиксом BATCHES"
        );
        self.idle(n, Some(&req.attempt_id))
    }
    fn preflight(&self, entry: &str) -> Result<()> {
        self.generation(entry)?;
        self.layouts()
    }
    fn history(&self, entry: &str, generation: u64, query: HistoryQuery<'_>) -> Result<Window> {
        ensure!(
            generation == self.generation(entry)?,
            "сменилось поколение Snowflake"
        );
        let batches = self.prefix()?;
        self.idle(batches, None)?;
        let mut max_revision = None;
        if batches > 0 {
            let mut bind = vec![entry.to_owned(), batches.to_string()];
            let filter = self.filter_window(query, &mut bind);
            // У batch после первой пустой поставки публикуются лишь непустые
            // дельты. На тёплом инкременте последняя даёт глобальную R.
            let scope = if matches!(query, HistoryQuery::BatchTail) {
                sql::Scope::LastBatch
            } else {
                sql::Scope::Prefix
            };
            let data = self.sql(
                &format!(
                    "WITH {} SELECT MAX(r),COUNT(*),COUNT(DISTINCT k,r) FROM hist h WHERE 1=1{filter}",
                    self.history_in(false,scope)?
                ),
                &bind.iter().map(String::as_str).collect::<Vec<_>>(),
            )?;
            ensure!(
                data.len() == 1 && data[0].len() == 3,
                "нет максимума revision"
            );
            ensure!(
                number(&data, 1)? == number(&data, 2)?,
                "в опубликованной истории повтор пары или NULL"
            );
            if matches!(
                query,
                HistoryQuery::MaxRevision | HistoryQuery::BatchTail | HistoryQuery::AllPairs
            ) && let Some(r) = &data[0][0]
            {
                max_revision = Some(if self.time {
                    Revision::parse(&Value::String(r.clone()))?
                } else {
                    Revision::Int(r.parse()?)
                });
            }
        }
        Ok(Window {
            generation,
            batches,
            branches: self.current.values().cloned().collect(),
            pairs: PairSet::new(),
            max_revision,
        })
    }
    fn begin(&self, req: &PrepareRequest) -> Result<Prepared> {
        ensure!(
            req.generation == self.generation(&req.entry)?,
            "чужое поколение"
        );
        let id = format!(
            "{}-{}-{}",
            req.batch_id,
            std::process::id(),
            chrono::Utc::now()
                .timestamp_nanos_opt()
                .context("время попытки")?
        );
        Ok(Prepared {
            attempt_id: id,
            batch_id: req.batch_id.to_string(),
            root: Default::default(),
            formats: self.current.values().cloned().collect(),
        })
    }
    fn stage(
        &self,
        job: &Job,
        p: &Prepared,
        query: HistoryQuery<'_>,
    ) -> Result<Option<Box<dyn Stage + '_>>> {
        Ok(Some(Box::new(staging::Snapshot::new(self, job, p, query)?)))
    }
    fn states(&self, _: &str, _: &[Id]) -> Result<HashMap<Id, Option<LogicalState>>> {
        bail!("Snowflake сверяет состояния SQL в staging")
    }
    fn write_part(&self, _: &str, _: &PartBlock) -> Result<()> {
        bail!("Snowflake допускает только перенос проверенной дельты")
    }
    fn register(&self, _: &FormatProposal) -> Result<RegisterOutcome> {
        Ok(RegisterOutcome::Declined(
            "владелец области должен объявить раскладку и обновить контракт".into(),
        ))
    }
    fn cleanup(&self, id: &str) -> Result<()> {
        self.clean(Some(id))
    }
    fn abort(&self, id: &str) -> Result<()> {
        self.clean(Some(id))
    }
    fn transfer_timeout_secs(&self) -> u64 {
        self.client.timeout_secs()
    }
    fn transfer(
        &self,
        req: &PublishRequest,
        index: usize,
        mode: TransferMode,
    ) -> Result<TransferState> {
        let part = &req.parts[index];
        let f = self.current(part.version)?;
        ensure!(
            f.table == part.table && f.schema_version == part.schema_version,
            "раскладка попытки изменилась"
        );
        let (insert, check) = self.draft(f, req.manifest.batch_id);
        let args = [self.entry.as_str(), &req.attempt_id, &self.entry];
        let proof = || -> Result<bool> {
            let data = self
                .sql(&check, &args)
                .context("исход вставки неизвестен, нужна сверка черновика")?;
            let actual = number(&data, 1)?;
            let wanted = number(&data, 0)?;
            ensure!(
                wanted == part.rows as u64 && number(&data, 4)? == 0,
                "изменилось staging или номер опубликован, повтор INSERT запрещён"
            );
            if actual == 0 && wanted > 0 && number(&data, 2)? == wanted && number(&data, 3)? == 0 {
                return Ok(false);
            }
            ensure!(
                actual == wanted && number(&data, 2)? == 0 && number(&data, 3)? == 0,
                "Snowflake: частичная или несовпадающая вставка, повтор INSERT запрещён"
            );
            Ok(true)
        };
        if mode == TransferMode::VerifyOnly {
            return Ok(if proof()? {
                TransferState::Complete
            } else {
                TransferState::Missing
            });
        }
        let resume = mode == TransferMode::Resume;
        if part.rows == 0 {
            proof()?;
            if req.parts.iter().all(|p| p.rows == 0) {
                let n = req.manifest.batch_id;
                let marker = format!(
                    "INSERT INTO {} (entry,generation,attempt_id,phase,seq,k,r)
                    SELECT ?,{},?,'E',{n},'null','0' WHERE NOT EXISTS
                    (SELECT 1 FROM {} WHERE source=? AND batch_id={n})",
                    self.table, self.contract.generation, self.registry
                );
                ensure!(
                    number(&self.sql(&marker, &args)?, 0)? == 1,
                    "не подтверждена защита пустой дельты"
                );
            }
            return Ok(TransferState::Complete);
        }
        // READ COMMITTED: ноль строк не исключает ещё выполняющийся запрос.
        // Один UUID на часть даже при падении до получения statementHandle.
        let id = request_id(req, index);
        let result = self
            .client
            .statement_data(&insert, &args, Some((&id, resume)));
        if result
            .as_ref()
            .is_err_and(|e| e.is::<crate::destination::NotExecuted>())
        {
            return result.map(|_| TransferState::Complete);
        }
        match proof() {
            Ok(true) => Ok(TransferState::Complete),
            Ok(false) => {
                result.context("исход вставки неизвестен, сохранён Transfer")?;
                bail!("Snowflake: нет строк после INSERT, сохранён Transfer")
            }
            Err(e) => Err(e),
        }
    }
    fn duplicates(&self, req: &PublishRequest, reported: &[Pair]) -> Result<Vec<Pair>> {
        let n = req.manifest.batch_id - 1;
        // violations не задаёт кода повтора. Доказываем совпадение именно
        // указанной пары с замороженной дельтой и предыдущей историей.
        let sql = format!(
            "WITH {}, delta AS ({}), reported AS (
                SELECT TO_JSON(PARSE_JSON(value[0]::VARCHAR)) AS k,value[1]::VARCHAR AS r
                FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(?))))
             SELECT DISTINCT d.k,d.r FROM delta d JOIN hist h ON h.k=d.k AND h.r=d.r
             JOIN reported v ON v.k=d.k AND v.r=TO_VARCHAR(d.r)",
            self.history_sql(false)?,
            self.staged("D")
        );
        let mut found = Vec::new();
        for group in reported.chunks(256) {
            let args = group
                .iter()
                .map(|p| {
                    let r = match &p.revision {
                        Revision::Int(i) => i.to_string(),
                        Revision::Time(t) => t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
                    };
                    Ok((serde_json::to_string(&p.id)?, r))
                })
                .collect::<Result<Vec<_>>>()?;
            let data = self.sql(
                &sql,
                &[
                    &self.entry,
                    &n.to_string(),
                    &self.entry,
                    &req.attempt_id,
                    &serde_json::to_string(&args)?,
                ],
            )?;
            for row in &data {
                let k = row.first().and_then(Option::as_ref).context("нет id")?;
                let r = row
                    .get(1)
                    .and_then(Option::as_ref)
                    .context("нет revision")?;
                let pair = Pair::new(
                    serde_json::from_str(k)?,
                    if self.time {
                        Revision::parse(&json!(r))?
                    } else {
                        Revision::Int(r.parse()?)
                    },
                );
                ensure!(group.contains(&pair), "сверка вернула другую пару");
                found.push(pair);
            }
        }
        Ok(found)
    }
}

fn request_id(req: &PublishRequest, index: usize) -> String {
    use sha2::{Digest, Sha256};
    let mut bytes = Sha256::digest(format!(
        "{}:{}:{}:{index}",
        req.manifest.source, req.manifest.generation, req.attempt_id
    ));
    bytes[6] = (bytes[6] & 15) | 0x40;
    bytes[8] = (bytes[8] & 63) | 0x80;
    let h = format!("{bytes:x}");
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}
