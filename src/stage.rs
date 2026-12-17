//! Полное чтение. В памяти живёт страница. Временная SQLite используется
//! только для локального сравнения и внешней сортировки хэшей протокола.
use crate::{model::*, physical};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use serde_json::to_string;
use sha2::{Digest, Sha256};

pub type Emit<'a> = dyn FnMut(i64, i64, PhysicalRow, bool) -> Result<()> + 'a;

pub trait Stage {
    /// Сначала сохраняем кандидатов. После конца среза возвращаем их
    /// страницами с признаком повтора, до разбора нагрузки и меток.
    fn defer(&mut self, _: &[Record]) -> Result<bool> {
        Ok(false)
    }
    fn classified(&mut self, _: u64) -> Result<Option<Vec<(Record, bool)>>> {
        Ok(None)
    }
    fn known(&self, pair: &Pair) -> Result<bool>;
    // None — ключ присутствует в срезе, его пара уже опубликована.
    fn append(&mut self, schema: Option<&BranchSchema>, row: PhysicalRow) -> Result<()>;
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
    fn finish(&mut self, read: usize, emit: &mut Emit<'_>) -> Result<()>;
}

// k — типизированный ключ, r — сравнимая ревизия, v — логическая ветвь,
// s — нормализованное состояние. Ни sv, ни p в сравнении не участвуют.
pub(crate) const LATEST: &str = "SELECT k,r,v,s FROM (
 SELECT h.*, ROW_NUMBER() OVER (PARTITION BY k ORDER BY r DESC,v DESC) AS rn FROM hist h
) ranked WHERE rn=1";
pub(crate) const PICKED: &str = "picked AS (SELECT * FROM (
 SELECT a.*,ROW_NUMBER() OVER (PARTITION BY k ORDER BY seq) AS rn FROM snap a
) ranked WHERE rn=1),
missing AS (SELECT l.k FROM latest l WHERE l.v<>0
 AND NOT EXISTS (SELECT 1 FROM picked a WHERE a.k=l.k))";
pub(crate) const CONFLICT: &str = "SELECT COUNT(*) FROM (SELECT k FROM snap GROUP BY k
 HAVING MIN(r)<>MAX(r) OR MIN(s)<>MAX(s) OR MIN(v)<>MAX(v)) bad";
pub(crate) const LATE: &str =
    "SELECT COUNT(*) FROM picked a JOIN latest l ON a.k=l.k WHERE a.r<l.r";
pub(crate) const CHANGED: &str =
    "SELECT a.seq,a.k,a.r,a.v,a.sv,a.p FROM picked a LEFT JOIN latest l ON a.k=l.k
 WHERE a.v IS NOT NULL AND (l.k IS NULL OR a.v<>l.v OR a.s<>l.s)";
pub(crate) const NEW: &str = "SELECT a.seq,a.k,a.r,a.v,a.sv,a.p FROM picked a LEFT JOIN latest l ON a.k=l.k WHERE a.v IS NOT NULL AND (l.k IS NULL OR a.r>l.r)";
pub(crate) const REPEAT: &str = "SELECT COUNT(*) FROM delta d JOIN hist h ON h.k=d.k AND h.r=d.r";
pub(crate) const DUP: &str =
    "SELECT COUNT(*) FROM (SELECT k,r FROM delta GROUP BY k,r HAVING COUNT(*)>1) bad";

pub(crate) const LIVE_COUNT: &str = "SELECT COUNT(*) FROM latest WHERE v<>0";

pub(crate) fn check_missing(missing: u64, live: u64, limit: u8) -> Result<()> {
    ensure!(
        missing <= live,
        "число исчезнувших ключей больше числа живых"
    );
    ensure!(
        u128::from(missing) * 100 <= u128::from(live) * u128::from(limit),
        "исчезло {missing} из {live} живых ключей, превышен max_missing_percent = {limit}. Проверьте полноту среза и явно задайте допустимый процент"
    );
    Ok(())
}

// Одна и та же граница для проверки истории и маркировки кандидатов.
// Параметры передаются в порядке H, затем B, если она закрыта.
#[cfg(any(feature = "http", test))]
pub(crate) fn revision_filter(query: HistoryQuery<'_>, param: &str) -> String {
    match query {
        HistoryQuery::Between { lower: Some(_), .. } => {
            format!(" AND h.r<={param} AND h.r>={param}")
        }
        HistoryQuery::Between { lower: None, .. } => format!(" AND h.r<={param}"),
        _ => String::new(),
    }
}

#[cfg(any(feature = "http", test))]
pub(crate) fn marked_candidates(raw: &str, full: bool, filter: &str) -> String {
    let (hit, seen) = if full {
        ("c.r<=h.r", "h.k IS NOT NULL")
    } else {
        ("c.r=h.r", "h.k IS NOT NULL OR c.rn>1")
    };
    format!("candidates AS (SELECT a.*,ROW_NUMBER() OVER (PARTITION BY k,r ORDER BY seq) AS rn FROM ({raw}) a),
      marked AS (SELECT c.*, CASE WHEN {seen} THEN 1 ELSE 0 END AS seen
      FROM candidates c LEFT JOIN hist h ON c.k=h.k AND {hit}{filter})")
}

pub(crate) fn disk() -> Result<Connection> {
    // SQLite создаёт свой временный файл и удаляет при закрытии.
    let db = Connection::open("")?;
    db.execute_batch(
        "PRAGMA temp_store=FILE; PRAGMA cache_size=-1024; PRAGMA journal_mode=OFF; BEGIN",
    )?;
    Ok(db)
}

pub(crate) struct HashSpool(Connection);
impl HashSpool {
    pub fn new() -> Result<Self> {
        let db = disk()?;
        db.execute_batch("CREATE TABLE hashes(h TEXT); CREATE INDEX ordered ON hashes(h)")?;
        Ok(Self(db))
    }
    pub fn push(&self, h: &str) -> Result<()> {
        self.0.execute("INSERT INTO hashes VALUES(?)", [h])?;
        Ok(())
    }
    pub fn finish(self) -> Result<String> {
        let mut q = self.0.prepare("SELECT h FROM hashes ORDER BY h")?;
        let mut rows = q.query([])?;
        let mut hash = Sha256::new();
        let mut buf = String::new();
        while let Some(row) = rows.next()? {
            buf.push_str(row.get_ref(0)?.as_str()?);
            if buf.len() == 64 * physical::HASH_BLOCK_ROWS {
                hash.update(format!("{:x}", Sha256::digest(&buf)));
                buf.clear()
            }
        }
        if !buf.is_empty() {
            hash.update(format!("{:x}", Sha256::digest(buf)))
        }
        Ok(format!("{:x}", hash.finalize()))
    }
}

fn rev(r: &Revision) -> rusqlite::types::Value {
    match r {
        Revision::Int(i) => (*i).into(),
        Revision::Time(t) => t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true).into(),
    }
}

pub struct SqliteStage {
    db: Connection,
    batch: String,
    revision: Option<i64>,
    keep: bool,
    missing_limit: u8,
    deleted: Option<i64>,
    classified_rows: u64,
    page_size: usize,
}
impl SqliteStage {
    pub fn empty(
        prepared: &Prepared,
        revision: Option<i64>,
        options: &InputOptions,
    ) -> Result<Self> {
        let db = disk()?;
        db.execute_batch(&format!(
            "
            CREATE TABLE hist(k TEXT,r,v INTEGER,s TEXT, PRIMARY KEY(k,r));
            CREATE TABLE candidates(seq INTEGER PRIMARY KEY,k TEXT,r,p TEXT);
            CREATE TABLE snap(seq INTEGER PRIMARY KEY,k TEXT,r,v INTEGER,sv INTEGER,s TEXT,p TEXT);
            CREATE INDEX keys_snap ON snap(k);
            CREATE VIEW picked AS WITH {PICKED} SELECT * FROM picked;
            CREATE VIEW missing AS WITH {PICKED} SELECT * FROM missing;
        "
        ))?;
        Ok(Self {
            db,
            batch: prepared.batch_id.clone(),
            classified_rows: 0,
            page_size: 1,
            revision,
            keep: options.keep_missing,
            missing_limit: options.missing_limit(),
            deleted: prepared
                .formats
                .iter()
                .find(|f| f.is_deleted())
                .map(|f| f.schema_version),
        })
    }
    pub(crate) fn history(
        &self,
        original: &BranchSchema,
        current: &BranchSchema,
        row: &PhysicalRow,
    ) -> Result<()> {
        let state = LogicalState::from_stored(original, current, &row.values)?;
        self.db.execute(
            "INSERT INTO hist VALUES(?,?,?,?)",
            params![
                to_string(&row.id)?,
                rev(&row.revision),
                original.version,
                to_string(&state)?
            ],
        )?;
        Ok(())
    }
    fn count(&self, sql: &str) -> Result<usize> {
        Ok(self
            .db
            .query_row(sql, [], |r| r.get::<_, i64>(0))?
            .try_into()?)
    }
}
impl Stage for SqliteStage {
    fn defer(&mut self, rows: &[Record]) -> Result<bool> {
        if self.revision.is_some() {
            return Ok(false);
        }
        self.page_size = self.page_size.max(rows.len());
        let mut stmt = self
            .db
            .prepare("INSERT INTO candidates(k,r,p) VALUES(?,?,?)")?;
        for rec in rows {
            stmt.execute(params![
                to_string(&rec.id)?,
                rev(&rec.revision),
                to_string(rec)?
            ])?;
        }
        Ok(true)
    }
    fn classified(&mut self, read: u64) -> Result<Option<Vec<(Record, bool)>>> {
        if self.revision.is_some() {
            return Ok(None);
        }
        if self.classified_rows == 0 {
            self.db.execute_batch(&format!("CREATE TABLE latest AS {LATEST};
                CREATE UNIQUE INDEX last_key ON latest(k);
                CREATE TABLE marked(seq INTEGER PRIMARY KEY,p TEXT,seen INTEGER);
                INSERT INTO marked SELECT c.seq,c.p,h.k IS NOT NULL FROM candidates c LEFT JOIN latest h ON c.k=h.k AND c.r<=h.r;"))?;
            ensure!(
                self.count("SELECT COUNT(*) FROM marked")? as u64 == read,
                "неполная сверка кандидатов staging"
            );
        }
        if self.classified_rows == read {
            return Ok(None);
        }
        let mut stmt = self
            .db
            .prepare("SELECT p,seen FROM marked WHERE seq>? ORDER BY seq LIMIT ?")?;
        let mut rows = stmt.query(params![
            i64::try_from(self.classified_rows)?,
            i64::try_from(self.page_size)?
        ])?;
        let mut page = Vec::new();
        while let Some(row) = rows.next()? {
            page.push((
                serde_json::from_str(row.get_ref(0)?.as_str()?)?,
                row.get(1)?,
            ));
        }
        ensure!(!page.is_empty(), "кандидаты staging не дочитаны");
        self.classified_rows += page.len() as u64;
        Ok(Some(page))
    }

    fn known(&self, p: &Pair) -> Result<bool> {
        Ok(self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM hist WHERE k=? AND r=?)",
            params![to_string(&p.id)?, rev(&p.revision)],
            |r| r.get(0),
        )?)
    }
    fn append(&mut self, schema: Option<&BranchSchema>, row: PhysicalRow) -> Result<()> {
        let s = schema
            .map(|f| LogicalState::new(f, &row.values))
            .transpose()?;
        self.db.execute(
            "INSERT INTO snap(k,r,v,sv,s,p) VALUES(?,?,?,?,?,?)",
            params![
                to_string(&row.id)?,
                rev(&row.revision),
                schema.map(|f| f.version),
                schema.map(|f| f.schema_version),
                to_string(&s)?,
                to_string(&row)?
            ],
        )?;
        Ok(())
    }
    fn finish(&mut self, read: usize, emit: &mut Emit<'_>) -> Result<()> {
        ensure!(
            self.count("SELECT COUNT(*) FROM snap")? == read,
            "число строк staging не совпадает с прочитанным"
        );
        ensure!(
            self.count(CONFLICT)? == 0,
            "разные состояния одного ID в одном срезе"
        );
        let mut missing = 0;
        let delta = if self.revision.is_some() {
            self.db.execute_batch(&format!(
                "CREATE TABLE latest AS {LATEST}; CREATE UNIQUE INDEX last_key ON latest(k)"
            ))?;
            missing = self.count("SELECT COUNT(*) FROM missing")? as u64;
            check_missing(missing, self.count(LIVE_COUNT)? as u64, self.missing_limit)?;
            CHANGED
        } else {
            ensure!(
                self.count(LATE)? == 0,
                "поздняя ревизия в полном срезе, используйте incremental для истории"
            );
            ensure!(
                self.keep || self.count("SELECT COUNT(*) FROM missing")? == 0,
                "исчез живой ключ без ревизии удаления, используйте revision = \"batch\" или missing = \"keep\" для неполного охвата"
            );
            NEW
        };
        self.db
            .execute_batch(&format!("CREATE TABLE delta AS {delta}"))?;
        if let Some(r) = self.revision
            && missing > 0
        {
            self.db.execute(
                "INSERT INTO delta SELECT NULL,k,?,0,?,NULL FROM missing",
                params![
                    r,
                    self.deleted
                        .context("не объявлена ветвь Deleted для исчезнувших ключей")?
                ],
            )?;
        }
        ensure!(
            self.count(DUP)? == 0 && self.count(REPEAT)? == 0,
            "повтор пары в дельте до записи черновика"
        );
        let mut q = self
            .db
            .prepare("SELECT k,r,v,sv,p FROM delta ORDER BY seq,k")?;
        let mut rows = q.query([])?;
        while let Some(row) = rows.next()? {
            let payload: Option<String> = row.get(4)?;
            let absent = payload.is_none();
            let physical = match payload {
                Some(p) => serde_json::from_str(&p)?,
                None => PhysicalRow {
                    batch_id: self.batch.clone(),
                    id: serde_json::from_str(row.get_ref(0)?.as_str()?)?,
                    revision: Revision::Int(row.get(1)?),
                    values: vec![],
                },
            };
            emit(row.get(2)?, row.get(3)?, physical, absent)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn candidate_window_inclusive_open_and_cross_page() {
        let db = disk().unwrap();
        db.execute_batch(
            "CREATE TABLE hist(k,r); INSERT INTO hist VALUES(1,9),(2,10),(3,20),(4,21);
          CREATE TABLE raw(seq,k,r); INSERT INTO raw VALUES(1,1,9),(2,2,10),(3,5,17);
          INSERT INTO raw VALUES(4,3,20),(5,4,21),(6,5,17);",
        )
        .unwrap();
        let lower = Revision::Int(10);
        let upper = Revision::Int(20);
        for (lo, values, expected) in [
            (Some(&lower), vec![20, 10], vec![0, 1, 0, 1, 0, 1]),
            (None, vec![20], vec![1, 1, 0, 1, 0, 1]),
        ] {
            let filter = revision_filter(
                HistoryQuery::Between {
                    lower: lo,
                    upper: &upper,
                },
                "?",
            );
            let cte = marked_candidates("SELECT * FROM raw", false, &filter);
            let mut query = db
                .prepare(&format!("WITH {cte} SELECT seen FROM marked ORDER BY seq"))
                .unwrap();
            let seen = query
                .query_map(rusqlite::params_from_iter(values), |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(seen, expected);
        }
    }
}
