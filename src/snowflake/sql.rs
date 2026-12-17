//! SQL для одного поколения. Динамические имена таблиц проверены до генерации,
//! имена полей экранируются, пользовательские значения передаются bindings.
use super::*;

pub(super) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn utc(x: &str) -> String {
    format!(r#"TO_VARCHAR(CONVERT_TIMEZONE('UTC', {x}), 'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"')"#)
}

// Физическая проекция и r в staging используют UTC с девятью знаками
// и суффиксом Z. Указываем смещение явно независимо от TIMEZONE сессии.
fn timestamp(x: &str) -> String {
    format!(r#"TO_TIMESTAMP_TZ(REPLACE({x},'Z','+00:00'),'YYYY-MM-DD"T"HH24:MI:SS.FF9TZH:TZM')"#)
}

// Мантисса и степень отдельно: приведение к FLOAT/NUMBER(p,s) потеряло бы
// часть десятичных знаков. Ноль не имеет ни знака, ни порядка.
fn decimal(x: &str) -> String {
    let m = format!("SPLIT_PART(LOWER({x}),'e',1)");
    let digits = format!("LTRIM(REPLACE(LTRIM({m},'+-'),'.',''),'0')");
    let coeff = format!("RTRIM({digits},'0')");
    let power = format!(
        "COALESCE(NULLIF(SPLIT_PART(LOWER({x}),'e',2),'')::NUMBER,0) - LENGTH(SPLIT_PART({m},'.',2)) + LENGTH({digits}) - LENGTH({coeff})"
    );
    format!(
        "CASE WHEN {x} IS NULL THEN NULL WHEN {digits}='' THEN '0' ELSE IFF(LEFT({x},1)='-','-','')||{coeff}||'e'||TO_VARCHAR({power}) END"
    )
}

fn cell(i: usize, ty: FieldType) -> String {
    let x = format!("STRIP_NULL_VALUE(GET(PARSE_JSON(d.p):cells,{i}))");
    match ty {
        FieldType::Int => format!("{x}::NUMBER(38,0)"),
        FieldType::Bool => format!("{x}::NUMBER::BOOLEAN"),
        FieldType::Timestamp => timestamp(&format!("{x}::VARCHAR")),
        FieldType::Text | FieldType::Decimal | FieldType::Json => format!("{x}::VARCHAR"),
        FieldType::Float => unreachable!("профиль Float отклонён"),
    }
}

// Одинаковый порядок логических полей для старых и новых раскладок.
// JSON хранится в VARCHAR, сериализация с сортировкой ключей — physical::projection.
fn state(original: &BranchSchema, current: &BranchSchema, staged: bool) -> Result<String> {
    ensure!(
        original.fields.len() == current.fields.len(),
        "несовместимое число полей раскладок"
    );
    let mut values = BTreeMap::new();
    for (i, f) in original.fields.iter().enumerate() {
        let mut aliases = current
            .fields
            .iter()
            .filter(|t| t.name == f.name || t.aliases.contains(&f.name));
        let target = aliases
            .next()
            .context("нет отображения поля старой раскладки")?;
        ensure!(
            aliases.next().is_none() && target.ty == f.ty && f.ty != FieldType::Float,
            "неоднозначная раскладка или неподдерживаемый тип Snowflake"
        );
        let x = if staged {
            cell(i, f.ty)
        } else {
            format!("t.{}", quote(&f.name))
        };
        let normalized = match f.ty {
            FieldType::Timestamp => utc(&x),
            FieldType::Decimal => decimal(&x),
            FieldType::Bool => format!("{x}::BOOLEAN"),
            FieldType::Int => format!("{x}::NUMBER(38,0)"),
            _ => format!("{x}::VARCHAR"),
        };
        ensure!(
            values.insert(&target.name, normalized).is_none(),
            "повтор логического поля"
        );
    }
    Ok(format!(
        "TO_JSON(ARRAY_CONSTRUCT({}))",
        values.into_values().collect::<Vec<_>>().join(",")
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Scope {
    Prefix,
    LastBatch,
    ReadKeys,
}

impl SnowflakeInputStore {
    pub(super) fn history_sql(&self, with_state: bool) -> Result<String> {
        self.history_in(with_state, Scope::Prefix)
    }
    pub(super) fn history_in(&self, with_state: bool, scope: Scope) -> Result<String> {
        let cmp = if scope == Scope::LastBatch { "=" } else { "<=" };
        let (keys, join) = if scope == Scope::ReadKeys {
            (
                format!(
                    ", touched AS (SELECT DISTINCT k FROM ({}) src)",
                    self.staged("S")
                ),
                r#" JOIN touched x ON x.k=TO_JSON(TO_VARIANT(t."id"))"#,
            )
        } else {
            (String::new(), "")
        };
        let mut selects = vec![];
        for f in &self.contract.branches {
            let state = if with_state {
                state(f, self.current(f.version)?, false)?
            } else {
                "NULL".into()
            };
            let r = if self.time {
                utc("t.\"revision\"")
            } else {
                "t.\"revision\"::NUMBER".into()
            };
            selects.push(format!(r#"SELECT TO_JSON(TO_VARIANT(t."id")) AS k,{r} AS r,{} AS v,{state} AS s FROM {} t JOIN published b ON b.batch_id=t."_batch_id"{join}"#,f.version,f.table));
        }
        Ok(format!(
            "published AS (SELECT DISTINCT batch_id FROM {} WHERE source=? AND batch_id{cmp}?::NUMBER){keys}, hist AS ({})",
            self.registry,
            selects.join(" UNION ALL ")
        ))
    }
    pub(super) fn rev(&self, x: &str) -> String {
        if self.time {
            format!("{x}::VARCHAR")
        } else {
            format!("{x}::NUMBER(38,0)")
        }
    }
    pub(super) fn staged(&self, phase: &str) -> String {
        format!(
            "SELECT seq,k,{} AS r,v,sv,p FROM {} WHERE entry=? AND generation={} AND attempt_id=? AND phase='{phase}'",
            self.rev("r"),
            self.table,
            self.contract.generation
        )
    }
    pub(super) fn snapshot(&self) -> Result<String> {
        let mut projections =
            vec!["SELECT d.*, 'known' AS s FROM typed d WHERE v IS NULL".to_owned()];
        for f in self.current.values() {
            projections.push(format!(
                "SELECT d.*,{} AS s FROM typed d WHERE d.v={} AND d.sv={}",
                state(f, f, true)?,
                f.version,
                f.schema_version
            ));
        }
        Ok(format!(
            "latest AS (SELECT k,r,v,p AS s FROM ({}) l), typed AS ({}), snap AS ({}), {PICKED}",
            self.staged("L"),
            self.staged("S"),
            projections.join(" UNION ALL ")
        ))
    }

    pub(super) fn materialize_latest(&self, scope: Scope) -> Result<String> {
        Ok(format!(
            "INSERT INTO {} (entry,generation,attempt_id,phase,seq,k,r,v,sv,p)
            WITH {}, latest AS ({LATEST})
            SELECT ?,{},?,'L',0,k,TO_VARCHAR(r),v,NULL,s FROM latest",
            self.table,
            self.history_in(true, scope)?,
            self.contract.generation
        ))
    }

    pub(super) fn draft(&self, f: &BranchSchema, n: i64) -> (String, String) {
        let mut columns = vec![quote("_batch_id"), quote("id"), quote("revision")];
        let id = if self.text_id {
            "VARCHAR"
        } else {
            "NUMBER(38,0)"
        };
        let r = if self.time {
            timestamp("d.r")
        } else {
            "d.r".to_owned()
        };
        let mut expr = vec![n.to_string(), format!("PARSE_JSON(d.k)::{id}"), r];
        for (i, field) in f.fields.iter().enumerate() {
            columns.push(quote(&field.name));
            expr.push(cell(i, field.ty));
        }
        let wanted = format!(
            "SELECT {} FROM ({}) d WHERE d.v={} AND d.sv={}",
            expr.join(","),
            self.staged("D"),
            f.version,
            f.schema_version
        );
        let cols = columns.join(",");
        let insert = format!(
            "INSERT INTO {} ({cols}) {wanted} AND NOT EXISTS (SELECT 1 FROM {} WHERE source=? AND batch_id={n}) AND NOT EXISTS (SELECT 1 FROM {} WHERE \"_batch_id\"={n})",
            f.table, self.registry, f.table
        );
        let check = format!(
            r#"WITH wanted({cols}) AS ({wanted}), actual AS (SELECT {cols} FROM {} WHERE "_batch_id"={n})
 SELECT (SELECT COUNT(*) FROM wanted),(SELECT COUNT(*) FROM actual),
 (SELECT COUNT(*) FROM (SELECT * FROM wanted MINUS SELECT * FROM actual) m),
 (SELECT COUNT(*) FROM (SELECT * FROM actual MINUS SELECT * FROM wanted) m),
 (SELECT COUNT(*) FROM {} WHERE source=? AND batch_id={n})"#,
            f.table, self.registry
        );
        (insert, check)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn projections_follow_aliases_types_and_published_layouts() {
        let contract=serde_json::from_value(json!({"branches":[
            {"version":0,"schema_version":1,"table":"D","fields":[]},
            {"version":1,"schema_version":1,"table":"OLD","fields":[
                {"name":"old\"price","type":"decimal"},{"name":"time","type":"timestamp"},
                {"name":"extra","type":"json"},{"name":"live","type":"bool"}
            ]},
            {"version":1,"schema_version":2,"table":"NEW","fields":[
                {"name":"time","type":"timestamp"},{"name":"extra","type":"json"},
                {"name":"price","type":"decimal","aliases":["old\"price"]},{"name":"live","type":"bool"}
            ]},
            {"version":2,"schema_version":3,"table":"V2","fields":[{"name":"amount","type":"int"}]}
        ]})).unwrap();
        let store = SnowflakeInputStore {
            client: Snowflake::new("http://127.0.0.1:1", "mock", None, "ST.S").unwrap(),
            entry: "x".into(),
            table: "ST.S".into(),
            registry: "REG.BATCHES".into(),
            schemas: "REG.SCHEMAS".into(),
            contract,
            current: BTreeMap::new(),
            text_id: true,
            time: true,
        }
        .validate()
        .unwrap();
        let sql = store.history_sql(true).unwrap();
        assert_eq!(sql.matches("JOIN published").count(), 4);
        for text in [
            "FROM D t",
            "FROM V2 t",
            "t.\"old\"\"price\"",
            "t.\"price\"",
            "t.\"extra\"",
            "RTRIM",
            "CONVERT_TIMEZONE",
            "::BOOLEAN",
            "source=? AND batch_id<=?::NUMBER",
        ] {
            assert!(sql.contains(text), "{text}");
        }
        let query = store.snapshot().unwrap();
        assert!(query.contains("UNION ALL") && !query.contains("CASE d.v"));
        assert_eq!(query.matches("FROM typed d WHERE d.v=").count(), 3);
        assert!(sql.contains("SELECT DISTINCT batch_id"));
        assert!(
            store
                .materialize_latest(Scope::Prefix)
                .unwrap()
                .contains("PARTITION BY k ORDER BY r DESC,v DESC")
        );
        let (insert, proof) = store.draft(store.current(1).unwrap(), 5);
        assert!(insert.starts_with("INSERT INTO NEW (\"_batch_id\",\"id\",\"revision\",\"time\",\"extra\",\"price\",\"live\")"));
        assert!(insert.contains(
            "d.sv=2 AND NOT EXISTS (SELECT 1 FROM REG.BATCHES WHERE source=? AND batch_id=5)"
        ));
        assert!(insert.contains("NOT EXISTS (SELECT 1 FROM NEW WHERE \"_batch_id\"=5)"));
        assert_eq!(proof.matches("MINUS").count(), 2);
    }
}
