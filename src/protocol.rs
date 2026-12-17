//! Общий контракт команды publish и движка.
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
/// Часть манифеста: номер версии, формат и ожидаемое число строк.
#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, Debug)]
#[serde(deny_unknown_fields)]
pub struct Part {
    pub version: i64,
    pub schema_version: i64,
    pub expected_rows: i64,
}

/// Готовый неизменяемый манифест поставки.
#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, Debug)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub source: String,
    pub generation: String,
    pub batch_id: i64,
    /// По умолчанию ложно: обычная поставка не ломает потребителей.
    #[serde(default)]
    pub breaking: bool,
    pub parts: Vec<Part>,
}

/// SHA-256 от склеенных текстовых hex непустых таблиц по schema_version.
pub fn batch_hash(parts: &[crate::model::PartSummary]) -> String {
    use sha2::{Digest, Sha256};
    let mut tables: Vec<_> = parts.iter().filter(|p| p.rows != 0).collect();
    tables.sort_by_key(|p| p.schema_version);
    let mut hash = Sha256::new();
    for p in tables {
        hash.update(p.content_hash.as_bytes());
    }
    format!("{:x}", hash.finalize())
}

/// Полная квитанция успешной публикации.
#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, Debug)]
pub struct Receipt {
    pub status: String,
    pub source: String,
    pub generation: String,
    pub batch_id: i64,
    pub breaking: bool,
    /// Время фиксации сервером. По контракту это строка, не число.
    pub published_at: String,
    /// Сумма физических строк всех частей: может превысить i64.
    pub rows: u64,
    pub content_hash: String,
}

/// Непустая строка без краевых пробелов и управляющих символов.
fn check_text(value: &str, name: &str) -> Result<()> {
    if value.is_empty() || value.trim() != value {
        bail!("поле {name}: ожидается непустая строка без краевых пробелов");
    }
    if value
        .chars()
        .any(|c| (c as u32) < 0x20 || ((c as u32) >= 0x7F && (c as u32) <= 0x9F))
    {
        bail!("поле {name}: недопустимый управляющий символ");
    }
    Ok(())
}

/// Проверяет значения манифеста по контракту публикации.
pub fn check_manifest(manifest: &Manifest) -> Result<()> {
    check_text(&manifest.source, "source")?;
    check_text(&manifest.generation, "generation")?;
    if manifest.batch_id < 1 {
        bail!("поле batch_id: ожидается положительное целое");
    }
    if manifest.parts.is_empty() {
        bail!("поле parts: ожидается непустой список частей");
    }
    let mut previous: Option<i64> = None;
    let mut total: u64 = 0;
    for part in &manifest.parts {
        if part.version < 0 {
            bail!("поле version: ожидается неотрицательное целое");
        }
        if previous.is_some_and(|p| part.version <= p) {
            bail!("поле parts: версии должны строго возрастать без повторов");
        }
        previous = Some(part.version);
        if part.schema_version < 1 {
            bail!("поле schema_version: ожидается положительное целое");
        }
        if part.expected_rows < 0 {
            bail!("поле expected_rows: ожидается неотрицательное целое");
        }
        total = match total.checked_add(part.expected_rows as u64) {
            Some(sum) => sum,
            None => bail!("поле parts: сумма ожидаемых строк вне допустимых границ"),
        };
    }
    Ok(())
}

/// Полная сверка квитанции с манифестом. Возвращает сумму строк.
pub fn check_receipt(receipt: &Receipt, manifest: &Manifest) -> Result<u64> {
    if receipt.status != "published" {
        bail!("квитанция: статус не published");
    }
    if receipt.source != manifest.source || receipt.generation != manifest.generation {
        bail!("квитанция: source или generation не совпадает с манифестом");
    }
    if receipt.batch_id != manifest.batch_id {
        bail!("квитанция: поле batch_id не совпадает с манифестом");
    }
    if receipt.breaking != manifest.breaking {
        bail!("квитанция: поле breaking не совпадает с манифестом");
    }
    check_text(&receipt.published_at, "published_at")?;
    if !crate::physical::is_content_hash(&receipt.content_hash) {
        bail!("квитанция: content_hash не является 64 hex в нижнем регистре");
    }
    check_manifest(manifest)?;
    let total = manifest.parts.iter().map(|p| p.expected_rows as u64).sum();
    if receipt.rows != total {
        bail!("квитанция: rows не совпадает с суммой частей");
    }
    if total == 0 && receipt.content_hash != batch_hash(&[]) {
        bail!("квитанция: неверный content_hash пустой поставки");
    }
    Ok(total)
}

#[test]
fn batch_hash_uses_nonempty_tables_in_schema_order() {
    use crate::model::PartSummary;
    let part = |schema_version, rows, c: &str| PartSummary {
        version: 1,
        schema_version,
        rows,
        content_hash: c.repeat(64),
        table: String::new(),
        blocks: 0,
    };
    assert_eq!(
        batch_hash(&[part(9, 1, "b"), part(4, 0, "c"), part(2, 1, "a")]),
        "fa0dafbf43f1f551e536353e9d1a942a8e86e41a0b58dfeaf264ef217f6b862a"
    );
    assert_eq!(
        batch_hash(&[part(1, 0, "a")]),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
}
