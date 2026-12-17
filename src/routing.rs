//! Выбор логической ветви и физической раскладки для **новой** пары `(id, revision)`.
//!
//! Правила — README §4. Модуль вызывается движком только после того, как пара
//! признана новой: известная пара пропускается до разбора нагрузки, поэтому ни
//! один отказ этого файла не относится к уже принятым состояниям.
//!
//! Что делает модуль:
//! * при явной метке источника (`_version`, `_deleted`) проверяет только указанную ветвь;
//! * иначе подбирает кандидатов по форме конкретной записи;
//! * проверяет обязательные поля, допустимость `null`, типы и точность;
//! * приводит входные имена к зарегистрированной раскладке (`aliases`);
//! * неоднозначность решает `match = "latest"` (наибольшая **логическая** метка)
//!   или останавливает (`"strict"`);
//! * неизвестную форму не создаёт сам: возвращает [`Routed::Unknown`], а запрос
//!   регистрации делает движок через `InputStore::register` (`unknown = "create"`)
//!   либо останавливает вход (`unknown = "stop"`).
//!
//! Чего модуль не делает: не трогает `(id, revision)`, не сравнивает нагрузку с
//! принятой историей, не считает хеши и не пишет физические строки.

use crate::model::{
    BranchSchema, DELETED_VERSION, F_BATCH_ID, F_DELETED, F_ID, F_REVISION, F_VERSION, FieldType,
    MatchMode, Record, VersionOpts,
};
use anyhow::{Result, bail};
use serde_json::{Map, Value};

/// Служебные имена: колонка нагрузки не может их занимать.
const RESERVED: [&str; 5] = [F_ID, F_REVISION, F_BATCH_ID, F_VERSION, F_DELETED];

/// Исход выбора ветви для одной новой записи.
#[derive(Clone, Debug, PartialEq)]
pub enum Routed {
    /// Ветвь выбрана, нагрузка приведена к раскладке `BranchSchema::fields`.
    Ok {
        version: i64,
        schema_version: i64,
        values: Vec<Value>,
    },
    /// Ни один объявленный формат не подошёл по составу полей.
    /// `unknown = "create"` -> запрос регистрации, `"stop"` -> отказ входа.
    Unknown(String),
    /// Подходит несколько логических ветвей при `match = "strict"`.
    Ambiguous { versions: Vec<i64>, reason: String },
    /// Нарушен контракт: NULL в non-nullable, неверный тип или точность,
    /// одна колонка задана дважды, Deleted с нагрузкой, неверное описание ветвей.
    Invalid(String),
}

/// Результат примерки одной записи к одному объявленному формату.
enum Fit {
    /// Значения строго в порядке `BranchSchema::fields`.
    Ok(Vec<Value>),
    /// Состав полей другой: это кандидат на новый формат, а не ошибка данных.
    Shape(String),
    /// Состав полей совпал, но значение нарушает контракт колонки.
    Contract(String),
}

pub struct Router {
    branches: Vec<BranchSchema>,
    opts: VersionOpts,
    /// Ошибки описания ветвей. Непустой список запрещает маршрутизацию.
    contract: Vec<String>,
}

impl Router {
    /// Конструктор не возвращает ошибку. Неверное описание
    /// ветвей не теряется: оно попадает в [`Router::contract_errors`], а каждая
    /// запись получает [`Routed::Invalid`] — ничего не будет записано молча.
    pub fn new(branches: Vec<BranchSchema>, opts: VersionOpts) -> Router {
        let contract = check_branches(&branches);
        Router {
            branches,
            opts,
            contract,
        }
    }

    /// То же, но с немедленной остановкой входа при неверном описании ветвей.
    pub fn checked(branches: Vec<BranchSchema>, opts: VersionOpts) -> Result<Router> {
        let r = Router::new(branches, opts);
        if !r.contract.is_empty() {
            bail!("описание ветвей входа неверно: {}", r.contract.join("; "));
        }
        Ok(r)
    }

    pub fn contract_errors(&self) -> &[String] {
        &self.contract
    }

    /// Вызывается **только** для новой пары `(id, revision)`.
    pub fn route(&self, rec: &Record) -> Routed {
        if !self.contract.is_empty() {
            return Routed::Invalid(format!(
                "описание ветвей входа неверно: {}",
                self.contract.join("; ")
            ));
        }
        let hint = rec.version_hint.or(if rec.deleted {
            Some(DELETED_VERSION)
        } else {
            None
        });
        match hint {
            Some(v) => self.route_labeled(rec, v),
            None => self.route_by_shape(rec),
        }
    }

    /// Форма записи для `model::FormatProposal::shape` при `unknown = "create"`.
    /// Технические метки в предложение формата не входят.
    pub fn shape(&self, rec: &Record) -> Vec<(String, FieldType)> {
        // Порядок задаём явно: порядок обхода `Map` зависит от фич сборки
        // (`serde_json/preserve_order` приходит транзитивно с `bson`),
        // а предложение формата должно быть воспроизводимым.
        let mut shape: Vec<(String, FieldType)> = rec
            .fields
            .iter()
            .filter(|(k, _)| k.as_str() != F_VERSION && k.as_str() != F_DELETED)
            .map(|(k, v)| (k.clone(), infer_type(v)))
            .collect();
        shape.sort_by(|(a, _), (b, _)| a.cmp(b));
        shape
    }

    // -- ветви по явной метке ------------------------------------------------

    fn route_labeled(&self, rec: &Record, version: i64) -> Routed {
        let declared: Vec<&BranchSchema> = self
            .branches
            .iter()
            .filter(|b| b.version == version)
            .collect();
        if declared.is_empty() {
            return Routed::Unknown(format!(
                "явная метка версии {version}: ветвь не объявлена; форма записи: {}",
                shape_text(&rec.fields)
            ));
        }
        let mut ok: Vec<(&BranchSchema, Vec<Value>)> = Vec::new();
        let mut contract: Vec<String> = Vec::new();
        let mut shape: Vec<String> = Vec::new();
        for b in declared {
            match fit(b, &rec.fields) {
                Fit::Ok(values) => ok.push((b, values)),
                Fit::Contract(why) => contract.push(format!("{}: {why}", tag(b))),
                Fit::Shape(why) => shape.push(format!("{}: {why}", tag(b))),
            }
        }
        if let Some((b, values)) = pick_format(ok) {
            return Routed::Ok {
                version: b.version,
                schema_version: b.schema_version,
                values,
            };
        }
        if !contract.is_empty() {
            return Routed::Invalid(format!(
                "явная метка версии {version}: {}",
                contract.join("; ")
            ));
        }
        if version == DELETED_VERSION {
            // Для Deleted физическая строка несёт только id и revision.
            // Новый формат удаления не предлагаем — это всегда нарушение контракта.
            return Routed::Invalid(format!(
                "явный Deleted не может нести колонки нагрузки: {}; форма записи: {}",
                shape.join("; "),
                shape_text(&rec.fields)
            ));
        }
        Routed::Unknown(format!(
            "явная метка версии {version}: ни один объявленный формат не подошёл: {}; форма записи: {}",
            shape.join("; "),
            shape_text(&rec.fields)
        ))
    }

    // -- ветви по форме записи ----------------------------------------------

    fn route_by_shape(&self, rec: &Record) -> Routed {
        let mut ok: Vec<(&BranchSchema, Vec<Value>)> = Vec::new();
        let mut contract: Vec<String> = Vec::new();
        let mut shape: Vec<String> = Vec::new();
        for b in &self.branches {
            // Deleted достижим только по явной метке: исчезновение строки и пустая
            // нагрузка не дают удаления.
            if b.version <= DELETED_VERSION {
                continue;
            }
            match fit(b, &rec.fields) {
                Fit::Ok(values) => ok.push((b, values)),
                Fit::Contract(why) => contract.push(format!("{}: {why}", tag(b))),
                Fit::Shape(why) => shape.push(format!("{}: {why}", tag(b))),
            }
        }
        if ok.is_empty() {
            if !contract.is_empty() {
                return Routed::Invalid(contract.join("; "));
            }
            return Routed::Unknown(format!(
                "ни одна объявленная ветвь не подошла: {}; форма записи: {}",
                shape.join("; "),
                shape_text(&rec.fields)
            ));
        }
        let mut versions: Vec<i64> = ok.iter().map(|(b, _)| b.version).collect();
        versions.sort_unstable();
        versions.dedup();
        if versions.len() > 1 && self.opts.match_mode == MatchMode::Strict {
            return Routed::Ambiguous {
                reason: format!(
                    "match = \"strict\": запись подходит ветвям {versions:?}; форма записи: {}",
                    shape_text(&rec.fields)
                ),
                versions,
            };
        }
        let (b, values) = pick_format(ok).expect("непустой список кандидатов");
        Routed::Ok {
            version: b.version,
            schema_version: b.schema_version,
            values,
        }
    }
}

/// Наибольшая логическая метка, затем наибольший `schema_version`.
/// Порядок регистрации и последняя использованная таблица выбор не определяют.
fn pick_format(mut ok: Vec<(&BranchSchema, Vec<Value>)>) -> Option<(&BranchSchema, Vec<Value>)> {
    if ok.is_empty() {
        return None;
    }
    let best = ok
        .iter()
        .enumerate()
        .max_by_key(|(_, (b, _))| (b.version, b.schema_version))
        .map(|(i, _)| i)
        .expect("непустой список");
    Some(ok.swap_remove(best))
}

/// Примерка записи к одному объявленному формату.
fn fit(schema: &BranchSchema, fields: &Map<String, Value>) -> Fit {
    for name in &schema.forbid {
        if fields.contains_key(name) {
            return Fit::Shape(format!("поле `{name}` исключает эту ветвь"));
        }
    }
    // Каждое входное поле должно получить место: иначе молчаливая потеря поля.
    let mut taken: Vec<Option<(&str, &Value)>> = vec![None; schema.fields.len()];
    for (name, value) in fields {
        if schema.ignore.iter().any(|i| i == name) {
            continue;
        }
        match column_of(schema, name) {
            Some(i) => {
                if let Some((prev, _)) = taken[i] {
                    return Fit::Contract(format!(
                        "колонка `{}` задана дважды: `{prev}` и `{name}`",
                        schema.fields[i].name
                    ));
                }
                taken[i] = Some((name.as_str(), value));
            }
            None => return Fit::Shape(format!("поле `{name}` не объявлено")),
        }
    }
    let mut values = Vec::with_capacity(schema.fields.len());
    for (i, f) in schema.fields.iter().enumerate() {
        match taken[i] {
            Some((src, v)) => {
                if v.is_null() && !f.nullable {
                    return Fit::Contract(format!("колонка `{}`: NULL запрещён", f.name));
                }
                if !f.ty.accepts(v) {
                    return Fit::Contract(format!(
                        "колонка `{}` (вход `{src}`): ожидался тип {:?}, получено {}",
                        f.name,
                        f.ty,
                        brief(v)
                    ));
                }
                values.push(v.clone());
            }
            // Отсутствие свойства совместимо только по явному правилу `default`.
            None => match &f.default {
                Some(d) => values.push(d.clone()),
                None => return Fit::Shape(format!("нет поля `{}`", f.name)),
            },
        }
    }
    Fit::Ok(values)
}

/// Колонка по входному имени: точное имя раскладки или объявленный синоним.
fn column_of(schema: &BranchSchema, name: &str) -> Option<usize> {
    schema
        .fields
        .iter()
        .position(|f| f.name == name || f.aliases.iter().any(|a| a == name))
}

/// Проверка описания ветвей и коллизий имён. Пустой результат — описание годно.
pub fn check_branches(branches: &[BranchSchema]) -> Vec<String> {
    let mut errs: Vec<String> = Vec::new();
    if branches.is_empty() {
        errs.push("нет объявленных ветвей".to_string());
    }
    let mut seen: Vec<(i64, i64)> = Vec::new();
    for b in branches {
        let t = tag(b);
        if b.version < 0 {
            errs.push(format!("{t}: логическая метка отрицательна"));
        }
        if seen.contains(&(b.version, b.schema_version)) {
            errs.push(format!("{t}: формат описан дважды"));
        } else {
            seen.push((b.version, b.schema_version));
        }
        if b.table.trim().is_empty() {
            errs.push(format!("{t}: пустое имя физической таблицы"));
        }
        if b.version == DELETED_VERSION && !b.fields.is_empty() {
            errs.push(format!(
                "{t}: Deleted хранит только id и revision, колонки нагрузки запрещены"
            ));
        }
        let mut names: Vec<&str> = Vec::new();
        for f in &b.fields {
            let mut all: Vec<(&str, &str)> = vec![("колонка", f.name.as_str())];
            all.extend(f.aliases.iter().map(|a| ("синоним", a.as_str())));
            for (kind, n) in all {
                if n.is_empty() {
                    errs.push(format!("{t}: пустое имя ({kind})"));
                } else if RESERVED.contains(&n) {
                    errs.push(format!("{t}: {kind} `{n}` занимает служебное имя"));
                }
                if names.contains(&n) {
                    errs.push(format!("{t}: имя `{n}` объявлено дважды"));
                } else {
                    names.push(n);
                }
            }
            if let Some(d) = &f.default {
                if d.is_null() && !f.nullable {
                    errs.push(format!(
                        "{t}: колонка `{}`: default = null при nullable = false",
                        f.name
                    ));
                } else if !f.ty.accepts(d) {
                    errs.push(format!(
                        "{t}: колонка `{}`: default {} не соответствует типу {:?}",
                        f.name,
                        brief(d),
                        f.ty
                    ));
                }
            }
        }
        for n in &b.ignore {
            if names.contains(&n.as_str()) {
                errs.push(format!("{t}: `{n}` одновременно колонка и исключение"));
            }
        }
        for n in &b.forbid {
            if names.contains(&n.as_str()) {
                errs.push(format!("{t}: `{n}` одновременно колонка и запрет"));
            } else if b.ignore.contains(n) {
                errs.push(format!("{t}: `{n}` одновременно исключение и запрет"));
            }
        }
    }
    errs
}

fn tag(b: &BranchSchema) -> String {
    if b.version == DELETED_VERSION {
        format!("Deleted формат {}", b.schema_version)
    } else {
        format!("версия {} формат {}", b.version, b.schema_version)
    }
}

/// Выведенный тип значения для предложения формата.
fn infer_type(v: &Value) -> FieldType {
    match v {
        // По одному `null` тип не выводится: решение остаётся за TypeQL.
        Value::Null => FieldType::Json,
        Value::Bool(_) => FieldType::Bool,
        // Нецелое отдаём как Decimal: точность не теряем.
        Value::Number(n) => {
            if n.as_i64().is_some() {
                FieldType::Int
            } else {
                FieldType::Decimal
            }
        }
        Value::String(_) => {
            if FieldType::Timestamp.accepts(v) {
                FieldType::Timestamp
            } else {
                FieldType::Text
            }
        }
        Value::Array(_) | Value::Object(_) => FieldType::Json,
    }
}

fn shape_text(fields: &Map<String, Value>) -> String {
    if fields.is_empty() {
        return "нет полезных полей".to_string();
    }
    let mut parts: Vec<String> = fields
        .iter()
        .map(|(k, v)| format!("{k}={}", brief(v)))
        .collect();
    // Диагностика тоже воспроизводима независимо от порядка обхода `Map`.
    parts.sort();
    parts.join(", ")
}

/// Короткое представление значения для диагностики.
fn brief(v: &Value) -> String {
    let s = crate::physical::json_text(v);
    if s.chars().count() > 40 {
        let cut: String = s.chars().take(40).collect();
        format!("{cut}…")
    } else {
        s
    }
}

// ---------------------------------------------------------------------------
// Тесты
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Field, UnknownMode};
    use serde_json::json;

    fn f(name: &str, ty: FieldType) -> Field {
        Field {
            name: name.to_string(),
            ty,
            nullable: false,
            default: None,
            aliases: Vec::new(),
        }
    }

    fn nullable(mut f: Field) -> Field {
        f.nullable = true;
        f
    }

    fn with_default(mut f: Field, d: Value) -> Field {
        f.default = Some(d);
        f
    }

    fn with_aliases(mut f: Field, a: &[&str]) -> Field {
        f.aliases = a.iter().map(|s| s.to_string()).collect();
        f
    }

    fn branch(version: i64, schema_version: i64, fields: Vec<Field>) -> BranchSchema {
        BranchSchema {
            version,
            schema_version,
            table: format!("V{version}_{schema_version}"),
            fields,
            ignore: Vec::new(),
            forbid: Vec::new(),
        }
    }

    /// Запись как её видит движок для новой пары: метки уже сняты.
    fn rec(v: Value) -> Record {
        let mut r = Record::from_json(v).expect("разбор (id, revision)");
        r.take_labels().expect("метки");
        r
    }

    fn opts(m: MatchMode, u: UnknownMode) -> VersionOpts {
        VersionOpts {
            match_mode: m,
            unknown: u,
        }
    }

    fn latest(branches: Vec<BranchSchema>) -> Router {
        Router::checked(branches, opts(MatchMode::Latest, UnknownMode::Create)).expect("контракт")
    }

    fn strict(branches: Vec<BranchSchema>) -> Router {
        Router::checked(branches, opts(MatchMode::Strict, UnknownMode::Stop)).expect("контракт")
    }

    /// V1 — только сумма, V2 — сумма и скидка, 0 — Deleted.
    fn shop() -> Vec<BranchSchema> {
        vec![
            branch(
                2,
                1,
                vec![f("amount", FieldType::Int), f("discount", FieldType::Int)],
            ),
            branch(1, 1, vec![f("amount", FieldType::Int)]),
            branch(DELETED_VERSION, 1, vec![]),
        ]
    }

    fn values(r: &Routed) -> Vec<Value> {
        match r {
            Routed::Ok { values, .. } => values.clone(),
            other => panic!("ожидался Ok, получено {other:?}"),
        }
    }

    fn version(r: &Routed) -> i64 {
        match r {
            Routed::Ok { version, .. } => *version,
            other => panic!("ожидался Ok, получено {other:?}"),
        }
    }

    // -- основной выбор ------------------------------------------------------

    #[test]
    fn single_candidate() {
        let r = latest(shop());
        let out = r.route(&rec(json!({"id": 1, "revision": 5, "amount": 10})));
        assert_eq!(version(&out), 1);
        assert_eq!(values(&out), vec![json!(10)]);
    }

    #[test]
    fn extra_declared_field_selects_v2() {
        let r = latest(shop());
        let out = r.route(&rec(
            json!({"id": 1, "revision": 5, "amount": 10, "discount": 0}),
        ));
        assert_eq!(version(&out), 2);
        // Ноль — обычное значение, а не отсутствие.
        assert_eq!(values(&out), vec![json!(10), json!(0)]);
    }

    #[test]
    fn latest_takes_max_logical_label_not_registration_order() {
        // V2 объявлена первой и имеет меньший schema_version: выбор от этого не зависит.
        let branches = vec![
            branch(
                2,
                1,
                vec![with_default(f("amount", FieldType::Int), json!(0))],
            ),
            branch(
                1,
                7,
                vec![with_default(f("amount", FieldType::Int), json!(0))],
            ),
        ];
        let out = latest(branches).route(&rec(json!({"id": 1, "revision": 5, "amount": 3})));
        assert_eq!(version(&out), 2);
    }

    #[test]
    fn latest_picks_newest_layout_of_same_branch() {
        let branches = vec![
            branch(1, 1, vec![f("amount", FieldType::Int)]),
            branch(1, 4, vec![f("amount", FieldType::Int)]),
        ];
        let out = latest(branches).route(&rec(json!({"id": 1, "revision": 5, "amount": 3})));
        match out {
            Routed::Ok { schema_version, .. } => assert_eq!(schema_version, 4),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn strict_stops_ambiguous_record() {
        // Обе ветви принимают запись: у V2 скидка имеет default.
        let branches = vec![
            branch(1, 1, vec![f("amount", FieldType::Int)]),
            branch(
                2,
                1,
                vec![
                    f("amount", FieldType::Int),
                    with_default(f("discount", FieldType::Int), json!(0)),
                ],
            ),
        ];
        match strict(branches).route(&rec(json!({"id": 1, "revision": 5, "amount": 3}))) {
            Routed::Ambiguous { versions, .. } => assert_eq!(versions, vec![1, 2]),
            other => panic!("ожидалась неоднозначность, получено {other:?}"),
        }
    }

    #[test]
    fn strict_allows_single_candidate() {
        let out = strict(shop()).route(&rec(json!({"id": 1, "revision": 5, "amount": 3})));
        assert_eq!(version(&out), 1);
    }

    #[test]
    fn old_pair_shape_still_routes_to_v1_after_v2_appeared() {
        // README: ранее неизвестная пара от старого клиента допустима как V1.
        let out = latest(shop()).route(&rec(json!({"id": 9, "revision": 12, "amount": 100})));
        assert_eq!(version(&out), 1);
    }

    // -- явные метки ---------------------------------------------------------

    #[test]
    fn explicit_label_checks_only_that_branch() {
        let r = latest(shop());
        let out = r.route(&rec(
            json!({"id": 1, "revision": 5, "_version": 2, "amount": 1, "discount": 2}),
        ));
        assert_eq!(version(&out), 2);
        assert_eq!(values(&out), vec![json!(1), json!(2)]);
    }

    #[test]
    fn explicit_label_does_not_fall_back_to_other_branch() {
        // Форма подошла бы V1, но метка требует V2 — молча подменять ветвь нельзя.
        let r = latest(shop());
        match r.route(&rec(
            json!({"id": 1, "revision": 5, "_version": 2, "amount": 1}),
        )) {
            Routed::Unknown(why) => assert!(why.contains("версии 2"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn explicit_label_of_undeclared_branch_is_unknown() {
        let r = latest(shop());
        match r.route(&rec(
            json!({"id": 1, "revision": 5, "_version": 9, "amount": 1}),
        )) {
            Routed::Unknown(why) => assert!(why.contains("не объявлена"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn deleted_label_routes_to_branch_zero() {
        let r = latest(shop());
        let out = r.route(&rec(json!({"id": 7, "revision": 20, "_deleted": true})));
        assert_eq!(version(&out), 0);
        assert!(values(&out).is_empty());
    }

    #[test]
    fn explicit_zero_version_is_the_same_as_deleted() {
        let out = latest(shop()).route(&rec(json!({"id": 7, "revision": 21, "_version": 0})));
        assert_eq!(version(&out), 0);
    }

    #[test]
    fn deleted_with_payload_is_invalid() {
        let r = latest(shop());
        match r.route(&rec(
            json!({"id": 7, "revision": 22, "_deleted": true, "amount": 5}),
        )) {
            Routed::Invalid(why) => assert!(why.contains("Deleted"), "{why}"),
            other => panic!("ожидалась ошибка контракта, получено {other:?}"),
        }
    }

    #[test]
    fn empty_payload_never_becomes_deletion() {
        // Исчезновение свойств не даёт ложного удаления: ветвь 0 только по метке.
        let r = latest(shop());
        match r.route(&rec(json!({"id": 7, "revision": 23}))) {
            Routed::Unknown(why) => assert!(!why.contains("Deleted формат"), "{why}"),
            other => panic!("ожидалась неизвестная форма, получено {other:?}"),
        }
    }

    #[test]
    fn conflicting_labels_are_rejected_by_model() {
        // Конфликт `_deleted` + `_version` ловится при снятии меток, до маршрутизации.
        let mut r =
            Record::from_json(json!({"id": 1, "revision": 2, "_deleted": true, "_version": 1}))
                .expect("ключ");
        assert!(r.take_labels().is_err());
    }

    // -- отсутствие, null, ноль, новые поля ---------------------------------

    #[test]
    fn missing_property_without_default_is_not_silently_lost() {
        let r = latest(shop());
        match r.route(&rec(json!({"id": 1, "revision": 5}))) {
            Routed::Unknown(why) => assert!(why.contains("нет поля `amount`"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn missing_property_with_default_is_filled() {
        let b = vec![branch(
            1,
            2,
            vec![
                f("amount", FieldType::Int),
                with_default(f("discount", FieldType::Int), json!(0)),
            ],
        )];
        let out = latest(b).route(&rec(json!({"id": 1, "revision": 5, "amount": 7})));
        assert_eq!(values(&out), vec![json!(7), json!(0)]);
    }

    #[test]
    fn explicit_null_differs_from_absence() {
        let b = vec![branch(
            1,
            2,
            vec![
                f("amount", FieldType::Int),
                with_default(f("discount", FieldType::Int), json!(0)),
            ],
        )];
        match latest(b).route(&rec(
            json!({"id": 1, "revision": 5, "amount": 7, "discount": null}),
        )) {
            Routed::Invalid(why) => assert!(why.contains("NULL запрещён"), "{why}"),
            other => panic!("явный null не равен отсутствию: {other:?}"),
        }
    }

    #[test]
    fn null_allowed_for_nullable_column() {
        let b = vec![branch(1, 1, vec![nullable(f("note", FieldType::Text))])];
        let out = latest(b).route(&rec(json!({"id": 1, "revision": 5, "note": null})));
        assert_eq!(values(&out), vec![Value::Null]);
    }

    #[test]
    fn zero_empty_string_and_false_are_values() {
        let b = vec![branch(
            1,
            1,
            vec![
                f("amount", FieldType::Int),
                f("note", FieldType::Text),
                f("paid", FieldType::Bool),
            ],
        )];
        let out = latest(b).route(&rec(
            json!({"id": 1, "revision": 5, "amount": 0, "note": "", "paid": false}),
        ));
        assert_eq!(values(&out), vec![json!(0), json!(""), json!(false)]);
    }

    #[test]
    fn new_meaningful_field_is_not_dropped() {
        let r = latest(shop());
        match r.route(&rec(
            json!({"id": 1, "revision": 5, "amount": 1, "coupon": "X"}),
        )) {
            Routed::Unknown(why) => assert!(why.contains("`coupon` не объявлено"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn ignored_field_does_not_block_branch_and_does_not_reach_payload() {
        let mut b = branch(1, 1, vec![f("amount", FieldType::Int)]);
        b.ignore = vec!["_loaded_at".to_string()];
        let out = latest(vec![b]).route(&rec(
            json!({"id": 1, "revision": 5, "amount": 1, "_loaded_at": "2026-12-15T00:00:00Z"}),
        ));
        assert_eq!(values(&out), vec![json!(1)]);
    }

    #[test]
    fn forbidden_field_excludes_branch() {
        let mut v1 = branch(
            1,
            1,
            vec![with_default(f("amount", FieldType::Int), json!(0))],
        );
        v1.forbid = vec!["discount".to_string()];
        let v2 = branch(
            2,
            1,
            vec![f("amount", FieldType::Int), f("discount", FieldType::Int)],
        );
        let out = latest(vec![v1, v2]).route(&rec(
            json!({"id": 1, "revision": 5, "amount": 1, "discount": 2}),
        ));
        assert_eq!(version(&out), 2);
    }

    // -- типы и точность -----------------------------------------------------

    #[test]
    fn wrong_type_is_invalid() {
        let r = latest(vec![branch(1, 1, vec![f("amount", FieldType::Int)])]);
        match r.route(&rec(json!({"id": 1, "revision": 5, "amount": "10"}))) {
            Routed::Invalid(why) => assert!(why.contains("ожидался тип Int"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn fractional_number_is_not_an_int() {
        let r = latest(vec![branch(1, 1, vec![f("amount", FieldType::Int)])]);
        assert!(matches!(
            r.route(&rec(json!({"id": 1, "revision": 5, "amount": 1.5}))),
            Routed::Invalid(_)
        ));
    }

    #[test]
    fn big_integer_beyond_i64_is_not_an_int_but_is_a_decimal() {
        let big: Value = serde_json::from_str("9007199254740993000000000000").expect("число");
        let int_branch = latest(vec![branch(1, 1, vec![f("amount", FieldType::Int)])]);
        let dec_branch = latest(vec![branch(1, 1, vec![f("amount", FieldType::Decimal)])]);
        let mut r = rec(json!({"id": 1, "revision": 5}));
        r.fields.insert("amount".to_string(), big.clone());
        assert!(matches!(int_branch.route(&r), Routed::Invalid(_)));
        assert_eq!(values(&dec_branch.route(&r)), vec![big]);
    }

    #[test]
    fn timestamp_precision_is_checked() {
        let r = latest(vec![branch(1, 1, vec![f("at", FieldType::Timestamp)])]);
        let good = r.route(&rec(
            json!({"id": 1, "revision": 5, "at": "2026-12-15T10:15:00.123456789Z"}),
        ));
        assert_eq!(version(&good), 1);
        // Десять знаков доли секунды были бы молча усечены.
        match r.route(&rec(
            json!({"id": 1, "revision": 5, "at": "2026-12-15T10:15:00.1234567891Z"}),
        )) {
            Routed::Invalid(why) => assert!(why.contains("Timestamp"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn contract_violation_wins_over_unknown_shape() {
        // V1 совпала по составу полей, но значение нарушает контракт;
        // V2 просто другая форма. Это ошибка данных, а не заявка на новый формат.
        let r = latest(shop());
        match r.route(&rec(json!({"id": 1, "revision": 5, "amount": null}))) {
            Routed::Invalid(why) => assert!(why.contains("NULL запрещён"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn fitting_branch_wins_over_failing_branch() {
        let branches = vec![
            branch(1, 1, vec![f("amount", FieldType::Int)]),
            branch(2, 1, vec![f("amount", FieldType::Text)]),
        ];
        let out = latest(branches).route(&rec(json!({"id": 1, "revision": 5, "amount": 7})));
        assert_eq!(version(&out), 1);
    }

    // -- сопоставление колонок ----------------------------------------------

    #[test]
    fn alias_maps_input_name_to_registered_layout() {
        let b = vec![branch(
            1,
            3,
            vec![with_aliases(
                f("amount", FieldType::Int),
                &["AMOUNT", "sum"],
            )],
        )];
        let r = latest(b);
        assert_eq!(
            values(&r.route(&rec(json!({"id": 1, "revision": 5, "sum": 4})))),
            vec![json!(4)]
        );
        assert_eq!(
            values(&r.route(&rec(json!({"id": 1, "revision": 5, "AMOUNT": 4})))),
            vec![json!(4)]
        );
    }

    #[test]
    fn alias_and_canonical_name_together_are_invalid() {
        let b = vec![branch(
            1,
            3,
            vec![with_aliases(f("amount", FieldType::Int), &["AMOUNT"])],
        )];
        match latest(b).route(&rec(
            json!({"id": 1, "revision": 5, "amount": 4, "AMOUNT": 5}),
        )) {
            Routed::Invalid(why) => assert!(why.contains("дважды"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn column_names_are_case_sensitive() {
        let r = latest(vec![branch(1, 1, vec![f("amount", FieldType::Int)])]);
        assert!(matches!(
            r.route(&rec(json!({"id": 1, "revision": 5, "Amount": 1}))),
            Routed::Unknown(_)
        ));
    }

    #[test]
    fn values_follow_declared_column_order() {
        let b = vec![branch(
            1,
            1,
            vec![
                f("b", FieldType::Int),
                f("a", FieldType::Int),
                f("c", FieldType::Int),
            ],
        )];
        // Во входе порядок другой: раскладку задаёт только схема.
        let out = latest(b).route(&rec(
            json!({"id": 1, "revision": 5, "a": 1, "b": 2, "c": 3}),
        ));
        assert_eq!(values(&out), vec![json!(2), json!(1), json!(3)]);
    }

    // -- описание контракта и коллизии --------------------------------------

    #[test]
    fn duplicate_format_is_a_contract_error() {
        let errs = check_branches(&[
            branch(1, 1, vec![f("amount", FieldType::Int)]),
            branch(1, 1, vec![f("amount", FieldType::Text)]),
        ]);
        assert!(errs.iter().any(|e| e.contains("описан дважды")), "{errs:?}");
    }

    #[test]
    fn deleted_branch_with_columns_is_a_contract_error() {
        let errs = check_branches(&[branch(0, 1, vec![f("amount", FieldType::Int)])]);
        assert!(errs.iter().any(|e| e.contains("Deleted")), "{errs:?}");
    }

    #[test]
    fn reserved_and_duplicate_names_are_contract_errors() {
        let errs = check_branches(&[branch(
            1,
            1,
            vec![
                f("id", FieldType::Int),
                with_aliases(f("amount", FieldType::Int), &["amount"]),
                f("sum", FieldType::Int),
            ],
        )]);
        assert!(errs.iter().any(|e| e.contains("служебное имя")), "{errs:?}");
        assert!(
            errs.iter().any(|e| e.contains("объявлено дважды")),
            "{errs:?}"
        );
    }

    #[test]
    fn alias_colliding_with_another_column_is_a_contract_error() {
        let errs = check_branches(&[branch(
            1,
            1,
            vec![
                f("amount", FieldType::Int),
                with_aliases(f("total", FieldType::Int), &["amount"]),
            ],
        )]);
        assert!(
            errs.iter().any(|e| e.contains("`amount` объявлено дважды")),
            "{errs:?}"
        );
    }

    #[test]
    fn ignore_and_forbid_collisions_are_contract_errors() {
        let mut b = branch(1, 1, vec![f("amount", FieldType::Int)]);
        b.ignore = vec!["amount".to_string(), "tech".to_string()];
        b.forbid = vec!["tech".to_string()];
        let errs = check_branches(&[b]);
        assert!(
            errs.iter().any(|e| e.contains("колонка и исключение")),
            "{errs:?}"
        );
        assert!(
            errs.iter().any(|e| e.contains("исключение и запрет")),
            "{errs:?}"
        );
    }

    #[test]
    fn bad_default_is_a_contract_error() {
        let errs = check_branches(&[branch(
            1,
            1,
            vec![
                with_default(f("amount", FieldType::Int), json!("нет")),
                with_default(f("note", FieldType::Text), Value::Null),
            ],
        )]);
        assert!(
            errs.iter().any(|e| e.contains("не соответствует типу")),
            "{errs:?}"
        );
        assert!(
            errs.iter().any(|e| e.contains("default = null")),
            "{errs:?}"
        );
    }

    #[test]
    fn broken_contract_rejects_every_record_and_writes_nothing() {
        let r = Router::new(
            vec![branch(0, 1, vec![f("amount", FieldType::Int)])],
            opts(MatchMode::Latest, UnknownMode::Create),
        );
        assert!(!r.contract_errors().is_empty());
        assert!(matches!(
            r.route(&rec(json!({"id": 1, "revision": 5, "amount": 1}))),
            Routed::Invalid(_)
        ));
        assert!(
            Router::checked(
                vec![branch(0, 1, vec![f("amount", FieldType::Int)])],
                opts(MatchMode::Latest, UnknownMode::Create)
            )
            .is_err()
        );
    }

    #[test]
    fn empty_branch_list_is_a_contract_error() {
        assert!(!check_branches(&[]).is_empty());
    }

    // -- форма для регистрации ----------------------------------------------

    #[test]
    fn shape_describes_record_without_technical_labels() {
        let r = latest(shop());
        let mut record = rec(json!({"id": 1, "revision": 5, "amount": 1, "coupon": "X"}));
        // Метки уже сняты; добавим их снова, чтобы проверить фильтр.
        record.fields.insert(F_VERSION.to_string(), json!(3));
        let shape = r.shape(&record);
        assert_eq!(
            shape,
            vec![
                ("amount".to_string(), FieldType::Int),
                ("coupon".to_string(), FieldType::Text),
            ]
        );
    }

    #[test]
    fn shape_infers_types_conservatively() {
        let r = latest(shop());
        let record = rec(json!({
            "id": 1, "revision": 5,
            "a": 1, "b": 1.5, "c": "текст", "d": "2026-12-15T10:15:00Z",
            "e": true, "g": null, "h": {"x": 1}
        }));
        let shape: std::collections::BTreeMap<String, FieldType> =
            r.shape(&record).into_iter().collect();
        assert_eq!(shape["a"], FieldType::Int);
        assert_eq!(shape["b"], FieldType::Decimal);
        assert_eq!(shape["c"], FieldType::Text);
        assert_eq!(shape["d"], FieldType::Timestamp);
        assert_eq!(shape["e"], FieldType::Bool);
        assert_eq!(shape["g"], FieldType::Json);
        assert_eq!(shape["h"], FieldType::Json);
    }
}
