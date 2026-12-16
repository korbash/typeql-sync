//! TypeQL Sync — загрузчик входов истории TypeQL.
//!
//! Один продукт с одним назначением. Поток работы: окно принятых пар у TypeQL,
//! чтение источника страницами, пропуск известных пар `(id, revision)`,
//! выбор ветви для новых состояний, запись крупными блоками, приём поставки.
//! Собственной постоянной БД прогресса у загрузчика нет.

pub mod config;
pub mod destination;
pub mod engine;
pub mod local;
pub mod model;
pub mod physical;
/// Публикация готового черновика батча через TypeQL Server.
#[cfg(feature = "http")]
pub mod publish;
pub mod routing;
pub mod source;

pub use model::{Config, Job, JobReport, Outcome, Stats, Typeql};
