//! TypeQL Sync — загрузчик входов истории TypeQL.
//!
//! Загрузчик сверяет пары с опубликованной историей и сохраняет локальную
//! позицию после проверки квитанции о публикации дельты.

pub mod config;
pub mod destination;
pub mod engine;
pub mod local;
pub mod model;
pub mod physical;
pub mod protocol;
/// Публикация готового черновика батча через TypeQL Server.
#[cfg(feature = "http")]
pub mod publish;
pub mod routing;
pub mod source;

pub use model::{
    Backend, CheckpointStore, Config, InputStore, Job, JobReport, Outcome, Publisher, Stats,
};

#[cfg(feature = "http")]
pub mod snowflake;
pub mod stage;
