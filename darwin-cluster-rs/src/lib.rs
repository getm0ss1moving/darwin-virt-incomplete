use std::error::Error;
use std::io;

pub mod allocation;
pub mod app_service;
pub mod bundle;
pub mod catalog;
pub mod deploy;
mod digest;
pub mod dpk_archive;
pub mod dpk_corpus;
pub mod installer;
pub mod journal;
pub mod lifecycle;
pub mod node_client;
pub mod output;
pub mod recipe;
pub mod reconcile;
pub mod registry;
pub mod rpc;
pub mod runtime;
pub mod task_service;
#[cfg(test)]
pub(crate) mod test_support;
pub mod time_domain;
pub mod wire_diff;

pub type DynError = Box<dyn Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, DynError>;

pub(crate) fn invalid_data(message: impl Into<String>) -> DynError {
    Box::new(io::Error::new(io::ErrorKind::InvalidData, message.into()))
}

pub(crate) fn invalid_input(message: impl Into<String>) -> DynError {
    Box::new(io::Error::new(io::ErrorKind::InvalidInput, message.into()))
}
