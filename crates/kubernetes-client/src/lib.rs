//! A minimal Kubernetes API client: lists and watches the `ConfigMaps` and
//! `Secrets` of one namespace.

mod client;
mod connection;
mod error;
mod object;

pub use crate::client::Client;
pub use crate::connection::Connection;
pub use crate::error::Error;
pub use crate::object::{Kind, Object, ObjectList, Query, Selector};
