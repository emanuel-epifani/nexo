//! Streams known to this broker, with their groups. Only the writer thread
//! changes the catalog, right after the matching commit.

use std::sync::Arc;

use dashmap::DashMap;

use crate::brokers::stream::domain::definition::StreamConfig;
use crate::brokers::stream::domain::group::Group;
use crate::brokers::stream::domain::log::Log;

pub type Catalog = DashMap<String, Arc<Stream>>;

pub struct Stream {
    pub name: String,
    pub config: StreamConfig,
    pub log: Arc<Log>,
    pub groups: DashMap<String, Arc<Group>>,
}

impl Stream {
    pub fn new(name: String, config: StreamConfig, log: Log) -> Self {
        Self {
            name,
            config,
            log: Arc::new(log),
            groups: DashMap::new(),
        }
    }

    pub fn add_group(&self, id: i64, name: String) {
        let group = Group::new(id, &self.config, Arc::clone(&self.log));
        self.groups.insert(name, Arc::new(group));
    }
}
