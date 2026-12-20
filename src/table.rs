/// Destination table metadata passed from ETL operators to sinks.
#[derive(Clone, Debug)]
pub struct Table {
    name: String,
    streamable: bool,
}

impl Table {
    /// A table that only receives insertions and can be written as batches arrive.
    pub fn streamable(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            streamable: true,
        }
    }

    /// A table that may receive `update_valid_to` batches and must be buffered
    /// until commit by sinks that cannot update rows in place.
    pub fn buffered(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            streamable: false,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn is_streamable(&self) -> bool {
        self.streamable
    }
}
