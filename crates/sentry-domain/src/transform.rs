use serde::{Deserialize, Serialize};

pub const TRANSFORM_VERSION: u16 = 1;

pub fn default_transform_version() -> u16 {
    TRANSFORM_VERSION
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Transform {
    #[default]
    Rows,
    Count {
        min_count: u32,
    },
    GroupCount {
        by: String,
        min_group_size: u32,
    },
}

impl Transform {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Rows => "rows",
            Self::Count { .. } => "count",
            Self::GroupCount { .. } => "group_count",
        }
    }
}
