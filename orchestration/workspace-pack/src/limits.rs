use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkspaceLimits {
    pub archive_max_bytes: Option<u64>,
    pub content_max_bytes: Option<u64>,
    pub file_max_bytes: Option<u64>,
    pub max_files: Option<usize>,
    pub git_index_max_bytes: Option<u64>,
    pub git_auxiliary_file_max_bytes: Option<u64>,
    pub git_metadata_max_bytes: Option<u64>,
    pub git_max_entries: Option<usize>,
    pub git_max_depth: Option<usize>,
    pub diff_max_bytes: Option<u64>,
    pub diff_max_files: Option<usize>,
}

impl WorkspaceLimits {
    pub fn validate(self) -> Result<(), &'static str> {
        if [
            self.archive_max_bytes,
            self.content_max_bytes,
            self.file_max_bytes,
            self.git_index_max_bytes,
            self.git_auxiliary_file_max_bytes,
            self.git_metadata_max_bytes,
            self.diff_max_bytes,
        ]
        .contains(&Some(0))
            || [
                self.max_files,
                self.git_max_entries,
                self.git_max_depth,
                self.diff_max_files,
            ]
            .contains(&Some(0))
        {
            return Err("Workspace limits must be positive");
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct WorkspaceLimitExceeded {
    pub parameter: &'static str,
    pub limit: u64,
    pub actual: u64,
}

impl std::fmt::Display for WorkspaceLimitExceeded {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "workspace.{}={}, actual={}",
            self.parameter, self.limit, self.actual
        )
    }
}

impl std::error::Error for WorkspaceLimitExceeded {}
