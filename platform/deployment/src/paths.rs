use std::path::{Path, PathBuf};

/// Locate xg-go's user data directory using the XDG data home.
pub fn xg_go_data_dir(xdg_data_home: Option<&Path>, home: Option<&Path>) -> Option<PathBuf> {
    xdg_data_home
        .filter(|path| path.is_absolute())
        .map(|path| path.join("xg-go"))
        .or_else(|| {
            home.filter(|path| path.is_absolute())
                .map(|path| path.join(".local/share/xg-go"))
        })
}
