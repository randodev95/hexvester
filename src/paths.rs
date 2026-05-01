use std::path::PathBuf;
use std::fs;

pub fn get_base_dir() -> PathBuf {
    let mut path = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
    path.push(".hexvester");
    if !path.exists() {
        fs::create_dir_all(&path).expect("Failed to create hexvester home directory");
    }
    path
}

pub fn get_db_path() -> String {
    let mut path = get_base_dir();
    path.push("hexvester.db");
    path.to_string_lossy().to_string()
}

pub fn get_pid_path() -> PathBuf {
    let mut path = get_base_dir();
    path.push("hexvester.pid");
    path
}

pub fn get_log_path() -> PathBuf {
    let mut path = get_base_dir();
    path.push("hexvester.log");
    path
}

pub fn get_data_dir() -> PathBuf {
    let mut path = get_base_dir();
    path.push("data");
    if !path.exists() {
        fs::create_dir_all(&path).expect("Failed to create data directory");
    }
    path
}
