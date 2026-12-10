use std::fs;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Config {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth: Option<crate::oauth::Credentials>,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default, rename = "database", alias = "default_database")]
    pub default_database: Option<String>,
    #[serde(default)]
    pub default_organization: Option<String>,
    #[serde(default, rename = "cluster", alias = "default_cluster")]
    pub default_cluster: Option<String>,
    /// IDs saved next to the default names, so requests skip name lookups and
    /// survive renames. Absent in configs written before IDs were saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_organization_id: Option<String>,
    #[serde(
        default,
        rename = "cluster_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub default_cluster_id: Option<String>,
}

impl Config {
    pub fn set_default_organization(&mut self, name: Option<String>, id: Option<String>) {
        self.default_organization = name;
        self.default_organization_id = id;
    }

    pub fn same_default_scope(&self, other: &Self) -> bool {
        self.default_organization == other.default_organization
            && self.default_organization_id == other.default_organization_id
            && self.default_cluster == other.default_cluster
            && self.default_cluster_id == other.default_cluster_id
    }

    /// Store the chosen cluster together with its owner. Without a fresh ID,
    /// reuse a saved one only while its name and parent still match.
    pub fn select_scope(
        &mut self,
        organization: Option<&str>,
        cluster: Option<&str>,
        (organization_id, cluster_id): (Option<String>, Option<String>),
    ) {
        let organization_id = organization_id
            .or_else(|| organization.and_then(|name| self.saved_organization_id(name)));
        let same_owner = match (&self.default_organization_id, &organization_id) {
            (Some(saved), Some(selected)) => saved == selected,
            _ => self.default_organization.as_deref() == organization,
        };
        if !same_owner {
            self.default_cluster_id = None;
        }
        self.set_default_organization(organization.map(str::to_owned), organization_id);
        if let Some(cluster) = cluster {
            let cluster_id = cluster_id.or_else(|| self.saved_cluster_id(cluster));
            self.set_default_cluster(Some(cluster.to_owned()), cluster_id);
        }
    }

    /// The saved ID for `name`, for when a fresh lookup could not confirm it.
    pub fn saved_organization_id(&self, name: &str) -> Option<String> {
        self.default_organization
            .as_deref()
            .filter(|saved| *saved == name)
            .and(self.default_organization_id.clone())
    }

    pub fn saved_cluster_id(&self, name: &str) -> Option<String> {
        self.default_cluster
            .as_deref()
            .filter(|saved| *saved == name)
            .and(self.default_cluster_id.clone())
    }

    pub fn set_default_cluster(&mut self, name: Option<String>, id: Option<String>) {
        self.default_cluster = name;
        self.default_cluster_id = id;
    }
}

fn config_path() -> Result<PathBuf> {
    let dir = dirs_fallback().context("cannot determine config directory")?;
    Ok(dir.join("config.json"))
}

pub fn path() -> Result<PathBuf> {
    config_path()
}

/// Returns ~/.config/rtree on Unix, or an equivalent on other platforms.
fn dirs_fallback() -> Option<PathBuf> {
    if let Ok(home) = std::env::var("HOME") {
        Some(PathBuf::from(home).join(".config").join("rtree"))
    } else {
        None
    }
}

pub fn load() -> Result<Config> {
    let path = config_path()?;
    if !path.exists() {
        return Ok(Config::default());
    }
    let data = fs::read_to_string(&path).context("failed to read config file")?;
    let cfg: Config = serde_json::from_str(&data).context("invalid config JSON")?;
    Ok(cfg)
}

/// The stable sidecar lock survives atomic replacement of config.json.
/// Hold it across every read-modify-write, especially refresh-token rotation.
pub fn lock() -> Result<fs::File> {
    let path = config_path()?.with_extension("lock");
    fs::create_dir_all(path.parent().context("config path has no parent")?)
        .context("failed to create config directory")?;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    file.lock().context("failed to lock CLI config")?;
    Ok(file)
}

pub fn save(cfg: &Config) -> Result<()> {
    let path = config_path()?;
    let parent = path.parent().context("config path has no parent")?;
    fs::create_dir_all(parent).context("failed to create config directory")?;
    use std::io::Write;
    // Tempfiles start private and rename atomically, including during refresh rotation.
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    file.write_all(serde_json::to_string_pretty(cfg)?.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist(&path)
        .context("failed to replace config file")?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Config;

    #[test]
    fn old_config_with_default_database_still_deserializes() {
        let old = r#"{
  "default_database": "analytics"
}"#;
        let cfg: Config = serde_json::from_str(old).expect("old config should parse");
        assert_eq!(cfg.default_database.as_deref(), Some("analytics"));
    }

    #[test]
    fn config_serializes_database_key() {
        let cfg = Config {
            default_database: Some("analytics".to_string()),
            ..Config::default()
        };
        let json = serde_json::to_value(&cfg).expect("config should serialize");

        assert_eq!(json["database"], "analytics");
        assert!(json.get("default_database").is_none());
    }

    #[test]
    fn new_config_with_default_organization_deserializes() {
        let new_cfg = r#"{
  "default_organization": "team_alpha"
}"#;
        let cfg: Config = serde_json::from_str(new_cfg).expect("new config should parse");
        assert_eq!(cfg.default_organization.as_deref(), Some("team_alpha"));
    }

    #[test]
    fn saved_ids_are_only_reused_for_the_same_name() {
        let cfg = Config {
            default_organization: Some("team".into()),
            default_organization_id: Some("org-id".into()),
            default_cluster: Some("prod".into()),
            default_cluster_id: Some("cluster-id".into()),
            ..Config::default()
        };
        assert_eq!(cfg.saved_organization_id("team").as_deref(), Some("org-id"));
        assert_eq!(cfg.saved_organization_id("other"), None);
        assert_eq!(cfg.saved_cluster_id("prod").as_deref(), Some("cluster-id"));
        assert_eq!(cfg.saved_cluster_id("other"), None);
    }

    #[test]
    fn ids_round_trip_next_to_the_names() {
        let cfg = Config {
            default_organization: Some("team".into()),
            default_organization_id: Some("org-id".into()),
            default_cluster: Some("prod".into()),
            default_cluster_id: Some("cluster-id".into()),
            ..Config::default()
        };
        let json = serde_json::to_value(&cfg).unwrap();
        assert_eq!(json["default_organization_id"], "org-id");
        assert_eq!(json["cluster_id"], "cluster-id");
        let back: Config = serde_json::from_value(json).unwrap();
        assert_eq!(back.default_organization_id.as_deref(), Some("org-id"));
        assert_eq!(back.default_cluster_id.as_deref(), Some("cluster-id"));
    }

    #[test]
    fn missing_ids_are_not_written_and_old_configs_load_without_them() {
        let old: Config =
            serde_json::from_str(r#"{"default_organization":"team","cluster":"prod"}"#).unwrap();
        assert_eq!(old.default_organization.as_deref(), Some("team"));
        assert!(old.default_organization_id.is_none());
        assert!(old.default_cluster_id.is_none());
        let json = serde_json::to_value(&old).unwrap();
        assert!(json.get("default_organization_id").is_none());
        assert!(json.get("cluster_id").is_none());
    }

    #[test]
    fn setting_a_default_replaces_or_clears_its_id() {
        let mut cfg = Config::default();
        cfg.set_default_organization(Some("team".into()), Some("org-id".into()));
        cfg.set_default_organization(Some("other".into()), None);
        assert_eq!(cfg.default_organization.as_deref(), Some("other"));
        assert!(cfg.default_organization_id.is_none());
        cfg.set_default_cluster(Some("prod".into()), Some("cluster-id".into()));
        cfg.set_default_cluster(None, None);
        assert!(cfg.default_cluster.is_none() && cfg.default_cluster_id.is_none());
    }

    #[test]
    fn config_serializes_cluster_key() {
        let cfg = Config {
            default_cluster: Some("production".to_string()),
            ..Config::default()
        };
        let json = serde_json::to_value(&cfg).expect("config should serialize");

        assert_eq!(json["cluster"], "production");
        assert!(json.get("default_cluster").is_none());
    }

    #[test]
    fn old_default_cluster_key_still_deserializes() {
        let cfg: Config = serde_json::from_str(r#"{"default_cluster":"production"}"#)
            .expect("old default_cluster key should deserialize");
        assert_eq!(cfg.default_cluster.as_deref(), Some("production"));
    }
}
