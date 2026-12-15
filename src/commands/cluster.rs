use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use comfy_table::{Cell, CellAlignment};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::table_output::new_cli_table;
use crate::cli::ClusterSizeArg;
use crate::client::{ApiClient, UnavailableRegion};
use crate::cluster_identity::ClusterIdentityArgs;
use crate::config::{self, Config};
use crate::output;
use crate::s3_storage::{format_storage, S3StorageArgs, S3StorageMetadata};

#[derive(Deserialize)]
struct ListClustersResponse {
    organization: Option<OrganizationRef>,
    clusters: Vec<ClusterItem>,
    #[serde(default)]
    unavailable_regions: Vec<UnavailableRegion>,
}

#[derive(Deserialize)]
struct OrganizationRef {
    name: String,
}

#[derive(Clone, Deserialize)]
struct ClusterSizeItem {
    cpu_cores: u32,
    memory_gib: u32,
}

#[derive(Deserialize)]
struct ClusterSizesResponse {
    sizes: Vec<ClusterSizeItem>,
}

#[derive(Clone, Deserialize, Serialize)]
struct ClusterItem {
    id: String,
    name: String,
    created_at: String,
    status: ClusterStatus,
    resources: Option<ClusterResources>,
    can_pause: bool,
    can_resume: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    can_delete: Option<bool>,
    #[serde(default)]
    s3_storage: Option<S3StorageMetadata>,
    #[serde(default)]
    s3_storage_access: Option<S3StorageAccess>,
    idle_timeout_minutes: u64,
}

#[derive(Clone, Deserialize, Serialize)]
struct S3StorageAccess {
    external_id: String,
    resource_tag: String,
}

#[derive(Clone, Deserialize, Serialize)]
struct ClusterStatus {
    phase: String,
    ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    severity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    setup_step: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
struct ClusterResources {
    shards: u32,
    replicas: u32,
    cpu_cores_per_replica: Option<f64>,
    memory_bytes_per_replica: Option<u64>,
}

#[derive(Clone, Copy)]
enum LifecycleAction {
    Stop,
    Resume,
}

impl LifecycleAction {
    fn path_segment(self) -> &'static str {
        match self {
            Self::Stop => "stop",
            Self::Resume => "resume",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Stop => "Stop",
            Self::Resume => "Resume",
        }
    }
}

#[derive(Deserialize)]
struct DeleteClusterResponse {
    deleted: bool,
}

fn is_default_cluster(cfg: &Config, name: &str, cluster_id: &str) -> bool {
    match cfg.default_cluster_id.as_deref() {
        Some(saved_id) => saved_id == cluster_id,
        None => {
            matches!(cfg.default_cluster.as_deref(), Some(current) if current == name || current == cluster_id)
        }
    }
}

fn rename_default_cluster(cfg: &mut Config, old_name: &str, cluster_id: &str, new_name: &str) {
    if is_default_cluster(cfg, old_name, cluster_id) {
        cfg.set_default_cluster(Some(new_name.to_string()), Some(cluster_id.to_string()));
    }
}

fn clear_default_cluster_if_deleted(cfg: &mut Config, name: &str, cluster_id: &str) {
    if is_default_cluster(cfg, name, cluster_id) {
        cfg.set_default_cluster(None, None);
    }
}

pub fn create(
    client: &ApiClient,
    options: ClusterCreateOptions<'_>,
    json_mode: bool,
) -> Result<()> {
    let s3_storage = options.s3_storage.to_json()?;
    let placement_client = client.for_region(options.region_id)?;
    let (_, sizes) = load_cluster_sizes(&placement_client)?;
    let (min_index, min_size) = resolve_cluster_size(&sizes.sizes, options.min_size)?;
    let (max_index, max_size) = options
        .max_size
        .map(|size| resolve_cluster_size(&sizes.sizes, size))
        .transpose()?
        .unwrap_or((min_index, min_size));
    if max_index < min_index {
        anyhow::bail!("Maximum size must be at least as large as the minimum size");
    }

    let mut body = create_request_body(
        options.name,
        options.replicas,
        min_size,
        max_size,
        options.idle_timeout_minutes,
        s3_storage,
        options.identity,
    );

    body["region_id"] = json!(options.region_id);
    let value: Value = client.post("/v1/clusters", &body)?;
    let created: ClusterItem =
        serde_json::from_value(value.clone()).context("invalid cluster response from server")?;

    output::print_result(&value, json_mode, |_| {
        println!(
            "Cluster '{}' creation accepted (status: {}).",
            created.name,
            created.status.display_label(),
        );
        if let Some(message) = created.status.description() {
            println!("{message}");
        }
        println!(
            "External ID: {}",
            created
                .s3_storage_access
                .as_ref()
                .map(|access| access.external_id.as_str())
                .unwrap_or("not configured")
        );
        println!(
            "Resource tag: {}",
            created
                .s3_storage_access
                .as_ref()
                .map(|access| access.resource_tag.as_str())
                .unwrap_or("not configured")
        );
        println!(
            "Run `rtree cluster status {}` to check provisioning progress.",
            created.name
        );
    });
    Ok(())
}

pub struct ClusterCreateOptions<'a> {
    pub region_id: &'a str,
    pub name: &'a str,
    pub replicas: u32,
    pub min_size: ClusterSizeArg,
    pub max_size: Option<ClusterSizeArg>,
    pub idle_timeout_minutes: Option<u64>,
    pub s3_storage: S3StorageArgs,
    pub identity: ClusterIdentityArgs,
}

pub fn update(
    client: &ApiClient,
    name_or_id: &str,
    name: Option<&str>,
    idle_timeout_minutes: Option<u64>,
    json_mode: bool,
) -> Result<()> {
    if name.is_none() && idle_timeout_minutes.is_none() {
        anyhow::bail!(
            "At least one setting is required. Pass --name and/or --idle-timeout-minutes."
        );
    }

    let (_, response) = load_dedicated_clusters(client)?;
    let cluster = resolve_cluster(&response, name_or_id)?;
    let mut body = serde_json::Map::new();
    if let Some(name) = name {
        body.insert("name".to_string(), json!(name));
    }
    if let Some(idle_timeout_minutes) = idle_timeout_minutes {
        body.insert(
            "idle_timeout_minutes".to_string(),
            json!(idle_timeout_minutes),
        );
    }

    let value: Value = client.patch(&cluster_path(&cluster.id, None), &Value::Object(body))?;
    let updated: ClusterItem =
        serde_json::from_value(value.clone()).context("invalid cluster response from server")?;
    if name.is_some() {
        let _config_lock = config::lock()?;
        let mut cfg = config::load()?;
        rename_default_cluster(&mut cfg, &cluster.name, &cluster.id, &updated.name);
        config::save(&cfg)?;
    }

    output::print_result(&value, json_mode, |_| {
        println!("Cluster '{}' settings updated.", updated.name);
        println!(
            "Idle timeout: {}",
            format_idle_timeout(updated.idle_timeout_minutes)
        );
    });
    Ok(())
}

pub fn list(client: &ApiClient, organization: Option<&str>, json_mode: bool) -> Result<()> {
    let (value, resp) = load_dedicated_clusters(client)?;
    output::print_result(&value, json_mode, |_| {
        if !resp.unavailable_regions.is_empty() {
            let names = resp
                .unavailable_regions
                .iter()
                .map(|region| region.name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            eprintln!(
                "Warning: Some regions are unavailable ({names}). Cluster discovery is incomplete."
            );
        }
        if resp.clusters.is_empty() {
            println!("{}", empty_list_message(&resp, organization));
            return;
        }

        let mut table = new_cli_table();
        table.set_header(vec![
            "cluster",
            "status",
            "replicas",
            "size / replica",
            "idle timeout",
            "storage",
            "resource tag",
            "created",
            "id",
        ]);
        for cluster in &resp.clusters {
            let replicas = cluster
                .resources
                .as_ref()
                .map(|resources| resources.replicas.to_string())
                .unwrap_or_else(|| "—".to_string());
            table.add_row(vec![
                Cell::new(&cluster.name),
                Cell::new(cluster.status.summary()),
                Cell::new(replicas).set_alignment(CellAlignment::Right),
                Cell::new(format_size_per_replica(cluster.resources.as_ref())),
                Cell::new(format_idle_timeout(cluster.idle_timeout_minutes)),
                Cell::new(format_storage(
                    cluster.s3_storage.as_ref(),
                    "RawTree-managed",
                )),
                Cell::new(
                    cluster
                        .s3_storage_access
                        .as_ref()
                        .map(|access| access.resource_tag.as_str())
                        .unwrap_or("—"),
                ),
                Cell::new(format_created_at(&cluster.created_at)),
                Cell::new(&cluster.id),
            ]);
        }
        println!("{table}");
    });

    Ok(())
}

pub fn regions(client: &ApiClient, json_mode: bool) -> Result<()> {
    let organization = client.scope().organization.as_ref();
    let response =
        client.list_regions(organization.context("Choose an organization with --org.")?)?;
    output::print_result(&response, json_mode, |response| {
        let mut table = new_cli_table();
        table.set_header(vec!["ID", "Name", "Cloud region", "Enabled"]);
        for region in &response.regions {
            table.add_row(vec![
                region.id.clone(),
                region.name.clone(),
                region.cloud_region.clone(),
                region.enabled.to_string(),
            ]);
        }
        println!("{table}");
    });
    Ok(())
}

pub fn sizes(client: &ApiClient, json_mode: bool) -> Result<()> {
    let (value, resp) = load_cluster_sizes(client)?;

    output::print_result(&value, json_mode, |_| {
        if resp.sizes.is_empty() {
            println!("No dedicated cluster sizes are currently available.");
            return;
        }

        let mut table = new_cli_table();
        table.set_header(vec!["Size", "CPU cores", "Memory (GiB)"]);
        for size in &resp.sizes {
            let size_arg = ClusterSizeArg {
                cpu_cores: size.cpu_cores,
                memory_gib: size.memory_gib,
            };
            table.add_row(vec![
                Cell::new(size_arg.to_string()),
                Cell::new(size.cpu_cores.to_string()).set_alignment(CellAlignment::Right),
                Cell::new(size.memory_gib.to_string()).set_alignment(CellAlignment::Right),
            ]);
        }
        println!("Available dedicated cluster sizes:");
        println!("{table}");
        println!();
        println!(
            "Use `rtree cluster create --min-size <CPU_CORES:MEMORY_GIB>` with one of these sizes."
        );
    });
    Ok(())
}

/// `scoped` carries the organization to look `name` up in.
pub fn use_cluster(
    initial_config: &Config,
    scoped: &ApiClient,
    organization: Option<&str>,
    name: &str,
    json_mode: bool,
) -> Result<()> {
    let ids = scoped.resolve_scope_ids()?;
    let _config_lock = config::lock()?;
    let mut cfg = config::load()?;
    anyhow::ensure!(
        cfg.same_default_scope(initial_config),
        "The default organization or cluster changed during selection. Run the command again."
    );
    cfg.select_scope(organization, Some(name), ids);
    config::save(&cfg)?;

    output::print_result(&json!({"default_cluster": name}), json_mode, |_| {
        println!("Default cluster set to '{}'.", name)
    });
    Ok(())
}

pub fn status(client: &ApiClient, name_or_id: &str, json_mode: bool) -> Result<()> {
    let (_, resp) = load_dedicated_clusters(client)?;
    let cluster = resolve_cluster(&resp, name_or_id)?;

    output::print_result(cluster, json_mode, |cluster| {
        println!("Cluster: {}", cluster.name);
        println!("ID: {}", cluster.id);
        println!("Status: {}", cluster.status.display_label());
        println!("Ready: {}", if cluster.status.ready { "yes" } else { "no" });
        println!(
            "Idle timeout: {}",
            format_idle_timeout(cluster.idle_timeout_minutes)
        );
        println!(
            "Storage: {}",
            format_storage(cluster.s3_storage.as_ref(), "RawTree-managed")
        );
        println!(
            "External ID: {}",
            cluster
                .s3_storage_access
                .as_ref()
                .map(|access| access.external_id.as_str())
                .unwrap_or("not configured")
        );
        println!(
            "Resource tag: {}",
            cluster
                .s3_storage_access
                .as_ref()
                .map(|access| access.resource_tag.as_str())
                .unwrap_or("not configured")
        );
        if let Some(message) = cluster.status.description() {
            println!("Message: {message}");
        }
    });
    Ok(())
}

pub fn stop(client: &ApiClient, name_or_id: &str, json_mode: bool) -> Result<()> {
    request_lifecycle(client, name_or_id, LifecycleAction::Stop, json_mode)
}

pub fn resume(client: &ApiClient, name_or_id: &str, json_mode: bool) -> Result<()> {
    request_lifecycle(client, name_or_id, LifecycleAction::Resume, json_mode)
}

pub fn delete(client: &ApiClient, name_or_id: &str, json_mode: bool) -> Result<()> {
    let (_, resp) = load_dedicated_clusters(client)?;
    let cluster = resolve_cluster(&resp, name_or_id)?.clone();
    let path = cluster_path(&cluster.id, None);
    let result: DeleteClusterResponse = client.delete(&path)?;
    let value = delete_output(&cluster, result.deleted);
    if result.deleted {
        let _config_lock = config::lock()?;
        let mut cfg = config::load()?;
        clear_default_cluster_if_deleted(&mut cfg, &cluster.name, &cluster.id);
        config::save(&cfg)?;
    }

    output::print_result(&value, json_mode, |_| {
        if result.deleted {
            println!("Delete request accepted for cluster '{}'.", cluster.name);
            println!(
                "The cluster is removed from status listings while infrastructure cleanup continues asynchronously."
            );
        }
    });
    Ok(())
}

fn delete_output(cluster: &ClusterItem, deleted: bool) -> Value {
    json!({
        "deleted": deleted,
        "id": cluster.id,
        "name": cluster.name,
    })
}

fn empty_list_message(resp: &ListClustersResponse, organization: Option<&str>) -> String {
    let name = resp
        .organization
        .as_ref()
        .map(|org| org.name.as_str())
        .or(organization);
    match name {
        Some(name) => format!("No dedicated clusters found for organization '{name}'."),
        None => "No dedicated clusters found.".to_string(),
    }
}

fn load_dedicated_clusters(client: &ApiClient) -> Result<(Value, ListClustersResponse)> {
    let value: Value = client.get("/v1/clusters")?;
    let resp =
        serde_json::from_value(value.clone()).context("invalid clusters response from server")?;
    Ok((value, resp))
}

fn load_cluster_sizes(client: &ApiClient) -> Result<(Value, ClusterSizesResponse)> {
    let value: Value = client
        .get("/v1/clusters/sizes")
        .context("invalid cluster sizes response from server")?;
    let response: ClusterSizesResponse = serde_json::from_value(value.clone())
        .context("invalid cluster sizes response from server")?;
    Ok((value, response))
}

fn resolve_cluster_size(
    sizes: &[ClusterSizeItem],
    requested: ClusterSizeArg,
) -> Result<(usize, ClusterSizeArg)> {
    let Some((index, size)) = sizes.iter().enumerate().find(|(_, size)| {
        size.cpu_cores == requested.cpu_cores && size.memory_gib == requested.memory_gib
    }) else {
        let available = sizes
            .iter()
            .map(|size| format!("{}:{}", size.cpu_cores, size.memory_gib))
            .collect::<Vec<_>>()
            .join(", ");
        anyhow::bail!(
            "Unsupported cluster size {}. Available sizes: {}",
            requested,
            if available.is_empty() {
                "none".to_string()
            } else {
                available
            }
        );
    };
    Ok((
        index,
        ClusterSizeArg {
            cpu_cores: size.cpu_cores,
            memory_gib: size.memory_gib,
        },
    ))
}

fn cluster_size_json(size: ClusterSizeArg) -> Value {
    json!({
        "cpu_cores": size.cpu_cores,
        "memory_gib": size.memory_gib,
    })
}

fn create_request_body(
    name: &str,
    replicas: u32,
    min_size: ClusterSizeArg,
    max_size: ClusterSizeArg,
    idle_timeout_minutes: Option<u64>,
    s3_storage: Option<Value>,
    identity: ClusterIdentityArgs,
) -> Value {
    let mut body = json!({
        "name": name,
        "replicas": replicas,
        "size": cluster_size_json(min_size),
        "autoscaling": {
            "min_size": cluster_size_json(min_size),
            "max_size": cluster_size_json(max_size),
        },
    });
    if let Some(external_id) = identity.external_id {
        body["s3_storage_access"]["external_id"] = json!(external_id);
    }
    if let Some(resource_tag) = identity.resource_tag {
        body["s3_storage_access"]["resource_tag"] = json!(resource_tag);
    }
    if let Some(idle_timeout_minutes) = idle_timeout_minutes {
        body["idle_timeout_minutes"] = json!(idle_timeout_minutes);
    }
    if let Some(s3_storage) = s3_storage {
        body["s3_storage"] = s3_storage;
    }
    body
}

fn resolve_cluster<'a>(
    catalog: &'a ListClustersResponse,
    name_or_id: &str,
) -> Result<&'a ClusterItem> {
    catalog.clusters
        .iter()
        .find(|cluster| cluster.name == name_or_id || cluster.id == name_or_id)
        .ok_or_else(|| {
            if !catalog.unavailable_regions.is_empty() {
                return anyhow::anyhow!("Some regions are unavailable. Cannot resolve cluster '{name_or_id}'; retry when regional discovery recovers.");
            }
            output::coded_error(
                "cluster_not_found",
                format!("Dedicated cluster '{name_or_id}' not found."),
                4,
            )
        })
}

fn request_lifecycle(
    client: &ApiClient,
    name_or_id: &str,
    action: LifecycleAction,
    json_mode: bool,
) -> Result<()> {
    let (_, resp) = load_dedicated_clusters(client)?;
    let cluster = resolve_cluster(&resp, name_or_id)?;
    let path = cluster_path(&cluster.id, Some(action.path_segment()));
    let value: Value = client.post_empty(&path)?;
    let updated: ClusterItem =
        serde_json::from_value(value.clone()).context("invalid cluster response from server")?;

    output::print_result(&value, json_mode, |_| {
        println!(
            "{} request accepted for cluster '{}' (status: {}).",
            action.label(),
            updated.name,
            updated.status.display_label(),
        );
        if let Some(message) = updated.status.description() {
            println!("{message}");
        }
        println!(
            "Run `rtree cluster status {}` to check progress.",
            updated.name
        );
    });
    Ok(())
}

fn cluster_path(cluster_id: &str, action: Option<&str>) -> String {
    let mut path = format!("/v1/clusters/{}", urlencoding::encode(cluster_id));
    if let Some(action) = action {
        path.push('/');
        path.push_str(action);
    }
    path
}

impl ClusterStatus {
    fn display_label(&self) -> &str {
        self.label
            .as_deref()
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .unwrap_or("Unknown")
    }

    fn description(&self) -> Option<&str> {
        // Older servers used message for operational diagnostics.
        self.severity.as_ref()?;
        self.message
            .as_deref()
            .filter(|message| !message.trim().is_empty())
    }

    fn summary(&self) -> String {
        match self.description() {
            Some(message) => format!("{}\n{message}", self.display_label()),
            None => self.display_label().to_owned(),
        }
    }
}

fn format_idle_timeout(minutes: u64) -> String {
    if minutes == 0 {
        "disabled".to_string()
    } else {
        format!("{minutes} minutes")
    }
}

fn format_created_at(created_at: &str) -> String {
    DateTime::parse_from_str(created_at, "%Y-%m-%d %H:%M:%S%.f%#z")
        .map(|timestamp| {
            timestamp
                .with_timezone(&Utc)
                .format("%Y-%m-%d %H:%M:%S UTC")
                .to_string()
        })
        .unwrap_or_else(|_| created_at.to_string())
}

fn format_size_per_replica(resources: Option<&ClusterResources>) -> String {
    let Some((cpu, memory_bytes)) = resources.and_then(|resources| {
        Some((
            resources.cpu_cores_per_replica?,
            resources.memory_bytes_per_replica?,
        ))
    }) else {
        return "—".to_string();
    };

    let memory_gib = memory_bytes as f64 / 1024_f64.powi(3);
    format!(
        "{} CPU / {} GiB",
        compact_number(cpu),
        compact_number(memory_gib)
    )
}

fn compact_number(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        format!("{value:.1}")
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        clear_default_cluster_if_deleted, cluster_path, cluster_size_json, create_request_body,
        delete_output, empty_list_message, format_created_at, format_idle_timeout,
        format_size_per_replica, rename_default_cluster, resolve_cluster, resolve_cluster_size,
        ClusterItem, ClusterResources, ClusterSizeItem, ClusterStatus, ListClustersResponse,
    };
    use crate::cli::ClusterSizeArg;
    use crate::config::Config;

    #[test]
    fn lifecycle_paths_encode_cluster() {
        assert_eq!(
            cluster_path("cluster/id", Some("stop")),
            "/v1/clusters/cluster%2Fid/stop"
        );
        assert_eq!(cluster_path("cluster-id", None), "/v1/clusters/cluster-id");
    }

    #[test]
    fn cluster_size_catalog_resolves_cpu_and_memory_pairs() {
        let sizes = vec![
            ClusterSizeItem {
                cpu_cores: 2,
                memory_gib: 8,
            },
            ClusterSizeItem {
                cpu_cores: 4,
                memory_gib: 16,
            },
        ];
        assert_eq!(
            resolve_cluster_size(
                &sizes,
                ClusterSizeArg {
                    cpu_cores: 2,
                    memory_gib: 8,
                },
            )
            .expect("valid cluster size"),
            (
                0,
                ClusterSizeArg {
                    cpu_cores: 2,
                    memory_gib: 8,
                }
            )
        );
        let error = resolve_cluster_size(
            &sizes,
            ClusterSizeArg {
                cpu_cores: 1,
                memory_gib: 4,
            },
        )
        .expect_err("unknown size");
        assert!(error.to_string().contains("Available sizes: 2:8, 4:16"));
    }

    #[test]
    fn cluster_size_json_uses_platform_field_names() {
        assert_eq!(
            cluster_size_json(ClusterSizeArg {
                cpu_cores: 2,
                memory_gib: 8,
            }),
            json!({"cpu_cores": 2, "memory_gib": 8})
        );
    }

    #[test]
    fn create_request_uses_minimum_as_initial_size_and_sends_bounds() {
        assert_eq!(
            create_request_body(
                "production",
                2,
                ClusterSizeArg {
                    cpu_cores: 2,
                    memory_gib: 8,
                },
                ClusterSizeArg {
                    cpu_cores: 64,
                    memory_gib: 256,
                },
                Some(30),
                None,
                crate::cluster_identity::ClusterIdentityArgs {
                    external_id: Some("rawtree-test".into()),
                    resource_tag: Some("test-tag".into())
                },
            ),
            json!({
                "name": "production",
                "replicas": 2,
                "size": {"cpu_cores": 2, "memory_gib": 8},
                "autoscaling": {
                    "min_size": {"cpu_cores": 2, "memory_gib": 8},
                    "max_size": {"cpu_cores": 64, "memory_gib": 256}
                },
                "idle_timeout_minutes": 30,
                "s3_storage_access": {"external_id": "rawtree-test", "resource_tag": "test-tag"}
            })
        );
    }

    fn cluster() -> ClusterItem {
        ClusterItem {
            id: "11111111-1111-1111-1111-111111111111".to_string(),
            name: "production".to_string(),
            created_at: "2026-07-14 20:38:33.004347+00".to_string(),
            status: ClusterStatus {
                phase: "ready".to_string(),
                label: Some("Ready".to_string()),
                severity: Some("success".to_string()),
                setup_step: None,
                ready: true,
                message: None,
            },
            resources: None,
            can_pause: true,
            can_resume: false,
            can_delete: Some(true),
            s3_storage: None,
            s3_storage_access: None,
            idle_timeout_minutes: 15,
        }
    }

    #[test]
    fn resolves_dedicated_cluster_by_name_or_id() {
        let clusters = ListClustersResponse {
            organization: None,
            clusters: vec![cluster()],
            unavailable_regions: vec![],
        };
        assert_eq!(
            resolve_cluster(&clusters, "production")
                .expect("cluster by name")
                .id,
            "11111111-1111-1111-1111-111111111111"
        );
        assert_eq!(
            resolve_cluster(&clusters, "11111111-1111-1111-1111-111111111111")
                .expect("cluster by id")
                .name,
            "production"
        );
        let error = match resolve_cluster(&clusters, "missing") {
            Ok(_) => panic!("missing cluster should fail"),
            Err(error) => error,
        };
        let cli_error = error
            .downcast_ref::<crate::output::CliError>()
            .expect("coded CLI error");
        assert_eq!(cli_error.code(), "cluster_not_found");
        assert_eq!(cli_error.exit_code(), 4);
    }

    #[test]
    fn partial_catalog_resolves_known_clusters_and_reports_outages_for_missing_targets() {
        let catalog: ListClustersResponse = serde_json::from_value(json!({
            "clusters": [cluster_json()],
            "unavailable_regions": [{"id":"oregon", "name":"Oregon"}]
        }))
        .unwrap();
        for selector in ["dev", "11111111-1111-1111-1111-111111111111"] {
            assert_eq!(resolve_cluster(&catalog, selector).unwrap().name, "dev");
        }
        for selector in ["missing", "22222222-2222-4222-8222-222222222222"] {
            let error = resolve_cluster(&catalog, selector).err().unwrap();
            assert!(error.to_string().contains("Some regions are unavailable"));
        }
    }

    fn cluster_json() -> serde_json::Value {
        json!({
            "id": "11111111-1111-1111-1111-111111111111",
            "name": "dev",
            "created_at": "2026-07-14 20:38:33.004347+00",
            "status": {"phase": "provisioning", "ready": false, "message": null},
            "resources": null,
            "can_pause": false,
            "can_resume": false,
            "idle_timeout_minutes": 15
        })
    }

    #[test]
    fn clusters_response_resolves_without_organization() {
        let resp =
            serde_json::from_value::<ListClustersResponse>(json!({"clusters": [cluster_json()]}))
                .expect("response without organization");
        assert!(resp.organization.is_none());
        assert_eq!(
            resolve_cluster(&resp, "dev").expect("cluster").id,
            "11111111-1111-1111-1111-111111111111"
        );
    }

    #[test]
    fn clusters_response_resolves_with_organization() {
        let resp = serde_json::from_value::<ListClustersResponse>(json!({
            "organization": {"name": "team_alpha"},
            "clusters": [cluster_json()]
        }))
        .expect("response with organization");
        assert_eq!(resp.organization.expect("organization").name, "team_alpha");
        assert_eq!(resp.clusters.len(), 1);
    }

    #[test]
    fn clusters_response_still_requires_clusters_array() {
        assert!(serde_json::from_value::<ListClustersResponse>(
            json!({"organization": {"name": "a"}})
        )
        .is_err());
    }

    #[test]
    fn empty_list_message_prefers_server_then_effective_organization() {
        let with_org = serde_json::from_value::<ListClustersResponse>(json!({
            "organization": {"name": "server_org"},
            "clusters": []
        }))
        .expect("valid");
        assert_eq!(
            empty_list_message(&with_org, Some("cli_org")),
            "No dedicated clusters found for organization 'server_org'."
        );

        let without_org =
            serde_json::from_value::<ListClustersResponse>(json!({"clusters": []})).expect("valid");
        assert_eq!(
            empty_list_message(&without_org, Some("cli_org")),
            "No dedicated clusters found for organization 'cli_org'."
        );
        assert_eq!(
            empty_list_message(&without_org, None),
            "No dedicated clusters found."
        );
    }

    #[test]
    fn delete_json_output_identifies_the_cluster() {
        assert_eq!(
            delete_output(&cluster(), true),
            json!({
                "deleted": true,
                "id": "11111111-1111-1111-1111-111111111111",
                "name": "production"
            })
        );
    }

    fn config_with_default_cluster(name: &str, id: Option<&str>) -> Config {
        Config {
            default_cluster: Some(name.to_string()),
            default_cluster_id: id.map(str::to_string),
            ..Config::default()
        }
    }

    #[test]
    fn renamed_cluster_updates_matching_default_name_or_id_and_keeps_the_id() {
        for (current, id) in [
            ("production", None),
            ("cluster-id", None),
            ("stale-name", Some("cluster-id")),
        ] {
            let mut cfg = config_with_default_cluster(current, id);
            rename_default_cluster(&mut cfg, "production", "cluster-id", "analytics");
            assert_eq!(cfg.default_cluster.as_deref(), Some("analytics"));
            assert_eq!(cfg.default_cluster_id.as_deref(), Some("cluster-id"));
        }
        let mut cfg = config_with_default_cluster("production", Some("other-id"));
        rename_default_cluster(&mut cfg, "production", "cluster-id", "analytics");
        assert_eq!(cfg.default_cluster.as_deref(), Some("production"));
        assert_eq!(cfg.default_cluster_id.as_deref(), Some("other-id"));
    }

    #[test]
    fn deleted_cluster_clears_matching_default_name_id_and_saved_id() {
        for (current, id) in [
            ("production", None),
            ("cluster-id", None),
            ("stale-name", Some("cluster-id")),
        ] {
            let mut cfg = config_with_default_cluster(current, id);
            clear_default_cluster_if_deleted(&mut cfg, "production", "cluster-id");
            assert_eq!(cfg.default_cluster, None);
            assert_eq!(cfg.default_cluster_id, None);
        }
        let mut cfg = config_with_default_cluster("production", Some("other-id"));
        clear_default_cluster_if_deleted(&mut cfg, "production", "cluster-id");
        assert_eq!(cfg.default_cluster.as_deref(), Some("production"));
        assert_eq!(cfg.default_cluster_id.as_deref(), Some("other-id"));
    }

    #[test]
    fn lifecycle_response_fields_deserialize_for_status_output() {
        let cluster: ClusterItem = serde_json::from_value(json!({
            "id": "11111111-1111-1111-1111-111111111111",
            "name": "production",
            "created_at": "2026-07-14 20:38:33.004347+00",
            "status": {
                "phase": "pausing",
                "ready": false,
                "message": "Waiting for active queries to finish."
            },
            "resources": {
                "shards": 1,
                "replicas": 3,
                "cpu_cores_per_replica": 2.0,
                "memory_bytes_per_replica": 8589934592_u64
            },
            "can_pause": false,
            "can_resume": false,
            "idle_timeout_minutes": 15
        }))
        .expect("valid cluster lifecycle response");

        assert_eq!(cluster.status.phase, "pausing");
        assert!(!cluster.status.ready);
        assert_eq!(
            cluster.status.message.as_deref(),
            Some("Waiting for active queries to finish.")
        );
        assert!(!cluster.can_pause);
        assert!(!cluster.can_resume);
        assert_eq!(cluster.idle_timeout_minutes, 15);
    }

    #[test]
    fn timestamp_is_rendered_to_seconds_in_utc() {
        assert_eq!(
            format_created_at("2026-07-14 20:38:33.004347+00"),
            "2026-07-14 20:38:33 UTC"
        );
        assert_eq!(
            format_created_at("2026-07-14 22:38:33+02"),
            "2026-07-14 20:38:33 UTC"
        );
    }

    #[test]
    fn resources_are_formatted_per_replica() {
        let resources = ClusterResources {
            shards: 1,
            replicas: 3,
            cpu_cores_per_replica: Some(2.0),
            memory_bytes_per_replica: Some(8 * 1024 * 1024 * 1024),
        };
        assert_eq!(format_size_per_replica(Some(&resources)), "2 CPU / 8 GiB");
        assert_eq!(format_size_per_replica(None), "—");
    }

    #[test]
    fn idle_timeout_is_human_readable() {
        assert_eq!(format_idle_timeout(0), "disabled");
        assert_eq!(format_idle_timeout(30), "30 minutes");
    }

    #[test]
    fn status_uses_platform_copy_and_preserves_the_public_fields_in_json() {
        let value = json!({
            "phase":"future_phase", "ready":false, "label":"Starting",
            "message":"1 of 3 replicas ready.", "severity":"info", "setup_step":"starting"
        });
        let status: ClusterStatus = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(status.display_label(), "Starting");
        assert_eq!(status.summary(), "Starting\n1 of 3 replicas ready.");
        assert_eq!(serde_json::to_value(status).unwrap(), value);
    }

    #[test]
    fn legacy_status_does_not_infer_a_label_or_print_internal_details() {
        let status: ClusterStatus = serde_json::from_value(json!({
            "phase":"ready_with_failures", "label":"Ready", "ready":true, "message":"Failing conditions"
        })).unwrap();
        assert_eq!(status.summary(), "Ready");
        let status: ClusterStatus = serde_json::from_value(json!({
            "phase":"legacy_phase", "ready":false
        }))
        .unwrap();
        assert_eq!(status.summary(), "Unknown");
    }
}

#[cfg(test)]
mod storage_tests;
