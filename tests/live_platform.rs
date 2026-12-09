#[path = "live_platform/federation.rs"]
mod federation;
#[path = "live_platform/oauth.rs"]
mod oauth;
#[path = "live_platform/service_accounts.rs"]
mod service_accounts;
#[path = "live_platform/storage.rs"]
mod storage;
#[path = "live_platform/workflows.rs"]
mod workflows;

use std::env;
use std::io::{BufRead, BufReader};
use std::process::{Command, Output, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

struct LiveCli {
    home: tempfile::TempDir,
    url: String,
    token: String,
    organization: String,
    cluster: String,
}

impl LiveCli {
    fn from_environment() -> Self {
        Self {
            home: tempfile::tempdir().expect("temporary home"),
            url: env::var("RAWTREE_LIVE_API_URL").expect("RAWTREE_LIVE_API_URL is required"),
            token: env::var("RAWTREE_LIVE_SESSION_TOKEN")
                .expect("RAWTREE_LIVE_SESSION_TOKEN is required"),
            organization: env::var("RAWTREE_LIVE_ORGANIZATION")
                .expect("RAWTREE_LIVE_ORGANIZATION is required"),
            cluster: env::var("RAWTREE_LIVE_CLUSTER").expect("RAWTREE_LIVE_CLUSTER is required"),
        }
    }

    fn command(&self, args: &[&str], token: Option<&str>) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rtree"));
        for (name, _) in env::vars().filter(|(name, _)| name.starts_with("RAWTREE_")) {
            command.env_remove(name);
        }
        command
            .env("HOME", self.home.path())
            .env("RAWTREE_API_URL", &self.url)
            .env("RAWTREE_ORG", &self.organization)
            .env("RAWTREE_CLUSTER", &self.cluster)
            .arg("--json")
            .args(args);
        if let Some(token) = token {
            command.env("RAWTREE_API_KEY", token);
        }
        command
    }

    fn execute(&self, args: &[&str], token: Option<&str>) -> Output {
        self.command(args, token).output().expect("run rtree")
    }

    fn json(&self, args: &[&str]) -> Value {
        self.json_with_token(args, Some(&self.token))
    }

    fn json_with_token(&self, args: &[&str], token: Option<&str>) -> Value {
        let output = self.execute(args, token);
        assert!(
            output.status.success(),
            "rtree failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).expect("rtree JSON output")
    }
}

#[test]
#[ignore = "requires a bootstrapped Platform Docker Compose stack"]
fn logout_removes_saved_authentication_against_real_platform() {
    let cli = LiveCli::from_environment();
    let email = env::var("RAWTREE_LIVE_EMAIL").expect("RAWTREE_LIVE_EMAIL is required");
    let config_path = cli.home.path().join(".config/rtree/config.json");
    assert!(!config_path.exists());
    let mut child = cli
        .command(
            &[
                "--org",
                &cli.organization,
                "--cluster",
                &cli.cluster,
                "login",
                "--device-auth",
                "--no-browser",
                "--database",
                "default",
                "--timeout-seconds",
                "60",
            ],
            None,
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start browser login");
    let mut approval_event = String::new();
    BufReader::new(child.stderr.take().expect("login events"))
        .read_line(&mut approval_event)
        .expect("read device approval event");
    let event: Value = serde_json::from_str(&approval_event).expect("device approval JSON");
    assert_eq!(event["event"], "device_approval_required");
    reqwest::blocking::Client::new()
        .post(format!("{}/v1/auth/cli/device/approve", cli.url))
        .bearer_auth(&cli.token)
        .json(&json!({"user_code": event["user_code"]}))
        .send()
        .expect("approve device")
        .error_for_status()
        .expect("device approved");
    let output = child.wait_with_output().expect("finish browser login");
    assert!(output.status.success(), "browser login failed");
    let login: Value = serde_json::from_slice(&output.stdout).expect("login JSON");
    assert_eq!(login["status"], "logged_in");
    assert_eq!(login["email"], email);

    let saved: Value = serde_json::from_slice(&std::fs::read(&config_path).expect("read config"))
        .expect("parse config");
    assert!(saved["token"]
        .as_str()
        .is_some_and(|token| !token.is_empty()));
    assert_eq!(saved["email"], email);
    assert_eq!(saved["url"], cli.url);
    assert_eq!(saved["default_organization"], cli.organization);
    assert_eq!(saved["cluster"], cli.cluster);
    assert_eq!(
        cli.json_with_token(&["status"], None)["authenticated"],
        true
    );

    // No environment token: successful API access must use the saved session.
    assert!(cli.json_with_token(&["database", "list"], None)["databases"].is_array());
    assert_eq!(
        cli.json_with_token(&["logout"], None),
        json!({"status": "logged_out"})
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(&config_path).expect("read config"))
        .expect("parse config");
    for field in [
        "token",
        "email",
        "url",
        "database",
        "default_organization",
        "cluster",
    ] {
        // Do not print credential values if a regression leaves them behind.
        assert!(
            matches!(saved.get(field), Some(Value::Null)),
            "logout retained {field}"
        );
    }
    assert_eq!(
        cli.json_with_token(&["status"], None)["authenticated"],
        false
    );

    let denied = cli.execute(&["database", "list"], None);
    assert_eq!(denied.status.code(), Some(1));
    assert!(denied.stdout.is_empty());
    let error: Value = serde_json::from_slice(&denied.stderr).expect("authentication error JSON");
    assert_eq!(error["error"]["code"], "auth_error");

    assert_eq!(
        cli.json_with_token(&["logout"], None),
        json!({"status": "logged_out"})
    );
    // Logout clears local credentials; the independent seed session stays usable.
    assert!(cli.json(&["database", "list"])["databases"].is_array());
}

#[test]
#[ignore = "requires a bootstrapped Platform Docker Compose stack"]
fn cli_data_and_api_key_flow_through_real_platform() {
    let cli = LiveCli::from_environment();
    assert_eq!(cli.json(&["ping"])["status"], "ok");

    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let database = format!("cli_live_{suffix}");
    let table = "events";

    let created = cli.json(&["database", "create", &database]);
    assert_eq!(created["database"]["name"], database);

    let databases = cli.json(&["database", "list"]);
    assert!(databases["databases"]
        .as_array()
        .expect("databases array")
        .iter()
        .any(|entry| entry["name"] == database));

    let inserted = cli.json(&[
        "insert",
        "--database",
        &database,
        "--table",
        table,
        "--data",
        r#"{"event_id":"cli-live-1","value":42}"#,
    ]);
    assert_eq!(inserted["inserted"], 1);

    let tables = cli.json(&["table", "list", "--database", &database]);
    assert!(tables["tables"]
        .as_array()
        .expect("tables array")
        .iter()
        .any(|entry| entry["name"] == table));

    let queried = cli.json(&[
        "query",
        "--database",
        &database,
        "SELECT event_id, value FROM events WHERE event_id = 'cli-live-1'",
    ]);
    assert_eq!(
        queried["data"],
        json!([{"event_id": "cli-live-1", "value": 42}])
    );
    let bound = cli.json(&[
        "query",
        "--database",
        &database,
        "SELECT value FROM events WHERE event_id = {id:String}",
        "--param",
        "id=cli-live-1",
    ]);
    assert_eq!(bound["data"], json!([{"value": 42}]));

    let key = cli.json(&[
        "api-key",
        "create",
        "--database",
        &database,
        "--name",
        "cli-live",
        "--permission",
        "read_only",
    ]);
    let key_token = key["token"].as_str().expect("new API key token");
    assert!(key_token.starts_with("rt_"));
    let key_id = key["id"].as_str().expect("new API key ID");

    let login = cli.json(&[
        "--api-key",
        key_token,
        "--org",
        &cli.organization,
        "--cluster",
        &cli.cluster,
        "login",
        "--database",
        &database,
    ]);
    assert_eq!(login["success"], true);
    assert_eq!(login["database"], database);
    let rejected = cli.execute(&["api-key", "delete", key_token], Some(&cli.token));
    assert_eq!(rejected.status.code(), Some(2));
    // Rejected token deletion leaves the key usable through its saved login.
    // With no token in the environment, the CLI must use the key saved by login.
    let key_query = cli.json_with_token(
        &[
            "query",
            "--database",
            &database,
            "SELECT event_id, value FROM events WHERE event_id = 'cli-live-1'",
        ],
        None,
    );
    assert_eq!(key_query["data"], queried["data"]);
    assert_eq!(cli.json(&["api-key", "delete", key_id])["deleted"], true);

    let deleted = cli.json(&["database", "delete", &database]);
    assert_eq!(deleted, json!({"deleted": true, "name": database}));
}
