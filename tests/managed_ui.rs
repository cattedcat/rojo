use std::{
    fs,
    net::TcpListener,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use reqwest::{blocking::Client, StatusCode};
use serde_json::{json, Value};
use tempfile::TempDir;
use uuid::Uuid;

struct Server {
    child: Child,
    _project: TempDir,
    client: Client,
    url: String,
    session_id: Value,
    controller_token: String,
    source_marker: String,
}

impl Server {
    fn start(managed: bool) -> Self {
        let project = tempfile::tempdir().unwrap();
        let marker = format!("private_source_{}", Uuid::new_v4().simple());
        fs::write(
            project.path().join("default.project.json"),
            r#"{"name":"Managed UI regression","tree":{"$className":"DataModel","ReplicatedStorage":{"Secret":{"$path":"secret.luau"}}}}"#,
        )
        .unwrap();
        fs::write(
            project.path().join("secret.luau"),
            format!("return \"{marker}\""),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let mut command = Command::new(env!("CARGO_BIN_EXE_rojo"));
        command
            .arg("serve")
            .arg(project.path())
            .args(["--address", "127.0.0.1", "--port", &port.to_string()])
            .env_remove("ROJO_AGENT_CONTROLLER_TOKEN")
            .env_remove("ROJO_AGENT_PLACE_ID")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if managed {
            command.env("ROJO_AGENT_CONTROLLER_TOKEN", &token);
        }
        let mut server = Self {
            child: command.spawn().unwrap(),
            _project: project,
            client: Client::builder()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap(),
            url: format!("http://127.0.0.1:{port}"),
            session_id: Value::Null,
            controller_token: token,
            source_marker: marker,
        };
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            assert!(server.child.try_wait().unwrap().is_none(), "server exited");
            if let Ok(response) = server.client.get(format!("{}/api/rojo", server.url)).send() {
                if response.status() == StatusCode::OK {
                    let info: Value = rmp_serde::from_slice(&response.bytes().unwrap()).unwrap();
                    server.session_id = info["sessionId"].clone();
                    assert!(server.session_id.is_string());
                    return server;
                }
            }
            assert!(Instant::now() < deadline, "server startup timed out");
            thread::sleep(Duration::from_millis(25));
        }
    }

    fn page(&self, token: Option<&str>, expected: StatusCode) {
        let mut request = self.client.get(format!("{}/show-instances", self.url));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.send().unwrap();
        assert_eq!(response.status(), expected);
        let body = response.text().unwrap();
        assert_eq!(
            body.contains(&self.source_marker),
            expected == StatusCode::OK
        );
        if expected == StatusCode::FORBIDDEN {
            assert!(!body.contains("secret.luau"));
        }
    }

    fn control(&self, operation: &str, nonce: &str) -> Value {
        let response = self
            .client
            .post(format!("{}/api/agent/v1/{operation}", self.url))
            .bearer_auth(&self.controller_token)
            .json(&json!({
                "protocolVersion": 1,
                "requestId": Uuid::new_v4().to_string(),
                "sessionId": self.session_id,
                "bindingId": "ui-test-binding",
                "pluginNonce": nonce,
                "pluginBuild": "ui-http-regression"
            }))
            .send()
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response.json().unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Only the exact child created by this fixture is terminated.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn managed_instance_page_requires_a_current_source_capability() {
    let server = Server::start(true);
    server.page(None, StatusCode::FORBIDDEN);
    server.page(Some("wrong-token"), StatusCode::FORBIDDEN);
    server.page(Some(&server.controller_token), StatusCode::OK);

    let other = Server::start(true);
    server.page(Some(&other.controller_token), StatusCode::FORBIDDEN);
    let foreign = other.control("bind", "foreign-plugin");
    server.page(foreign["pluginToken"].as_str(), StatusCode::FORBIDDEN);

    let first = server.control("bind", "first-plugin");
    let first_token = first["pluginToken"].as_str().unwrap();
    server.page(Some(first_token), StatusCode::OK);

    let second = server.control("bind", "replacement-plugin");
    let second_token = second["pluginToken"].as_str().unwrap();
    assert_ne!(first_token, second_token);
    server.page(Some(first_token), StatusCode::FORBIDDEN);
    server.page(Some(second_token), StatusCode::OK);

    server.control("detach", "replacement-plugin");
    server.page(Some(second_token), StatusCode::FORBIDDEN);
    server.page(None, StatusCode::FORBIDDEN);
    server.page(Some(&server.controller_token), StatusCode::OK);
}

#[test]
fn manual_instance_page_remains_public() {
    let server = Server::start(false);
    server.page(None, StatusCode::OK);
    server.page(Some("irrelevant-header"), StatusCode::OK);
}
