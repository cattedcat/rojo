//! Opt-in synchronization control for one exact managed Studio binding.
//! Ownership and process attestation belong to the controller, never to a URL.
use crate::{
    session_id::SessionId,
    snapshot::RojoTree,
    web::util::{response, serialize_msgpack},
};
use crossbeam_channel::{Receiver, Sender};
use hyper::{body::HttpBody, Body, Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

pub const BUILD: &str = env!("ROJO_AGENT_BUILD");
const REQUEST_RECEIPT_LIMIT: usize = 4096;

#[derive(Debug, Default)]
pub struct AgentState {
    pub controller_token: Option<String>,
    pub expected_place_id: Option<u64>,
    pub revision: u64,
    pub digest: String,
    pub pending_source_changes: bool,
    pub source_error: Option<String>,
    binding: Option<Binding>,
    pub hold: Option<String>,
    hold_acknowledged: bool,
    released_holds: HashSet<String>,
    request_receipts: BTreeMap<String, String>,
    request_order: VecDeque<String>,
}
#[derive(Debug)]
struct Binding {
    id: String,
    nonce: String,
    build: String,
    token: String,
    applied: Option<(u64, String)>,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentRequest {
    pub protocol_version: u32,
    pub request_id: String,
    pub session_id: SessionId,
    pub binding_id: Option<String>,
    pub plugin_nonce: Option<String>,
    pub plugin_build: Option<String>,
    pub lease_id: Option<String>,
    pub revision: Option<u64>,
    pub digest: Option<String>,
}
pub struct Worker {
    pub state: Arc<Mutex<AgentState>>,
    pub receiver: Receiver<Command>,
    pub session_id: SessionId,
    pub start_path: std::path::PathBuf,
}

pub struct Command {
    pub operation: String,
    pub token: String,
    pub request: AgentRequest,
    pub reply: Sender<Result<Value, String>>,
}
impl AgentState {
    pub fn remember_request(
        &mut self,
        token: &str,
        op: &str,
        r: &AgentRequest,
    ) -> Result<(), String> {
        // Keep a bounded replay-conflict window without retaining capabilities.
        // Identical retries re-evaluate current state; leases enforce mutation
        // idempotence even if an older receipt has left this bounded window.
        let fingerprint = blake3::hash(&serde_json::to_vec(&(token, op, r)).unwrap())
            .to_hex()
            .to_string();
        if let Some(previous) = self.request_receipts.get(&r.request_id) {
            return if *previous == fingerprint {
                Ok(())
            } else {
                Err("requestId was reused with different operation or arguments".into())
            };
        }
        if self.request_order.len() == REQUEST_RECEIPT_LIMIT {
            if let Some(oldest) = self.request_order.pop_front() {
                self.request_receipts.remove(&oldest);
            }
        }
        self.request_order.push_back(r.request_id.clone());
        self.request_receipts
            .insert(r.request_id.clone(), fingerprint);
        Ok(())
    }
    pub fn permits_source_read(&self, token: &str) -> bool {
        self.controller_token.as_deref() == Some(token)
            || self.binding.as_ref().is_some_and(|b| b.token == token)
    }
    pub fn update(&mut self, tree: &RojoTree) {
        let digest = digest_tree(tree);
        if digest != self.digest {
            self.digest = digest;
            self.revision += 1;
        }
    }
    pub fn snapshot(&self, session: SessionId) -> Value {
        let applied = self.binding.as_ref().and_then(|b| b.applied.as_ref());
        json!({
            "protocolVersion": 1, "serverBuild": BUILD, "sessionId": session,
            "revision": self.revision, "digest": self.digest,
            "bindingId": self.binding.as_ref().map(|b| &b.id),
            "pluginNonce": self.binding.as_ref().map(|b| &b.nonce),
            "pluginBuild": self.binding.as_ref().map(|b| &b.build),
            "appliedRevision": applied.map(|p| p.0), "appliedDigest": applied.map(|p| &p.1),
            "hold": self.hold.as_ref().map(|lease| json!({"leaseId":lease,
                "revision":self.revision, "digest":self.digest,
                "quiescent": self.hold_acknowledged && self.source_error.is_none() && applied.is_some_and(|p| p.0 == self.revision && p.1 == self.digest)})),
            "pendingSourceChanges": self.pending_source_changes, "sourceError":self.source_error,
        })
    }
    pub fn authorize(
        &self,
        token: &str,
        op: &str,
        r: &AgentRequest,
        session: SessionId,
    ) -> Result<(), String> {
        if r.protocol_version != 1 || r.request_id.is_empty() || r.request_id.len() > 128 {
            return Err("unsupported protocol or invalid requestId".into());
        }
        if r.session_id != session {
            return Err("stale Rojo session".into());
        }
        if self.controller_token.as_deref() == Some(token) {
            return Ok(());
        }
        if matches!(op, "status" | "ack")
            && self.binding.as_ref().is_some_and(|b| {
                b.token == token
                    && r.binding_id.as_ref() == Some(&b.id)
                    && r.plugin_nonce.as_ref() == Some(&b.nonce)
            })
        {
            return Ok(());
        }
        Err("managed synchronization authorization failed".into())
    }
    pub fn apply(
        &mut self,
        op: &str,
        r: &AgentRequest,
        session: SessionId,
    ) -> Result<Value, String> {
        if matches!(op, "refresh" | "hold" | "release" | "detach") {
            if let Some(binding) = &self.binding {
                if r.binding_id.as_ref() != Some(&binding.id)
                    || r.plugin_nonce
                        .as_ref()
                        .is_some_and(|nonce| *nonce != binding.nonce)
                {
                    return Err("stale Studio binding".into());
                }
            }
        }
        match op {
            "status" => {}
            "bind" => {
                if self.hold.is_some() {
                    return Err("source hold prevents bind/reconnect".into());
                }
                let id = required(&r.binding_id, "bindingId")?;
                let nonce = required(&r.plugin_nonce, "pluginNonce")?;
                let build = required(&r.plugin_build, "pluginBuild")?;
                if let Some(b) = &self.binding {
                    if b.id != id {
                        return Err("another Studio binding owns this Rojo session".into());
                    }
                    if b.nonce == nonce {
                        if b.build != build {
                            return Err("bind arguments conflict".into());
                        }
                        let mut out = self.snapshot(session);
                        out["pluginToken"] = json!(b.token);
                        return Ok(out);
                    }
                }
                self.binding = Some(Binding {
                    id,
                    nonce,
                    build,
                    token: Uuid::new_v4().to_string(),
                    applied: None,
                });
                let mut out = self.snapshot(session);
                out["pluginToken"] = json!(self.binding.as_ref().unwrap().token);
                return Ok(out);
            }
            "ack" => {
                let b = self.binding.as_mut().ok_or("no managed Studio binding")?;
                if r.binding_id.as_ref() != Some(&b.id) || r.plugin_nonce.as_ref() != Some(&b.nonce)
                {
                    return Err("stale Studio binding".into());
                }
                if r.revision != Some(self.revision) || r.digest.as_ref() != Some(&self.digest) {
                    return Err("source advanced; synchronize again before acknowledging".into());
                }
                if let Some(lease) = &r.lease_id {
                    if self.hold.as_ref() != Some(lease) {
                        return Err("stale source hold acknowledgement".into());
                    }
                    self.hold_acknowledged = true;
                }
                b.applied = Some((self.revision, self.digest.clone()));
            }
            "hold" => {
                if self.binding.is_none() {
                    return Err("no managed Studio binding".into());
                }
                if self.source_error.is_some() {
                    return Err("source refresh failed; repair before holding".into());
                }
                let lease = required(&r.lease_id, "leaseId")?;
                if self.hold.as_ref().is_some_and(|old| *old != lease) {
                    return Err("different source hold is active".into());
                }
                if self.released_holds.contains(&lease) {
                    return Err("source hold lease has already ended".into());
                }
                if self.hold.is_none() {
                    self.hold_acknowledged = false;
                }
                self.hold = Some(lease);
            }
            "release" => {
                let lease = required(&r.lease_id, "leaseId")?;
                if self.hold.is_none() && self.released_holds.contains(&lease) {
                    return Ok(self.snapshot(session));
                }
                if self.hold.as_ref() != Some(&lease) {
                    return Err("stale or missing source hold".into());
                }
                self.hold = None;
                self.hold_acknowledged = false;
                self.released_holds.insert(lease);
            }
            "detach" => {
                if self.hold.is_some() {
                    return Err("source hold prevents detach".into());
                }
                if self
                    .binding
                    .as_ref()
                    .is_some_and(|b| r.binding_id.as_ref() != Some(&b.id))
                {
                    return Err("stale Studio binding".into());
                }
                self.binding = None;
            }
            "refresh" => {
                if self.hold.is_some() {
                    return Err("source hold prevents refresh".into());
                }
            }
            _ => return Err("unknown managed synchronization operation".into()),
        }
        Ok(self.snapshot(session))
    }
}
fn required(value: &Option<String>, name: &str) -> Result<String, String> {
    value
        .as_ref()
        .filter(|v| !v.is_empty() && v.len() <= 256)
        .cloned()
        .ok_or_else(|| format!("invalid {name}"))
}
// Hash the actual Rojo DOM, including floating point bit representations and
// referents. This is a session-local semantic source revision, not a Git hash.
fn digest_tree(tree: &RojoTree) -> String {
    let mut h = blake3::Hasher::new();
    for instance in std::iter::once(tree.root()).chain(tree.descendants(tree.get_root_id())) {
        let props: BTreeMap<_, _> = instance
            .properties()
            .iter()
            .map(|(k, v)| (k.as_str(), v))
            .collect();
        h.update(
            &serialize_msgpack(&(
                instance.id().to_string(),
                instance.name(),
                instance.class_name().as_str(),
                props,
                instance.children(),
                instance.metadata().ignore_unknown_instances,
            ))
            .expect("DOM is serializable"),
        );
    }
    h.finalize().to_hex().to_string()
}

pub async fn route(
    state: Arc<Mutex<AgentState>>,
    sender: Sender<Command>,
    session: SessionId,
    mut req: Request<Body>,
) -> Response<Body> {
    let op = req
        .uri()
        .path()
        .trim_start_matches("/api/agent/v1/")
        .to_owned();
    let token = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("")
        .to_owned();
    let mut bytes = Vec::new();
    while let Some(chunk) = req.body_mut().data().await {
        match chunk {
            Ok(chunk) if bytes.len() + chunk.len() <= 16384 => bytes.extend_from_slice(&chunk),
            _ => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error":"invalid or oversized request"}),
                )
            }
        }
    }
    let r: AgentRequest = match serde_json::from_slice(&bytes) {
        Ok(r) => r,
        Err(e) => return json_response(StatusCode::BAD_REQUEST, json!({"error":e.to_string()})),
    };
    let request_id = r.request_id.clone();
    if let Err(e) = state.lock().unwrap().authorize(&token, &op, &r, session) {
        return agent_response(
            StatusCode::CONFLICT,
            json!({"error":e}),
            session,
            &request_id,
        );
    }
    let (tx, rx) = crossbeam_channel::bounded(1);
    if sender
        .send(Command {
            operation: op,
            token,
            request: r,
            reply: tx,
        })
        .is_err()
    {
        return agent_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"source worker stopped"}),
            session,
            &request_id,
        );
    }
    match tokio::task::spawn_blocking(move || rx.recv_timeout(Duration::from_secs(15))).await {
        Ok(Ok(Ok(result))) => agent_response(StatusCode::OK, result, session, &request_id),
        Ok(Ok(Err(e))) => agent_response(
            StatusCode::CONFLICT,
            json!({"error":e}),
            session,
            &request_id,
        ),
        _ => agent_response(
            StatusCode::GATEWAY_TIMEOUT,
            json!({"error":"source operation deadline exceeded"}),
            session,
            &request_id,
        ),
    }
}
fn agent_response(
    status: StatusCode,
    mut value: Value,
    session: SessionId,
    request_id: &str,
) -> Response<Body> {
    value["protocolVersion"] = json!(1);
    value["sessionId"] = json!(session);
    value["requestId"] = json!(request_id);
    json_response(status, value)
}
fn json_response(status: StatusCode, value: Value) -> Response<Body> {
    response(status, "application/json", value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve_session::ServeSession;
    use memofs::Vfs;
    use std::fs;
    fn fixture() -> (tempfile::TempDir, ServeSession) {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("default.project.json"), r#"{"name":"Isolated","tree":{"$className":"DataModel","ReplicatedStorage":{"Test":{"$path":"test.luau"}}}}"#).unwrap();
        fs::write(dir.path().join("test.luau"), "return 1").unwrap();
        let vfs = Vfs::new_default().unwrap();
        vfs.set_watch_enabled(false);
        let session = ServeSession::new(vfs, dir.path()).unwrap();
        {
            let mut agent = session.agent.lock().unwrap();
            agent.controller_token = Some("controller".repeat(4));
            agent.update(&session.tree());
        }
        (dir, session)
    }
    fn request(session: &ServeSession, extra: Value) -> AgentRequest {
        let mut value = json!({"protocolVersion":1,"requestId":Uuid::new_v4().to_string(),"sessionId":session.session_id(),
            "bindingId":"binding-a", "pluginNonce":"nonce-a", "pluginBuild":"test"});
        for (key, value2) in extra.as_object().unwrap() {
            value[key] = value2.clone();
        }
        serde_json::from_value(value).unwrap()
    }
    fn call(session: &ServeSession, operation: &str, extra: Value) -> Result<Value, String> {
        let (tx, rx) = crossbeam_channel::bounded(1);
        session
            .agent_sender
            .send(Command {
                operation: operation.into(),
                token: "controller".repeat(4),
                request: request(session, extra),
                reply: tx,
            })
            .unwrap();
        rx.recv_timeout(Duration::from_secs(3)).unwrap()
    }
    #[test]
    fn reused_request_ids_reject_conflicts_and_receipts_are_bounded() {
        let (_, session) = fixture();
        let mut state = session.agent.lock().unwrap();
        let mut r = request(&session, json!({"requestId":"retry"}));
        state.remember_request("controller", "status", &r).unwrap();
        state.remember_request("controller", "status", &r).unwrap();
        assert!(state.remember_request("controller", "hold", &r).is_err());
        r.binding_id = Some("other".into());
        assert!(state.remember_request("controller", "status", &r).is_err());
        for i in 0..REQUEST_RECEIPT_LIMIT {
            r.request_id = format!("bounded-{i}");
            state.remember_request("controller", "status", &r).unwrap();
        }
        assert_eq!(state.request_receipts.len(), REQUEST_RECEIPT_LIMIT);
        assert_eq!(state.request_order.len(), REQUEST_RECEIPT_LIMIT);
        assert!(!state.request_receipts.contains_key("retry"));
    }
    #[test]
    fn explicit_refresh_reads_disk_without_any_watcher_event() {
        let (dir, session) = fixture();
        let before = call(&session, "status", json!({})).unwrap();
        fs::write(dir.path().join("test.luau"), "return 2").unwrap();
        let after = call(&session, "refresh", json!({})).unwrap();
        assert!(after["revision"].as_u64().unwrap() > before["revision"].as_u64().unwrap());
        assert_ne!(before["digest"], after["digest"]);
        assert_eq!(
            call(&session, "refresh", json!({})).unwrap()["revision"],
            after["revision"]
        );
    }
    #[test]
    fn hold_needs_applied_ack_and_cannot_be_released_by_an_old_lease() {
        let (dir, session) = fixture();
        let bound = call(&session, "bind", json!({})).unwrap();
        let hold = call(&session, "hold", json!({"leaseId":"lease-a"})).unwrap();
        assert_eq!(hold["hold"]["quiescent"], false);
        assert!(call(&session, "ack", json!({"revision":0,"digest":"wrong"})).is_err());
        let ack = call(
            &session,
            "ack",
            json!({"revision":bound["revision"],"digest":bound["digest"]}),
        )
        .unwrap();
        assert_eq!(ack["hold"]["quiescent"], false);
        let barrier_ack = call(
            &session,
            "ack",
            json!({"revision":bound["revision"],"digest":bound["digest"],"leaseId":"lease-a"}),
        )
        .unwrap();
        assert_eq!(barrier_ack["hold"]["quiescent"], true);
        fs::write(dir.path().join("test.luau"), "return 3").unwrap();
        assert!(call(&session, "refresh", json!({})).is_err());
        assert!(call(&session, "bind", json!({"pluginNonce":"nonce-b"})).is_err());
        assert!(call(&session, "detach", json!({})).is_err());
        assert_eq!(
            call(&session, "status", json!({})).unwrap()["digest"],
            bound["digest"]
        );
        assert!(call(&session, "release", json!({"leaseId":"other"})).is_err());
        let released = call(&session, "release", json!({"leaseId":"lease-a"})).unwrap();
        assert_ne!(released["digest"], bound["digest"]);
        assert!(call(&session, "hold", json!({"leaseId":"lease-a"})).is_err());
        call(&session, "hold", json!({"leaseId":"lease-b"})).unwrap();
        assert!(call(&session, "release", json!({"leaseId":"lease-a"})).is_err());
    }
    #[test]
    fn stale_sessions_bindings_and_plugin_tokens_cannot_control_the_server() {
        let (_, session) = fixture();
        let bound = call(&session, "bind", json!({})).unwrap();
        let token = bound["pluginToken"].as_str().unwrap();
        let state = session.agent.lock().unwrap();
        assert!(state
            .authorize(
                token,
                "release",
                &request(&session, json!({})),
                session.session_id()
            )
            .is_err());
        assert!(state
            .authorize(
                token,
                "ack",
                &request(&session, json!({"pluginNonce":"copied"})),
                session.session_id()
            )
            .is_err());
        assert!(state
            .authorize(
                "controllercontrollercontrollercontroller",
                "hold",
                &request(&session, json!({"sessionId":SessionId::new()})),
                session.session_id()
            )
            .is_err());
        drop(state);
        assert!(call(&session, "bind", json!({"bindingId":"binding-b"})).is_err());
        assert!(call(
            &session,
            "hold",
            json!({"bindingId":"binding-b", "leaseId":"lease"})
        )
        .is_err());
        let renewed = call(&session, "bind", json!({"pluginNonce":"nonce-b"})).unwrap();
        assert!(renewed["appliedRevision"].is_null());
        assert_ne!(renewed["pluginToken"], bound["pluginToken"]);
    }
    #[test]
    fn removing_an_authored_property_preserves_an_explicit_incremental_reset() {
        let (dir, session) = fixture();
        let path = dir.path().join("default.project.json");
        fs::write(&path, r#"{"name":"P","tree":{"$className":"DataModel","Workspace":{"Part":{"$className":"Part","$properties":{"Anchored":true}}}}}"#).unwrap();
        call(&session, "refresh", json!({})).unwrap();
        let cursor = session.message_queue().cursor();
        fs::write(&path, r#"{"name":"P","tree":{"$className":"DataModel","Workspace":{"Part":{"$className":"Part"}}}}"#).unwrap();
        call(&session, "refresh", json!({})).unwrap();
        let (_, patches) = session.message_queue().read_since(cursor).unwrap();
        assert!(patches.iter().flat_map(|p| &p.updated).any(|update| update
            .changed_properties
            .get(&"Anchored".into())
            .is_some_and(Option::is_none)));
    }

    #[test]
    fn failed_refresh_does_not_claim_fresh_source_or_quiescence() {
        let (dir, session) = fixture();
        call(&session, "bind", json!({})).unwrap();
        fs::write(dir.path().join("default.project.json"), "invalid").unwrap();
        let result = call(&session, "refresh", json!({})).unwrap();
        assert!(result["sourceError"].is_string());
        assert!(call(&session, "hold", json!({"leaseId":"lease"})).is_err());
    }
}
