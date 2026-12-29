//! Session-scoped background-instance inventory and manual kill.
//!
//! These routes deliberately bypass `session_tools`' busy gate: the user may close a browser or
//! retained canvas while a run/lane is active. They never cancel a thread, a run, or a tool call.

use serde_json::Value;

use crate::api::{self, ApiResult, Ctx};
use crate::contract::{
    BackgroundInstance, BackgroundInstanceKind, BackgroundInstanceListResponse,
    DeleteBackgroundInstanceResult,
};
use crate::error::ApiError;
use crate::store::Store;
use crate::tools::browser::InstanceSummary;
use crate::tools::canvas::CanvasSummary;

use super::sessions::{plain, require_session, session_of, store_of};

/// Empty owner fields mean manual/sessionless creation and are omitted from the wire DTO.
fn present(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

/// Project browser inventory without adding owner metadata to the model's `browser list` receipt.
fn browser_dto(summary: InstanceSummary) -> BackgroundInstance {
    BackgroundInstance {
        kind: BackgroundInstanceKind::Browser,
        id: summary.id,
        thread_id: present(summary.owner.thread_id),
        call_id: present(summary.owner.call_id),
        run_scope: present(summary.owner.run_scope),
        started_at: summary.started_at,
        url: Some(summary.url),
        title: Some(summary.title),
        width: None,
        height: None,
        revision: None,
        ops: None,
    }
}

/// Project a retained canvas scene using the same ownership envelope as browsers.
fn canvas_dto(summary: CanvasSummary) -> BackgroundInstance {
    BackgroundInstance {
        kind: BackgroundInstanceKind::Canvas,
        id: summary.id,
        thread_id: present(summary.owner.thread_id),
        call_id: present(summary.owner.call_id),
        run_scope: present(summary.owner.run_scope),
        started_at: summary.started_at,
        url: None,
        title: None,
        width: Some(summary.width),
        height: Some(summary.height),
        revision: Some(summary.revision),
        ops: Some(summary.ops),
    }
}

/// Read both per-session registries. No store lock is held while browser handles are inspected,
/// and a missing host map/registry is an empty inventory rather than an error.
async fn inventory(store: &Store, session_id: &str) -> Vec<BackgroundInstance> {
    let browsers = match store.browser_instance_hosts() {
        Some(hosts) => hosts.list_session(session_id).await,
        None => Vec::new(),
    };
    let canvases = match store.canvas_instance_hosts() {
        Some(hosts) => hosts.list_session(session_id),
        None => Vec::new(),
    };

    browsers
        .into_iter()
        .map(browser_dto)
        .chain(canvases.into_iter().map(canvas_dto))
        .collect()
}

/// `GET /v1/harness/sessions/{session_id}/background-instances`.
pub async fn get_session_background_instances(ctx: &mut Ctx) -> ApiResult {
    ctx.ignore_body().await;

    let session_id = session_of(ctx);
    require_session(ctx, &session_id)?;

    let instances = inventory(store_of(ctx), &session_id).await;
    let response = BackgroundInstanceListResponse { instances };

    plain(serde_json::to_value(response).unwrap_or(Value::Null))
}

/// `DELETE /v1/harness/sessions/{session_id}/background-instances/{kind}/{instance_id}`.
///
/// The id is looked up only in the addressed session registry. Unknown ids, ids belonging to a
/// different session, and ids of the wrong family all produce the same clear 404. The operation
/// lock is the registry's own close path; no session-wide `killAll` is involved.
pub async fn delete_session_background_instance(ctx: &mut Ctx) -> ApiResult {
    ctx.ignore_body().await;

    let session_id = session_of(ctx);
    require_session(ctx, &session_id)?;

    let kind = match ctx.param("kind") {
        "browser" => BackgroundInstanceKind::Browser,
        "canvas" => BackgroundInstanceKind::Canvas,
        other => {
            return Err(ApiError::bad_request(format!(
                "Unknown background instance kind \"{other}\"; expected \"browser\" or \"canvas\"."
            )));
        }
    };
    let instance_id = ctx.param("instance_id").to_owned();
    let missing = || api::missing_in("background instance", &instance_id, &session_id);
    let store = store_of(ctx);

    let killed = match kind {
        BackgroundInstanceKind::Browser => {
            let host = store
                .browser_instance_hosts()
                .and_then(|hosts| hosts.session_if_exists(&session_id))
                .ok_or_else(|| missing())?;

            host.registry()
                .kill(&instance_id)
                .await
                .map_err(|_| missing())?
        }
        BackgroundInstanceKind::Canvas => {
            let registry = store
                .canvas_instance_hosts()
                .and_then(|hosts| hosts.session_if_exists(&session_id))
                .ok_or_else(|| missing())?;
            let id = Value::String(instance_id.clone());

            registry.kill(&id).await.map_err(|_| missing())?
        }
    };

    let response = DeleteBackgroundInstanceResult {
        killed: true,
        kind,
        id: killed,
    };

    plain(serde_json::to_value(response).unwrap_or(Value::Null))
}
