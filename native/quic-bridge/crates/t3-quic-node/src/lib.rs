//! In-process Node-API (`.node`) addon exposing `t3-quic-core`'s QUIC flaky-link client
//! directly inside Electron and Node.js with zero extra subprocesses.

use std::sync::{Arc, OnceLock};

use napi::bindgen_prelude::Function;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;
use t3_quic_core::client::{
    DirectFileDownloadRequest, DirectFileUploadRequest, QuicClientManager,
    QuicRpcStreamOpenRequest, TunnelBulkBatchRequest, TunnelEnsureRequest,
};
use t3_quic_core::redundancy::RedundancyMode;

static SHARED_RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn runtime() -> napi::Result<&'static tokio::runtime::Runtime> {
    if let Some(rt) = SHARED_RUNTIME.get() {
        return Ok(rt);
    }
    let created = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .thread_name("t3-quic-node")
        .build()
        .map_err(|e| napi::Error::from_reason(format!("failed to start QUIC runtime: {e}")))?;
    Ok(SHARED_RUNTIME.get_or_init(|| created))
}

#[napi]
pub struct QuicTunnelManager {
    manager: Arc<QuicClientManager>,
}

#[napi]
impl QuicTunnelManager {
    #[napi(constructor)]
    pub fn new() -> napi::Result<Self> {
        let rt = runtime()?;
        Ok(Self {
            manager: Arc::new(QuicClientManager::spawn(rt.handle())),
        })
    }

    #[napi]
    pub async fn ensure_tunnel(&self, request_json: String) -> napi::Result<String> {
        let req: TunnelEnsureRequest = serde_json::from_str(&request_json)
            .map_err(|e| napi::Error::from_reason(format!("invalid QUIC tunnel request: {e}")))?;
        let manager = Arc::clone(&self.manager);
        let rt = runtime()?;
        let res = rt
            .spawn(async move { manager.ensure_tunnel(req).await })
            .await
            .map_err(|e| napi::Error::from_reason(format!("QUIC task join error: {e}")))?
            .map_err(napi::Error::from_reason)?;
        serde_json::to_string(&res)
            .map_err(|e| napi::Error::from_reason(format!("serialize error: {e}")))
    }

    #[napi]
    pub async fn get_tunnel_statuses(&self) -> napi::Result<String> {
        let manager = Arc::clone(&self.manager);
        let rt = runtime()?;
        let statuses = rt
            .spawn(async move { manager.get_statuses().await })
            .await
            .map_err(|e| napi::Error::from_reason(format!("QUIC status join error: {e}")))?;
        serde_json::to_string(&statuses)
            .map_err(|e| napi::Error::from_reason(format!("serialize error: {e}")))
    }

    #[napi]
    pub fn migrate_tunnels(&self) {
        self.manager.migrate_all();
    }

    #[napi]
    pub fn set_redundancy_mode(&self, mode: String) -> napi::Result<()> {
        let parsed = RedundancyMode::parse(&mode)
            .ok_or_else(|| napi::Error::from_reason(format!("invalid redundancy mode: {mode}")))?;
        self.manager.set_redundancy_mode(parsed);
        Ok(())
    }

    #[napi]
    pub fn set_disabled_classes(&self, classes_json: String) -> napi::Result<()> {
        let classes: Vec<String> = serde_json::from_str(&classes_json)
            .map_err(|e| napi::Error::from_reason(format!("invalid disabled classes JSON: {e}")))?;
        self.manager.set_disabled_classes(classes);
        Ok(())
    }

    #[napi]
    pub fn close_all_tunnels(&self) {
        self.manager.close_all();
    }

    #[napi]
    pub fn set_rpc_event_callback(&self, callback: Function<'_, String, ()>) -> napi::Result<()> {
        let tsfn: ThreadsafeFunction<String, (), String, napi::Status, false, true> = callback
            .build_threadsafe_function()
            .callee_handled::<false>()
            .weak::<true>()
            .build()?;
        self.manager.set_rpc_event_callback(Some(Arc::new(move |event| {
            if let Ok(json) = serde_json::to_string(&event) {
                let _ = tsfn.call(json, ThreadsafeFunctionCallMode::NonBlocking);
            }
        })));
        Ok(())
    }

    #[napi]
    pub async fn open_rpc_stream(&self, request_json: String) -> napi::Result<f64> {
        let req: QuicRpcStreamOpenRequest = serde_json::from_str(&request_json)
            .map_err(|e| napi::Error::from_reason(format!("invalid QUIC RPC stream request: {e}")))?;
        let manager = Arc::clone(&self.manager);
        let rt = runtime()?;
        let stream_id = rt
            .spawn(async move { manager.open_rpc_stream(req).await })
            .await
            .map_err(|e| napi::Error::from_reason(format!("QUIC RPC stream task error: {e}")))?
            .map_err(napi::Error::from_reason)?;
        Ok(stream_id as f64)
    }

    #[napi]
    pub fn close_rpc_stream(&self, stream_id: f64) {
        if stream_id.is_finite() && stream_id >= 0.0 {
            self.manager.close_rpc_stream(stream_id as u64);
        }
    }

    #[napi]
    pub async fn download_file_to_path(&self, request_json: String) -> napi::Result<String> {
        let req: DirectFileDownloadRequest = serde_json::from_str(&request_json)
            .map_err(|e| napi::Error::from_reason(format!("invalid direct download request: {e}")))?;
        let manager = Arc::clone(&self.manager);
        let rt = runtime()?;
        let res = rt
            .spawn(async move { manager.download_file_to_path(req).await })
            .await
            .map_err(|e| napi::Error::from_reason(format!("QUIC download task error: {e}")))?
            .map_err(napi::Error::from_reason)?;
        serde_json::to_string(&res)
            .map_err(|e| napi::Error::from_reason(format!("serialize error: {e}")))
    }

    #[napi]
    pub async fn upload_file_from_path(&self, request_json: String) -> napi::Result<String> {
        let req: DirectFileUploadRequest = serde_json::from_str(&request_json)
            .map_err(|e| napi::Error::from_reason(format!("invalid direct upload request: {e}")))?;
        let manager = Arc::clone(&self.manager);
        let rt = runtime()?;
        let res = rt
            .spawn(async move { manager.upload_file_from_path(req).await })
            .await
            .map_err(|e| napi::Error::from_reason(format!("QUIC upload task error: {e}")))?
            .map_err(napi::Error::from_reason)?;
        serde_json::to_string(&res)
            .map_err(|e| napi::Error::from_reason(format!("serialize error: {e}")))
    }

    #[napi]
    pub async fn fetch_bulk_batch(&self, request_json: String) -> napi::Result<String> {
        let req: TunnelBulkBatchRequest = serde_json::from_str(&request_json)
            .map_err(|e| napi::Error::from_reason(format!("invalid bulk batch request: {e}")))?;
        let manager = Arc::clone(&self.manager);
        let rt = runtime()?;
        let res = rt
            .spawn(async move { manager.fetch_bulk_batch(req).await })
            .await
            .map_err(|e| napi::Error::from_reason(format!("QUIC batch task error: {e}")))?
            .map_err(napi::Error::from_reason)?;
        serde_json::to_string(&res)
            .map_err(|e| napi::Error::from_reason(format!("serialize error: {e}")))
    }
}
