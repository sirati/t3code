//! In-process C-ABI and Android JNI bindings for `t3-quic-core`.
//!
//! - On Android: loaded in-process via `System.loadLibrary("t3_quic_mobile")` by
//!   `expo.modules.t3quictunnel.T3QuicTunnelModule` (with `ConnectivityManager.NetworkCallback`
//!   triggering `nativeMigrateTunnels()` on Wi-Fi <-> cellular handovers).
//! - On iOS: linked statically (`libt3_quic_mobile.a`) using the C-ABI functions below.

use std::ffi::{CStr, CString, c_char};
use std::sync::OnceLock;

use t3_quic_core::client::{
    DirectFileDownloadRequest, DirectFileUploadRequest, QuicClientManager, TunnelBulkBatchRequest,
    TunnelEnsureRequest,
};
use t3_quic_core::redundancy::RedundancyMode;

struct GlobalMobileState {
    runtime: tokio::runtime::Runtime,
    manager: QuicClientManager,
}

static MOBILE_STATE: OnceLock<GlobalMobileState> = OnceLock::new();

fn state() -> Result<&'static GlobalMobileState, String> {
    if let Some(st) = MOBILE_STATE.get() {
        return Ok(st);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .thread_name("t3-quic-mobile")
        .build()
        .map_err(|e| format!("failed to start mobile QUIC runtime: {e}"))?;
    let manager = QuicClientManager::spawn(runtime.handle());
    Ok(MOBILE_STATE.get_or_init(|| GlobalMobileState { runtime, manager }))
}

fn ensure_tunnel_json_inner(request_json: &str) -> Result<String, String> {
    let st = state()?;
    let req: TunnelEnsureRequest = serde_json::from_str(request_json)
        .map_err(|e| format!("invalid QUIC tunnel request: {e}"))?;
    let res = st.runtime.block_on(st.manager.ensure_tunnel(req))?;
    serde_json::to_string(&res).map_err(|e| format!("serialize error: {e}"))
}

fn get_statuses_json_inner() -> String {
    let Ok(st) = state() else {
        return "[]".to_string();
    };
    let statuses = st.runtime.block_on(st.manager.get_statuses());
    serde_json::to_string(&statuses).unwrap_or_else(|_| "[]".to_string())
}

fn download_file_json_inner(request_json: &str) -> Result<String, String> {
    let st = state()?;
    let req: DirectFileDownloadRequest = serde_json::from_str(request_json)
        .map_err(|e| format!("invalid direct download request: {e}"))?;
    let res = st.runtime.block_on(st.manager.download_file_to_path(req))?;
    serde_json::to_string(&res).map_err(|e| format!("serialize error: {e}"))
}

fn error_json(err: &str) -> String {
    serde_json::json!({ "error": err }).to_string()
}

fn get_download_progress_json_inner(dest_path: &str) -> Option<String> {
    let st = state().ok()?;
    let snap = st.manager.get_download_progress(dest_path)?;
    serde_json::to_string(&snap).ok()
}

fn upload_file_json_inner(request_json: &str) -> Result<String, String> {
    let st = state()?;
    let req: DirectFileUploadRequest = serde_json::from_str(request_json)
        .map_err(|e| format!("invalid direct upload request: {e}"))?;
    let res = st.runtime.block_on(st.manager.upload_file_from_path(req))?;
    serde_json::to_string(&res).map_err(|e| format!("serialize error: {e}"))
}

fn fetch_bulk_batch_json_inner(request_json: &str) -> Result<String, String> {
    let st = state()?;
    let req: TunnelBulkBatchRequest = serde_json::from_str(request_json)
        .map_err(|e| format!("invalid bulk batch request: {e}"))?;
    let res = st.runtime.block_on(st.manager.fetch_bulk_batch(req))?;
    serde_json::to_string(&res).map_err(|e| format!("serialize error: {e}"))
}

// ============================================================================
// C ABI (for iOS staticlib / Swift / C++ Nitro / general FFI)
// ============================================================================

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_ensure_tunnel_json(request_json: *const c_char) -> *mut c_char {
    if request_json.is_null() {
        return std::ptr::null_mut();
    }
    let raw = unsafe { CStr::from_ptr(request_json) };
    let Ok(text) = raw.to_str() else {
        return std::ptr::null_mut();
    };
    match ensure_tunnel_json_inner(text) {
        Ok(json) => CString::new(json)
            .map(CString::into_raw)
            .unwrap_or(std::ptr::null_mut()),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_get_statuses_json() -> *mut c_char {
    let json = get_statuses_json_inner();
    CString::new(json)
        .map(CString::into_raw)
        .unwrap_or(std::ptr::null_mut())
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_migrate_all() {
    if let Ok(st) = state() {
        st.manager.migrate_all();
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_set_redundancy_mode(mode: *const c_char) -> bool {
    if mode.is_null() {
        return false;
    }
    let raw = unsafe { CStr::from_ptr(mode) };
    let Some(parsed) = raw.to_str().ok().and_then(RedundancyMode::parse) else {
        return false;
    };
    if let Ok(st) = state() {
        st.manager.set_redundancy_mode(parsed);
        true
    } else {
        false
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_close_all() {
    if let Ok(st) = state() {
        st.manager.close_all();
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_download_file_json(request_json: *const c_char) -> *mut c_char {
    if request_json.is_null() {
        return std::ptr::null_mut();
    }
    let raw = unsafe { CStr::from_ptr(request_json) };
    let Ok(text) = raw.to_str() else {
        return std::ptr::null_mut();
    };
    let json = match download_file_json_inner(text) {
        Ok(json) => json,
        Err(err) => error_json(&err),
    };
    CString::new(json)
        .map(CString::into_raw)
        .unwrap_or(std::ptr::null_mut())
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_get_download_progress_json(dest_path: *const c_char) -> *mut c_char {
    if dest_path.is_null() {
        return std::ptr::null_mut();
    }
    let raw = unsafe { CStr::from_ptr(dest_path) };
    let Ok(text) = raw.to_str() else {
        return std::ptr::null_mut();
    };
    match get_download_progress_json_inner(text) {
        Some(json) => CString::new(json)
            .map(CString::into_raw)
            .unwrap_or(std::ptr::null_mut()),
        None => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_upload_file_json(request_json: *const c_char) -> *mut c_char {
    if request_json.is_null() {
        return std::ptr::null_mut();
    }
    let raw = unsafe { CStr::from_ptr(request_json) };
    let Ok(text) = raw.to_str() else {
        return std::ptr::null_mut();
    };
    match upload_file_json_inner(text) {
        Ok(json) => CString::new(json)
            .map(CString::into_raw)
            .unwrap_or(std::ptr::null_mut()),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_fetch_bulk_batch_json(request_json: *const c_char) -> *mut c_char {
    if request_json.is_null() {
        return std::ptr::null_mut();
    }
    let raw = unsafe { CStr::from_ptr(request_json) };
    let Ok(text) = raw.to_str() else {
        return std::ptr::null_mut();
    };
    match fetch_bulk_batch_json_inner(text) {
        Ok(json) => CString::new(json)
            .map(CString::into_raw)
            .unwrap_or(std::ptr::null_mut()),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_set_disabled_classes_json(classes_json: *const c_char) -> bool {
    if classes_json.is_null() {
        return false;
    }
    let raw = unsafe { CStr::from_ptr(classes_json) };
    let Ok(text) = raw.to_str() else {
        return false;
    };
    let Ok(classes) = serde_json::from_str::<Vec<String>>(text) else {
        return false;
    };
    if let Ok(st) = state() {
        st.manager.set_disabled_classes(classes);
        true
    } else {
        false
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn t3_quic_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        unsafe {
            let _ = CString::from_raw(ptr);
        }
    }
}

// ============================================================================
// Android JNI exports (compiled in-process into libt3_quic_mobile.so)
// ============================================================================

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeEnsureTunnel<
    'local,
>(
    mut env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
    request_json: jni::objects::JString<'local>,
) -> jni::sys::jstring {
    let Ok(raw) = env.get_string(&request_json) else {
        return std::ptr::null_mut();
    };
    let text: String = raw.into();
    match ensure_tunnel_json_inner(&text) {
        Ok(json) => env
            .new_string(json)
            .map(|s| s.into_raw())
            .unwrap_or(std::ptr::null_mut()),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeGetTunnelStatuses<
    'local,
>(
    env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
) -> jni::sys::jstring {
    let json = get_statuses_json_inner();
    env.new_string(json)
        .map(|s| s.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeSetDisabledClasses<
    'local,
>(
    mut env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
    classes_json: jni::objects::JString<'local>,
) -> jni::sys::jboolean {
    let Ok(raw) = env.get_string(&classes_json) else {
        return 0;
    };
    let text: String = raw.into();
    let Ok(classes) = serde_json::from_str::<Vec<String>>(&text) else {
        return 0;
    };
    if let Ok(st) = state() {
        st.manager.set_disabled_classes(classes);
        1
    } else {
        0
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeMigrateTunnels<
    'local,
>(
    _env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
) {
    if let Ok(st) = state() {
        st.manager.migrate_all();
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeSetRedundancyMode<
    'local,
>(
    mut env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
    mode: jni::objects::JString<'local>,
) -> jni::sys::jboolean {
    let Ok(raw) = env.get_string(&mode) else {
        return 0;
    };
    let text: String = raw.into();
    let Some(parsed) = RedundancyMode::parse(&text) else {
        return 0;
    };
    if let Ok(st) = state() {
        st.manager.set_redundancy_mode(parsed);
        1
    } else {
        0
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeDownloadFileToPath<
    'local,
>(
    mut env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
    request_json: jni::objects::JString<'local>,
) -> jni::sys::jstring {
    let Ok(raw) = env.get_string(&request_json) else {
        return std::ptr::null_mut();
    };
    let text: String = raw.into();
    let json = match download_file_json_inner(&text) {
        Ok(json) => json,
        Err(err) => error_json(&err),
    };
    env.new_string(json)
        .map(|s| s.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeGetDownloadProgress<
    'local,
>(
    mut env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
    dest_path: jni::objects::JString<'local>,
) -> jni::sys::jstring {
    let Ok(raw) = env.get_string(&dest_path) else {
        return std::ptr::null_mut();
    };
    let text: String = raw.into();
    match get_download_progress_json_inner(&text) {
        Some(json) => env
            .new_string(json)
            .map(|s| s.into_raw())
            .unwrap_or(std::ptr::null_mut()),
        None => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeUploadFileFromPath<
    'local,
>(
    mut env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
    request_json: jni::objects::JString<'local>,
) -> jni::sys::jstring {
    let Ok(raw) = env.get_string(&request_json) else {
        return std::ptr::null_mut();
    };
    let text: String = raw.into();
    match upload_file_json_inner(&text) {
        Ok(json) => env
            .new_string(json)
            .map(|s| s.into_raw())
            .unwrap_or(std::ptr::null_mut()),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeFetchBulkBatch<
    'local,
>(
    mut env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
    request_json: jni::objects::JString<'local>,
) -> jni::sys::jstring {
    let Ok(raw) = env.get_string(&request_json) else {
        return std::ptr::null_mut();
    };
    let text: String = raw.into();
    match fetch_bulk_batch_json_inner(&text) {
        Ok(json) => env
            .new_string(json)
            .map(|s| s.into_raw())
            .unwrap_or(std::ptr::null_mut()),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_expo_modules_t3quictunnel_T3QuicTunnelModule_nativeCloseAllTunnels<
    'local,
>(
    _env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
) {
    if let Ok(st) = state() {
        st.manager.close_all();
    }
}
