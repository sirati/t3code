#![deny(unsafe_code)]

use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use t3_quic_core::redundancy::RedundancyMode;
use t3_quic_core::server::{QuicServerReady, current_binary_hash, start_quic_server};
use t3_quic_core::transport::DEFAULT_ALPN;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, watch};

const DETACH_GRACE_PERIOD: Duration = Duration::from_secs(60);
const CONTROL_PROTOCOL_VERSION: u32 = 2;
const SHUTDOWN_WAIT_IDLE_TIMEOUT: Duration = Duration::from_millis(500);
const SERVER_PROFILE_TOKEN_ENV: &str = "T3CODE_QUIC_SERVER_PROFILE_TOKEN";

fn read_server_profile_token_from_env() -> Option<String> {
    std::env::var(SERVER_PROFILE_TOKEN_ENV)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[cfg(unix)]
const ATTACH_REPLY_TIMEOUT: Duration = Duration::from_secs(3);
#[cfg(unix)]
const GRACEFUL_REPLACE_TIMEOUT: Duration = Duration::from_millis(1500);
#[cfg(unix)]
const SIGTERM_WAIT_TIMEOUT: Duration = Duration::from_secs(3);
#[cfg(unix)]
const SIGKILL_WAIT_TIMEOUT: Duration = Duration::from_secs(1);
#[cfg(unix)]
const PROCESS_POLL_INTERVAL: Duration = Duration::from_millis(25);
#[cfg(unix)]
const REPLACE_BIND_RETRY_LIMIT: usize = 20;
#[cfg(unix)]
const REPLACE_BIND_RETRY_DELAY: Duration = Duration::from_millis(50);
#[cfg(unix)]
const EXPECTED_BRIDGE_BINARY_NAME: &str = "t3-quic-bridge";

#[cfg(unix)]
const SIGNAL_TERM: i32 = 15;
#[cfg(unix)]
const SIGNAL_KILL: i32 = 9;
#[cfg(unix)]
const ERRNO_EPERM: i32 = 1;

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum ServerEvent {
    ServerReady {
        #[serde(rename = "listenAddr")]
        listen_addr: String,
        port: u16,
        #[serde(rename = "fingerprintSha256")]
        fingerprint_sha256: String,
        #[serde(
            rename = "webTransportFingerprintSha256",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        web_transport_fingerprint_sha256: Option<String>,
        alpn: String,
        #[serde(rename = "adaptiveRedundancy")]
        adaptive_redundancy: bool,
        #[serde(rename = "bulkSidecar", default)]
        bulk_sidecar: bool,
        #[serde(rename = "bulkPipelineDepth", default)]
        bulk_pipeline_depth: u32,
        #[serde(rename = "quicRpcStreams", default)]
        quic_rpc_streams: bool,
        #[serde(rename = "quicChannelPool", default)]
        quic_channel_pool: bool,
        #[serde(
            rename = "binaryHash",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        binary_hash: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pid: Option<u32>,
        #[serde(
            rename = "protocolVersion",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        protocol_version: Option<u32>,
        reattached: bool,
        #[serde(default, skip_serializing_if = "is_false")]
        replaced: bool,
    },
    WebTransportCertRotated {
        #[serde(rename = "webTransportFingerprintSha256")]
        web_transport_fingerprint_sha256: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum ControlCommand {
    Status,
    Attach {
        upstream: String,
        #[serde(default)]
        redundancy: Option<RedundancyMode>,
        #[serde(
            default,
            rename = "serverProfileToken",
            skip_serializing_if = "Option::is_none"
        )]
        server_profile_token: Option<String>,
    },
    SetUpstream {
        upstream: String,
    },
    SetRedundancy {
        mode: RedundancyMode,
    },
    Detach,
    Replace,
    Shutdown,
}

enum DaemonCommand {
    Control {
        cmd: ControlCommand,
        from_control_socket: bool,
    },
    StdinEof,
}

fn emit_event(event: &ServerEvent) {
    if let Ok(line) = serde_json::to_string(event) {
        let mut stdout = io::stdout().lock();
        let _ = writeln!(stdout, "{line}");
        let _ = stdout.flush();
    }
}

fn take_flag(args: &[String], name: &str) -> Option<String> {
    let mut i = 0;
    while i < args.len() {
        if args[i] == name {
            return args.get(i + 1).cloned();
        }
        if let Some(rest) = args[i].strip_prefix(&format!("{name}=")) {
            return Some(rest.to_string());
        }
        i += 1;
    }
    None
}

fn usage_and_exit() -> ! {
    eprintln!(
        "Usage:\n  t3-quic-bridge server --listen <addr:port> --upstream <addr:port> --cert-dir <dir> [--control-socket <unix-path>] [--alpn <alpn>] [--redundancy auto|1|2|3|off]"
    );
    std::process::exit(2);
}

fn ready_event(
    ready: &QuicServerReady,
    web_transport_fingerprint_sha256: &str,
    binary_hash: &str,
    reattached: bool,
    replaced: bool,
) -> ServerEvent {
    ServerEvent::ServerReady {
        listen_addr: ready.listen_addr.clone(),
        port: ready.port,
        fingerprint_sha256: ready.fingerprint_sha256.clone(),
        web_transport_fingerprint_sha256: Some(web_transport_fingerprint_sha256.to_string()),
        alpn: ready.alpn.clone(),
        adaptive_redundancy: ready.adaptive_redundancy,
        bulk_sidecar: ready.bulk_sidecar,
        bulk_pipeline_depth: ready.bulk_pipeline_depth,
        quic_rpc_streams: ready.quic_rpc_streams,
        quic_channel_pool: ready.quic_channel_pool,
        binary_hash: Some(binary_hash.to_string()),
        pid: Some(std::process::id()),
        protocol_version: Some(CONTROL_PROTOCOL_VERSION),
        reattached,
        replaced,
    }
}

#[cfg(unix)]
#[allow(unsafe_code)]
fn unix_kill(pid: i32, sig: i32) -> io::Result<()> {
    // Reject non-positive PIDs, PID 1, and self so we can never signal a process group or init.
    if pid <= 1 || pid == std::process::id() as i32 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("refusing to signal unsafe pid {pid}"),
        ));
    }
    unsafe extern "C" {
        fn kill(pid: std::ffi::c_int, sig: std::ffi::c_int) -> std::ffi::c_int;
    }
    let rc = unsafe { kill(pid as std::ffi::c_int, sig as std::ffi::c_int) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(unix)]
fn is_process_alive(pid: i32) -> bool {
    if pid <= 1 {
        return false;
    }
    if pid == std::process::id() as i32 {
        return true;
    }
    #[cfg(target_os = "linux")]
    if is_linux_zombie(pid) {
        return false;
    }
    match unix_kill(pid, 0) {
        Ok(()) => true,
        Err(err) => err.raw_os_error() == Some(ERRNO_EPERM),
    }
}

#[cfg(target_os = "linux")]
fn is_linux_zombie(pid: i32) -> bool {
    let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status")) else {
        return false;
    };
    status.lines().any(|line| {
        line.strip_prefix("State:")
            .is_some_and(|rest| rest.trim_start().starts_with('Z'))
    })
}

#[cfg(unix)]
fn matches_expected_binary_name(candidate: &Path, expected_name: &str) -> bool {
    let Some(file_name) = candidate.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    let clean = file_name.strip_suffix(" (deleted)").unwrap_or(file_name);
    if clean == expected_name {
        return true;
    }
    // Support Nix makeWrapper naming (`.<name>-wrapped`) if a distribution wraps the executable.
    clean
        .strip_prefix('.')
        .and_then(|rest| rest.strip_suffix("-wrapped"))
        .is_some_and(|inner| inner == expected_name)
}

#[cfg(target_os = "linux")]
fn verify_peer_process_image(pid: i32, expected_name: &str) -> bool {
    if pid <= 1 || pid == std::process::id() as i32 {
        return false;
    }
    if let Ok(exe_path) = std::fs::read_link(format!("/proc/{pid}/exe")) {
        return matches_expected_binary_name(&exe_path, expected_name);
    }
    if let Ok(comm) = std::fs::read_to_string(format!("/proc/{pid}/comm")) {
        return comm.trim() == expected_name;
    }
    false
}

#[cfg(all(unix, not(target_os = "linux")))]
fn verify_peer_process_image(pid: i32, expected_name: &str) -> bool {
    if pid <= 1 || pid == std::process::id() as i32 {
        return false;
    }
    let ps_bin = if Path::new("/bin/ps").exists() {
        "/bin/ps"
    } else {
        "ps"
    };
    let Ok(output) = std::process::Command::new(ps_bin)
        .args(["-p", &pid.to_string(), "-o", "comm="])
        .output()
    else {
        return false;
    };
    if !output.status.success() {
        return false;
    }
    let comm = String::from_utf8_lossy(&output.stdout);
    let trimmed = comm.trim();
    if trimmed.is_empty() {
        return false;
    }
    matches_expected_binary_name(Path::new(trimmed), expected_name)
}

#[cfg(unix)]
#[derive(Clone, Copy)]
struct ReplaceConfig<'a> {
    attach_reply_timeout: Duration,
    graceful_timeout: Duration,
    sigterm_timeout: Duration,
    sigkill_timeout: Duration,
    expected_binary_name: &'a str,
}

#[cfg(unix)]
impl Default for ReplaceConfig<'static> {
    fn default() -> Self {
        Self {
            attach_reply_timeout: ATTACH_REPLY_TIMEOUT,
            graceful_timeout: GRACEFUL_REPLACE_TIMEOUT,
            sigterm_timeout: SIGTERM_WAIT_TIMEOUT,
            sigkill_timeout: SIGKILL_WAIT_TIMEOUT,
            expected_binary_name: EXPECTED_BRIDGE_BINARY_NAME,
        }
    }
}

#[cfg(unix)]
struct MatchedConnection {
    ready: ServerEvent,
    reader: tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
    write_half: tokio::net::unix::OwnedWriteHalf,
}

#[cfg(unix)]
enum ConnectAction {
    Matched(Box<MatchedConnection>),
    Replaced,
    NoExistingDaemon,
}

#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReattachOutcome {
    Reattached,
    Replaced,
    NoExistingDaemon,
}

#[cfg(unix)]
async fn wait_until_process_exits(pid: i32, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if !is_process_alive(pid) {
            return true;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep(PROCESS_POLL_INTERVAL.min(deadline - now)).await;
    }
}

#[cfg(unix)]
async fn wait_for_graceful_exit(
    sock_path: &Path,
    reader: &mut tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
    external_pid: Option<i32>,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    let remaining = || deadline.saturating_duration_since(tokio::time::Instant::now());

    // Drain the control socket until the old daemon closes its end or the graceful budget expires.
    loop {
        let rem = remaining();
        if rem.is_zero() {
            break;
        }
        match tokio::time::timeout(rem, reader.next_line()).await {
            Ok(Ok(Some(_))) => continue,
            Ok(Ok(None)) | Ok(Err(_)) => break,
            Err(_) => break,
        }
    }

    if let Some(pid) = external_pid {
        return wait_until_process_exits(pid, remaining()).await;
    }

    // Without an external PID (for example, an in-process test listener), wait until the control
    // socket disappears or stops accepting connections.
    loop {
        if !sock_path.exists() || tokio::net::UnixStream::connect(sock_path).await.is_err() {
            return true;
        }
        let rem = remaining();
        if rem.is_zero() {
            return false;
        }
        tokio::time::sleep(PROCESS_POLL_INTERVAL.min(rem)).await;
    }
}

#[cfg(unix)]
async fn connect_or_replace_existing(
    sock_path: &Path,
    upstream: SocketAddr,
    mode: RedundancyMode,
    server_profile_token: Option<String>,
    expected_binary_hash: &str,
    cfg: ReplaceConfig<'_>,
) -> ConnectAction {
    let Ok(stream) = tokio::net::UnixStream::connect(sock_path).await else {
        return ConnectAction::NoExistingDaemon;
    };

    let cred_pid = stream
        .peer_cred()
        .ok()
        .and_then(|cred| cred.pid())
        .filter(|&pid| pid > 1);

    let (read_half, mut write_half) = stream.into_split();
    let attach = ControlCommand::Attach {
        upstream: upstream.to_string(),
        redundancy: Some(mode),
        server_profile_token,
    };
    let Ok(mut line) = serde_json::to_string(&attach) else {
        return ConnectAction::NoExistingDaemon;
    };
    line.push('\n');
    if write_half.write_all(line.as_bytes()).await.is_err() || write_half.flush().await.is_err() {
        return ConnectAction::NoExistingDaemon;
    }

    let mut reader = BufReader::new(read_half).lines();
    let reply = match tokio::time::timeout(cfg.attach_reply_timeout, reader.next_line()).await {
        Ok(Ok(Some(line))) => line,
        Ok(Ok(None)) | Ok(Err(_)) => return ConnectAction::NoExistingDaemon,
        Err(_) => return ConnectAction::NoExistingDaemon,
    };
    let Ok(parsed) = serde_json::from_str::<ServerEvent>(reply.trim()) else {
        return ConnectAction::NoExistingDaemon;
    };

    let ServerEvent::ServerReady {
        binary_hash: ref reported_hash,
        pid: reported_pid,
        protocol_version,
        ..
    } = parsed
    else {
        return ConnectAction::NoExistingDaemon;
    };

    if reported_hash.as_deref() == Some(expected_binary_hash) {
        return ConnectAction::Matched(Box::new(MatchedConnection {
            ready: parsed,
            reader,
            write_half,
        }));
    }

    let running_label = reported_hash.as_deref().unwrap_or("<unknown>");
    eprintln!(
        "Existing QUIC bridge daemon binary mismatch (running={running_label} expected={expected_binary_hash}); replacing daemon for upgrade"
    );

    let self_pid = std::process::id() as i32;
    let peer_pid = cred_pid
        .or_else(|| reported_pid.and_then(|p| i32::try_from(p).ok()))
        .filter(|&pid| pid > 1);
    let external_pid = peer_pid.filter(|&pid| pid != self_pid);

    // New v2+ daemons honor `replace` even while detached; legacy daemons (Dec 23) honor
    // `shutdown` because the `attach` command above cleared their detached flag.
    let stop_cmd = if protocol_version.unwrap_or(0) >= 2 {
        b"{\"type\":\"replace\"}\n".as_slice()
    } else {
        b"{\"type\":\"shutdown\"}\n".as_slice()
    };
    let _ = write_half.write_all(stop_cmd).await;
    let _ = write_half.flush().await;
    let _ = write_half.shutdown().await;

    let exited_gracefully =
        wait_for_graceful_exit(sock_path, &mut reader, external_pid, cfg.graceful_timeout).await;
    drop(reader);
    drop(write_half);

    if !exited_gracefully
        && let Some(pid) = external_pid
        && is_process_alive(pid)
    {
        if !verify_peer_process_image(pid, cfg.expected_binary_name) {
            eprintln!(
                "Refusing to signal peer PID {pid} on {}: process is not {}",
                sock_path.display(),
                cfg.expected_binary_name
            );
            return ConnectAction::NoExistingDaemon;
        }

        eprintln!(
            "Existing QUIC bridge daemon (pid={pid}) did not exit after graceful shutdown; sending SIGTERM"
        );
        let _ = unix_kill(pid, SIGNAL_TERM);
        let exited_after_term = wait_until_process_exits(pid, cfg.sigterm_timeout).await;

        if !exited_after_term && is_process_alive(pid) {
            if verify_peer_process_image(pid, cfg.expected_binary_name) {
                eprintln!(
                    "Existing QUIC bridge daemon (pid={pid}) did not exit after SIGTERM; sending SIGKILL"
                );
                let _ = unix_kill(pid, SIGNAL_KILL);
                let _ = wait_until_process_exits(pid, cfg.sigkill_timeout).await;
            } else {
                eprintln!(
                    "Refusing to SIGKILL PID {pid} on {}: process image changed",
                    sock_path.display()
                );
                return ConnectAction::NoExistingDaemon;
            }
        }
    }

    let _ = std::fs::remove_file(sock_path);
    ConnectAction::Replaced
}

#[cfg(unix)]
async fn try_reattach_existing(
    sock_path: &Path,
    upstream: SocketAddr,
    mode: RedundancyMode,
    server_profile_token: Option<String>,
    expected_binary_hash: &str,
) -> ReattachOutcome {
    let (parsed, mut reader, mut write_half) = match connect_or_replace_existing(
        sock_path,
        upstream,
        mode,
        server_profile_token,
        expected_binary_hash,
        ReplaceConfig::default(),
    )
    .await
    {
        ConnectAction::Matched(matched) => (matched.ready, matched.reader, matched.write_half),
        ConnectAction::Replaced => return ReattachOutcome::Replaced,
        ConnectAction::NoExistingDaemon => return ReattachOutcome::NoExistingDaemon,
    };

    emit_event(&parsed);

    // Stay attached as a lightweight control proxy until stdin sends detach/shutdown, closes,
    // or the backing daemon closes the control socket.
    let mut stdin_lines = BufReader::new(tokio::io::stdin()).lines();
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
    let mut sigusr1 =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1()).ok();

    loop {
        tokio::select! {
            peer_line = reader.next_line() => {
                match peer_line {
                    Ok(None) | Err(_) => break,
                    Ok(Some(line)) => {
                        if let Ok(event @ ServerEvent::WebTransportCertRotated { .. }) =
                            serde_json::from_str::<ServerEvent>(line.trim())
                        {
                            emit_event(&event);
                        }
                    }
                }
            }
            maybe_in = stdin_lines.next_line() => {
                match maybe_in {
                    Ok(Some(raw)) => {
                        let trimmed = raw.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if write_half.write_all(format!("{trimmed}\n").as_bytes()).await.is_err() {
                            break;
                        }
                        let _ = write_half.flush().await;
                        if matches!(
                            serde_json::from_str::<ControlCommand>(trimmed),
                            Ok(ControlCommand::Detach | ControlCommand::Replace | ControlCommand::Shutdown)
                        ) {
                            break;
                        }
                    }
                    Ok(None) | Err(_) => {
                        let _ = write_half.write_all(b"{\"type\":\"shutdown\"}\n").await;
                        let _ = write_half.flush().await;
                        break;
                    }
                }
            }
            _ = async {
                if let Some(s) = sigusr1.as_mut() {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                // SIGUSR1 mirrors t3-session-keeper: detach for T3 update handover.
                let _ = write_half.write_all(b"{\"type\":\"detach\"}\n").await;
                let _ = write_half.flush().await;
                break;
            }
            _ = async {
                if let Some(s) = sigterm.as_mut() {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                let _ = write_half.write_all(b"{\"type\":\"shutdown\"}\n").await;
                let _ = write_half.flush().await;
                break;
            }
        }
    }

    ReattachOutcome::Reattached
}

#[cfg(unix)]
fn spawn_control_socket_listener(
    sock_path: &Path,
    ready: QuicServerReady,
    wt_fingerprint_rx: watch::Receiver<String>,
    binary_hash: String,
    cmd_tx: mpsc::Sender<DaemonCommand>,
) -> Option<(PathBuf, tokio::task::JoinHandle<()>)> {
    if let Some(parent) = sock_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::remove_file(sock_path);
    let listener = tokio::net::UnixListener::bind(sock_path).ok()?;
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(sock_path, std::fs::Permissions::from_mode(0o600));

    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let ready_info = ready.clone();
            let mut wt_fp_rx = wt_fingerprint_rx.clone();
            let hash_clone = binary_hash.clone();
            let tx = cmd_tx.clone();
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                let mut attached = false;
                loop {
                    tokio::select! {
                        Ok(()) = wt_fp_rx.changed(), if attached => {
                            let new_fp = wt_fp_rx.borrow_and_update().clone();
                            let event = ServerEvent::WebTransportCertRotated {
                                web_transport_fingerprint_sha256: new_fp,
                            };
                            if let Ok(mut encoded) = serde_json::to_string(&event) {
                                encoded.push('\n');
                                if w.write_all(encoded.as_bytes()).await.is_err()
                                    || w.flush().await.is_err()
                                {
                                    break;
                                }
                            }
                        }
                        maybe_line = lines.next_line() => {
                            let Ok(Some(line)) = maybe_line else {
                                break;
                            };
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            let Ok(cmd) = serde_json::from_str::<ControlCommand>(trimmed) else {
                                continue;
                            };
                            let is_attach = matches!(cmd, ControlCommand::Attach { .. });
                            let is_status = matches!(cmd, ControlCommand::Status);
                            let reply_ready = is_status || is_attach;
                            if is_attach {
                                attached = true;
                            }
                            if !is_status {
                                let _ = tx
                                    .send(DaemonCommand::Control {
                                        cmd,
                                        from_control_socket: true,
                                    })
                                    .await;
                            }
                            if reply_ready {
                                let live_wt_fp = wt_fp_rx.borrow_and_update().clone();
                                if let Ok(mut reply) = serde_json::to_string(&ready_event(
                                    &ready_info,
                                    &live_wt_fp,
                                    &hash_clone,
                                    true,
                                    false,
                                )) {
                                    reply.push('\n');
                                    let _ = w.write_all(reply.as_bytes()).await;
                                    let _ = w.flush().await;
                                }
                            }
                        }
                    }
                }
            });
        }
    });

    Some((sock_path.to_path_buf(), task))
}

async fn start_server_with_replace_retry(
    listen_addr: SocketAddr,
    upstream_addr: SocketAddr,
    cert_dir: &Path,
    alpn: String,
    mode: RedundancyMode,
    replaced_existing: bool,
) -> Result<t3_quic_core::server::QuicServerHandle, String> {
    #[cfg(unix)]
    let max_attempts = if replaced_existing {
        REPLACE_BIND_RETRY_LIMIT
    } else {
        1
    };
    #[cfg(not(unix))]
    let max_attempts = {
        let _ = replaced_existing;
        1
    };

    let mut attempt = 0usize;
    loop {
        match start_quic_server(listen_addr, upstream_addr, cert_dir, alpn.clone(), mode) {
            Ok(handle) => return Ok(handle),
            Err(err) => {
                attempt += 1;
                #[cfg(unix)]
                if attempt < max_attempts && (err.contains("in use") || err.contains("AddrInUse")) {
                    tokio::time::sleep(REPLACE_BIND_RETRY_DELAY).await;
                    continue;
                }
                return Err(err);
            }
        }
    }
}

async fn run_server(args: &[String]) -> Result<(), String> {
    let listen_raw = take_flag(args, "--listen").unwrap_or_else(|| "127.0.0.1:3773".to_string());
    let upstream_raw = take_flag(args, "--upstream").unwrap_or_else(|| usage_and_exit());
    let cert_dir = PathBuf::from(take_flag(args, "--cert-dir").unwrap_or_else(|| usage_and_exit()));
    let control_socket = take_flag(args, "--control-socket").map(PathBuf::from);
    let alpn = take_flag(args, "--alpn").unwrap_or_else(|| DEFAULT_ALPN.to_string());
    let mode = take_flag(args, "--redundancy")
        .and_then(|s| RedundancyMode::parse(&s))
        .unwrap_or(RedundancyMode::Auto);

    let listen_addr: SocketAddr = listen_raw
        .parse()
        .map_err(|e| format!("invalid --listen address '{listen_raw}': {e}"))?;
    let upstream_addr: SocketAddr = upstream_raw
        .parse()
        .map_err(|e| format!("invalid --upstream address '{upstream_raw}': {e}"))?;

    let binary_hash = current_binary_hash();
    let server_profile_token = read_server_profile_token_from_env();

    // If a live QUIC bridge daemon is already running from a prior T3 server update handover,
    // reattach when its binary hash matches or replace it cleanly when upgrading binaries.
    let mut replaced_existing = false;
    #[cfg(unix)]
    if let Some(ref sock_path) = control_socket
        && sock_path.exists()
    {
        match try_reattach_existing(
            sock_path,
            upstream_addr,
            mode,
            server_profile_token.clone(),
            &binary_hash,
        )
        .await
        {
            ReattachOutcome::Reattached => return Ok(()),
            ReattachOutcome::Replaced => {
                replaced_existing = true;
            }
            ReattachOutcome::NoExistingDaemon => {}
        }
    }

    let handle = start_server_with_replace_retry(
        listen_addr,
        upstream_addr,
        &cert_dir,
        alpn,
        mode,
        replaced_existing,
    )
    .await?;
    handle.set_server_profile_token(server_profile_token);
    let mut wt_fp_rx = handle.wt_fingerprint_rx.clone();
    let initial_wt_fp = wt_fp_rx.borrow_and_update().clone();
    emit_event(&ready_event(
        &handle.ready,
        &initial_wt_fp,
        &binary_hash,
        false,
        replaced_existing,
    ));

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<DaemonCommand>(64);

    // Optional Unix control socket so successor T3 servers can inspect, attach, or replace.
    #[cfg(unix)]
    let control_sock_cleanup = control_socket.as_deref().and_then(|sock_path| {
        spawn_control_socket_listener(
            sock_path,
            handle.ready.clone(),
            handle.wt_fingerprint_rx.clone(),
            binary_hash.clone(),
            cmd_tx.clone(),
        )
    });

    // Stdin reader for initial owner T3 process.
    let stdin_tx = cmd_tx.clone();
    tokio::spawn(async move {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if let Ok(cmd) = serde_json::from_str::<ControlCommand>(trimmed)
                        && stdin_tx
                            .send(DaemonCommand::Control {
                                cmd,
                                from_control_socket: false,
                            })
                            .await
                            .is_err()
                    {
                        break;
                    }
                }
                Ok(None) | Err(_) => {
                    // Stdin EOF without explicit detach triggers graceful shutdown only if not detached.
                    let _ = stdin_tx.send(DaemonCommand::StdinEof).await;
                    break;
                }
            }
        }
    });

    // Signal watcher: SIGUSR1 detaches for update handover; SIGTERM/SIGINT shuts down.
    let (sig_tx, mut sig_rx) = watch::channel(0u8); // 1 = detach, 2 = shutdown
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            let mut sigusr1 =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1()).ok();
            let ctrl_c = tokio::signal::ctrl_c();
            tokio::select! {
                _ = ctrl_c => { let _ = sig_tx.send(2); }
                _ = async {
                    if let Some(s) = sigterm.as_mut() {
                        s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => { let _ = sig_tx.send(2); }
                _ = async {
                    if let Some(s) = sigusr1.as_mut() {
                        s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => { let _ = sig_tx.send(1); }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            let _ = sig_tx.send(2);
        }
    });

    let mut detached = false;
    let detach_deadline = tokio::time::sleep(Duration::from_secs(3600 * 24 * 365));
    tokio::pin!(detach_deadline);

    loop {
        tokio::select! {
            _ = &mut detach_deadline, if detached => {
                // No successor T3 server attached within grace period; exit cleanly.
                break;
            }
            Ok(()) = wt_fp_rx.changed() => {
                let new_fp = wt_fp_rx.borrow_and_update().clone();
                emit_event(&ServerEvent::WebTransportCertRotated {
                    web_transport_fingerprint_sha256: new_fp,
                });
            }
            _ = sig_rx.changed() => {
                match *sig_rx.borrow() {
                    1 => {
                        detached = true;
                        handle.set_detached(true);
                        detach_deadline.as_mut().reset(tokio::time::Instant::now() + DETACH_GRACE_PERIOD);
                    }
                    2 => break,
                    _ => {}
                }
            }
            maybe_cmd = cmd_rx.recv() => {
                let Some(cmd) = maybe_cmd else {
                    break;
                };
                match cmd {
                    DaemonCommand::Control { cmd: ControlCommand::Status, .. } => {}
                    DaemonCommand::Control {
                        cmd:
                            ControlCommand::Attach {
                                upstream,
                                redundancy,
                                server_profile_token,
                            },
                        ..
                    } => {
                        if let Ok(addr) = upstream.parse::<SocketAddr>() {
                            handle.set_upstream(addr);
                        }
                        if let Some(m) = redundancy {
                            handle.set_redundancy_mode(m);
                        }
                        handle.set_server_profile_token(server_profile_token);
                        detached = false;
                        handle.set_detached(false);
                    }
                    DaemonCommand::Control {
                        cmd: ControlCommand::SetUpstream { upstream },
                        ..
                    } => {
                        if let Ok(addr) = upstream.parse::<SocketAddr>() {
                            handle.set_upstream(addr);
                        }
                    }
                    DaemonCommand::Control {
                        cmd: ControlCommand::SetRedundancy { mode },
                        ..
                    } => {
                        handle.set_redundancy_mode(mode);
                    }
                    DaemonCommand::Control { cmd: ControlCommand::Detach, .. } => {
                        detached = true;
                        handle.set_detached(true);
                        detach_deadline.as_mut().reset(tokio::time::Instant::now() + DETACH_GRACE_PERIOD);
                    }
                    DaemonCommand::Control { cmd: ControlCommand::Replace, .. } => {
                        break;
                    }
                    DaemonCommand::Control {
                        cmd: ControlCommand::Shutdown,
                        from_control_socket,
                    } => {
                        if from_control_socket || !detached {
                            break;
                        }
                    }
                    DaemonCommand::StdinEof => {
                        if !detached {
                            break;
                        }
                    }
                }
            }
        }
    }

    #[cfg(unix)]
    let sock_to_remove = if let Some((sock_path, listener_task)) = control_sock_cleanup {
        listener_task.abort();
        Some(sock_path)
    } else {
        None
    };

    handle.shutdown();
    let _ = tokio::time::timeout(SHUTDOWN_WAIT_IDLE_TIMEOUT, handle.endpoint.wait_idle()).await;
    drop(handle);

    #[cfg(unix)]
    if let Some(sock_path) = sock_to_remove {
        let _ = std::fs::remove_file(sock_path);
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let Some(cmd) = args.get(1).map(String::as_str) else {
        usage_and_exit();
    };
    let rest = &args[2..];
    let result = match cmd {
        "server" => run_server(rest).await,
        "--version" | "-V" => {
            println!("t3-quic-bridge {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        _ => usage_and_exit(),
    };
    if let Err(err) = result {
        eprintln!("t3-quic-bridge error: {err}");
        std::process::exit(1);
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::io::BufRead as _;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

    struct TestTempDir(PathBuf);

    impl TestTempDir {
        fn new(prefix: &str) -> Self {
            let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!(
                "t3-quic-server-{prefix}-{}-{n}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestTempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn fast_replace_config(expected_binary_name: &str) -> ReplaceConfig<'_> {
        ReplaceConfig {
            attach_reply_timeout: Duration::from_secs(2),
            graceful_timeout: Duration::from_millis(350),
            sigterm_timeout: Duration::from_secs(2),
            sigkill_timeout: Duration::from_millis(500),
            expected_binary_name,
        }
    }

    async fn spawn_in_process_daemon(
        cert_dir: &Path,
        sock_path: &Path,
        binary_hash: &str,
        start_detached: bool,
    ) -> (SocketAddr, tokio::task::JoinHandle<Vec<ControlCommand>>) {
        let listen_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let initial_upstream: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let handle = start_quic_server(
            listen_addr,
            initial_upstream,
            cert_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .unwrap();
        let bound_addr: SocketAddr = handle.ready.listen_addr.parse().unwrap();
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<DaemonCommand>(16);
        let (sock_cleanup, listener_task) = spawn_control_socket_listener(
            sock_path,
            handle.ready.clone(),
            handle.wt_fingerprint_rx.clone(),
            binary_hash.to_string(),
            cmd_tx,
        )
        .unwrap();

        let task = tokio::spawn(async move {
            let mut seen = Vec::new();
            let mut detached = start_detached;
            while let Some(msg) = cmd_rx.recv().await {
                if let DaemonCommand::Control {
                    cmd,
                    from_control_socket,
                } = msg
                {
                    let should_break = match &cmd {
                        ControlCommand::Attach { .. } => {
                            detached = false;
                            false
                        }
                        ControlCommand::Detach => {
                            detached = true;
                            false
                        }
                        ControlCommand::Replace => true,
                        ControlCommand::Shutdown => from_control_socket || !detached,
                        _ => false,
                    };
                    seen.push(cmd);
                    if should_break {
                        break;
                    }
                }
            }
            listener_task.abort();
            handle.shutdown();
            let _ =
                tokio::time::timeout(Duration::from_millis(200), handle.endpoint.wait_idle()).await;
            drop(handle);
            let _ = std::fs::remove_file(sock_cleanup);
            seen
        });

        (bound_addr, task)
    }

    #[test]
    fn matches_expected_binary_name_checks_exact_image_and_nix_variants() {
        assert!(matches_expected_binary_name(
            Path::new("/nix/store/abc-t3code-quic-bridge/bin/t3-quic-bridge"),
            EXPECTED_BRIDGE_BINARY_NAME
        ));
        assert!(matches_expected_binary_name(
            Path::new("/nix/store/abc-t3code-quic-bridge/bin/t3-quic-bridge (deleted)"),
            EXPECTED_BRIDGE_BINARY_NAME
        ));
        assert!(matches_expected_binary_name(
            Path::new("/nix/store/abc/bin/.t3-quic-bridge-wrapped"),
            EXPECTED_BRIDGE_BINARY_NAME
        ));
        assert!(matches_expected_binary_name(
            Path::new("t3-quic-bridge"),
            EXPECTED_BRIDGE_BINARY_NAME
        ));

        assert!(!matches_expected_binary_name(
            Path::new("/usr/bin/node"),
            EXPECTED_BRIDGE_BINARY_NAME
        ));
        assert!(!matches_expected_binary_name(
            Path::new("/tmp/t3-quic-bridge-fake"),
            EXPECTED_BRIDGE_BINARY_NAME
        ));
        assert!(!matches_expected_binary_name(
            Path::new("/tmp/not-t3-quic-bridge"),
            EXPECTED_BRIDGE_BINARY_NAME
        ));
    }

    #[tokio::test]
    async fn same_binary_hash_reattaches_without_replacing() {
        let dir = TestTempDir::new("same-hash");
        let sock_path = dir.path().join("control.sock");
        let hash = "a".repeat(64);
        let (_bound_addr, daemon_task) =
            spawn_in_process_daemon(dir.path(), &sock_path, &hash, true).await;

        let new_upstream: SocketAddr = "127.0.0.1:4567".parse().unwrap();
        let token = "deadbeef".repeat(8);
        let action = connect_or_replace_existing(
            &sock_path,
            new_upstream,
            RedundancyMode::Auto,
            Some(token.clone()),
            &hash,
            ReplaceConfig::default(),
        )
        .await;

        let (ready, mut write_half) = match action {
            ConnectAction::Matched(matched) => (matched.ready, matched.write_half),
            ConnectAction::Replaced => panic!("expected reattach, got Replaced"),
            ConnectAction::NoExistingDaemon => panic!("expected reattach, got NoExistingDaemon"),
        };

        let ServerEvent::ServerReady {
            fingerprint_sha256,
            web_transport_fingerprint_sha256,
            binary_hash,
            pid,
            protocol_version,
            reattached,
            replaced,
            ..
        } = ready
        else {
            panic!("expected ServerReady event");
        };
        let wt_fp = web_transport_fingerprint_sha256.expect("expected WebTransport fingerprint");
        assert_eq!(wt_fp.len(), 64);
        assert_ne!(wt_fp, fingerprint_sha256);
        assert_eq!(binary_hash.as_deref(), Some(hash.as_str()));
        assert_eq!(pid, Some(std::process::id()));
        assert_eq!(protocol_version, Some(CONTROL_PROTOCOL_VERSION));
        assert!(reattached);
        assert!(!replaced);
        assert!(sock_path.exists());
        assert!(!daemon_task.is_finished());

        // Clean up the daemon via explicit shutdown.
        write_half
            .write_all(b"{\"type\":\"shutdown\"}\n")
            .await
            .unwrap();
        write_half.flush().await.unwrap();
        let seen = daemon_task.await.unwrap();
        assert!(seen.iter().any(|c| matches!(
            c,
            ControlCommand::Attach {
                upstream,
                server_profile_token,
                ..
            } if upstream == "127.0.0.1:4567" && server_profile_token.as_deref() == Some(token.as_str())
        )));
        assert!(!seen.iter().any(|c| matches!(c, ControlCommand::Replace)));
    }

    #[tokio::test]
    async fn different_binary_hash_replaces_daemon_and_rebinds_same_udp_port() {
        let dir = TestTempDir::new("diff-hash");
        let sock_path = dir.path().join("control.sock");
        let old_hash = "1".repeat(64);
        let new_hash = "2".repeat(64);
        let (bound_addr, daemon_task) =
            spawn_in_process_daemon(dir.path(), &sock_path, &old_hash, true).await;

        let action = connect_or_replace_existing(
            &sock_path,
            "127.0.0.1:5678".parse().unwrap(),
            RedundancyMode::Auto,
            None,
            &new_hash,
            fast_replace_config(EXPECTED_BRIDGE_BINARY_NAME),
        )
        .await;
        assert!(matches!(action, ConnectAction::Replaced));

        let seen = tokio::time::timeout(Duration::from_secs(2), daemon_task)
            .await
            .expect("old daemon should exit promptly")
            .unwrap();
        assert!(seen.iter().any(|c| matches!(c, ControlCommand::Replace)));
        assert!(!sock_path.exists());

        // The replacement server must bind the exact same UDP address cleanly.
        let new_handle = start_server_with_replace_retry(
            bound_addr,
            "127.0.0.1:5678".parse().unwrap(),
            dir.path(),
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
            true,
        )
        .await
        .expect("new server should bind released UDP port");
        assert_eq!(new_handle.ready.port, bound_addr.port());
        new_handle.shutdown();
    }

    #[tokio::test]
    async fn legacy_daemon_without_binary_hash_is_replaced_via_graceful_shutdown() {
        let dir = TestTempDir::new("legacy-graceful");
        let sock_path = dir.path().join("control.sock");
        let cert_dir = dir.path();

        let old_handle = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:1".parse().unwrap(),
            cert_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .unwrap();
        let bound_addr: SocketAddr = old_handle.ready.listen_addr.parse().unwrap();
        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let sock_clone = sock_path.clone();

        // Emulate the Dec 23 daemon: replies without binaryHash/pid/protocolVersion and
        // honors `shutdown` once `attach` clears `detached`.
        let legacy_task = tokio::spawn(async move {
            let mut detached = true;
            let mut saw_shutdown = false;
            let (stream, _) = listener.accept().await.unwrap();
            let (r, mut w) = stream.into_split();
            let mut lines = BufReader::new(r).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
                match parsed.get("type").and_then(|v| v.as_str()) {
                    Some("attach") => {
                        detached = false;
                        let legacy_reply = serde_json::json!({
                            "type": "serverReady",
                            "listenAddr": old_handle.ready.listen_addr,
                            "port": old_handle.ready.port,
                            "fingerprintSha256": old_handle.ready.fingerprint_sha256,
                            "alpn": old_handle.ready.alpn,
                            "adaptiveRedundancy": old_handle.ready.adaptive_redundancy,
                            "bulkSidecar": true,
                            "bulkPipelineDepth": 6,
                            "reattached": true
                        });
                        w.write_all(format!("{legacy_reply}\n").as_bytes())
                            .await
                            .unwrap();
                        w.flush().await.unwrap();
                    }
                    Some("shutdown") if !detached => {
                        saw_shutdown = true;
                        break;
                    }
                    _ => {}
                }
            }
            drop(listener);
            old_handle.shutdown();
            let _ =
                tokio::time::timeout(Duration::from_millis(200), old_handle.endpoint.wait_idle())
                    .await;
            drop(old_handle);
            let _ = std::fs::remove_file(sock_clone);
            saw_shutdown
        });

        let action = connect_or_replace_existing(
            &sock_path,
            "127.0.0.1:6789".parse().unwrap(),
            RedundancyMode::Auto,
            None,
            &"f".repeat(64),
            fast_replace_config(EXPECTED_BRIDGE_BINARY_NAME),
        )
        .await;
        assert!(matches!(action, ConnectAction::Replaced));

        let saw_shutdown = tokio::time::timeout(Duration::from_secs(2), legacy_task)
            .await
            .expect("legacy daemon should exit on shutdown")
            .unwrap();
        assert!(saw_shutdown);

        let new_handle = start_server_with_replace_retry(
            bound_addr,
            "127.0.0.1:6789".parse().unwrap(),
            cert_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
            true,
        )
        .await
        .expect("new server should bind UDP port after legacy daemon replacement");
        assert_eq!(new_handle.ready.port, bound_addr.port());
        new_handle.shutdown();
    }

    #[tokio::test]
    async fn status_command_reports_identity_without_mutating_state() {
        let dir = TestTempDir::new("status-cmd");
        let sock_path = dir.path().join("control.sock");
        let hash = "c".repeat(64);
        let (_bound_addr, daemon_task) =
            spawn_in_process_daemon(dir.path(), &sock_path, &hash, true).await;

        let stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
        let (r, mut w) = stream.into_split();
        w.write_all(b"{\"type\":\"status\"}\n").await.unwrap();
        w.flush().await.unwrap();

        let mut lines = BufReader::new(r).lines();
        let reply = lines.next_line().await.unwrap().unwrap();
        let ServerEvent::ServerReady {
            web_transport_fingerprint_sha256,
            binary_hash,
            pid,
            protocol_version,
            ..
        } = serde_json::from_str(reply.trim()).unwrap()
        else {
            panic!("expected ServerReady reply");
        };
        assert_eq!(
            web_transport_fingerprint_sha256.as_deref().map(str::len),
            Some(64)
        );
        assert_eq!(binary_hash.as_deref(), Some(hash.as_str()));
        assert_eq!(pid, Some(std::process::id()));
        assert_eq!(protocol_version, Some(CONTROL_PROTOCOL_VERSION));

        w.write_all(b"{\"type\":\"replace\"}\n").await.unwrap();
        w.flush().await.unwrap();
        let seen = daemon_task.await.unwrap();
        assert_eq!(seen.len(), 1);
        assert!(matches!(seen[0], ControlCommand::Replace));
    }

    /// Child-process helper for testing real SO_PEERCRED + SIGTERM fallback against a stubborn
    /// legacy daemon that ignores `shutdown`. No-op unless `T3_QUIC_TEST_HELPER_SOCK` is set.
    #[test]
    fn stubborn_legacy_daemon_child_helper() {
        let Some(sock_path) = std::env::var_os("T3_QUIC_TEST_HELPER_SOCK") else {
            return;
        };
        let sock_path = PathBuf::from(sock_path);
        let listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
        // Keep accepting and answering legacy attach while intentionally ignoring shutdown.
        let mut held_streams = Vec::new();
        for stream in listener.incoming().flatten() {
            let mut reader = io::BufReader::new(stream.try_clone().unwrap());
            let mut writer = stream;
            let mut line = String::new();
            if reader.read_line(&mut line).is_ok() {
                let legacy_reply = serde_json::json!({
                    "type": "serverReady",
                    "listenAddr": "127.0.0.1:3773",
                    "port": 3773,
                    "fingerprintSha256": "a".repeat(64),
                    "alpn": DEFAULT_ALPN,
                    "adaptiveRedundancy": true,
                    "bulkSidecar": true,
                    "bulkPipelineDepth": 6,
                    "reattached": true
                });
                let _ = writeln!(writer, "{legacy_reply}");
                let _ = writer.flush();
            }
            held_streams.push((reader, writer));
            std::thread::sleep(Duration::from_secs(30));
        }
    }

    fn spawn_stubborn_legacy_child(sock_path: &Path) -> std::process::Child {
        let exe = std::env::current_exe().unwrap();
        let child = std::process::Command::new(exe)
            .args([
                "--exact",
                "tests::stubborn_legacy_daemon_child_helper",
                "--nocapture",
            ])
            .env("T3_QUIC_TEST_HELPER_SOCK", sock_path)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !sock_path.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "stubborn child helper failed to bind control socket"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        child
    }

    #[tokio::test]
    async fn stubborn_legacy_daemon_falls_back_to_peercred_sigterm() {
        let dir = TestTempDir::new("peercred-sigterm");
        let sock_path = dir.path().join("control.sock");
        let mut child = spawn_stubborn_legacy_child(&sock_path);

        let exe_name = std::env::current_exe()
            .unwrap()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();

        let action = connect_or_replace_existing(
            &sock_path,
            "127.0.0.1:7890".parse().unwrap(),
            RedundancyMode::Auto,
            None,
            &"d".repeat(64),
            fast_replace_config(&exe_name),
        )
        .await;

        assert!(matches!(action, ConnectAction::Replaced));
        let status = child.wait().unwrap();
        assert!(
            !status.success(),
            "stubborn child should be terminated by SIGTERM"
        );
        assert!(!sock_path.exists());
    }

    #[tokio::test]
    async fn peercred_fallback_refuses_to_signal_non_bridge_process() {
        let dir = TestTempDir::new("peercred-safety");
        let sock_path = dir.path().join("control.sock");
        let mut child = spawn_stubborn_legacy_child(&sock_path);

        // unit2nix names the test runner `t3-quic-bridge`, so require a distinct binary name.
        let action = connect_or_replace_existing(
            &sock_path,
            "127.0.0.1:7891".parse().unwrap(),
            RedundancyMode::Auto,
            None,
            &"e".repeat(64),
            fast_replace_config("unrelated-expected-binary"),
        )
        .await;

        assert!(matches!(action, ConnectAction::NoExistingDaemon));
        assert!(
            child.try_wait().unwrap().is_none(),
            "unrelated process must NOT be signaled"
        );
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn attach_command_round_trips_server_profile_token_and_accepts_legacy_json() {
        let with_token = ControlCommand::Attach {
            upstream: "127.0.0.1:3773".to_string(),
            redundancy: Some(RedundancyMode::Auto),
            server_profile_token: Some("abc123token".to_string()),
        };
        let encoded = serde_json::to_string(&with_token).unwrap();
        assert!(encoded.contains("\"serverProfileToken\":\"abc123token\""));
        let decoded: ControlCommand = serde_json::from_str(&encoded).unwrap();
        match decoded {
            ControlCommand::Attach {
                upstream,
                redundancy,
                server_profile_token,
            } => {
                assert_eq!(upstream, "127.0.0.1:3773");
                assert!(matches!(redundancy, Some(RedundancyMode::Auto)));
                assert_eq!(server_profile_token.as_deref(), Some("abc123token"));
            }
            other => panic!("expected Attach, got {other:?}"),
        }

        // Backward-compatibility: legacy Attach payload without serverProfileToken.
        let legacy: ControlCommand =
            serde_json::from_str(r#"{"type":"attach","upstream":"127.0.0.1:3773"}"#).unwrap();
        match legacy {
            ControlCommand::Attach {
                upstream,
                redundancy,
                server_profile_token,
            } => {
                assert_eq!(upstream, "127.0.0.1:3773");
                assert!(redundancy.is_none());
                assert!(server_profile_token.is_none());
            }
            other => panic!("expected Attach, got {other:?}"),
        }
    }
}
