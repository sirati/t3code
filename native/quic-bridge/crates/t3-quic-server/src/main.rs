#![forbid(unsafe_code)]

use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use t3_quic_core::redundancy::RedundancyMode;
use t3_quic_core::server::{QuicServerReady, start_quic_server};
use t3_quic_core::transport::DEFAULT_ALPN;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, watch};

const DETACH_GRACE_PERIOD: Duration = Duration::from_secs(60);

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum ServerEvent {
    ServerReady {
        #[serde(rename = "listenAddr")]
        listen_addr: String,
        port: u16,
        #[serde(rename = "fingerprintSha256")]
        fingerprint_sha256: String,
        alpn: String,
        #[serde(rename = "adaptiveRedundancy")]
        adaptive_redundancy: bool,
        #[serde(rename = "bulkSidecar", default)]
        bulk_sidecar: bool,
        #[serde(rename = "bulkPipelineDepth", default)]
        bulk_pipeline_depth: u32,
        #[serde(rename = "quicRpcStreams", default)]
        quic_rpc_streams: bool,
        reattached: bool,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum ControlCommand {
    Attach {
        upstream: String,
        #[serde(default)]
        redundancy: Option<RedundancyMode>,
    },
    SetUpstream {
        upstream: String,
    },
    SetRedundancy {
        mode: RedundancyMode,
    },
    Detach,
    Shutdown,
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

fn ready_event(ready: &QuicServerReady, reattached: bool) -> ServerEvent {
    ServerEvent::ServerReady {
        listen_addr: ready.listen_addr.clone(),
        port: ready.port,
        fingerprint_sha256: ready.fingerprint_sha256.clone(),
        alpn: ready.alpn.clone(),
        adaptive_redundancy: ready.adaptive_redundancy,
        bulk_sidecar: ready.bulk_sidecar,
        bulk_pipeline_depth: ready.bulk_pipeline_depth,
        quic_rpc_streams: ready.quic_rpc_streams,
        reattached,
    }
}

#[cfg(unix)]
async fn try_reattach_existing(
    sock_path: &Path,
    upstream: SocketAddr,
    mode: RedundancyMode,
) -> Option<()> {
    let stream = tokio::net::UnixStream::connect(sock_path).await.ok()?;
    let (read_half, mut write_half) = stream.into_split();
    let attach = ControlCommand::Attach {
        upstream: upstream.to_string(),
        redundancy: Some(mode),
    };
    let mut line = serde_json::to_string(&attach).ok()?;
    line.push('\n');
    write_half.write_all(line.as_bytes()).await.ok()?;
    write_half.flush().await.ok()?;

    let mut reader = BufReader::new(read_half).lines();
    let reply = tokio::time::timeout(Duration::from_secs(3), reader.next_line())
        .await
        .ok()?
        .ok()??;
    let parsed: ServerEvent = serde_json::from_str(reply.trim()).ok()?;
    emit_event(&parsed);

    // Stay attached as a lightweight control proxy until stdin sends detach/shutdown or closes.
    let mut stdin_lines = BufReader::new(tokio::io::stdin()).lines();
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
    let mut sigusr1 =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1()).ok();

    loop {
        tokio::select! {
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
                            Ok(ControlCommand::Detach | ControlCommand::Shutdown)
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

    Some(())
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

    // If a live QUIC bridge daemon is already running from a prior T3 server update handover,
    // reattach to it seamlessly instead of hitting EADDRINUSE or dropping active QUIC clients!
    #[cfg(unix)]
    if let Some(ref sock_path) = control_socket
        && sock_path.exists()
        && try_reattach_existing(sock_path, upstream_addr, mode)
            .await
            .is_some()
    {
        return Ok(());
    }

    let handle = start_quic_server(listen_addr, upstream_addr, &cert_dir, alpn, mode)?;
    emit_event(&ready_event(&handle.ready, false));

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<ControlCommand>(64);

    // Optional Unix control socket so successor T3 servers can attach and hot-swap upstream.
    #[cfg(unix)]
    let control_sock_cleanup = if let Some(sock_path) = control_socket {
        if let Some(parent) = sock_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::remove_file(&sock_path);
        match tokio::net::UnixListener::bind(&sock_path) {
            Ok(listener) => {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600));
                let ready_clone = handle.ready.clone();
                let ctl_tx = cmd_tx.clone();
                tokio::spawn(async move {
                    loop {
                        let Ok((stream, _)) = listener.accept().await else {
                            break;
                        };
                        let ready_info = ready_clone.clone();
                        let tx = ctl_tx.clone();
                        tokio::spawn(async move {
                            let (r, mut w) = stream.into_split();
                            let mut lines = BufReader::new(r).lines();
                            while let Ok(Some(line)) = lines.next_line().await {
                                let trimmed = line.trim();
                                if trimmed.is_empty() {
                                    continue;
                                }
                                let Ok(cmd) = serde_json::from_str::<ControlCommand>(trimmed) else {
                                    continue;
                                };
                                let is_attach = matches!(cmd, ControlCommand::Attach { .. });
                                let _ = tx.send(cmd).await;
                                if is_attach
                                    && let Ok(mut reply) =
                                        serde_json::to_string(&ready_event(&ready_info, true))
                                {
                                    reply.push('\n');
                                    let _ = w.write_all(reply.as_bytes()).await;
                                    let _ = w.flush().await;
                                }
                            }
                        });
                    }
                });
                Some(sock_path)
            }
            Err(_) => None,
        }
    } else {
        None
    };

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
                        && stdin_tx.send(cmd).await.is_err()
                    {
                        break;
                    }
                }
                Ok(None) | Err(_) => {
                    // Stdin EOF without explicit detach triggers graceful shutdown only if not detached.
                    let _ = stdin_tx.send(ControlCommand::Shutdown).await;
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
                    ControlCommand::Attach { upstream, redundancy } => {
                        if let Ok(addr) = upstream.parse::<SocketAddr>() {
                            handle.set_upstream(addr);
                        }
                        if let Some(m) = redundancy {
                            handle.set_redundancy_mode(m);
                        }
                        detached = false;
                        handle.set_detached(false);
                    }
                    ControlCommand::SetUpstream { upstream } => {
                        if let Ok(addr) = upstream.parse::<SocketAddr>() {
                            handle.set_upstream(addr);
                        }
                    }
                    ControlCommand::SetRedundancy { mode } => {
                        handle.set_redundancy_mode(mode);
                    }
                    ControlCommand::Detach => {
                        detached = true;
                        handle.set_detached(true);
                        detach_deadline.as_mut().reset(tokio::time::Instant::now() + DETACH_GRACE_PERIOD);
                    }
                    ControlCommand::Shutdown => {
                        if !detached {
                            break;
                        }
                    }
                }
            }
        }
    }

    handle.shutdown();
    handle.endpoint.wait_idle().await;
    #[cfg(unix)]
    if let Some(sock_path) = control_sock_cleanup {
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
