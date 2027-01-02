//! Runs the real binary the way the server does: launch, detach, attach, stop.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

const KEEPER: &str = env!("CARGO_BIN_EXE_t3-session-keeper");
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Session {
    socket: PathBuf,
    trigger: PathBuf,
}

impl Session {
    fn new() -> Self {
        let id = format!("{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let dir = std::env::temp_dir();
        Session {
            socket: dir.join(format!("t3k-{id}.sock")),
            trigger: dir.join(format!("t3k-{id}.go")),
        }
    }

    fn launch(&self, script: &str) -> Frontend {
        let mut command = Command::new(KEEPER);
        // As the server does: launch runs a command that ends in `serve`, here without a scope wrapper.
        command.arg("launch").arg(&self.socket).arg("--").arg(KEEPER).arg("serve").arg(&self.socket);
        command.args(["--", "sh", "-c", script, "sh"]);
        command.arg(&self.trigger);
        Frontend::spawn(command)
    }

    fn attach(&self) -> Frontend {
        let mut command = Command::new(KEEPER);
        command.arg("attach").arg(&self.socket);
        Frontend::spawn(command)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let _ = Command::new(KEEPER).arg("stop").arg(&self.socket).status();
        let _ = std::fs::remove_file(&self.trigger);
    }
}

struct Frontend {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl Frontend {
    fn spawn(mut command: Command) -> Self {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Frontend { child, stdin, stdout }
    }

    fn send(&mut self, line: &str) {
        writeln!(self.stdin, "{line}").unwrap();
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        line.trim_end().to_owned()
    }

    fn signal(&self, signal: i32) {
        unsafe { libc::kill(self.child.id() as i32, signal) };
    }

    fn status(mut self) -> std::process::ExitStatus {
        self.child.wait().unwrap()
    }
}

#[test]
fn passes_bytes_and_the_exit_code_through() {
    let session = Session::new();
    let mut frontend = session.launch("read line; echo \"got:$line\"; exit 7");
    frontend.send("hello");
    assert_eq!(frontend.line(), "got:hello");
    assert_eq!(frontend.status().code(), Some(7));
}

#[test]
fn holds_output_while_detached_and_replays_it_on_attach() {
    let session = Session::new();
    let script = "read line; echo \"now:$line\"; while [ ! -e \"$1\" ]; do sleep 0.02; done; echo \"held:$line\"; cat";
    let mut first = session.launch(script);
    first.send("one");
    assert_eq!(first.line(), "now:one");
    first.signal(libc::SIGUSR1);
    assert_eq!(first.status().code(), Some(75));

    // Output produced with nobody attached waits for the next server.
    std::fs::write(&session.trigger, b"").unwrap();
    let mut second = session.attach();
    assert_eq!(second.line(), "held:one");
    second.send("two");
    assert_eq!(second.line(), "two");
}

#[test]
fn delivers_an_exit_that_happened_while_detached() {
    let session = Session::new();
    let script = "echo up; read line; echo \"received:$line\"; while [ ! -e \"$1\" ]; do sleep 0.02; done; echo \"bye:$line\"; exit 3";
    let mut first = session.launch(script);
    assert_eq!(first.line(), "up");
    first.send("x");
    assert_eq!(first.line(), "received:x");
    first.signal(libc::SIGUSR1);
    assert_eq!(first.status().code(), Some(75));
    std::fs::write(&session.trigger, b"").unwrap();
    let mut second = session.attach();
    assert_eq!(second.line(), "bye:x");
    assert_eq!(second.status().code(), Some(3));
}

#[test]
fn a_terminate_request_ends_the_cli_with_that_signal() {
    let session = Session::new();
    let mut frontend = session.launch("echo started; exec sleep 600");
    assert_eq!(frontend.line(), "started");
    frontend.signal(libc::SIGTERM);
    assert_eq!(frontend.status().signal(), Some(libc::SIGTERM));
    assert_eq!(session.attach().status().code(), Some(125));
}

#[test]
fn stop_ends_a_session_nobody_will_reattach() {
    let session = Session::new();
    let mut frontend = session.launch("echo started; exec sleep 600");
    assert_eq!(frontend.line(), "started");
    frontend.signal(libc::SIGUSR1);
    assert_eq!(frontend.status().code(), Some(75));
    assert!(Command::new(KEEPER).arg("stop").arg(&session.socket).status().unwrap().success());
    assert_eq!(session.attach().status().code(), Some(125));
}

fn wait_until_socket_gone(socket: &std::path::Path) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while socket.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(!socket.exists(), "keeper left socket behind: {}", socket.display());
}

#[test]
fn force_killing_frontend_after_sigterm_exits_keeper_and_frees_socket() {
    let session = Session::new();
    // Simulate a slow CLI that ignores SIGTERM longer than the server's force-kill grace.
    let mut frontend = session.launch("trap '' TERM; echo started; while true; do sleep 1; done");
    assert_eq!(frontend.line(), "started");
    frontend.signal(libc::SIGTERM);
    std::thread::sleep(std::time::Duration::from_millis(50));
    frontend.signal(libc::SIGKILL);
    assert_eq!(frontend.status().signal(), Some(libc::SIGKILL));

    wait_until_socket_gone(&session.socket);
    assert_eq!(session.attach().status().code(), Some(125));

    // A fresh session on the same socket must launch cleanly without colliding.
    let mut relaunched = session.launch("echo reopened; exit 0");
    assert_eq!(relaunched.line(), "reopened");
    assert_eq!(relaunched.status().code(), Some(0));
}

#[test]
fn force_killing_frontend_without_sigterm_stops_cli_and_frees_socket() {
    let session = Session::new();
    let mut frontend = session.launch("echo started; exec sleep 600");
    assert_eq!(frontend.line(), "started");
    frontend.signal(libc::SIGKILL);
    assert_eq!(frontend.status().signal(), Some(libc::SIGKILL));

    wait_until_socket_gone(&session.socket);
    assert_eq!(session.attach().status().code(), Some(125));
}

struct SleeperCleanup(PathBuf);

impl SleeperCleanup {
    fn read_pid(&self) -> Option<i32> {
        std::fs::read_to_string(&self.0).ok()?.trim().parse::<i32>().ok()
    }
}

impl Drop for SleeperCleanup {
    fn drop(&mut self) {
        if let Some(pid) = self.read_pid() {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn launch_does_not_hang_when_wrapper_spawns_background_sleeper() {
    let session = Session::new();
    let sleeper_pid_file = session.trigger.with_extension("sleeper.pid");
    let cleanup = SleeperCleanup(sleeper_pid_file.clone());

    // Mirrors AgentScope's Linux HOLD_SCRIPT: spawns a long-lived background sleeper that
    // inherits the non-CLOEXEC ready pipe write FD before `exec t3-session-keeper serve`.
    let mut command = Command::new(KEEPER);
    command
        .arg("launch")
        .arg(&session.socket)
        .args([
            "--",
            "sh",
            "-c",
            "pidfile=\"$1\"; shift; sleep 30 </dev/null >/dev/null 2>&1 & echo $! > \"$pidfile\"; exec \"$@\"",
            "t3-agent",
        ])
        .arg(&sleeper_pid_file)
        .arg(KEEPER)
        .arg("serve")
        .arg(&session.socket)
        .args(["--", "sh", "-c", "read line; echo \"got:$line\"; exit 0"]);

    let mut frontend = Frontend::spawn(command);
    frontend.send("hello");
    assert_eq!(frontend.line(), "got:hello");
    assert_eq!(frontend.status().code(), Some(0));

    let sleeper_pid = cleanup.read_pid().expect("background sleeper pid recorded");
    assert_eq!(
        unsafe { libc::kill(sleeper_pid, 0) },
        0,
        "sleeper should still be running after launch returned"
    );
}

#[test]
fn launch_reports_error_when_wrapper_spawns_background_sleeper() {
    let session = Session::new();
    let sleeper_pid_file = session.trigger.with_extension("err-sleeper.pid");
    let _cleanup = SleeperCleanup(sleeper_pid_file.clone());

    let output = Command::new(KEEPER)
        .arg("launch")
        .arg(&session.socket)
        .args([
            "--",
            "sh",
            "-c",
            "pidfile=\"$1\"; shift; sleep 30 </dev/null >/dev/null 2>&1 & echo $! > \"$pidfile\"; exec \"$@\"",
            "t3-agent",
        ])
        .arg(&sleeper_pid_file)
        .arg(KEEPER)
        .arg("serve")
        .arg(&session.socket)
        .args(["--", "/nonexistent-t3-keeper-binary"])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(127));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cannot start /nonexistent-t3-keeper-binary"),
        "expected startup failure detail in stderr, got: {stderr:?}"
    );
}

#[test]
fn serve_strips_ready_fd_env_from_child() {
    let session = Session::new();
    let mut frontend = session.launch("echo \"ready:${T3_SESSION_KEEPER_READY_FD:-unset}\"");
    assert_eq!(frontend.line(), "ready:unset");
    assert_eq!(frontend.status().code(), Some(0));
}

// ---------------------------------------------------------------- PTY keeper tests

const FRAME_STDIN: u8 = 0;
const FRAME_STDOUT: u8 = 1;
const FRAME_EXIT: u8 = 3;
const FRAME_SIGNAL: u8 = 4;
const FRAME_DETACH: u8 = 5;
const FRAME_DETACHED: u8 = 6;
const FRAME_ATTACH: u8 = 7;
const FRAME_PROBE: u8 = 8;
const FRAME_RESIZE: u8 = 9;
const FRAME_CHILD_PID: u8 = 10;
const FRAME_PTY_DEVICE: u8 = 11;

fn write_frame(stream: &mut UnixStream, kind: u8, payload: &[u8]) {
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(kind);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    stream.write_all(&frame).unwrap();
}

fn read_frame(stream: &mut UnixStream) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    stream.read_exact(&mut header).ok()?;
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).ok()?;
    Some((header[0], payload))
}

fn decode_i32(payload: &[u8], at: usize) -> i32 {
    i32::from_be_bytes([payload[at], payload[at + 1], payload[at + 2], payload[at + 3]])
}

struct PtySession {
    socket: PathBuf,
    trigger: PathBuf,
    marker: PathBuf,
}

impl PtySession {
    fn new() -> Self {
        let id = format!("pty-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let dir = std::env::temp_dir();
        PtySession {
            socket: dir.join(format!("t3k-{id}.sock")),
            trigger: dir.join(format!("t3k-{id}.go")),
            marker: dir.join(format!("t3k-{id}.done")),
        }
    }

    fn start(&self, cols: u16, rows: u16, script: &str) {
        let output = Command::new(KEEPER)
            .arg("pty-start")
            .arg(&self.socket)
            .arg(cols.to_string())
            .arg(rows.to_string())
            .args(["--", "sh", "-c", script, "sh"])
            .arg(&self.trigger)
            .arg(&self.marker)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "pty-start failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn probe(&self) -> Option<i32> {
        let mut stream = UnixStream::connect(&self.socket).ok()?;
        stream.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
        write_frame(&mut stream, FRAME_PROBE, &[]);
        let (kind, payload) = read_frame(&mut stream)?;
        assert_eq!(kind, FRAME_PROBE);
        assert_eq!(payload.len(), 4);
        Some(decode_i32(&payload, 0))
    }

    fn connect_attach(&self) -> (UnixStream, i32, String) {
        let mut stream = UnixStream::connect(&self.socket).unwrap();
        stream.set_read_timeout(Some(std::time::Duration::from_secs(10))).unwrap();
        write_frame(&mut stream, FRAME_ATTACH, &[]);
        let (kind, pid_payload) = read_frame(&mut stream).unwrap();
        assert_eq!(kind, FRAME_CHILD_PID);
        assert_eq!(pid_payload.len(), 4);
        let child_pid = decode_i32(&pid_payload, 0);
        let (dev_kind, dev_payload) = read_frame(&mut stream).unwrap();
        assert_eq!(dev_kind, FRAME_PTY_DEVICE);
        let device = String::from_utf8(dev_payload).unwrap();
        assert!(device.starts_with("/dev/"), "unexpected PTY device: {device}");
        (stream, child_pid, device)
    }
}

impl Drop for PtySession {
    fn drop(&mut self) {
        let _ = Command::new(KEEPER).arg("stop").arg(&self.socket).status();
        let _ = std::fs::remove_file(&self.trigger);
        let _ = std::fs::remove_file(&self.marker);
    }
}

fn read_output_until(stream: &mut UnixStream, needle: &str, buf: &mut String) {
    while !buf.contains(needle) {
        let (kind, payload) = read_frame(stream)
            .unwrap_or_else(|| panic!("socket closed before seeing {needle:?}; output={buf:?}"));
        if kind == FRAME_STDOUT {
            buf.push_str(&String::from_utf8_lossy(&payload));
        } else if kind == FRAME_EXIT {
            panic!(
                "child exited early ({}, {}) before seeing {needle:?}; output={buf:?}",
                decode_i32(&payload, 0),
                decode_i32(&payload, 4)
            );
        }
    }
}

fn read_until_exit(stream: &mut UnixStream, buf: &mut String) -> (i32, i32) {
    while let Some((kind, payload)) = read_frame(stream) {
        match kind {
            FRAME_STDOUT => buf.push_str(&String::from_utf8_lossy(&payload)),
            FRAME_EXIT => return (decode_i32(&payload, 0), decode_i32(&payload, 4)),
            _ => {}
        }
    }
    panic!("socket closed before EXIT; output={buf:?}");
}

fn wait_for_file(path: &std::path::Path) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !path.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(path.exists(), "timed out waiting for {}", path.display());
}

#[test]
fn pty_spawns_real_tty_reports_pid_streams_io_and_resizes() {
    let session = PtySession::new();
    let script = concat!(
        "if [ -t 0 ] && [ -t 1 ]; then echo TTY=1; else echo TTY=0; fi; ",
        "echo PID=$$; ",
        "echo READY_ENV=${T3_SESSION_KEEPER_READY_FD:-unset}; ",
        "echo SIZE1=$(stty size); ",
        "IFS= read -r line; ",
        "echo GOT=$line; ",
        "echo SIZE2=$(stty size); ",
        "exit 19",
    );
    session.start(90, 30, script);

    let probed_pid = session.probe().expect("probe should succeed");
    let (mut stream, child_pid, _device) = session.connect_attach();
    assert_eq!(child_pid, probed_pid);
    assert!(child_pid > 0);

    let mut output = String::new();
    read_output_until(&mut stream, "SIZE1=30 90", &mut output);
    assert!(output.contains("TTY=1"), "expected real TTY, got: {output:?}");
    assert!(
        output.contains(&format!("PID={child_pid}")),
        "expected CHILD_PID {child_pid}, got: {output:?}"
    );
    assert!(
        output.contains("READY_ENV=unset"),
        "child should not inherit T3_SESSION_KEEPER_READY_FD: {output:?}"
    );

    let mut resize = [0u8; 4];
    resize[0..2].copy_from_slice(&132u16.to_be_bytes());
    resize[2..4].copy_from_slice(&43u16.to_be_bytes());
    write_frame(&mut stream, FRAME_RESIZE, &resize);
    write_frame(&mut stream, FRAME_STDIN, b"hello-pty\n");

    let (code, signal) = read_until_exit(&mut stream, &mut output);
    assert!(output.contains("GOT=hello-pty"), "missing stdin echo: {output:?}");
    assert!(output.contains("SIZE2=43 132"), "resize did not apply: {output:?}");
    assert_eq!((code, signal), (19, 0));
    wait_until_socket_gone(&session.socket);
}

#[test]
fn pty_detach_keeps_child_alive_buffers_output_and_reattaches() {
    let session = PtySession::new();
    let script = concat!(
        "echo BEFORE_DETACH; ",
        "while [ ! -e \"$1\" ]; do sleep 0.02; done; ",
        "echo WHILE_DETACHED_1; ",
        "echo WHILE_DETACHED_2; ",
        "touch \"$2\"; ",
        "IFS= read -r line; ",
        "echo AFTER_REATTACH=$line; ",
        "exit 11",
    );
    session.start(80, 24, script);

    let (mut first, pid1, _) = session.connect_attach();
    let mut out1 = String::new();
    read_output_until(&mut first, "BEFORE_DETACH", &mut out1);

    write_frame(&mut first, FRAME_DETACH, &[]);
    loop {
        let (kind, payload) = read_frame(&mut first).expect("expected DETACHED frame");
        if kind == FRAME_DETACHED {
            break;
        }
        if kind == FRAME_STDOUT {
            out1.push_str(&String::from_utf8_lossy(&payload));
        }
    }
    drop(first);

    // Trigger output while no client is attached.
    std::fs::write(&session.trigger, b"").unwrap();
    wait_for_file(&session.marker);
    assert_eq!(session.probe(), Some(pid1));

    let (mut second, pid2, _) = session.connect_attach();
    assert_eq!(pid2, pid1);
    let mut out2 = String::new();
    read_output_until(&mut second, "WHILE_DETACHED_2", &mut out2);
    assert!(out2.contains("WHILE_DETACHED_1"), "lost buffered output: {out2:?}");

    write_frame(&mut second, FRAME_STDIN, b"resumed-input\n");
    let (code, signal) = read_until_exit(&mut second, &mut out2);
    assert!(out2.contains("AFTER_REATTACH=resumed-input"), "live I/O failed: {out2:?}");
    assert_eq!((code, signal), (11, 0));
    wait_until_socket_gone(&session.socket);
}

#[test]
fn pty_delivers_buffered_output_and_exit_while_detached() {
    let session = PtySession::new();
    let script = concat!(
        "echo UP; ",
        "while [ ! -e \"$1\" ]; do sleep 0.02; done; ",
        "echo FINAL_DETACHED_LINE; ",
        "exit 23",
    );
    session.start(80, 24, script);

    let (mut first, pid1, _) = session.connect_attach();
    let mut out1 = String::new();
    read_output_until(&mut first, "UP", &mut out1);
    write_frame(&mut first, FRAME_DETACH, &[]);
    while let Some((kind, _)) = read_frame(&mut first) {
        if kind == FRAME_DETACHED {
            break;
        }
    }
    drop(first);

    std::fs::write(&session.trigger, b"").unwrap();
    // Wait until the child has actually exited (kill -0 returns ESRCH) while keeper stays alive.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while unsafe { libc::kill(pid1, 0) } == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    let (mut second, pid2, _) = session.connect_attach();
    assert_eq!(pid2, pid1);
    let mut out2 = String::new();
    let (code, signal) = read_until_exit(&mut second, &mut out2);
    assert!(out2.contains("FINAL_DETACHED_LINE"), "lost final detached output: {out2:?}");
    assert_eq!((code, signal), (23, 0));
    wait_until_socket_gone(&session.socket);
}

#[test]
fn pty_signal_terminates_child_process_group_and_unlinks_socket() {
    let session = PtySession::new();
    session.start(80, 24, "echo RUNNING; exec sleep 600");

    let (mut stream, child_pid, _) = session.connect_attach();
    let mut out = String::new();
    read_output_until(&mut stream, "RUNNING", &mut out);

    write_frame(&mut stream, FRAME_SIGNAL, &libc::SIGTERM.to_be_bytes());
    let (_code, signal) = read_until_exit(&mut stream, &mut out);
    assert_eq!(signal, libc::SIGTERM);
    wait_until_socket_gone(&session.socket);
    assert!(unsafe { libc::kill(child_pid, 0) } != 0);
}

#[test]
fn pty_launch_detach_reattach_and_stop_cli_subcommands() {
    let session = PtySession::new();
    let script = concat!(
        "echo CLI_READY; ",
        "while [ ! -e \"$1\" ]; do sleep 0.02; done; ",
        "echo CLI_HELD; ",
        "exec sleep 600",
    );
    let mut launch_cmd = Command::new(KEEPER);
    launch_cmd
        .arg("pty-launch")
        .arg(&session.socket)
        .args(["100", "32", "--", "sh", "-c", script, "sh"])
        .arg(&session.trigger);
    let mut first = Frontend::spawn(launch_cmd);
    assert_eq!(first.line(), "CLI_READY");
    first.signal(libc::SIGUSR1);
    assert_eq!(first.status().code(), Some(75));

    std::fs::write(&session.trigger, b"").unwrap();
    let mut attach_cmd = Command::new(KEEPER);
    attach_cmd.arg("pty-attach").arg(&session.socket);
    let mut second = Frontend::spawn(attach_cmd);
    assert_eq!(second.line(), "CLI_HELD");
    second.signal(libc::SIGUSR1);
    assert_eq!(second.status().code(), Some(75));

    assert!(Command::new(KEEPER).arg("stop").arg(&session.socket).status().unwrap().success());
    wait_until_socket_gone(&session.socket);
    assert_eq!(
        Command::new(KEEPER)
            .arg("pty-attach")
            .arg(&session.socket)
            .status()
            .unwrap()
            .code(),
        Some(125)
    );
}

#[test]
fn pty_ring_buffer_does_not_stall_child_past_cap_while_detached() {
    let session = PtySession::new();
    // Write 5 MiB while detached (> 4 MiB ring buffer), then emit TAIL_MARKER and exit 0.
    let script = concat!(
        "echo START_FLOOD; ",
        "while [ ! -e \"$1\" ]; do sleep 0.02; done; ",
        "dd if=/dev/zero bs=65536 count=80 2>/dev/null | tr '\\0' 'A'; ",
        "printf '\\nTAIL_MARKER\\n'; ",
        "touch \"$2\"; ",
        "exit 0",
    );
    session.start(80, 24, script);

    let (mut first, _, _) = session.connect_attach();
    let mut out1 = String::new();
    read_output_until(&mut first, "START_FLOOD", &mut out1);
    write_frame(&mut first, FRAME_DETACH, &[]);
    while let Some((kind, _)) = read_frame(&mut first) {
        if kind == FRAME_DETACHED {
            break;
        }
    }
    drop(first);

    std::fs::write(&session.trigger, b"").unwrap();
    wait_for_file(&session.marker);

    let (mut second, _, _) = session.connect_attach();
    let mut out2 = String::new();
    let (code, signal) = read_until_exit(&mut second, &mut out2);
    assert!(out2.contains("TAIL_MARKER"), "ring buffer must retain trailing output");
    assert_eq!((code, signal), (0, 0));
    wait_until_socket_gone(&session.socket);
}
