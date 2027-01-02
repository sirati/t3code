//! Keeps a provider CLI alive while the T3 Code server that started it restarts.
//!
//! `launch` is what the server runs in place of the CLI. It starts a detached keeper, which runs
//! the CLI, and then only copies bytes: its stdin to the CLI and the CLI's stdout, stderr, and
//! exit status back. When the server goes away the keeper keeps the CLI running and holds its
//! output until a new server runs `attach`. Nothing here reads or changes what the CLI says.

use std::collections::VecDeque;
use std::ffi::{CStr, CString};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::{env, fs, process, thread};

const STDIN: u8 = 0;
const STDOUT: u8 = 1;
const STDERR: u8 = 2;
const EXIT: u8 = 3;
const SIGNAL: u8 = 4;
const DETACH: u8 = 5;
const DETACHED: u8 = 6;
/// The first frame on a connection says what it is: a frontend taking over, or a liveness probe.
const ATTACH: u8 = 7;
const PROBE: u8 = 8;
/// Client -> Keeper (PTY mode): 4-byte payload `(cols: u16 be, rows: u16 be)`.
const RESIZE: u8 = 9;
/// Keeper -> Client (PTY mode): 4-byte payload `child_pid: i32 be`, sent immediately on ATTACH.
const CHILD_PID: u8 = 10;
/// Keeper -> Client (PTY mode): UTF-8 slave PTY device path, sent right after CHILD_PID.
const PTY_DEVICE: u8 = 11;

/// `launch` and `attach` exit with this after letting go of a session that keeps running.
const DETACHED_EXIT_CODE: i32 = 75;
/// `attach` exits with this when no keeper serves the socket.
const NO_SESSION_EXIT_CODE: i32 = 125;
/// Output held while no server is attached; past this the CLI waits on its own writes.
const MAX_HELD_BYTES: usize = 64 * 1024 * 1024;
/// Ring buffer cap while a PTY session is detached so interactive shells never block on output.
const PTY_MAX_HELD_BYTES: usize = 4 * 1024 * 1024;
const READY_FD_ENV: &str = "T3_SESSION_KEEPER_READY_FD";
const READY_TIMEOUT_MS: u64 = 30_000;
const MAX_READY_BYTES: usize = 4096;

static READY_REPORTED: AtomicBool = AtomicBool::new(false);

fn set_cloexec(fd: i32) {
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFD);
        if flags >= 0 {
            libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
        }
    }
}

fn ready_fd_from_env() -> Option<i32> {
    env::var(READY_FD_ENV).ok().and_then(|fd| fd.parse::<i32>().ok()).filter(|&fd| fd > 2)
}

fn write_frame(stream: &mut UnixStream, kind: u8, payload: &[u8]) -> io::Result<()> {
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(kind);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    stream.write_all(&frame)
}

fn read_frame(stream: &mut UnixStream) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    stream.read_exact(&mut header).ok()?;
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).ok()?;
    Some((header[0], payload))
}

fn encode_exit(code: i32, signal: i32) -> Vec<u8> {
    [code.to_be_bytes(), signal.to_be_bytes()].concat()
}

fn decode_i32(payload: &[u8], at: usize) -> i32 {
    payload
        .get(at..at + 4)
        .map(|bytes| i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
        .unwrap_or(0)
}

fn decode_u16(payload: &[u8], at: usize) -> Option<u16> {
    let bytes = payload.get(at..at + 2)?;
    Some(u16::from_be_bytes([bytes[0], bytes[1]]))
}

fn fail(message: &str, code: i32) -> ! {
    eprintln!("t3-session-keeper: {message}");
    process::exit(code)
}

// ---------------------------------------------------------------- keeper

struct State {
    frontend: Option<(u64, UnixStream)>,
    next_frontend: u64,
    held: VecDeque<(u8, Vec<u8>)>,
    held_bytes: usize,
    exit: Option<Vec<u8>>,
    exit_delivered: bool,
    kill_requested: bool,
    detached: bool,
}

struct Keeper {
    state: Mutex<State>,
    changed: Condvar,
    cli_stdin: Mutex<Option<process::ChildStdin>>,
    cli_group: i32,
    socket: String,
}

impl Keeper {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn signal_cli(&self, signal: i32) {
        unsafe { libc::killpg(self.cli_group, signal) };
    }

    /// Sends CLI output to the attached server, or holds it until one attaches.
    fn deliver(&self, kind: u8, payload: Vec<u8>) {
        let mut state = self.lock();
        loop {
            if let Some((_, stream)) = state.frontend.as_mut() {
                if write_frame(stream, kind, &payload).is_ok() {
                    return;
                }
                self.lose_frontend(&mut state);
                continue;
            }
            // A killed or abruptly lost session has no successor; drop trailing output so
            // reader threads never block on MAX_HELD_BYTES while serve waits to join them.
            if state.kill_requested || (state.next_frontend > 0 && !state.detached) {
                return;
            }
            if state.held_bytes < MAX_HELD_BYTES || state.held.is_empty() {
                state.held_bytes += payload.len();
                state.held.push_back((kind, payload));
                return;
            }
            state = self.changed.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    /// A frontend that vanishes without sending DETACH (for example after the server force-kills
    /// it while a slow CLI is still shutting down) has no successor: kill the CLI and let `serve`
    /// exit instead of holding the socket open forever.
    fn lose_frontend(&self, state: &mut State) {
        state.frontend = None;
        if !state.detached {
            state.kill_requested = true;
            if state.exit.is_none() {
                self.signal_cli(libc::SIGKILL);
            }
            self.changed.notify_all();
        }
    }

    fn attach(self: &Arc<Self>, mut stream: UnixStream) {
        let mut state = self.lock();
        if let Some((_, previous)) = state.frontend.take() {
            let _ = previous.shutdown(std::net::Shutdown::Both);
        }
        while let Some((kind, payload)) = state.held.pop_front() {
            if write_frame(&mut stream, kind, &payload).is_err() {
                state.held.push_front((kind, payload));
                return;
            }
            state.held_bytes -= payload.len();
        }
        self.changed.notify_all();
        if let Some(exit) = state.exit.clone() {
            // Unlink the socket before sending EXIT so a caller that exits on EXIT cannot
            // race with the dying keeper on an immediate attach or launch.
            let _ = fs::remove_file(&self.socket);
            if write_frame(&mut stream, EXIT, &exit).is_ok() {
                state.exit_delivered = true;
                self.changed.notify_all();
            }
            return;
        }
        let Ok(reader) = stream.try_clone() else { return };
        let id = state.next_frontend;
        state.next_frontend += 1;
        state.kill_requested = false;
        state.detached = false;
        state.frontend = Some((id, stream));
        drop(state);
        let keeper = Arc::clone(self);
        thread::spawn(move || keeper.serve_frontend(id, reader));
    }

    fn serve_frontend(&self, id: u64, mut reader: UnixStream) {
        while let Some((kind, payload)) = read_frame(&mut reader) {
            match kind {
                STDIN => {
                    let mut stdin = self.cli_stdin.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(pipe) = stdin.as_mut() {
                        if pipe.write_all(&payload).and_then(|()| pipe.flush()).is_err() {
                            *stdin = None;
                        }
                    }
                }
                SIGNAL => {
                    self.lock().kill_requested = true;
                    self.signal_cli(decode_i32(&payload, 0));
                }
                DETACH => {
                    let mut state = self.lock();
                    if state.frontend.as_ref().is_some_and(|(current, _)| *current == id) {
                        state.detached = true;
                        if let Some((_, mut stream)) = state.frontend.take() {
                            let _ = write_frame(&mut stream, DETACHED, &[]);
                        }
                    }
                    return;
                }
                _ => {}
            }
        }
        let mut state = self.lock();
        if state.frontend.as_ref().is_some_and(|(current, _)| *current == id) {
            self.lose_frontend(&mut state);
        }
    }
}

fn report_ready(message: &str) {
    if READY_REPORTED.swap(true, Ordering::AcqRel) {
        return;
    }
    let Some(fd) = ready_fd_from_env() else {
        return;
    };
    let line: String = message
        .trim_end_matches(['\r', '\n'])
        .chars()
        .map(|ch| if ch == '\r' || ch == '\n' { ' ' } else { ch })
        .collect();
    let mut ready = unsafe { fs::File::from_raw_fd(fd) };
    let _ = ready.write_all(format!("{line}\n").as_bytes());
}

fn serve(socket: &str, command: &[String]) -> ! {
    // The CLI must not inherit the ready pipe or env var.
    if let Some(fd) = ready_fd_from_env() {
        set_cloexec(fd);
    }
    if UnixStream::connect(socket).is_ok() {
        report_ready("a session keeper already serves this socket\n");
        process::exit(1);
    }
    let _ = fs::remove_file(socket);
    let listener = match UnixListener::bind(socket) {
        Ok(listener) => listener,
        Err(error) => {
            report_ready(&format!("cannot listen on {socket}: {error}\n"));
            process::exit(1);
        }
    };
    set_cloexec(listener.as_raw_fd());
    let _ = fs::set_permissions(socket, fs::Permissions::from_mode(0o600));
    let mut child = match Command::new(&command[0])
        .args(&command[1..])
        .env_remove(READY_FD_ENV)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            let _ = fs::remove_file(socket);
            report_ready(&format!("cannot start {}: {error}\n", command[0]));
            process::exit(1);
        }
    };
    let keeper = Arc::new(Keeper {
        state: Mutex::new(State {
            frontend: None,
            next_frontend: 0,
            held: VecDeque::new(),
            held_bytes: 0,
            exit: None,
            exit_delivered: false,
            kill_requested: false,
            detached: false,
        }),
        changed: Condvar::new(),
        cli_stdin: Mutex::new(child.stdin.take()),
        cli_group: child.id() as i32,
        socket: socket.to_owned(),
    });
    let readers: Vec<_> = [(STDOUT, child.stdout.take().map(|pipe| Box::new(pipe) as Box<dyn Read + Send>)),
        (STDERR, child.stderr.take().map(|pipe| Box::new(pipe) as Box<dyn Read + Send>))]
    .into_iter()
    .filter_map(|(kind, pipe)| pipe.map(|pipe| (kind, pipe)))
    .map(|(kind, mut pipe)| {
        let keeper = Arc::clone(&keeper);
        thread::spawn(move || {
            let mut buffer = vec![0u8; 64 * 1024];
            while let Ok(read) = pipe.read(&mut buffer) {
                if read == 0 {
                    break;
                }
                keeper.deliver(kind, buffer[..read].to_vec());
            }
        })
    })
    .collect();
    {
        let keeper = Arc::clone(&keeper);
        thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let keeper = Arc::clone(&keeper);
                thread::spawn(move || match read_frame(&mut stream) {
                    Some((ATTACH, _)) => keeper.attach(stream),
                    Some((PROBE, _)) => {
                        let _ = write_frame(&mut stream, PROBE, &[]);
                    }
                    _ => {}
                });
            }
        });
    }
    report_ready("ok\n");

    let status = child.wait();
    // Like the CLI's own server, end what the CLI left running in its group.
    keeper.signal_cli(libc::SIGKILL);
    for reader in readers {
        let _ = reader.join();
    }
    let (code, signal) = match status {
        Ok(status) => (status.code().unwrap_or(-1), status.signal().unwrap_or(0)),
        Err(_) => (-1, 0),
    };
    let exit = encode_exit(code, signal);
    let mut state = keeper.lock();
    if let Some((_, stream)) = state.frontend.as_mut() {
        // Unlink the socket before sending EXIT so a caller that exits on EXIT cannot
        // race with the dying keeper on an immediate attach or launch.
        let _ = fs::remove_file(&keeper.socket);
        state.exit_delivered = write_frame(stream, EXIT, &exit).is_ok();
    }
    state.exit = Some(exit);
    // Hold an undelivered exit only before the launcher's first attach or while intentionally
    // detached across a server restart; killed or abruptly lost sessions must free their socket.
    let initial_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !state.exit_delivered && (state.detached || state.next_frontend == 0) {
        if !state.detached && state.next_frontend == 0 {
            let remaining = initial_deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let (next, _) = keeper
                .changed
                .wait_timeout(state, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state = next;
        } else {
            state = keeper.changed.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
    drop(state);
    let _ = fs::remove_file(socket);
    process::exit(0)
}

// ---------------------------------------------------------------- pty keeper

struct PtyState {
    frontend: Option<(u64, UnixStream)>,
    next_frontend: u64,
    held: VecDeque<Vec<u8>>,
    held_bytes: usize,
    exit: Option<Vec<u8>>,
    exit_delivered: bool,
    kill_requested: bool,
    detached: bool,
    reader_done: bool,
}

struct PtyKeeper {
    state: Mutex<PtyState>,
    changed: Condvar,
    master: Arc<OwnedFd>,
    write_lock: Mutex<()>,
    child_pid: i32,
    slave_path: String,
    socket: String,
}

fn set_pty_winsize(master_fd: i32, cols: u16, rows: u16) {
    let ws = libc::winsize {
        ws_row: rows.max(1),
        ws_col: cols.max(1),
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    unsafe {
        libc::ioctl(master_fd, libc::TIOCSWINSZ as _, &ws);
    }
}

fn open_pty(cols: u16, rows: u16) -> Result<(OwnedFd, OwnedFd, String), String> {
    let master_raw = unsafe { libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY) };
    if master_raw < 0 {
        return Err(format!("posix_openpt failed: {}", io::Error::last_os_error()));
    }
    set_cloexec(master_raw);
    let master = unsafe { OwnedFd::from_raw_fd(master_raw) };

    if unsafe { libc::grantpt(master.as_raw_fd()) } != 0 {
        return Err(format!("grantpt failed: {}", io::Error::last_os_error()));
    }
    if unsafe { libc::unlockpt(master.as_raw_fd()) } != 0 {
        return Err(format!("unlockpt failed: {}", io::Error::last_os_error()));
    }
    // Called before pty_serve spawns any threads, so ptsname's static buffer is safe.
    let slave_ptr = unsafe { libc::ptsname(master.as_raw_fd()) };
    if slave_ptr.is_null() {
        return Err(format!("ptsname failed: {}", io::Error::last_os_error()));
    }
    let slave_cstr = unsafe { CStr::from_ptr(slave_ptr) };
    let slave_path = slave_cstr.to_string_lossy().into_owned();

    let slave_raw = unsafe { libc::open(slave_cstr.as_ptr(), libc::O_RDWR | libc::O_NOCTTY) };
    if slave_raw < 0 {
        return Err(format!("cannot open pty slave {slave_path}: {}", io::Error::last_os_error()));
    }
    set_cloexec(slave_raw);
    let slave = unsafe { OwnedFd::from_raw_fd(slave_raw) };

    set_pty_winsize(master.as_raw_fd(), cols, rows);
    Ok((master, slave, slave_path))
}

impl PtyKeeper {
    fn lock(&self) -> MutexGuard<'_, PtyState> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn signal_child(&self, signal: i32) {
        let rc = unsafe { libc::killpg(self.child_pid, signal) };
        if rc != 0 {
            unsafe { libc::kill(self.child_pid, signal) };
        }
    }

    fn write_pty(&self, data: &[u8]) {
        let _guard = self.write_lock.lock().unwrap_or_else(|p| p.into_inner());
        let fd = self.master.as_raw_fd();
        let mut offset = 0;
        while offset < data.len() {
            let written = unsafe {
                libc::write(fd, data[offset..].as_ptr().cast(), data.len() - offset)
            };
            if written > 0 {
                offset += written as usize;
            } else if written < 0 {
                if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                break;
            } else {
                break;
            }
        }
    }

    fn resize_pty(&self, cols: u16, rows: u16) {
        set_pty_winsize(self.master.as_raw_fd(), cols, rows);
    }

    /// Streams PTY output to the attached client, or ring-buffers up to PTY_MAX_HELD_BYTES
    /// while detached so interactive shells never block on output during a server reload.
    fn deliver(&self, payload: Vec<u8>) {
        let mut state = self.lock();
        if let Some((_, stream)) = state.frontend.as_mut() {
            if write_frame(stream, STDOUT, &payload).is_ok() {
                return;
            }
            self.lose_frontend(&mut state);
        }
        if state.kill_requested || (state.next_frontend > 0 && !state.detached) {
            return;
        }
        let chunk = if payload.len() > PTY_MAX_HELD_BYTES {
            state.held.clear();
            state.held_bytes = 0;
            payload[payload.len() - PTY_MAX_HELD_BYTES..].to_vec()
        } else {
            while state.held_bytes + payload.len() > PTY_MAX_HELD_BYTES {
                let Some(dropped) = state.held.pop_front() else { break };
                state.held_bytes -= dropped.len();
            }
            payload
        };
        state.held_bytes += chunk.len();
        state.held.push_back(chunk);
    }

    fn lose_frontend(&self, state: &mut PtyState) {
        state.frontend = None;
        if !state.detached {
            state.kill_requested = true;
            if state.exit.is_none() {
                self.signal_child(libc::SIGHUP);
                self.signal_child(libc::SIGKILL);
            }
            self.changed.notify_all();
        }
    }

    fn attach(self: &Arc<Self>, mut stream: UnixStream) {
        let mut state = self.lock();
        if let Some((_, previous)) = state.frontend.take() {
            let _ = previous.shutdown(std::net::Shutdown::Both);
        }
        if write_frame(&mut stream, CHILD_PID, &self.child_pid.to_be_bytes()).is_err() {
            return;
        }
        if write_frame(&mut stream, PTY_DEVICE, self.slave_path.as_bytes()).is_err() {
            return;
        }
        while let Some(payload) = state.held.pop_front() {
            if write_frame(&mut stream, STDOUT, &payload).is_err() {
                state.held.push_front(payload);
                return;
            }
            state.held_bytes -= payload.len();
        }
        if let Some(exit) = state.exit.clone() {
            let _ = fs::remove_file(&self.socket);
            if write_frame(&mut stream, EXIT, &exit).is_ok() {
                state.exit_delivered = true;
                self.changed.notify_all();
            }
            return;
        }
        let Ok(reader) = stream.try_clone() else { return };
        let id = state.next_frontend;
        state.next_frontend += 1;
        state.kill_requested = false;
        state.detached = false;
        state.frontend = Some((id, stream));
        drop(state);
        let keeper = Arc::clone(self);
        thread::spawn(move || keeper.serve_frontend(id, reader));
    }

    fn serve_frontend(&self, id: u64, mut reader: UnixStream) {
        while let Some((kind, payload)) = read_frame(&mut reader) {
            match kind {
                STDIN => self.write_pty(&payload),
                RESIZE => {
                    if let (Some(cols), Some(rows)) =
                        (decode_u16(&payload, 0), decode_u16(&payload, 2))
                    {
                        self.resize_pty(cols, rows);
                    }
                }
                SIGNAL => {
                    self.lock().kill_requested = true;
                    self.signal_child(decode_i32(&payload, 0));
                }
                DETACH => {
                    let mut state = self.lock();
                    if state.frontend.as_ref().is_some_and(|(current, _)| *current == id) {
                        state.detached = true;
                        if let Some((_, mut stream)) = state.frontend.take() {
                            let _ = write_frame(&mut stream, DETACHED, &[]);
                        }
                    }
                    return;
                }
                _ => {}
            }
        }
        let mut state = self.lock();
        if state.frontend.as_ref().is_some_and(|(current, _)| *current == id) {
            self.lose_frontend(&mut state);
        }
    }
}

fn pty_serve(socket: &str, cols: u16, rows: u16, command: &[String]) -> ! {
    if let Some(fd) = ready_fd_from_env() {
        set_cloexec(fd);
    }
    if UnixStream::connect(socket).is_ok() {
        report_ready("a session keeper already serves this socket\n");
        process::exit(1);
    }
    let _ = fs::remove_file(socket);
    let listener = match UnixListener::bind(socket) {
        Ok(listener) => listener,
        Err(error) => {
            report_ready(&format!("cannot listen on {socket}: {error}\n"));
            process::exit(1);
        }
    };
    set_cloexec(listener.as_raw_fd());
    let _ = fs::set_permissions(socket, fs::Permissions::from_mode(0o600));

    let (master, slave, slave_path) = match open_pty(cols, rows) {
        Ok(pty) => pty,
        Err(error) => {
            let _ = fs::remove_file(socket);
            report_ready(&format!("{error}\n"));
            process::exit(1);
        }
    };

    let argv: Vec<CString> = command
        .iter()
        .map(|arg| {
            CString::new(arg.as_str()).unwrap_or_else(|_| {
                let _ = fs::remove_file(socket);
                report_ready("argument contains NUL\n");
                process::exit(2)
            })
        })
        .collect();
    let mut argv_ptrs: Vec<*const libc::c_char> = argv.iter().map(|arg| arg.as_ptr()).collect();
    argv_ptrs.push(std::ptr::null());
    let ready_env_key = CString::new(READY_FD_ENV).unwrap_or_default();

    let mut exec_err = [0i32; 2];
    if unsafe { libc::pipe(exec_err.as_mut_ptr()) } != 0 {
        let _ = fs::remove_file(socket);
        report_ready("cannot create exec pipe\n");
        process::exit(1);
    }
    set_cloexec(exec_err[0]);
    set_cloexec(exec_err[1]);

    let master_raw = master.as_raw_fd();
    let slave_raw = slave.as_raw_fd();

    let child_pid = match unsafe { libc::fork() } {
        -1 => {
            unsafe {
                libc::close(exec_err[0]);
                libc::close(exec_err[1]);
            }
            let _ = fs::remove_file(socket);
            report_ready(&format!("cannot fork: {}\n", io::Error::last_os_error()));
            process::exit(1);
        }
        0 => unsafe {
            libc::setsid();
            libc::ioctl(slave_raw, libc::TIOCSCTTY as _, 0 as libc::c_int);
            libc::dup2(slave_raw, 0);
            libc::dup2(slave_raw, 1);
            libc::dup2(slave_raw, 2);
            if slave_raw > 2 {
                libc::close(slave_raw);
            }
            libc::close(master_raw);
            libc::close(exec_err[0]);
            for sig in [
                libc::SIGPIPE,
                libc::SIGINT,
                libc::SIGQUIT,
                libc::SIGTERM,
                libc::SIGHUP,
                libc::SIGTSTP,
                libc::SIGTTIN,
                libc::SIGTTOU,
                libc::SIGCHLD,
            ] {
                libc::signal(sig, libc::SIG_DFL);
            }
            let mut empty_mask = std::mem::MaybeUninit::<libc::sigset_t>::uninit();
            if libc::sigemptyset(empty_mask.as_mut_ptr()) == 0 {
                libc::sigprocmask(libc::SIG_SETMASK, empty_mask.as_ptr(), std::ptr::null_mut());
            }
            libc::unsetenv(ready_env_key.as_ptr());
            libc::execvp(argv_ptrs[0], argv_ptrs.as_ptr());
            let err = io::Error::last_os_error().raw_os_error().unwrap_or(libc::ENOENT);
            let bytes = err.to_ne_bytes();
            let _ = libc::write(exec_err[1], bytes.as_ptr().cast(), bytes.len());
            libc::_exit(127);
        },
        pid => pid,
    };

    drop(slave);
    unsafe { libc::close(exec_err[1]) };
    let mut err_buf = [0u8; 4];
    let mut err_read = 0usize;
    while err_read < err_buf.len() {
        let n = unsafe {
            libc::read(
                exec_err[0],
                err_buf[err_read..].as_mut_ptr().cast(),
                err_buf.len() - err_read,
            )
        };
        if n > 0 {
            err_read += n as usize;
        } else if n < 0 && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
            continue;
        } else {
            break;
        }
    }
    unsafe { libc::close(exec_err[0]) };
    if err_read == 4 {
        let errno = i32::from_ne_bytes(err_buf);
        let mut status = 0;
        unsafe { libc::waitpid(child_pid, &mut status, 0) };
        let _ = fs::remove_file(socket);
        report_ready(&format!(
            "cannot start {}: {}\n",
            command[0],
            io::Error::from_raw_os_error(errno)
        ));
        process::exit(1);
    }

    let keeper = Arc::new(PtyKeeper {
        state: Mutex::new(PtyState {
            frontend: None,
            next_frontend: 0,
            held: VecDeque::new(),
            held_bytes: 0,
            exit: None,
            exit_delivered: false,
            kill_requested: false,
            detached: false,
            reader_done: false,
        }),
        changed: Condvar::new(),
        master: Arc::new(master),
        write_lock: Mutex::new(()),
        child_pid,
        slave_path,
        socket: socket.to_owned(),
    });

    {
        let master = Arc::clone(&keeper.master);
        let keeper = Arc::clone(&keeper);
        thread::spawn(move || {
            let fd = master.as_raw_fd();
            let mut buffer = vec![0u8; 64 * 1024];
            loop {
                let n = unsafe { libc::read(fd, buffer.as_mut_ptr().cast(), buffer.len()) };
                if n > 0 {
                    keeper.deliver(buffer[..n as usize].to_vec());
                } else if n == 0 {
                    break;
                } else {
                    if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    // Linux yields EIO on PTY master when the last slave FD closes.
                    break;
                }
            }
            let mut state = keeper.lock();
            state.reader_done = true;
            keeper.changed.notify_all();
        });
    }

    {
        let keeper = Arc::clone(&keeper);
        thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let keeper = Arc::clone(&keeper);
                thread::spawn(move || match read_frame(&mut stream) {
                    Some((ATTACH, _)) => keeper.attach(stream),
                    Some((PROBE, _)) => {
                        let _ = write_frame(&mut stream, PROBE, &keeper.child_pid.to_be_bytes());
                    }
                    _ => {}
                });
            }
        });
    }

    report_ready("ok\n");

    let mut status: libc::c_int = 0;
    let wait_res = loop {
        let rc = unsafe { libc::waitpid(child_pid, &mut status, 0) };
        if rc < 0 && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        break rc;
    };

    // Wait briefly for the PTY reader to drain trailing kernel-buffered output before EXIT,
    // without blocking forever if a background descendant kept the slave FD open.
    let drain_deadline = std::time::Instant::now() + std::time::Duration::from_millis(250);
    {
        let mut state = keeper.lock();
        while !state.reader_done {
            let remaining = drain_deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let (next, _) = keeper
                .changed
                .wait_timeout(state, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state = next;
        }
    }

    let (code, signal) = if wait_res == child_pid {
        if libc::WIFEXITED(status) {
            (libc::WEXITSTATUS(status), 0)
        } else if libc::WIFSIGNALED(status) {
            (-1, libc::WTERMSIG(status))
        } else {
            (-1, 0)
        }
    } else {
        (-1, 0)
    };

    let exit = encode_exit(code, signal);
    let mut state = keeper.lock();
    if let Some((_, stream)) = state.frontend.as_mut() {
        let _ = fs::remove_file(&keeper.socket);
        state.exit_delivered = write_frame(stream, EXIT, &exit).is_ok();
    }
    state.exit = Some(exit);
    let initial_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !state.exit_delivered && (state.detached || state.next_frontend == 0) {
        if !state.detached && state.next_frontend == 0 {
            let remaining = initial_deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let (next, _) = keeper
                .changed
                .wait_timeout(state, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state = next;
        } else {
            state = keeper.changed.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
    drop(state);
    let _ = fs::remove_file(socket);
    process::exit(0)
}

// ---------------------------------------------------------------- frontend

static SIGNAL_PIPE: AtomicI32 = AtomicI32::new(-1);
/// Set once the server asked to detach: input it writes after that must not reach the CLI.
static DETACHING: AtomicBool = AtomicBool::new(false);

extern "C" fn forward_signal(signal: libc::c_int) {
    if signal == libc::SIGUSR1 {
        DETACHING.store(true, Ordering::SeqCst);
    }
    let byte = signal as u8;
    let fd = SIGNAL_PIPE.load(Ordering::Relaxed);
    unsafe { libc::write(fd, (&byte as *const u8).cast(), 1) };
}

/// Catches the server's signals from the start, so one sent before the socket is up still counts.
fn catch_signals(watch_winch: bool) -> fs::File {
    let mut pipe = [0i32; 2];
    unsafe {
        libc::pipe(pipe.as_mut_ptr());
        set_cloexec(pipe[0]);
        set_cloexec(pipe[1]);
        SIGNAL_PIPE.store(pipe[1], Ordering::Relaxed);
        for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP, libc::SIGUSR1] {
            libc::signal(signal, forward_signal as *const () as libc::sighandler_t);
        }
        if watch_winch && libc::isatty(0) == 1 {
            libc::signal(libc::SIGWINCH, forward_signal as *const () as libc::sighandler_t);
        }
        fs::File::from_raw_fd(pipe[0])
    }
}

fn frontend(mut stream: UnixStream, mut signals: fs::File) -> ! {
    if write_frame(&mut stream, ATTACH, &[]).is_err() {
        fail("cannot attach to the session", 1);
    }
    let writer = Arc::new(Mutex::new(match stream.try_clone() {
        Ok(writer) => writer,
        Err(error) => fail(&format!("cannot use the session socket: {error}"), 1),
    }));
    {
        let writer = Arc::clone(&writer);
        thread::spawn(move || {
            let mut byte = [0u8; 1];
            while signals.read_exact(&mut byte).is_ok() {
                let signal = byte[0] as i32;
                let mut stream = writer.lock().unwrap_or_else(|p| p.into_inner());
                if signal == libc::SIGWINCH {
                    let mut ws = libc::winsize {
                        ws_row: 0,
                        ws_col: 0,
                        ws_xpixel: 0,
                        ws_ypixel: 0,
                    };
                    if unsafe { libc::ioctl(0, libc::TIOCGWINSZ as _, &mut ws) } == 0
                        && ws.ws_col > 0
                        && ws.ws_row > 0
                    {
                        let mut payload = [0u8; 4];
                        payload[0..2].copy_from_slice(&ws.ws_col.to_be_bytes());
                        payload[2..4].copy_from_slice(&ws.ws_row.to_be_bytes());
                        let _ = write_frame(&mut stream, RESIZE, &payload);
                    }
                    continue;
                }
                let _ = if signal == libc::SIGUSR1 {
                    write_frame(&mut stream, DETACH, &[])
                } else {
                    write_frame(&mut stream, SIGNAL, &signal.to_be_bytes())
                };
            }
        });
    }
    {
        let writer = Arc::clone(&writer);
        thread::spawn(move || {
            let mut stdin = io::stdin().lock();
            let mut buffer = vec![0u8; 64 * 1024];
            // Stdin closing means the server went away, not that the CLI should see end of input.
            while let Ok(read) = stdin.read(&mut buffer) {
                if read == 0 {
                    break;
                }
                if DETACHING.load(Ordering::SeqCst) {
                    continue;
                }
                let mut stream = writer.lock().unwrap_or_else(|p| p.into_inner());
                if write_frame(&mut stream, STDIN, &buffer[..read]).is_err() {
                    break;
                }
            }
        });
    }
    let mut reader = stream;
    let mut stdout = io::stdout().lock();
    let mut stderr = io::stderr();
    while let Some((kind, payload)) = read_frame(&mut reader) {
        match kind {
            STDOUT => {
                if stdout.write_all(&payload).and_then(|()| stdout.flush()).is_err() {
                    process::exit(1);
                }
            }
            STDERR => {
                let _ = stderr.write_all(&payload);
            }
            EXIT => {
                let (code, signal) = (decode_i32(&payload, 0), decode_i32(&payload, 4));
                let _ = stdout.flush();
                if signal != 0 {
                    unsafe {
                        libc::signal(signal, libc::SIG_DFL);
                        libc::raise(signal);
                    }
                }
                process::exit(code)
            }
            DETACHED => {
                let _ = stdout.flush();
                process::exit(DETACHED_EXIT_CODE)
            }
            _ => {}
        }
    }
    fail("the session keeper went away", 1)
}

/// Reads a single `\n`-terminated readiness line without waiting for pipe EOF.
/// Intermediate scope wrappers (such as AgentScope's `setsid sleep` holder) may spawn long-lived
/// background children that inherit `ready[1]` before `serve` runs; waiting for EOF would hang.
fn read_ready_line(fd: i32) -> Result<String, &'static str> {
    let mut file = unsafe { fs::File::from_raw_fd(fd) };
    let deadline =
        std::time::Instant::now() + std::time::Duration::from_millis(READY_TIMEOUT_MS);
    let mut buf = Vec::with_capacity(128);
    let mut byte = [0u8; 1];
    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for the session keeper to start");
        }
        let mut pfd = libc::pollfd {
            fd: file.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let timeout_ms = remaining.as_millis().max(1).min(i32::MAX as u128) as i32;
        let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
        if rc < 0 {
            if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            break;
        }
        if rc == 0 {
            return Err("timed out waiting for the session keeper to start");
        }
        match file.read(&mut byte) {
            Ok(0) => break,
            Ok(_) => {
                if byte[0] == b'\n' {
                    break;
                }
                if buf.len() < MAX_READY_BYTES {
                    buf.push(byte[0]);
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

fn spawn_detached(command: &[String]) {
    let argv: Vec<CString> = command
        .iter()
        .map(|arg| CString::new(arg.as_str()).unwrap_or_else(|_| fail("argument contains NUL", 2)))
        .collect();
    let mut argv_ptrs: Vec<*const libc::c_char> = argv.iter().map(|arg| arg.as_ptr()).collect();
    argv_ptrs.push(std::ptr::null());
    let mut ready = [0i32; 2];
    if unsafe { libc::pipe(ready.as_mut_ptr()) } != 0 {
        fail("cannot create the ready pipe", 1);
    }
    set_cloexec(ready[0]);
    // Keep ready[1] above stdio (0..=2) before redirecting stdio to /dev/null.
    if ready[1] <= 2 {
        let duped = unsafe { libc::fcntl(ready[1], libc::F_DUPFD, 3) };
        if duped < 0 {
            fail("cannot relocate the ready pipe", 1);
        }
        unsafe { libc::close(ready[1]) };
        ready[1] = duped;
    }
    let ready_env = CString::new(format!("{READY_FD_ENV}={}", ready[1])).unwrap_or_default();
    let dev_null = CString::new("/dev/null").unwrap_or_default();
    match unsafe { libc::fork() } {
        -1 => fail("cannot fork", 1),
        0 => unsafe {
            // A new session and a second fork leave the keeper outside the server's process tree.
            libc::setsid();
            if libc::fork() != 0 {
                libc::_exit(0);
            }
            let null = libc::open(dev_null.as_ptr(), libc::O_RDWR);
            if null >= 0 {
                for fd in 0..3 {
                    libc::dup2(null, fd);
                }
                if null > 2 {
                    libc::close(null);
                }
            }
            libc::close(ready[0]);
            libc::putenv(ready_env.as_ptr() as *mut libc::c_char);
            libc::execvp(argv_ptrs[0], argv_ptrs.as_ptr());
            let message = b"cannot execute the session command\n";
            libc::write(ready[1], message.as_ptr().cast(), message.len());
            libc::_exit(127);
        },
        child => unsafe {
            let mut status = 0;
            libc::waitpid(child, &mut status, 0);
            libc::close(ready[1]);
        },
    }
    let report = match read_ready_line(ready[0]) {
        Ok(report) => report,
        Err(message) => fail(message, 127),
    };
    let trimmed = report.trim();
    if trimmed != "ok" {
        let detail = if trimmed.is_empty() { "the session keeper did not start" } else { trimmed };
        fail(detail, 127);
    }
}

fn launch(socket: &str, command: &[String], signals: fs::File) -> ! {
    spawn_detached(command);
    match UnixStream::connect(socket) {
        Ok(stream) => frontend(stream, signals),
        Err(error) => fail(&format!("cannot reach the session keeper: {error}"), 1),
    }
}

fn stop(socket: &str) -> ! {
    let Ok(mut stream) = UnixStream::connect(socket) else { process::exit(0) };
    let _ = write_frame(&mut stream, ATTACH, &[]);
    let _ = write_frame(&mut stream, SIGNAL, &libc::SIGTERM.to_be_bytes());
    if let Ok(mut escalate) = stream.try_clone() {
        thread::spawn(move || {
            thread::sleep(std::time::Duration::from_secs(10));
            let _ = write_frame(&mut escalate, SIGNAL, &libc::SIGKILL.to_be_bytes());
        });
    }
    let mut sent_sighup = false;
    while let Some((kind, _)) = read_frame(&mut stream) {
        if kind == CHILD_PID && !sent_sighup {
            // Interactive shells ignore SIGTERM; send SIGHUP once PTY mode identifies itself.
            sent_sighup = true;
            let _ = write_frame(&mut stream, SIGNAL, &libc::SIGHUP.to_be_bytes());
        } else if kind == EXIT {
            break;
        }
    }
    process::exit(0)
}

fn parse_dimension(raw: Option<&String>, label: &str) -> u16 {
    match raw.and_then(|value| value.parse::<u16>().ok()) {
        Some(value) if value > 0 => value,
        _ => fail(&format!("invalid {label}"), 2),
    }
}

fn current_keeper_exe() -> String {
    env::current_exe()
        .ok()
        .and_then(|path| path.into_os_string().into_string().ok())
        .or_else(|| env::args().next())
        .unwrap_or_else(|| fail("cannot determine session keeper executable path", 1))
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let command_after = |at: usize| -> Vec<String> {
        match args.get(at).map(String::as_str) {
            Some("--") if args.len() > at + 1 => args[at + 1..].to_vec(),
            _ => fail("expected -- <command> [args...]", 2),
        }
    };
    let resolve_pty_daemon_command = |socket: &str| -> Vec<String> {
        if args.get(2).map(String::as_str) == Some("--") {
            return command_after(2);
        }
        let cols = parse_dimension(args.get(2), "cols");
        let rows = parse_dimension(args.get(3), "rows");
        let inner = command_after(4);
        let mut daemon = vec![
            current_keeper_exe(),
            "pty-serve".to_owned(),
            socket.to_owned(),
            cols.to_string(),
            rows.to_string(),
            "--".to_owned(),
        ];
        daemon.extend(inner);
        daemon
    };
    match (args.first().map(String::as_str), args.get(1)) {
        (Some("launch"), Some(socket)) => launch(socket, &command_after(2), catch_signals(false)),
        (Some("serve"), Some(socket)) => serve(socket, &command_after(2)),
        (Some("attach"), Some(socket)) => match UnixStream::connect(socket) {
            Ok(stream) => frontend(stream, catch_signals(false)),
            Err(_) => fail("no session to attach to", NO_SESSION_EXIT_CODE),
        },
        (Some("pty-serve"), Some(socket)) => {
            let cols = parse_dimension(args.get(2), "cols");
            let rows = parse_dimension(args.get(3), "rows");
            pty_serve(socket, cols, rows, &command_after(4))
        }
        (Some("pty-start"), Some(socket)) => {
            let daemon = resolve_pty_daemon_command(socket);
            spawn_detached(&daemon);
            process::exit(0)
        }
        (Some("pty-launch"), Some(socket)) => {
            let daemon = resolve_pty_daemon_command(socket);
            launch(socket, &daemon, catch_signals(true))
        }
        (Some("pty-attach"), Some(socket)) => match UnixStream::connect(socket) {
            Ok(stream) => frontend(stream, catch_signals(true)),
            Err(_) => fail("no session to attach to", NO_SESSION_EXIT_CODE),
        },
        (Some("stop"), Some(socket)) => stop(socket),
        _ => fail(
            "usage: t3-session-keeper launch|serve <socket> -- <command> [args...] | pty-serve <socket> <cols> <rows> -- <command> [args...] | pty-start|pty-launch <socket> [<cols> <rows>] -- <command> [args...] | attach|pty-attach|stop <socket>",
            2,
        ),
    }
}
