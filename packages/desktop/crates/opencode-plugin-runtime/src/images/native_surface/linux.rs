//! Linux `AF_UNIX` + `SCM_RIGHTS` + DMA-BUF `NativeSurface` endpoint.

use std::collections::{HashMap, VecDeque};
use std::io::{self, Write};
use std::net::Shutdown;
use std::ops::Range;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rune::NativeSurface;
use rune::native_surface::GpuFrame;
use rune::native_surface::linux::{DRM_FORMAT_ABGR8888, Dmabuf, DmabufBuffer, DmabufPlane};
use rune::time::Instant;

use super::wire::{self, DmabufAdd, DmabufPresent, HostMsg, MAX_LINE_BYTES, WireMsg, WriterCmd};
use super::{MAX_DIM, physical_size};

/// Maximum Linux `sockaddr_un.sun_path` length excluding the trailing NUL byte.
const SOCKET_PATH_MAX: usize = 107;
const AUTH_TIMEOUT: Duration = Duration::from_secs(2);
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const OUTBOUND_QUEUE_CAP: usize = 64;
const MAX_SLOTS_PER_POOL: usize = 8;
const MAX_FDS_PER_MSG: usize = 8;
const MAX_UNREAD_FDS: usize = 64;
const LINE_BUF_SHRINK_TRIGGER: usize = 64 * 1024;
const LINE_BUF_SHRINK_TO: usize = 8 * 1024;
const WRITE_BUF_SHRINK_TRIGGER: usize = 8 * 1024;
const WRITE_BUF_SHRINK_TO: usize = 512;

#[cfg(debug_assertions)]
const WORKER_STACK_BYTES: usize = 2 * 1024 * 1024;
#[cfg(not(debug_assertions))]
const WORKER_STACK_BYTES: usize = 512 * 1024;

static NEXT_SOCKET_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy)]
struct LayoutSnapshot {
    w: u32,
    h: u32,
    phys_w: u32,
    phys_h: u32,
    scale: f32,
}

impl LayoutSnapshot {
    fn same_physical(self, other: Self) -> bool {
        self.phys_w == other.phys_w && self.phys_h == other.phys_h && self.scale.to_bits() == other.scale.to_bits()
    }

    fn into_msg(self) -> HostMsg {
        HostMsg::Layout { w: self.w, h: self.h, phys_w: self.phys_w, phys_h: self.phys_h, scale: self.scale }
    }
}

enum SessionPhase {
    Idle,
    Connected { stream: UnixStream },
    Authenticated { stream: UnixStream, tx: SyncSender<WriterCmd> },
    Closed,
}

struct Session {
    layout: Option<LayoutSnapshot>,
    phase: SessionPhase,
}

impl Session {
    fn new() -> Self {
        Self { layout: None, phase: SessionPhase::Idle }
    }

    fn attach(&mut self, stream: UnixStream) -> Option<UnixStream> {
        if matches!(self.phase, SessionPhase::Closed) {
            return Some(stream);
        }
        self.phase = SessionPhase::Connected { stream };
        None
    }

    fn authenticate(&mut self, tx: SyncSender<WriterCmd>) {
        match std::mem::replace(&mut self.phase, SessionPhase::Idle) {
            SessionPhase::Connected { stream } => {
                if let Some(layout) = self.layout {
                    // Non-blocking send under the lock so layouts arrive in the order recorded.
                    wire::send_msg(&tx, layout.into_msg());
                }
                self.phase = SessionPhase::Authenticated { stream, tx };
            }
            other => self.phase = other,
        }
    }

    fn set_layout(&mut self, next: LayoutSnapshot) {
        if self.layout.is_some_and(|prev| prev.same_physical(next)) {
            return;
        }
        self.layout = Some(next);
        if let SessionPhase::Authenticated { tx, .. } = &self.phase {
            wire::send_msg(tx, next.into_msg());
        }
    }

    fn detach(&mut self) {
        if !matches!(self.phase, SessionPhase::Closed) {
            self.phase = SessionPhase::Idle;
        }
    }

    fn close(&mut self) -> Option<UnixStream> {
        match std::mem::replace(&mut self.phase, SessionPhase::Closed) {
            SessionPhase::Connected { stream } | SessionPhase::Authenticated { stream, .. } => Some(stream),
            SessionPhase::Idle | SessionPhase::Closed => None,
        }
    }
}

struct EndpointState {
    surface: NativeSurface,
    size: AtomicU64,
    size_dirty: Arc<AtomicBool>,
    closed: AtomicBool,
    frame_seq: AtomicU64,
    session: Mutex<Session>,
    token: String,
    waker: rune::Waker,
}

impl EndpointState {
    #[inline]
    fn next_frame_id(&self) -> u64 {
        self.frame_seq.fetch_add(1, Ordering::Relaxed)
    }

    #[inline]
    fn store_size(&self, w: u32, h: u32) {
        let packed = ((w as u64) << 32) | (h as u64);
        if self.size.swap(packed, Ordering::AcqRel) != packed {
            self.size_dirty.store(true, Ordering::Release);
        }
    }

    #[inline]
    fn wake(&self) {
        (self.waker)();
    }

    fn session(&self) -> MutexGuard<'_, Session> {
        self.session.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub struct NativeSurfaceEndpoint {
    state: Arc<EndpointState>,
    socket_path: PathBuf,
}

impl NativeSurfaceEndpoint {
    #[inline]
    pub fn surface(&self) -> &NativeSurface {
        &self.state.surface
    }

    #[inline]
    pub fn size_packed(&self) -> u64 {
        self.state.size.load(Ordering::Acquire)
    }

    #[inline]
    pub fn size(&self) -> Option<[u32; 2]> {
        let packed = self.size_packed();
        let w = (packed >> 32) as u32;
        let h = (packed & 0xffff_ffff) as u32;
        (w > 0 && h > 0).then_some([w, h])
    }

    /// Reports the element's laid-out rect `[x, y, w, h]` and effective pixel scale
    /// (`OS HiDPI * UI zoom`) to the authenticated producer.
    pub fn notify_layout(&self, rect: [f32; 4], scale: f32) {
        let Some([phys_w, phys_h]) = physical_size(rect, scale) else { return };
        let next = LayoutSnapshot {
            w: rect[2].round().max(1.0) as u32,
            h: rect[3].round().max(1.0) as u32,
            phys_w,
            phys_h,
            scale,
        };
        self.state.session().set_layout(next);
    }

    /// Stops accepting connections, disconnects any live peer, unlinks the socket, and clears the
    /// surface. Idempotent; also called from `Drop`.
    pub fn close(&self) {
        if self.state.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.state.surface.clear();
        self.state.size.store(0, Ordering::Release);
        let stream = self.state.session().close();
        if let Some(stream) = stream {
            drop(stream.shutdown(Shutdown::Both));
        }
        drop(UnixStream::connect(&self.socket_path));
        drop(std::fs::remove_file(&self.socket_path));
    }

    /// Approximate heap bytes for endpoint metadata (GPU textures live in Rune).
    pub fn retained_bytes(&self) -> usize {
        self.socket_path.capacity().saturating_add(self.state.token.capacity())
    }
}

impl Drop for NativeSurfaceEndpoint {
    fn drop(&mut self) {
        self.close();
    }
}

pub fn spawn_endpoint(
    temp_dir: PathBuf,
    size_dirty: Arc<AtomicBool>,
    waker: rune::Waker,
) -> Option<(Arc<NativeSurfaceEndpoint>, String, String)> {
    let token = generate_token()?;
    let (listener, socket_path, seq) = bind_listener(&temp_dir)?;
    let address = socket_path.to_string_lossy().into_owned();

    let state = Arc::new(EndpointState {
        surface: NativeSurface::new(),
        size: AtomicU64::new(0),
        size_dirty,
        closed: AtomicBool::new(false),
        frame_seq: AtomicU64::new(1),
        session: Mutex::new(Session::new()),
        token: token.clone(),
        waker,
    });

    let worker_state = Arc::clone(&state);
    let spawned = std::thread::Builder::new()
        .name(format!("plugin-ns-{seq}"))
        .stack_size(WORKER_STACK_BYTES)
        .spawn(move || {
            while !worker_state.closed.load(Ordering::Acquire) {
                let Ok((stream, _)) = listener.accept() else {
                    // Back off so a persistent accept failure (such as `EMFILE`) cannot spin the thread.
                    std::thread::sleep(ACCEPT_BACKOFF);
                    continue;
                };
                if worker_state.closed.load(Ordering::Acquire) {
                    break;
                }
                if !verify_peer_uid(&stream) {
                    continue;
                }
                serve_session(&worker_state, stream);
            }
        });
    if spawned.is_err() {
        drop(std::fs::remove_file(&socket_path));
        return None;
    }

    Some((Arc::new(NativeSurfaceEndpoint { state, socket_path }), address, token))
}

fn serve_session(state: &EndpointState, stream: UnixStream) {
    let Ok(mut writer) = stream.try_clone() else { return };
    let Ok(shutdown_handle) = stream.try_clone() else { return };
    let rejected = state.session().attach(shutdown_handle);
    if let Some(rejected) = rejected {
        drop(rejected.shutdown(Shutdown::Both));
        return;
    }

    drop(writer.set_write_timeout(Some(WRITE_TIMEOUT)));

    let (tx, rx) = mpsc::sync_channel::<WriterCmd>(OUTBOUND_QUEUE_CAP);
    let writer_stop = Arc::new(AtomicBool::new(false));
    let writer_stop_tx = Arc::clone(&writer_stop);
    let Ok(writer_thread) = std::thread::Builder::new()
        .name("plugin-ns-tx".into())
        .stack_size(WORKER_STACK_BYTES)
        .spawn(move || {
            let mut write_buf = Vec::with_capacity(256);
            while let Ok(WriterCmd::Msg(msg)) = rx.recv() {
                if writer_stop_tx.load(Ordering::Acquire) {
                    break;
                }
                write_buf.clear();
                if serde_json::to_writer(&mut write_buf, &msg).is_err() {
                    continue;
                }
                write_buf.push(b'\n');
                if writer.write_all(&write_buf).is_err() {
                    break;
                }
                if write_buf.capacity() > WRITE_BUF_SHRINK_TRIGGER {
                    write_buf.shrink_to(WRITE_BUF_SHRINK_TO);
                }
            }
        })
    else {
        state.session().detach();
        drop(stream.shutdown(Shutdown::Both));
        return;
    };

    wire::send_msg(&tx, HostMsg::hello());

    let mut reader = LineReader::new(stream);
    let mut authed = false;
    let auth_deadline = Instant::now() + AUTH_TIMEOUT;
    let mut pools: HashMap<(u64, u32), Arc<DmabufBuffer>> = HashMap::new();

    while !state.closed.load(Ordering::Acquire) {
        let deadline = (!authed).then_some(auth_deadline);
        let Ok(Some((line, at))) = reader.next_line(deadline) else { break };
        if line.is_empty() {
            continue;
        }
        let msg = match serde_json::from_slice::<WireMsg>(line) {
            Ok(msg) => msg,
            Err(_) => {
                wire::send_error(&tx, None, None, None, "invalid json");
                if !authed {
                    break;
                }
                continue;
            }
        };
        if !authed {
            match msg {
                WireMsg::Auth { token } if wire::ct_eq(token.as_bytes(), state.token.as_bytes()) => {
                    authed = true;
                    drop(reader.stream.set_read_timeout(None));
                    wire::send_msg(&tx, HostMsg::Auth { ok: true });
                    state.session().authenticate(tx.clone());
                    continue;
                }
                _ => {
                    wire::send_error(&tx, None, None, None, "authentication required");
                    break;
                }
            }
        }
        match msg {
            WireMsg::Auth { .. } => wire::send_msg(&tx, HostMsg::Auth { ok: true }),
            WireMsg::DmabufAdd(add) => {
                let fds = reader.take_fds(at);
                handle_dmabuf_add(&mut pools, add, fds, &tx);
            }
            WireMsg::DmabufPresent(present) => {
                let fence_fd = if present.acquire_fence {
                    let mut fds = reader.take_fds(at);
                    if fds.len() != 1 {
                        wire::send_error(
                            &tx,
                            Some(present.seq),
                            Some(present.pool),
                            Some(present.slot),
                            "expected 1 acquire fence fd",
                        );
                        continue;
                    }
                    fds.pop()
                } else {
                    None
                };
                handle_dmabuf_present(state, &pools, present, fence_fd, &tx);
            }
            WireMsg::Clear => {
                state.surface.clear();
                state.store_size(0, 0);
                state.wake();
            }
        }
    }

    state.session().detach();
    // Always queue `Close`: frames Rune still holds keep sender clones alive for their `release`.
    if tx.try_send(WriterCmd::Close).is_err() || state.closed.load(Ordering::Acquire) {
        writer_stop.store(true, Ordering::Release);
        drop(reader.stream.shutdown(Shutdown::Both));
    }
    drop(tx);
    drop(writer_thread.join());
}

fn handle_dmabuf_add(
    pools: &mut HashMap<(u64, u32), Arc<DmabufBuffer>>,
    add: DmabufAdd,
    fds: Vec<OwnedFd>,
    tx: &SyncSender<WriterCmd>,
) {
    let DmabufAdd { pool, slot, w, h, fourcc, offsets, strides, modifiers } = add;
    if w == 0 || h == 0 || w > MAX_DIM || h > MAX_DIM {
        wire::send_error(tx, None, Some(pool), Some(slot), "invalid dimensions");
        return;
    }
    let n = offsets.len();
    if n == 0 || n != strides.len() || n != modifiers.len() || n != fds.len() {
        wire::send_error(tx, None, Some(pool), Some(slot), "plane/fd count mismatch");
        return;
    }
    let pool_slots = pools.keys().filter(|(p, _)| *p == pool).count();
    if pool_slots >= MAX_SLOTS_PER_POOL && !pools.contains_key(&(pool, slot)) {
        wire::send_error(tx, None, Some(pool), Some(slot), "slot limit exceeded");
        return;
    }
    let planes: Vec<DmabufPlane> = fds
        .into_iter()
        .enumerate()
        .map(|(i, fd)| DmabufPlane { fd, offset: offsets[i], stride: strides[i], modifier: modifiers[i] })
        .collect();
    let fmt = if fourcc == 0 { DRM_FORMAT_ABGR8888 } else { fourcc };
    match DmabufBuffer::from_planes(planes, [w, h], fmt) {
        Ok(buf) => {
            pools.retain(|(p, _), _| *p == pool);
            pools.insert((pool, slot), Arc::new(buf));
            wire::send_msg(tx, HostMsg::PoolOk { pool, slot });
        }
        Err(err) => wire::send_error(tx, None, Some(pool), Some(slot), err),
    }
}

fn handle_dmabuf_present(
    state: &EndpointState,
    pools: &HashMap<(u64, u32), Arc<DmabufBuffer>>,
    present: DmabufPresent,
    fence_fd: Option<OwnedFd>,
    tx: &SyncSender<WriterCmd>,
) {
    let DmabufPresent { pool, slot, seq, flip_y, .. } = present;
    let Some(buf) = pools.get(&(pool, slot)).cloned() else {
        wire::send_error(tx, Some(seq), Some(pool), Some(slot), "unknown dmabuf slot");
        return;
    };
    let [w, h] = buf.size();
    let mut dmabuf = Dmabuf::new(buf);
    if let Some(fd) = fence_fd {
        dmabuf = dmabuf.acquire_fence(fd);
    }
    let tx_rel = tx.clone();
    let frame = GpuFrame::from_dmabuf(dmabuf)
        .with_orient(wire::orient(flip_y))
        .on_release(move || wire::send_msg(&tx_rel, HostMsg::Release { pool, slot, seq }));
    match state.surface.push_gpu_frame(frame, state.next_frame_id()) {
        Ok(()) => {
            state.store_size(w, h);
            state.wake();
        }
        Err(err) => wire::send_error(tx, Some(seq), Some(pool), Some(slot), err),
    }
}

fn bind_listener(temp_dir: &Path) -> Option<(UnixListener, PathBuf, u64)> {
    let my_uid = current_euid();
    let seq = NEXT_SOCKET_SEQ.fetch_add(1, Ordering::Relaxed);
    let leaf = format!("s-{}-{seq}.sock", std::process::id());
    let path = pick_socket_path(temp_dir, &leaf, my_uid)?;
    if let Ok(meta) = std::fs::symlink_metadata(&path) {
        if !meta.file_type().is_socket() || meta.uid() != my_uid {
            return None;
        }
        drop(std::fs::remove_file(&path));
    }
    let listener = UnixListener::bind(&path).ok()?;
    if std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).is_err() {
        drop(std::fs::remove_file(&path));
        return None;
    }
    Some((listener, path, seq))
}

fn pick_socket_path(temp_dir: &Path, leaf: &str, my_uid: u32) -> Option<PathBuf> {
    let candidate = temp_dir.join(leaf);
    if candidate.as_os_str().len() <= SOCKET_PATH_MAX && ensure_private_dir(temp_dir, my_uid) {
        return Some(candidate);
    }
    let short_name = format!("oc-ns-{my_uid}");
    for base in [std::env::temp_dir().join(&short_name), PathBuf::from("/tmp").join(&short_name)] {
        let short = base.join(leaf);
        if short.as_os_str().len() <= SOCKET_PATH_MAX && ensure_private_dir(&base, my_uid) {
            return Some(short);
        }
    }
    None
}

fn ensure_private_dir(dir: &Path, my_uid: u32) -> bool {
    if std::fs::DirBuilder::new().recursive(true).mode(0o700).create(dir).is_err() {
        return false;
    }
    let Ok(meta) = std::fs::symlink_metadata(dir) else { return false };
    if !meta.file_type().is_dir() || meta.uid() != my_uid {
        return false;
    }
    if meta.mode() & 0o077 != 0 && std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).is_err() {
        return false;
    }
    true
}

#[allow(unsafe_code)]
fn current_euid() -> u32 {
    // SAFETY: `geteuid` has no preconditions and always succeeds on Linux.
    unsafe { libc::geteuid() }
}

#[allow(unsafe_code)]
fn verify_peer_uid(stream: &UnixStream) -> bool {
    let my_uid = current_euid();
    let mut cred = libc::ucred { pid: 0, uid: u32::MAX, gid: u32::MAX };
    let mut len = size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: `stream` is a live `AF_UNIX` fd and `cred`/`len` point to valid stack slots.
    let rc = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut cred).cast(),
            &raw mut len,
        )
    };
    rc == 0 && len as usize == size_of::<libc::ucred>() && cred.uid == my_uid
}

fn generate_token() -> Option<String> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut raw = [0u8; 32];
    getrandom::fill(&mut raw).ok()?;
    let mut out = String::with_capacity(64);
    for b in raw {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    Some(out)
}

struct LineReader {
    stream: UnixStream,
    buf: Vec<u8>,
    start: usize,
    scanned: usize,
    base: u64,
    fds: VecDeque<(Range<u64>, Vec<OwnedFd>)>,
    unread_fds: usize,
}

impl LineReader {
    fn new(stream: UnixStream) -> Self {
        Self { stream, buf: Vec::new(), start: 0, scanned: 0, base: 0, fds: VecDeque::new(), unread_fds: 0 }
    }

    fn next_line(&mut self, deadline: Option<Instant>) -> io::Result<Option<(&[u8], u64)>> {
        if self.start > 0 && self.start == self.buf.len() {
            self.base = self.base.saturating_add(self.buf.len() as u64);
            self.buf.clear();
            if self.buf.capacity() > LINE_BUF_SHRINK_TRIGGER {
                self.buf.shrink_to(LINE_BUF_SHRINK_TO);
            }
            self.start = 0;
            self.scanned = 0;
        }
        loop {
            if let Some(rel) = self.buf[self.scanned..].iter().position(|&b| b == b'\n') {
                let nl = self.scanned + rel;
                let line_start = self.start;
                let line_offset = self.base.saturating_add(line_start as u64);
                let mut line_end = nl;
                if line_end > line_start && self.buf[line_end - 1] == b'\r' {
                    line_end -= 1;
                }
                self.start = nl + 1;
                self.scanned = self.start;
                while self.fds.front().is_some_and(|(r, _)| r.end <= line_offset) {
                    if let Some((_, dropped)) = self.fds.pop_front() {
                        self.unread_fds = self.unread_fds.saturating_sub(dropped.len());
                    }
                }
                return Ok(Some((&self.buf[line_start..line_end], line_offset)));
            }
            self.scanned = self.buf.len();
            if self.start > 0 {
                self.buf.drain(..self.start);
                self.base = self.base.saturating_add(self.start as u64);
                self.scanned -= self.start;
                self.start = 0;
            }
            if self.buf.len() > MAX_LINE_BYTES {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "line too long"));
            }
            if let Some(dl) = deadline {
                let rem = dl.checked_duration_since(Instant::now()).unwrap_or(Duration::ZERO);
                if rem.is_zero() {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "auth timeout"));
                }
                self.stream.set_read_timeout(Some(rem))?;
            }
            let mut tmp = [0u8; 4096];
            let (n, got_fds) = recv_with_fds(&self.stream, &mut tmp)?;
            if n == 0 {
                return Ok(None);
            }
            let off = self.base.saturating_add(self.buf.len() as u64);
            self.buf.extend_from_slice(&tmp[..n]);
            if !got_fds.is_empty() {
                if self.unread_fds.saturating_add(got_fds.len()) > MAX_UNREAD_FDS {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "too many unread fds"));
                }
                self.unread_fds += got_fds.len();
                self.fds.push_back((off..off.saturating_add(n as u64), got_fds));
            }
        }
    }

    fn take_fds(&mut self, offset: u64) -> Vec<OwnedFd> {
        let Some((_, fds)) = self.fds.iter().position(|(r, _)| r.contains(&offset)).and_then(|i| self.fds.remove(i))
        else {
            return Vec::new();
        };
        self.unread_fds = self.unread_fds.saturating_sub(fds.len());
        fds
    }
}

#[allow(unsafe_code)]
fn recv_with_fds(stream: &UnixStream, out: &mut [u8]) -> io::Result<(usize, Vec<OwnedFd>)> {
    let mut iov = libc::iovec { iov_base: out.as_mut_ptr().cast(), iov_len: out.len() };
    let mut ctrl = [0usize; 16];
    // SAFETY: `msghdr` is a C POD struct where all-zero is a valid initial state.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    // SAFETY: pure control-buffer size calculation for `MAX_FDS_PER_MSG` fds.
    let ctrl_len = (unsafe { libc::CMSG_SPACE((MAX_FDS_PER_MSG * size_of::<libc::c_int>()) as u32) } as usize)
        .min(size_of_val(&ctrl));

    let n = loop {
        msg.msg_control = ctrl.as_mut_ptr().cast();
        msg.msg_controllen = ctrl_len;
        msg.msg_flags = 0;
        // SAFETY: `stream` is a live fd and `msg` points to valid stack buffers `out` and `ctrl`.
        let rc = unsafe { libc::recvmsg(stream.as_raw_fd(), &raw mut msg, libc::MSG_CMSG_CLOEXEC) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        break (rc as usize).min(out.len());
    };

    // Stage descriptors into a stack RAII array before allocating so none leak on unwind or truncation.
    let mut staged: [Option<OwnedFd>; MAX_FDS_PER_MSG] = [const { None }; MAX_FDS_PER_MSG];
    let mut staged_len = 0usize;
    let mut overflowed = false;
    // SAFETY: walks the `cmsg` headers `recvmsg` filled in `ctrl`; every valid `SCM_RIGHTS` fd
    // arrived with `MSG_CMSG_CLOEXEC` and is wrapped in `OwnedFd` before any fallible step.
    unsafe {
        let mut hdr = libc::CMSG_FIRSTHDR(&raw const msg);
        while !hdr.is_null() {
            if (*hdr).cmsg_level == libc::SOL_SOCKET && (*hdr).cmsg_type == libc::SCM_RIGHTS {
                let base = libc::CMSG_LEN(0) as usize;
                #[allow(clippy::unnecessary_cast)]
                let count = ((*hdr).cmsg_len as usize).saturating_sub(base) / size_of::<libc::c_int>();
                let ptr = libc::CMSG_DATA(hdr).cast::<libc::c_int>();
                for i in 0..count {
                    let raw_fd = ptr.add(i).read_unaligned();
                    if raw_fd >= 0 {
                        let owned = OwnedFd::from_raw_fd(raw_fd);
                        if staged_len < MAX_FDS_PER_MSG {
                            staged[staged_len] = Some(owned);
                            staged_len += 1;
                        } else {
                            overflowed = true;
                        }
                    }
                }
            }
            hdr = libc::CMSG_NXTHDR(&raw const msg, hdr);
        }
    }

    if (msg.msg_flags & libc::MSG_CTRUNC) != 0 || overflowed {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "control message truncated"));
    }
    let fds = staged[..staged_len].iter_mut().filter_map(Option::take).collect();
    Ok((n, fds))
}
