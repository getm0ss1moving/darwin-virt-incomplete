use std::env;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::fmt;
use std::iter;
use std::mem::MaybeUninit;
use std::ptr::NonNull;
use std::sync::Arc;

pub const ZMQ_REQ: c_int = 3;
pub const ZMQ_REP: c_int = 4;
pub const ZMQ_PULL: c_int = 7;
pub const ZMQ_PUSH: c_int = 8;

const RTLD_NOW: c_int = 2;
const ZMQ_LINGER: c_int = 17;
const ZMQ_RCVTIMEO: c_int = 27;
const ZMQ_SNDTIMEO: c_int = 28;
const ZMQ_IMMEDIATE: c_int = 39;
const ZMQ_DONTWAIT: c_int = 1;
const EAGAIN: c_int = 11;

extern "C" {
    fn dlopen(filename: *const c_char, flags: c_int) -> *mut c_void;
    fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    fn dlclose(handle: *mut c_void) -> c_int;
    fn dlerror() -> *const c_char;
}

type CtxNew = unsafe extern "C" fn() -> *mut c_void;
type CtxTerm = unsafe extern "C" fn(*mut c_void) -> c_int;
type SocketNew = unsafe extern "C" fn(*mut c_void, c_int) -> *mut c_void;
type SocketClose = unsafe extern "C" fn(*mut c_void) -> c_int;
type Bind = unsafe extern "C" fn(*mut c_void, *const c_char) -> c_int;
type Connect = unsafe extern "C" fn(*mut c_void, *const c_char) -> c_int;
type SetSockOpt = unsafe extern "C" fn(*mut c_void, c_int, *const c_void, usize) -> c_int;
type ZmqSend = unsafe extern "C" fn(*mut c_void, *const c_void, usize, c_int) -> c_int;
type MsgInit = unsafe extern "C" fn(*mut ZmqMsg) -> c_int;
type MsgClose = unsafe extern "C" fn(*mut ZmqMsg) -> c_int;
type MsgRecv = unsafe extern "C" fn(*mut ZmqMsg, *mut c_void, c_int) -> c_int;
type MsgSize = unsafe extern "C" fn(*const ZmqMsg) -> usize;
type MsgData = unsafe extern "C" fn(*mut ZmqMsg) -> *mut c_void;
type ZmqErrno = unsafe extern "C" fn() -> c_int;
type ZmqStrError = unsafe extern "C" fn(c_int) -> *const c_char;

#[repr(C, align(8))]
struct ZmqMsg {
    storage: [u8; 64],
}

#[derive(Debug)]
pub struct ZmqError {
    operation: String,
    detail: String,
}

impl ZmqError {
    fn loader(operation: &str) -> Self {
        let detail = unsafe {
            let error = dlerror();
            if error.is_null() {
                "dynamic loader returned no detail".to_string()
            } else {
                CStr::from_ptr(error).to_string_lossy().into_owned()
            }
        };
        Self {
            operation: operation.to_string(),
            detail,
        }
    }

    fn text(operation: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            operation: operation.into(),
            detail: detail.into(),
        }
    }
}

impl fmt::Display for ZmqError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} failed: {}", self.operation, self.detail)
    }
}

impl std::error::Error for ZmqError {}

struct Library {
    handle: NonNull<c_void>,
}

impl Library {
    fn open() -> Result<Self, ZmqError> {
        let override_path = env::var("DARWIN_NODE_RS_LIBZMQ").ok();
        let candidates = override_path
            .as_deref()
            .into_iter()
            .chain(iter::once("libzmq.so.5"))
            .chain(iter::once("libzmq.so"));
        for name in candidates {
            let name = CString::new(name)
                .map_err(|error| ZmqError::text("encode libzmq path", error.to_string()))?;
            let handle = unsafe { dlopen(name.as_ptr(), RTLD_NOW) };
            if let Some(handle) = NonNull::new(handle) {
                return Ok(Self { handle });
            }
        }
        Err(ZmqError::loader("load libzmq.so.5"))
    }

    unsafe fn symbol<T: Copy>(&self, name: &'static [u8]) -> Result<T, ZmqError> {
        debug_assert_eq!(name.last(), Some(&0));
        let symbol = dlsym(self.handle.as_ptr(), name.as_ptr().cast());
        if symbol.is_null() {
            return Err(ZmqError::loader(&format!(
                "resolve {}",
                String::from_utf8_lossy(&name[..name.len() - 1])
            )));
        }
        Ok(std::mem::transmute_copy(&symbol))
    }
}

impl Drop for Library {
    fn drop(&mut self) {
        unsafe {
            dlclose(self.handle.as_ptr());
        }
    }
}

unsafe impl Send for Library {}
unsafe impl Sync for Library {}

struct Api {
    _library: Library,
    ctx_new: CtxNew,
    ctx_term: CtxTerm,
    socket: SocketNew,
    close: SocketClose,
    bind: Bind,
    connect: Connect,
    setsockopt: SetSockOpt,
    send: ZmqSend,
    msg_init: MsgInit,
    msg_close: MsgClose,
    msg_recv: MsgRecv,
    msg_size: MsgSize,
    msg_data: MsgData,
    errno: ZmqErrno,
    strerror: ZmqStrError,
}

impl Api {
    fn load() -> Result<Arc<Self>, ZmqError> {
        let library = Library::open()?;
        unsafe {
            Ok(Arc::new(Self {
                ctx_new: library.symbol(b"zmq_ctx_new\0")?,
                ctx_term: library.symbol(b"zmq_ctx_term\0")?,
                socket: library.symbol(b"zmq_socket\0")?,
                close: library.symbol(b"zmq_close\0")?,
                bind: library.symbol(b"zmq_bind\0")?,
                connect: library.symbol(b"zmq_connect\0")?,
                setsockopt: library.symbol(b"zmq_setsockopt\0")?,
                send: library.symbol(b"zmq_send\0")?,
                msg_init: library.symbol(b"zmq_msg_init\0")?,
                msg_close: library.symbol(b"zmq_msg_close\0")?,
                msg_recv: library.symbol(b"zmq_msg_recv\0")?,
                msg_size: library.symbol(b"zmq_msg_size\0")?,
                msg_data: library.symbol(b"zmq_msg_data\0")?,
                errno: library.symbol(b"zmq_errno\0")?,
                strerror: library.symbol(b"zmq_strerror\0")?,
                _library: library,
            }))
        }
    }

    fn last_error(&self, operation: impl Into<String>) -> ZmqError {
        let code = unsafe { (self.errno)() };
        let detail = unsafe {
            let value = (self.strerror)(code);
            if value.is_null() {
                format!("ZeroMQ error {code}")
            } else {
                format!("{} ({code})", CStr::from_ptr(value).to_string_lossy())
            }
        };
        ZmqError::text(operation, detail)
    }
}

pub struct Context {
    api: Arc<Api>,
    raw: NonNull<c_void>,
}

impl Context {
    pub fn new() -> Result<Self, ZmqError> {
        let api = Api::load()?;
        let raw = unsafe { (api.ctx_new)() };
        let raw = NonNull::new(raw).ok_or_else(|| api.last_error("zmq_ctx_new"))?;
        Ok(Self { api, raw })
    }

    pub fn socket(&self, socket_type: c_int) -> Result<Socket, ZmqError> {
        let raw = unsafe { (self.api.socket)(self.raw.as_ptr(), socket_type) };
        let raw = NonNull::new(raw).ok_or_else(|| self.api.last_error("zmq_socket"))?;
        let socket = Socket {
            api: Arc::clone(&self.api),
            raw,
        };
        socket.set_i32(ZMQ_LINGER, 0)?;
        socket.set_i32(ZMQ_SNDTIMEO, 30_000)?;
        socket.set_i32(ZMQ_RCVTIMEO, -1)?;
        Ok(socket)
    }
}

impl Drop for Context {
    fn drop(&mut self) {
        unsafe {
            (self.api.ctx_term)(self.raw.as_ptr());
        }
    }
}

pub struct Socket {
    api: Arc<Api>,
    raw: NonNull<c_void>,
}

impl Socket {
    pub fn bind(&self, endpoint: &str) -> Result<(), ZmqError> {
        self.endpoint_call(endpoint, "zmq_bind", self.api.bind)
    }

    pub fn connect(&self, endpoint: &str) -> Result<(), ZmqError> {
        self.endpoint_call(endpoint, "zmq_connect", self.api.connect)
    }

    pub fn send(&self, bytes: &[u8]) -> Result<(), ZmqError> {
        let result =
            unsafe { (self.api.send)(self.raw.as_ptr(), bytes.as_ptr().cast(), bytes.len(), 0) };
        if result < 0 {
            return Err(self.api.last_error("zmq_send"));
        }
        if result as usize != bytes.len() {
            return Err(ZmqError::text(
                "zmq_send",
                format!("sent {result} of {} bytes", bytes.len()),
            ));
        }
        Ok(())
    }

    pub fn recv(&self) -> Result<Vec<u8>, ZmqError> {
        self.recv_with_flags(0).map(|message| {
            message.expect("blocking zmq_msg_recv cannot report an empty receive queue")
        })
    }

    pub fn try_recv(&self) -> Result<Option<Vec<u8>>, ZmqError> {
        self.recv_with_flags(ZMQ_DONTWAIT)
    }

    fn recv_with_flags(&self, flags: c_int) -> Result<Option<Vec<u8>>, ZmqError> {
        let mut message = MaybeUninit::<ZmqMsg>::zeroed();
        let message_ptr = message.as_mut_ptr();
        if unsafe { (self.api.msg_init)(message_ptr) } != 0 {
            return Err(self.api.last_error("zmq_msg_init"));
        }
        let mut guard = MessageGuard {
            api: Arc::clone(&self.api),
            message: message_ptr,
        };
        if unsafe { (self.api.msg_recv)(message_ptr, self.raw.as_ptr(), flags) } < 0 {
            let code = unsafe { (self.api.errno)() };
            if flags == ZMQ_DONTWAIT && code == EAGAIN {
                return Ok(None);
            }
            return Err(self.api.last_error("zmq_msg_recv"));
        }
        let size = unsafe { (self.api.msg_size)(message_ptr) };
        let data = unsafe { (self.api.msg_data)(message_ptr) };
        if data.is_null() && size != 0 {
            return Err(ZmqError::text(
                "zmq_msg_data",
                "returned null for a non-empty message",
            ));
        }
        let output = if size == 0 {
            Vec::new()
        } else {
            unsafe { std::slice::from_raw_parts(data.cast::<u8>(), size) }.to_vec()
        };
        guard.close()?;
        Ok(Some(output))
    }

    pub fn set_receive_timeout_ms(&self, timeout_ms: i32) -> Result<(), ZmqError> {
        self.set_i32(ZMQ_RCVTIMEO, timeout_ms)
    }

    pub fn set_send_timeout_ms(&self, timeout_ms: i32) -> Result<(), ZmqError> {
        self.set_i32(ZMQ_SNDTIMEO, timeout_ms)
    }

    pub fn set_immediate(&self, enabled: bool) -> Result<(), ZmqError> {
        self.set_i32(ZMQ_IMMEDIATE, i32::from(enabled))
    }

    fn set_i32(&self, option: c_int, value: c_int) -> Result<(), ZmqError> {
        let result = unsafe {
            (self.api.setsockopt)(
                self.raw.as_ptr(),
                option,
                (&value as *const c_int).cast(),
                std::mem::size_of::<c_int>(),
            )
        };
        if result != 0 {
            return Err(self.api.last_error(format!("zmq_setsockopt({option})")));
        }
        Ok(())
    }

    fn endpoint_call(
        &self,
        endpoint: &str,
        operation: &'static str,
        call: unsafe extern "C" fn(*mut c_void, *const c_char) -> c_int,
    ) -> Result<(), ZmqError> {
        let endpoint =
            CString::new(endpoint).map_err(|error| ZmqError::text(operation, error.to_string()))?;
        if unsafe { call(self.raw.as_ptr(), endpoint.as_ptr()) } != 0 {
            return Err(self.api.last_error(operation));
        }
        Ok(())
    }
}

impl Drop for Socket {
    fn drop(&mut self) {
        unsafe {
            (self.api.close)(self.raw.as_ptr());
        }
    }
}

struct MessageGuard {
    api: Arc<Api>,
    message: *mut ZmqMsg,
}

impl MessageGuard {
    fn close(&mut self) -> Result<(), ZmqError> {
        if self.message.is_null() {
            return Ok(());
        }
        let result = unsafe { (self.api.msg_close)(self.message) };
        self.message = std::ptr::null_mut();
        if result != 0 {
            return Err(self.api.last_error("zmq_msg_close"));
        }
        Ok(())
    }
}

impl Drop for MessageGuard {
    fn drop(&mut self) {
        if !self.message.is_null() {
            unsafe {
                (self.api.msg_close)(self.message);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;
    use std::time::Duration;

    static ENDPOINT_SEQUENCE: AtomicU64 = AtomicU64::new(1);

    #[test]
    fn dynamically_loaded_zmq_round_trip() {
        let Ok(context) = Context::new() else {
            eprintln!("libzmq is not installed; skipping dynamic runtime test");
            return;
        };
        let pull = context.socket(ZMQ_PULL).unwrap();
        let push = context.socket(ZMQ_PUSH).unwrap();
        pull.bind("inproc://darwin-node-rs-zmq-test").unwrap();
        push.connect("inproc://darwin-node-rs-zmq-test").unwrap();

        let expected = b"drw-message\0with-binary";
        assert_eq!(pull.try_recv().unwrap(), None);
        push.send(expected).unwrap();
        assert_eq!(
            pull.try_recv().unwrap().as_deref(),
            Some(expected.as_slice())
        );
    }

    #[test]
    fn dynamically_loaded_req_rep_round_trip() {
        let Ok(context) = Context::new() else {
            eprintln!("libzmq is not installed; skipping dynamic runtime test");
            return;
        };
        let rep = context.socket(ZMQ_REP).unwrap();
        let req = context.socket(ZMQ_REQ).unwrap();
        rep.bind("inproc://darwin-node-rs-zmq-req-rep-test")
            .unwrap();
        req.connect("inproc://darwin-node-rs-zmq-req-rep-test")
            .unwrap();

        req.send(b"request").unwrap();
        assert_eq!(rep.recv().unwrap(), b"request");
        rep.send(b"response").unwrap();
        assert_eq!(req.recv().unwrap(), b"response");
    }

    #[test]
    fn immediate_push_detects_peer_loss_and_reconnects() {
        let Ok(context) = Context::new() else {
            eprintln!("libzmq is not installed; skipping dynamic runtime test");
            return;
        };
        let endpoint = format!(
            "ipc:///tmp/darwin-node-rs-reconnect-{}-{}.sock",
            std::process::id(),
            ENDPOINT_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        );
        let push = context.socket(ZMQ_PUSH).unwrap();
        push.set_immediate(true).unwrap();
        push.set_send_timeout_ms(20).unwrap();
        push.connect(&endpoint).unwrap();
        assert!(push.send(b"no-peer").is_err());

        let pull = context.socket(ZMQ_PULL).unwrap();
        pull.set_receive_timeout_ms(1_000).unwrap();
        pull.bind(&endpoint).unwrap();
        send_with_retry(&push, b"first");
        assert_eq!(pull.recv().unwrap(), b"first");
        drop(pull);

        thread::sleep(Duration::from_millis(100));
        assert!(push.send(b"disconnected").is_err());

        let replacement = context.socket(ZMQ_PULL).unwrap();
        replacement.set_receive_timeout_ms(1_000).unwrap();
        replacement.bind(&endpoint).unwrap();
        send_with_retry(&push, b"after-reconnect");
        assert_eq!(replacement.recv().unwrap(), b"after-reconnect");

        drop(replacement);
        drop(push);
        drop(context);
        let _ = std::fs::remove_file(endpoint.trim_start_matches("ipc://"));
    }

    fn send_with_retry(socket: &Socket, message: &[u8]) {
        for _ in 0..100 {
            if socket.send(message).is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(2));
        }
        panic!("PUSH socket did not reconnect");
    }
}
