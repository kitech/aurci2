//! C ABI wrapper over the Rust crate `libcfd`.
//!
//! The public contract lives in `libcfd-rsc.h` and `detail.md`.  Rules that
//! matter for this implementation:
//!
//! * one global multi-threaded Tokio runtime; blocking entry points refuse to
//!   run inside a runtime context;
//! * request bodies are buffered with a 64 MiB cap before the C callback;
//! * responders are heap-allocated and consumed exactly once;
//! * origins are rebuilt from callback pointers for every run.

#![allow(non_camel_case_types)]

use std::cell::RefCell;
use std::ffi::{c_char, c_void, CStr, CString, OsStr};
use std::os::fd::FromRawFd;
use std::os::unix::ffi::OsStrExt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::ptr;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures_util::io::AsyncReadExt;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use libcfd::{
    websocket_accept, Body, EdgeConnector, EdgeOptions, HttpOrigin, HttpResponder, NamedTunnel,
    Origin, QuickTunnelOptions, RemoteConfiguration, Request, Response, Stream, StreamOrigin,
    TcpResponder, Transport, Tunnel, WebSocketConnection, WebSocketResponder,
};
use tokio::sync::watch;
use tokio_util::compat::TokioAsyncReadCompatExt;

pub const CFD_OK: i64 = 0;
pub const CFD_ERR: i64 = -1;
pub const CFD_EINVAL: i64 = -2;
pub const CFD_EPANIC: i64 = -3;

const CFD_TRANSPORT_AUTO: i32 = 0;
const CFD_TRANSPORT_QUIC: i32 = 1;
const CFD_TRANSPORT_H2: i32 = 2;

const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

static RT: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("cfd-rsc")
        .build()
        .expect("cfd-rsc: failed to create tokio runtime")
});

thread_local! {
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

/// Must stay layout-compatible with `struct cfd_result` in `libcfd-rsc.h`.
#[repr(C)]
pub struct CfdResult {
    pub code: i64,
    pub errmsg: *mut c_char,
    pub data: *mut c_void,
    pub len: usize,
}

/// Must stay layout-compatible with `struct cfd_header`.
#[repr(C)]
pub struct CfdHeader {
    pub name: *const c_char,
    pub value: *const c_char,
}

// The pointers in CfdHeader refer to immutable CString storage that is owned
// by the same allocation that carries the header array.  Moving that
// allocation between threads does not move the CString buffers.
unsafe impl Send for CfdHeader {}
unsafe impl Sync for CfdHeader {}

/// Must stay layout-compatible with `struct cfd_http_request`.
#[repr(C)]
pub struct CfdHttpRequest {
    pub method: *const c_char,
    pub uri: *const c_char,
    pub headers: *const CfdHeader,
    pub header_count: usize,
    pub body: *const u8,
    pub body_len: usize,
}

unsafe impl Send for CfdHttpRequest {}
unsafe impl Sync for CfdHttpRequest {}

/// Must stay layout-compatible with `struct cfd_quick_tunnel_options`.
#[repr(C)]
pub struct CfdQuickTunnelOptions {
    pub service_url: *const c_char,
    pub http_timeout_ms: u64,
}

/// Must stay layout-compatible with `struct cfd_edge_options`.
#[repr(C)]
pub struct CfdEdgeOptions {
    pub transport: i32,
    pub region: *const c_char,
    pub edge_ip_version: *const c_char,
    pub ca_cert_pem: *const u8,
    pub ca_cert_pem_len: usize,
    pub configuration_json: *const u8,
    pub configuration_json_len: usize,
    pub connect_timeout_ms: u64,
    pub backoff_ms: u64,
    pub grace_period_ms: u64,
    pub maximum_quic_failures: i32,
    pub on_connected: Option<ConnectedHandler>,
    pub on_connected_userdata: *mut c_void,
    pub on_remote_configuration: Option<RemoteConfigHandler>,
    pub on_remote_configuration_userdata: *mut c_void,
}

type HttpHandler = extern "C" fn(*mut c_void, *const CfdHttpRequest, *mut CfdHttpResponder);
type WsHandler = extern "C" fn(*mut c_void, *const CfdHttpRequest, *mut CfdWsResponder);
type TcpHandler = extern "C" fn(*mut c_void, *const CfdHttpRequest, *mut CfdTcpResponder);
type ConnectedHandler = extern "C" fn(*mut c_void);
type RemoteConfigHandler =
    extern "C" fn(*mut c_void, i32, *const *const c_char, *const *const c_char, usize);

pub struct CfdTunnel {
    inner: Tunnel,
}

pub struct CfdConnector {
    inner: EdgeConnector,
}

pub struct CfdOrigin {
    http: HttpHandler,
    http_userdata: usize,
    ws: Option<(WsHandler, usize)>,
    tcp: Option<(TcpHandler, usize)>,
}

pub struct CfdStop {
    // send_replace() updates the value even when no receiver exists, so a
    // fire() before run() is retained for the receiver created by subscribe().
    tx: watch::Sender<bool>,
}

pub struct CfdStream {
    inner: Option<Stream>,
}

pub struct CfdHttpResponder {
    inner: Option<HttpResponder>,
}

pub struct CfdWsResponder {
    inner: Option<WebSocketResponder>,
}

pub struct CfdTcpResponder {
    inner: Option<TcpResponder>,
}

fn cstring_lossy(message: &str) -> CString {
    CString::new(message.replace('\0', "?"))
        .unwrap_or_else(|_| CString::new("cfd-rsc: error").expect("static string"))
}

fn set_last_error(message: Option<&str>) {
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() = message.map(cstring_lossy);
    });
}

fn einval() -> CfdResult {
    set_last_error(None);
    CfdResult {
        code: CFD_EINVAL,
        errmsg: ptr::null_mut(),
        data: ptr::null_mut(),
        len: 0,
    }
}

fn ok_empty() -> CfdResult {
    set_last_error(None);
    CfdResult {
        code: CFD_OK,
        errmsg: ptr::null_mut(),
        data: ptr::null_mut(),
        len: 0,
    }
}

fn ok_string(value: &str) -> CfdResult {
    set_last_error(None);
    let text = cstring_lossy(value);
    let len = text.as_bytes_with_nul().len();
    CfdResult {
        code: CFD_OK,
        errmsg: ptr::null_mut(),
        data: text.into_raw() as *mut c_void,
        len,
    }
}

fn fail(code: i64, message: String) -> CfdResult {
    set_last_error(Some(&message));
    CfdResult {
        code,
        errmsg: cstring_lossy(&message).into_raw(),
        data: ptr::null_mut(),
        len: 0,
    }
}

fn guard<F: FnOnce() -> CfdResult>(fname: &'static str, f: F) -> CfdResult {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(_) => fail(
            CFD_EPANIC,
            format!("{fname}: panic (bug, please report)"),
        ),
    }
}

unsafe fn message_from_c(message: *const c_char, fallback: &str) -> String {
    if message.is_null() {
        return fallback.to_owned();
    }
    unsafe { CStr::from_ptr(message) }
        .to_string_lossy()
        .into_owned()
}

/// Reads a request body with the public 64 MiB cap.
async fn read_body(body: &mut Body) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let read = body
            .read(&mut chunk)
            .await
            .map_err(|e| format!("failed to read request body: {e}"))?;
        if read == 0 {
            break;
        }
        if bytes.len().saturating_add(read) > MAX_BODY_BYTES {
            return Err(format!(
                "request body exceeds the {} MiB limit",
                MAX_BODY_BYTES / (1024 * 1024)
            ));
        }
        bytes.extend_from_slice(&chunk[..read]);
    }
    Ok(bytes)
}

/// Owns the strings behind one `cfd_http_request`.
struct PreparedRequest {
    method: CString,
    uri: CString,
    _header_storage: Vec<(CString, CString)>,
    headers: Vec<CfdHeader>,
    body: Vec<u8>,
}

impl PreparedRequest {
    fn from_parts(request: Request, body: Vec<u8>) -> Self {
        let Request {
            method,
            uri,
            headers,
            body: _,
        } = request;

        let method = cstring_lossy(method.as_str());
        let uri = cstring_lossy(&uri.to_string());

        let mut header_storage = Vec::with_capacity(headers.len());
        for (name, value) in &headers {
            let value_text = match value.to_str() {
                Ok(text) => text.to_owned(),
                Err(_) => String::from_utf8_lossy(value.as_bytes()).into_owned(),
            };
            header_storage.push((cstring_lossy(name.as_str()), cstring_lossy(&value_text)));
        }

        let header_array = header_storage
            .iter()
            .map(|(name, value)| CfdHeader {
                name: name.as_ptr(),
                value: value.as_ptr(),
            })
            .collect();

        Self {
            method,
            uri,
            _header_storage: header_storage,
            headers: header_array,
            body,
        }
    }

    fn as_c(&self) -> CfdHttpRequest {
        CfdHttpRequest {
            method: self.method.as_ptr(),
            uri: self.uri.as_ptr(),
            headers: if self.headers.is_empty() {
                ptr::null()
            } else {
                self.headers.as_ptr()
            },
            header_count: self.headers.len(),
            body: if self.body.is_empty() {
                ptr::null()
            } else {
                self.body.as_ptr()
            },
            body_len: self.body.len(),
        }
    }
}

fn status_from_c(status: i32) -> Result<StatusCode, String> {
    let status = u16::try_from(status).map_err(|_| format!("invalid HTTP status {status}"))?;
    StatusCode::from_u16(status).map_err(|e| format!("invalid HTTP status {status}: {e}"))
}

unsafe fn headers_from_c(
    headers: *const CfdHeader,
    count: usize,
) -> Result<HeaderMap, String> {
    let mut map = HeaderMap::new();
    if count == 0 {
        return Ok(map);
    }
    if headers.is_null() {
        return Err("header array is null".to_owned());
    }
    for index in 0..count {
        let header = unsafe { &*headers.add(index) };
        if header.name.is_null() || header.value.is_null() {
            return Err("header name or value is null".to_owned());
        }
        let name = unsafe { CStr::from_ptr(header.name) }.to_bytes();
        let value = unsafe { CStr::from_ptr(header.value) }.to_bytes();
        let name =
            HeaderName::from_bytes(name).map_err(|e| format!("invalid header name: {e}"))?;
        let value =
            HeaderValue::from_bytes(value).map_err(|e| format!("invalid header value: {e}"))?;
        map.append(name, value);
    }
    Ok(map)
}

#[derive(Clone, Copy)]
struct HttpCallback {
    handler: HttpHandler,
    userdata: usize,
}

impl HttpOrigin for HttpCallback {
    fn handle(&self, request: Request, respond: HttpResponder) {
        let handler = self.handler;
        let userdata = self.userdata;
        let runtime = match tokio::runtime::Handle::try_current() {
            Ok(runtime) => runtime,
            Err(_) => {
                respond.fail("cfd: no Tokio runtime available for HTTP origin callback");
                return;
            }
        };

        let _ = runtime.spawn(async move {
            let mut request = request;
            let body = match read_body(&mut request.body).await {
                Ok(body) => body,
                Err(message) => return respond.fail(message),
            };
            let prepared = PreparedRequest::from_parts(request, body);
            let c_request = prepared.as_c();
            let responder = Box::into_raw(Box::new(CfdHttpResponder {
                inner: Some(respond),
            }));
            unsafe {
                handler(userdata as *mut c_void, &c_request, responder);
            }
        });
    }
}

#[derive(Clone, Copy)]
struct WsCallback {
    handler: WsHandler,
    userdata: usize,
}

impl StreamOrigin<WebSocketResponder> for WsCallback {
    fn connect(&self, request: Request, respond: WebSocketResponder) {
        let handler = self.handler;
        let userdata = self.userdata;
        let runtime = match tokio::runtime::Handle::try_current() {
            Ok(runtime) => runtime,
            Err(_) => {
                respond.fail("cfd: no Tokio runtime available for WebSocket origin callback");
                return;
            }
        };

        let _ = runtime.spawn(async move {
            let mut request = request;
            let body = match read_body(&mut request.body).await {
                Ok(body) => body,
                Err(message) => return respond.fail(message),
            };
            let prepared = PreparedRequest::from_parts(request, body);
            let c_request = prepared.as_c();
            let responder = Box::into_raw(Box::new(CfdWsResponder {
                inner: Some(respond),
            }));
            unsafe {
                handler(userdata as *mut c_void, &c_request, responder);
            }
        });
    }
}

#[derive(Clone, Copy)]
struct TcpCallback {
    handler: TcpHandler,
    userdata: usize,
}

impl StreamOrigin<TcpResponder> for TcpCallback {
    fn connect(&self, request: Request, respond: TcpResponder) {
        let handler = self.handler;
        let userdata = self.userdata;
        let runtime = match tokio::runtime::Handle::try_current() {
            Ok(runtime) => runtime,
            Err(_) => {
                respond.fail("cfd: no Tokio runtime available for TCP origin callback");
                return;
            }
        };

        let _ = runtime.spawn(async move {
            let mut request = request;
            let body = match read_body(&mut request.body).await {
                Ok(body) => body,
                Err(message) => return respond.fail(message),
            };
            let prepared = PreparedRequest::from_parts(request, body);
            let c_request = prepared.as_c();
            let responder = Box::into_raw(Box::new(CfdTcpResponder {
                inner: Some(respond),
            }));
            unsafe {
                handler(userdata as *mut c_void, &c_request, responder);
            }
        });
    }
}

impl CfdOrigin {
    fn build(&self) -> Origin {
        let mut origin = Origin::http(HttpCallback {
            handler: self.http,
            userdata: self.http_userdata,
        });
        if let Some((handler, userdata)) = self.ws {
            origin = origin.with_websocket(WsCallback { handler, userdata });
        }
        if let Some((handler, userdata)) = self.tcp {
            origin = origin.with_tcp(TcpCallback { handler, userdata });
        }
        origin
    }
}

unsafe fn edge_options_from_c(options: *const CfdEdgeOptions) -> Result<EdgeOptions, ()> {
    let mut edge = EdgeOptions::default();
    if options.is_null() {
        return Ok(edge);
    }
    let options = unsafe { &*options };

    edge.transport = match options.transport {
        CFD_TRANSPORT_AUTO => Transport::Auto,
        CFD_TRANSPORT_QUIC => Transport::Quic,
        CFD_TRANSPORT_H2 => Transport::H2,
        _ => return Err(()),
    };

    if !options.region.is_null() {
        let region = unsafe { CStr::from_ptr(options.region) }
            .to_str()
            .map_err(|_| ())?;
        if !region.is_empty() {
            edge.region = Some(region.to_owned());
        }
    }

    if !options.edge_ip_version.is_null() {
        let version = unsafe { CStr::from_ptr(options.edge_ip_version) }
            .to_str()
            .map_err(|_| ())?;
        if !version.is_empty() {
            edge.edge_ip_version = Some(version.to_owned());
        }
    }

    if options.ca_cert_pem.is_null() {
        if options.ca_cert_pem_len != 0 {
            return Err(());
        }
    } else if options.ca_cert_pem_len != 0 {
        edge.ca_cert_pem = Some(
            unsafe {
                std::slice::from_raw_parts(options.ca_cert_pem, options.ca_cert_pem_len)
            }
            .to_vec(),
        );
    }

    if options.configuration_json.is_null() {
        if options.configuration_json_len != 0 {
            return Err(());
        }
    } else {
        edge.configuration_json = unsafe {
            std::slice::from_raw_parts(options.configuration_json, options.configuration_json_len)
        }
        .to_vec();
    }

    if options.connect_timeout_ms != 0 {
        edge.connect_timeout = Duration::from_millis(options.connect_timeout_ms);
    }
    if options.backoff_ms != 0 {
        edge.backoff = Duration::from_millis(options.backoff_ms);
    }
    if options.grace_period_ms != 0 {
        edge.grace_period = Duration::from_millis(options.grace_period_ms);
    }
    if options.maximum_quic_failures < 0 {
        return Err(());
    }
    if options.maximum_quic_failures > 0 {
        edge.maximum_quic_failures =
            u8::try_from(options.maximum_quic_failures).map_err(|_| ())?;
    }

    if let Some(handler) = options.on_connected {
        let userdata = options.on_connected_userdata as usize;
        edge.on_connected = Some(Arc::new(move || unsafe {
            handler(userdata as *mut c_void);
        }));
    }

    if let Some(handler) = options.on_remote_configuration {
        let userdata = options.on_remote_configuration_userdata as usize;
        edge.on_remote_configuration = Some(Arc::new(
            move |configuration: RemoteConfiguration| {
                let hostnames: Vec<CString> = configuration
                    .hostnames
                    .iter()
                    .map(|value| cstring_lossy(value))
                    .collect();
                let services: Vec<CString> = configuration
                    .services
                    .iter()
                    .map(|value| cstring_lossy(value))
                    .collect();
                let hostname_ptrs: Vec<*const c_char> =
                    hostnames.iter().map(|value| value.as_ptr()).collect();
                let service_ptrs: Vec<*const c_char> =
                    services.iter().map(|value| value.as_ptr()).collect();
                let hostname_ptr = if hostname_ptrs.is_empty() {
                    ptr::null()
                } else {
                    hostname_ptrs.as_ptr()
                };
                let service_ptr = if service_ptrs.is_empty() {
                    ptr::null()
                } else {
                    service_ptrs.as_ptr()
                };
                unsafe {
                    handler(
                        userdata as *mut c_void,
                        configuration.version,
                        hostname_ptr,
                        service_ptr,
                        hostnames.len(),
                    );
                }
            },
        ));
    }

    Ok(edge)
}

async fn wait_stop(mut receiver: watch::Receiver<bool>) {
    if *receiver.borrow() {
        return;
    }
    while receiver.changed().await.is_ok() {
        if *receiver.borrow() {
            return;
        }
    }
}

unsafe fn take_stream(stream: *mut CfdStream) -> Option<Stream> {
    if stream.is_null() {
        return None;
    }
    let mut owner = unsafe { Box::from_raw(stream) };
    owner.inner.take()
}

#[no_mangle]
pub extern "C" fn cfd_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| match &*slot.borrow() {
        Some(message) => message.as_ptr(),
        None => ptr::null(),
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_free_result(result: *mut CfdResult) {
    if result.is_null() {
        return;
    }
    let result = unsafe { &mut *result };
    if !result.errmsg.is_null() {
        drop(unsafe { CString::from_raw(result.errmsg) });
        result.errmsg = ptr::null_mut();
    }
    if !result.data.is_null() {
        drop(unsafe { CString::from_raw(result.data as *mut c_char) });
        result.data = ptr::null_mut();
    }
    result.len = 0;
    result.code = CFD_OK;
}

#[no_mangle]
pub unsafe extern "C" fn cfd_quick_tunnel_create(
    options: *const CfdQuickTunnelOptions,
    out: *mut *mut CfdTunnel,
) -> CfdResult {
    guard("cfd_quick_tunnel_create", || {
        if out.is_null() {
            return einval();
        }
        unsafe {
            *out = ptr::null_mut();
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            return fail(
                CFD_ERR,
                "cfd_quick_tunnel_create: must not be called from a Tokio runtime".to_owned(),
            );
        }

        let mut quick = QuickTunnelOptions::default();
        if !options.is_null() {
            let options = unsafe { &*options };
            if !options.service_url.is_null() {
                let service_url = match unsafe { CStr::from_ptr(options.service_url) }.to_str() {
                    Ok(value) => value,
                    Err(_) => return einval(),
                };
                if !service_url.is_empty() {
                    quick.service_url = service_url.to_owned();
                }
            }
            if options.http_timeout_ms != 0 {
                quick.http_timeout = Duration::from_millis(options.http_timeout_ms);
            }
        }

        match RT.block_on(libcfd::create_quick_tunnel(&quick)) {
            Ok(tunnel) => {
                unsafe {
                    *out = Box::into_raw(Box::new(CfdTunnel {
                        inner: Tunnel::quick(tunnel),
                    }));
                }
                ok_empty()
            }
            Err(error) => fail(
                CFD_ERR,
                format!("cfd_quick_tunnel_create: {error}"),
            ),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_named_tunnel_from_file(
    path: *const c_char,
    out: *mut *mut CfdTunnel,
) -> CfdResult {
    guard("cfd_named_tunnel_from_file", || {
        if out.is_null() {
            return einval();
        }
        unsafe {
            *out = ptr::null_mut();
        }
        if path.is_null() {
            return einval();
        }
        let path_bytes = unsafe { CStr::from_ptr(path) }.to_bytes();
        let path = Path::new(OsStr::from_bytes(path_bytes));
        match NamedTunnel::from_credentials_file(path) {
            Ok(tunnel) => {
                unsafe {
                    *out = Box::into_raw(Box::new(CfdTunnel {
                        inner: Tunnel::named(tunnel),
                    }));
                }
                ok_empty()
            }
            Err(error) => fail(
                CFD_ERR,
                format!("cfd_named_tunnel_from_file: {error}"),
            ),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_named_tunnel_from_token(
    token: *const c_char,
    out: *mut *mut CfdTunnel,
) -> CfdResult {
    guard("cfd_named_tunnel_from_token", || {
        if out.is_null() {
            return einval();
        }
        unsafe {
            *out = ptr::null_mut();
        }
        if token.is_null() {
            return einval();
        }
        let token = match unsafe { CStr::from_ptr(token) }.to_str() {
            Ok(value) => value,
            Err(_) => return einval(),
        };
        match NamedTunnel::from_token(token) {
            Ok(tunnel) => {
                unsafe {
                    *out = Box::into_raw(Box::new(CfdTunnel {
                        inner: Tunnel::named(tunnel),
                    }));
                }
                ok_empty()
            }
            Err(error) => fail(
                CFD_ERR,
                format!("cfd_named_tunnel_from_token: {error}"),
            ),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_tunnel_free(tunnel: *mut CfdTunnel) {
    if !tunnel.is_null() {
        drop(unsafe { Box::from_raw(tunnel) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn cfd_tunnel_url(tunnel: *const CfdTunnel) -> CfdResult {
    guard("cfd_tunnel_url", || {
        if tunnel.is_null() {
            return einval();
        }
        match &unsafe { &*tunnel }.inner {
            Tunnel::Quick(quick) => ok_string(&quick.url()),
            Tunnel::Named(_) => ok_empty(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_tunnel_identifier(tunnel: *const CfdTunnel) -> CfdResult {
    guard("cfd_tunnel_identifier", || {
        if tunnel.is_null() {
            return einval();
        }
        ok_string(unsafe { &*tunnel }.inner.tunnel_identifier())
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_tunnel_account_tag(tunnel: *const CfdTunnel) -> CfdResult {
    guard("cfd_tunnel_account_tag", || {
        if tunnel.is_null() {
            return einval();
        }
        ok_string(unsafe { &*tunnel }.inner.account_tag())
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_origin_new(
    http: Option<HttpHandler>,
    userdata: *mut c_void,
    out: *mut *mut CfdOrigin,
) -> CfdResult {
    guard("cfd_origin_new", || {
        if out.is_null() {
            return einval();
        }
        unsafe {
            *out = ptr::null_mut();
        }
        let Some(http) = http else {
            return einval();
        };
        unsafe {
            *out = Box::into_raw(Box::new(CfdOrigin {
                http,
                http_userdata: userdata as usize,
                ws: None,
                tcp: None,
            }));
        }
        ok_empty()
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_origin_set_websocket(
    origin: *mut CfdOrigin,
    ws: Option<WsHandler>,
    userdata: *mut c_void,
) -> CfdResult {
    guard("cfd_origin_set_websocket", || {
        if origin.is_null() {
            return einval();
        }
        unsafe {
            (&mut *origin).ws = ws.map(|handler| (handler, userdata as usize));
        }
        ok_empty()
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_origin_set_tcp(
    origin: *mut CfdOrigin,
    tcp: Option<TcpHandler>,
    userdata: *mut c_void,
) -> CfdResult {
    guard("cfd_origin_set_tcp", || {
        if origin.is_null() {
            return einval();
        }
        unsafe {
            (&mut *origin).tcp = tcp.map(|handler| (handler, userdata as usize));
        }
        ok_empty()
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_origin_free(origin: *mut CfdOrigin) {
    if !origin.is_null() {
        drop(unsafe { Box::from_raw(origin) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn cfd_connector_new(
    options: *const CfdEdgeOptions,
    out: *mut *mut CfdConnector,
) -> CfdResult {
    guard("cfd_connector_new", || {
        if out.is_null() {
            return einval();
        }
        unsafe {
            *out = ptr::null_mut();
        }
        let options = match unsafe { edge_options_from_c(options) } {
            Ok(options) => options,
            Err(()) => return einval(),
        };
        unsafe {
            *out = Box::into_raw(Box::new(CfdConnector {
                inner: EdgeConnector::new(options),
            }));
        }
        ok_empty()
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_connector_free(connector: *mut CfdConnector) {
    if !connector.is_null() {
        drop(unsafe { Box::from_raw(connector) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn cfd_stop_new(out: *mut *mut CfdStop) -> CfdResult {
    guard("cfd_stop_new", || {
        if out.is_null() {
            return einval();
        }
        unsafe {
            *out = ptr::null_mut();
        }
        let (tx, _) = watch::channel(false);
        unsafe {
            *out = Box::into_raw(Box::new(CfdStop { tx }));
        }
        ok_empty()
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_stop_fire(stop: *mut CfdStop) {
    if stop.is_null() {
        return;
    }
    let _ = unsafe { &*stop }.tx.send_replace(true);
}

#[no_mangle]
pub unsafe extern "C" fn cfd_stop_free(stop: *mut CfdStop) {
    if !stop.is_null() {
        drop(unsafe { Box::from_raw(stop) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn cfd_run(
    connector: *mut CfdConnector,
    tunnel: *mut CfdTunnel,
    origin: *mut CfdOrigin,
    stop: *mut CfdStop,
) -> CfdResult {
    guard("cfd_run", || {
        if connector.is_null() || tunnel.is_null() || origin.is_null() || stop.is_null() {
            return einval();
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            return fail(
                CFD_ERR,
                "cfd_run: must not be called from a Tokio runtime".to_owned(),
            );
        }

        let connector = unsafe { &*connector };
        let tunnel = unsafe { &*tunnel }.inner.clone();
        let origin = unsafe { &*origin }.build();
        let receiver = unsafe { &*stop }.tx.subscribe();

        match RT.block_on(connector.inner.run(tunnel, origin, wait_stop(receiver))) {
            Ok(()) => ok_empty(),
            Err(error) => fail(CFD_ERR, format!("cfd_run: {error}")),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_http_respond(
    responder: *mut CfdHttpResponder,
    status: i32,
    headers: *const CfdHeader,
    header_count: usize,
    body: *const u8,
    body_len: usize,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if responder.is_null() {
            return;
        }
        let mut owner = unsafe { Box::from_raw(responder) };
        let Some(inner) = owner.inner.take() else {
            return;
        };

        let outcome = (|| -> Result<Response, String> {
            let status = status_from_c(status)?;
            let headers = unsafe { headers_from_c(headers, header_count) }?;
            let body = if body_len == 0 {
                Vec::new()
            } else {
                if body.is_null() {
                    return Err("response body is null but body_len is non-zero".to_owned());
                }
                unsafe { std::slice::from_raw_parts(body, body_len) }.to_vec()
            };
            Ok(Response::new(status, headers, Body::from_bytes(body)))
        })();

        match outcome {
            Ok(response) => inner.send(response),
            Err(message) => inner.fail(format!("cfd_http_respond: {message}")),
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn cfd_http_fail(
    responder: *mut CfdHttpResponder,
    message: *const c_char,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if responder.is_null() {
            return;
        }
        let mut owner = unsafe { Box::from_raw(responder) };
        if let Some(inner) = owner.inner.take() {
            inner.fail(unsafe { message_from_c(message, "origin failed") });
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn cfd_ws_upgrade(
    responder: *mut CfdWsResponder,
    headers: *const CfdHeader,
    header_count: usize,
    stream: *mut CfdStream,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if responder.is_null() {
            if !stream.is_null() {
                drop(unsafe { Box::from_raw(stream) });
            }
            return;
        }
        let mut owner = unsafe { Box::from_raw(responder) };
        let Some(inner) = owner.inner.take() else {
            if !stream.is_null() {
                drop(unsafe { Box::from_raw(stream) });
            }
            return;
        };

        let stream = unsafe { take_stream(stream) };
        let headers = unsafe { headers_from_c(headers, header_count) };
        match (headers, stream) {
            (Ok(headers), Some(stream)) => inner.upgrade(WebSocketConnection {
                response: Response::new(
                    StatusCode::SWITCHING_PROTOCOLS,
                    headers,
                    Body::empty(),
                ),
                origin: stream,
            }),
            (Err(message), _) => inner.fail(format!("cfd_ws_upgrade: {message}")),
            (Ok(_), None) => {
                inner.fail("cfd_ws_upgrade: stream is null or already consumed".to_owned())
            }
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn cfd_ws_fail(
    responder: *mut CfdWsResponder,
    message: *const c_char,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if responder.is_null() {
            return;
        }
        let mut owner = unsafe { Box::from_raw(responder) };
        if let Some(inner) = owner.inner.take() {
            inner.fail(unsafe { message_from_c(message, "origin failed") });
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn cfd_tcp_stream(
    responder: *mut CfdTcpResponder,
    stream: *mut CfdStream,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if responder.is_null() {
            if !stream.is_null() {
                drop(unsafe { Box::from_raw(stream) });
            }
            return;
        }
        let mut owner = unsafe { Box::from_raw(responder) };
        let Some(inner) = owner.inner.take() else {
            if !stream.is_null() {
                drop(unsafe { Box::from_raw(stream) });
            }
            return;
        };
        match unsafe { take_stream(stream) } {
            Some(stream) => inner.stream(stream),
            None => inner.fail("cfd_tcp_stream: stream is null or already consumed".to_owned()),
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn cfd_tcp_fail(
    responder: *mut CfdTcpResponder,
    message: *const c_char,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if responder.is_null() {
            return;
        }
        let mut owner = unsafe { Box::from_raw(responder) };
        if let Some(inner) = owner.inner.take() {
            inner.fail(unsafe { message_from_c(message, "origin failed") });
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn cfd_stream_from_tcp_fd(
    fd: i32,
    out: *mut *mut CfdStream,
) -> CfdResult {
    guard("cfd_stream_from_tcp_fd", || {
        if out.is_null() {
            return einval();
        }
        unsafe {
            *out = ptr::null_mut();
        }
        if fd < 0 {
            return einval();
        }
        if tokio::runtime::Handle::try_current().is_err() {
            return fail(
                CFD_ERR,
                "cfd_stream_from_tcp_fd: must be called inside a libcfd callback".to_owned(),
            );
        }

        let std_stream = unsafe { std::net::TcpStream::from_raw_fd(fd) };
        if let Err(error) = std_stream.set_nonblocking(true) {
            return fail(
                CFD_ERR,
                format!("cfd_stream_from_tcp_fd: set_nonblocking failed: {error}"),
            );
        }
        let tokio_stream = match tokio::net::TcpStream::from_std(std_stream) {
            Ok(stream) => stream,
            Err(error) => {
                return fail(
                    CFD_ERR,
                    format!("cfd_stream_from_tcp_fd: from_std failed: {error}"),
                )
            }
        };
        let stream = Stream::from_io(tokio_stream.compat());
        unsafe {
            *out = Box::into_raw(Box::new(CfdStream {
                inner: Some(stream),
            }));
        }
        ok_empty()
    })
}

#[no_mangle]
pub unsafe extern "C" fn cfd_stream_free(stream: *mut CfdStream) {
    if !stream.is_null() {
        drop(unsafe { Box::from_raw(stream) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn cfd_websocket_accept(challenge_key: *const c_char) -> CfdResult {
    guard("cfd_websocket_accept", || {
        if challenge_key.is_null() {
            return einval();
        }
        let challenge_key = match unsafe { CStr::from_ptr(challenge_key) }.to_str() {
            Ok(value) => value,
            Err(_) => return einval(),
        };
        ok_string(&websocket_accept(challenge_key))
    })
}
