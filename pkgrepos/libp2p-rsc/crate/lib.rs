//! Rust-C API over the libp2p crate (0.57.1). Full contract: detail.md
//!
//! Model: every swarm runs a background task; commands go in through the
//! API (blocking variants await a oneshot reply, `_async` variants return a
//! command_id), and all results are additionally delivered as JSON events
//! via l2p_next_event().

use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use futures::StreamExt;
use libp2p::core::transport::ListenerId;
use libp2p::core::ConnectedPoint;
use libp2p::kad::store::RecordStore;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::behaviour::toggle::Toggle;
use libp2p::swarm::dial_opts::DialOpts;
use libp2p::swarm::{NetworkBehaviour, SwarmEvent};
use libp2p::{
    autonat, dcutr, gossipsub, identify, kad, mdns, noise, ping, relay, request_response, tcp,
    upnp, yamux, Multiaddr, PeerId, StreamProtocol, Swarm, SwarmBuilder,
};
use libp2p_stream as stream;
use serde::Deserialize;
use serde_json::json;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

pub const LP2P_OK: i64 = 0;
pub const LP2P_ERR: i64 = -1;
pub const LP2P_EINVAL: i64 = -2;
pub const LP2P_EPANIC: i64 = -3;
pub const LP2P_ETIMEOUT: i64 = -4;
pub const LP2P_ENOTSUP: i64 = -5;
pub const LP2P_ENOTCONN: i64 = -6;
pub const LP2P_TIMEOUT_FOREVER: i64 = -1;

/// Inbound stream callback. Runs on a dedicated dispatch thread (never the
/// swarm task); return quickly and do I/O via l2p_stream_*().
pub type L2pStreamCb = extern "C" fn(*mut c_void, *const c_char, *const c_char, i64);

/// GossipSub message validator. Runs on the swarm task thread: it must return
/// quickly and must not call back into this library.
/// Return 1 = accept, 0 = reject, anything else = ignore.
pub type L2pValidatorCb = extern "C" fn(*mut c_void, *const c_char, *const c_char, *const u8, usize) -> i32;

struct ValidatorEntry {
    cb: L2pValidatorCb,
    userdata: usize,
}

/// Connection gater callback. Runs on the swarm task thread: return quickly
/// and do not call back into this library. Return 0 to deny, anything else to
/// accept.
pub type L2pGateCb = extern "C" fn(*mut c_void, *const c_char) -> i32;

struct GateEntry {
    cb: L2pGateCb,
    userdata: usize,
}

struct GateBehaviour {
    gate: Arc<Mutex<Option<GateEntry>>>,
}

impl NetworkBehaviour for GateBehaviour {
    type ConnectionHandler = libp2p::swarm::dummy::ConnectionHandler;
    type ToSwarm = std::convert::Infallible;

    fn handle_pending_inbound_connection(
        &mut self,
        _connection_id: libp2p::swarm::ConnectionId,
        _local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<(), libp2p::swarm::ConnectionDenied> {
        let verdict = {
            let g = self.gate.lock().expect("l2p: gate lock");
            match g.as_ref() {
                Some(entry) => {
                    let addr = cstring_lossy(&remote_addr.to_string());
                    Some(catch_unwind(AssertUnwindSafe(|| {
                        (entry.cb)(entry.userdata as *mut c_void, addr.as_ptr())
                    })).unwrap_or(-1))
                }
                None => None,
            }
        };
        match verdict {
            Some(0) => Err(libp2p::swarm::ConnectionDenied::new(format!(
                "denied by connection gater: {}", remote_addr
            ))),
            _ => Ok(()),
        }
    }

    fn handle_established_inbound_connection(
        &mut self,
        _connection_id: libp2p::swarm::ConnectionId,
        _peer: PeerId,
        _local_addr: &Multiaddr,
        _remote_addr: &Multiaddr,
    ) -> Result<libp2p::swarm::THandler<Self>, libp2p::swarm::ConnectionDenied> {
        Ok(libp2p::swarm::dummy::ConnectionHandler)
    }

    fn handle_pending_outbound_connection(
        &mut self,
        _connection_id: libp2p::swarm::ConnectionId,
        _maybe_peer: Option<PeerId>,
        _addresses: &[Multiaddr],
        _effective_role: libp2p::core::Endpoint,
    ) -> Result<Vec<Multiaddr>, libp2p::swarm::ConnectionDenied> {
        Ok(Vec::new())
    }

    fn handle_established_outbound_connection(
        &mut self,
        _connection_id: libp2p::swarm::ConnectionId,
        _peer: PeerId,
        _addr: &Multiaddr,
        _role_override: libp2p::core::Endpoint,
        _port_use: libp2p::core::transport::PortUse,
    ) -> Result<libp2p::swarm::THandler<Self>, libp2p::swarm::ConnectionDenied> {
        Ok(libp2p::swarm::dummy::ConnectionHandler)
    }

    fn on_swarm_event(&mut self, _event: libp2p::swarm::FromSwarm) {}

    fn on_connection_handler_event(
        &mut self,
        _peer_id: PeerId,
        _connection_id: libp2p::swarm::ConnectionId,
        _event: libp2p::swarm::THandlerOutEvent<Self>,
    ) {}

    fn poll(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<libp2p::swarm::ToSwarm<Self::ToSwarm, libp2p::swarm::THandlerInEvent<Self>>> {
        std::task::Poll::Pending
    }
}

const EVENT_QUEUE_CAP: usize = 1024;

fn make_runtime(cfg: &Config) -> Result<tokio::runtime::Runtime, String> {
    let mut b = tokio::runtime::Builder::new_multi_thread();
    if let Some(n) = cfg.runtime_worker_threads {
        b.worker_threads(n);
    }
    if let Some(n) = cfg.runtime_max_blocking_threads {
        b.max_blocking_threads(n);
    }
    if let Some(name) = &cfg.runtime_thread_name {
        b.thread_name(name);
    }
    if let Some(secs) = cfg.runtime_thread_keep_alive_secs {
        b.thread_keep_alive(Duration::from_secs(secs));
    }
    b.enable_all()
        .build()
        .map_err(|e| format!("tokio runtime: {}", e))
}

thread_local! {
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

/// Must stay layout-compatible with `struct l2p_result` in libp2p-rsc.h.
#[repr(C)]
pub struct L2pResult {
    pub code: i64,
    pub errmsg: *mut c_char,
    pub data: *mut c_void,
    pub len: usize,
}

// ---------------------------------------------------------------------------
// result construction helpers
// ---------------------------------------------------------------------------

fn cstring_lossy(msg: &str) -> CString {
    CString::new(msg.replace('\0', "?"))
        .unwrap_or_else(|_| CString::new("l2p: error").expect("static string"))
}

fn set_last_error(msg: Option<&str>) {
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() = msg.map(cstring_lossy);
    });
}

fn ok_null() -> L2pResult {
    set_last_error(None);
    L2pResult { code: LP2P_OK, errmsg: ptr::null_mut(), data: ptr::null_mut(), len: 0 }
}

fn ok_str(s: &str) -> L2pResult {
    set_last_error(None);
    let cs = cstring_lossy(s);
    let len = cs.as_bytes_with_nul().len();
    let data = cs.into_raw() as *mut c_void;
    L2pResult { code: LP2P_OK, errmsg: ptr::null_mut(), data, len }
}

fn ok_bytes(bytes: Vec<u8>) -> L2pResult {
    set_last_error(None);
    if bytes.is_empty() {
        return ok_null();
    }
    let len = bytes.len();
    let data = Box::into_raw(bytes.into_boxed_slice()) as *mut u8 as *mut c_void;
    L2pResult { code: LP2P_OK, errmsg: ptr::null_mut(), data, len }
}

fn fail(code: i64, msg: String) -> L2pResult {
    set_last_error(Some(&msg));
    L2pResult { code, errmsg: cstring_lossy(&msg).into_raw(), data: ptr::null_mut(), len: 0 }
}

/// Invalid argument: no message, stale thread-local error is cleared.
fn einval() -> L2pResult {
    set_last_error(None);
    L2pResult { code: LP2P_EINVAL, errmsg: ptr::null_mut(), data: ptr::null_mut(), len: 0 }
}

fn guard<F: FnOnce() -> L2pResult>(fname: &'static str, f: F) -> L2pResult {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(_) => fail(LP2P_EPANIC, format!("{}: panic (bug, please report)", fname)),
    }
}

unsafe fn arg_str(p: *const c_char) -> Result<String, L2pResult> {
    if p.is_null() {
        return Err(einval());
    }
    Ok(CStr::from_ptr(p).to_string_lossy().into_owned())
}

unsafe fn swarm_ref<'a>(s: *mut L2pSwarm) -> Result<&'a L2pSwarm, L2pResult> {
    match s.as_mut() {
        Some(swarm) => Ok(swarm),
        None => Err(einval()),
    }
}

// ---------------------------------------------------------------------------
// payload exchange between FFI calls and the swarm task
// ---------------------------------------------------------------------------

enum Outcome {
    Null,
    Str(String),
    Bytes(Vec<u8>),
}

type Reply = Option<oneshot::Sender<Result<Outcome, String>>>;

struct Pending {
    id: u64,
    reply: Reply,
}

enum Command {
    Listen { addr: String, pending: Pending },
    StopListen { addr: String, pending: Pending },
    Dial { addr: String, pending: Pending },
    Disconnect { peer: PeerId, pending: Pending },
    Ping { peer: PeerId, pending: Pending },
    Identify { peer: PeerId, pending: Pending },
    PeerInfo { peer: PeerId, pending: Pending },
    GossipsubSubscribe { topic: String, pending: Pending },
    GossipsubUnsubscribe { topic: String, pending: Pending },
    GossipsubPublish { topic: String, data: Vec<u8>, pending: Pending },
    GossipsubReportValidation { message_id: Vec<u8>, propagation_source: PeerId, acceptance: String, pending: Pending },
    Request { peer: PeerId, data: Vec<u8>, pending: Pending },
    Respond { channel: u64, data: Option<Vec<u8>>, pending: Pending },
    KadAddAddress { peer: PeerId, addr: String, pending: Pending },
    KadBootstrap { pending: Pending },
    KadGetRecord { key: Vec<u8>, pending: Pending },
    KadPutRecord { key: Vec<u8>, value: Vec<u8>, pending: Pending },
    KadClosest { peer: PeerId, pending: Pending },
    KadGetProviders { key: Vec<u8>, pending: Pending },
    KadRemoveAddress { peer: PeerId, addr: String, pending: Pending },
    IdentifyPush { peer: PeerId, pending: Pending },
    IsConnected { peer: PeerId, pending: Pending },
    AddPeerAddress { peer: PeerId, addr: String, pending: Pending },
    DialPeer { peer: PeerId, pending: Pending },
    GossipsubMeshPeers { topic: String, pending: Pending },
    GossipsubPeerProtocols { pending: Pending },
    GossipsubBlacklist { peer: PeerId, pending: Pending },
    GossipsubAddExplicit { peer: PeerId, pending: Pending },
    GossipsubRemoveExplicit { peer: PeerId, pending: Pending },
    PeerstorePeer { peer: PeerId, pending: Pending },
    KadProvide { key: Vec<u8>, pending: Pending },
    KadUnprovide { key: Vec<u8>, pending: Pending },
    KadSetMode { mode: String, pending: Pending },
    RelayReserve { relay_peer: PeerId, pending: Pending },
    RelayCancel { relay_peer: PeerId, pending: Pending },
    Query { kind: QueryKind, pending: Pending },
    Shutdown(oneshot::Sender<()>),
}

enum QueryKind {
    ConnectedPeers,
    ListenAddrs,
    ExternalAddrs,
    GossipsubTopics,
    RoutingPeers,
    NetworkInfo,
    NatStatus,
    KadStoreRecords,
}

// ---------------------------------------------------------------------------
// custom stream protocols: dispatch-thread callbacks + handle I/O
// ---------------------------------------------------------------------------

enum ServiceCmd {
    Accept { protocol: String, reply: oneshot::Sender<Result<stream::IncomingStreams, String>> },
    Open { peer: PeerId, protocol: String, reply: oneshot::Sender<Result<mpsc::Sender<StreamOp>, String>> },
}

enum StreamOp {
    Read { max: usize, reply: oneshot::Sender<Result<Outcome, String>> },
    Write { data: Vec<u8>, reply: oneshot::Sender<Result<Outcome, String>> },
    Close { reply: oneshot::Sender<Result<Outcome, String>> },
    Reset { reply: oneshot::Sender<Result<Outcome, String>> },
}

struct HandlerEntry {
    protocol: String,
    cb: Option<L2pStreamCb>,
    userdata: usize,
}

struct CallbackJob {
    cb: L2pStreamCb,
    userdata: usize,
    peer: CString,
    protocol: CString,
    stream_id: i64,
}

struct StreamBroker {
    service_tx: mpsc::UnboundedSender<ServiceCmd>,
    handlers: Mutex<HashMap<i64, HandlerEntry>>,
    streams: Mutex<HashMap<i64, mpsc::Sender<StreamOp>>>,
    cb_tx: Mutex<std::sync::mpsc::Sender<CallbackJob>>,
    ev_tx: Mutex<Option<std::sync::mpsc::SyncSender<String>>>,
    next_stream: AtomicU64,
    next_handler: AtomicU64,
    rt: Arc<tokio::runtime::Runtime>,
}

impl StreamBroker {
    fn new(control: stream::Control, rt: Arc<tokio::runtime::Runtime>) -> Arc<Self> {
        let (service_tx, service_rx) = mpsc::unbounded_channel::<ServiceCmd>();
        rt.spawn(stream_service(control, service_rx));
        let (cb_tx, cb_rx) = std::sync::mpsc::channel::<CallbackJob>();
        std::thread::Builder::new()
            .name("l2p-stream-cb".into())
            .spawn(move || {
                while let Ok(job) = cb_rx.recv() {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        (job.cb)(job.userdata as *mut c_void, job.peer.as_ptr(),
                                 job.protocol.as_ptr(), job.stream_id)
                    }));
                }
            })
            .expect("l2p: spawn stream callback thread");
        Arc::new(Self {
            service_tx,
            handlers: Mutex::new(HashMap::new()),
            streams: Mutex::new(HashMap::new()),
            cb_tx: Mutex::new(cb_tx),
            ev_tx: Mutex::new(None),
            next_stream: AtomicU64::new(1),
            next_handler: AtomicU64::new(1),
            rt,
        })
    }

    fn set_event_sender(&self, tx: std::sync::mpsc::SyncSender<String>) {
        *self.ev_tx.lock().expect("l2p: broker lock") = Some(tx);
    }

    fn push_event(&self, value: Value) {
        if let Some(tx) = self.ev_tx.lock().expect("l2p: broker lock").as_ref() {
            let _ = tx.try_send(value.to_string());
        }
    }

    fn accept(&self, protocol: String) -> Result<stream::IncomingStreams, String> {
        let (tx, rx) = oneshot::channel();
        self.service_tx.send(ServiceCmd::Accept { protocol, reply: tx })
            .map_err(|_| "stream service terminated".to_string())?;
        self.rt.handle().block_on(rx).map_err(|_| "stream service terminated".to_string())?
    }
}

async fn stream_service(mut control: stream::Control, mut rx: mpsc::UnboundedReceiver<ServiceCmd>) {
    while let Some(cmd) = rx.recv().await {
        match cmd {
            ServiceCmd::Accept { protocol, reply } => {
                let sp = match StreamProtocol::try_from_owned(protocol.clone()) {
                    Ok(v) => v,
                    Err(e) => { let _ = reply.send(Err(e.to_string())); return; }
                };
                let _ = reply.send(control.accept(sp).map_err(|e| e.to_string()));
            }
            ServiceCmd::Open { peer, protocol, reply } => {
                let sp = match StreamProtocol::try_from_owned(protocol.clone()) {
                    Ok(v) => v,
                    Err(e) => { let _ = reply.send(Err(e.to_string())); return; }
                };
                match control.open_stream(peer, sp).await {
                    Ok(s) => {
                        let (op_tx, op_rx) = mpsc::channel::<StreamOp>(8);
                        tokio::spawn(stream_task(s, op_rx));
                        let _ = reply.send(Ok(op_tx));
                    }
                    Err(e) => { let _ = reply.send(Err(e.to_string())); }
                }
            }
        }
    }
}

async fn stream_task<S>(mut s: S, mut rx: mpsc::Receiver<StreamOp>)
where
    S: futures::io::AsyncRead + futures::io::AsyncWrite + Unpin,
{
    use futures::io::{AsyncReadExt, AsyncWriteExt};
    while let Some(op) = rx.recv().await {
        match op {
            StreamOp::Read { max, reply } => {
                let mut buf = vec![0u8; max];
                let res = s.read(&mut buf).await
                    .map(|n| { buf.truncate(n); Outcome::Bytes(buf) })
                    .map_err(|e| e.to_string());
                let _ = reply.send(res);
            }
            StreamOp::Write { data, reply } => {
                let _ = reply.send(s.write_all(&data).await.map(|_| Outcome::Null).map_err(|e| e.to_string()));
            }
            StreamOp::Close { reply } => {
                let _ = reply.send(s.close().await.map(|_| Outcome::Null).map_err(|e| e.to_string()));
                break;
            }
            StreamOp::Reset { reply } => {
                let _ = reply.send(Ok(Outcome::Null));
                break; // dropping the stream resets it
            }
        }
    }
}

async fn stream_acceptor(broker: Arc<StreamBroker>, handler_id: i64, mut incoming: stream::IncomingStreams) {
    while let Some((peer, s)) = incoming.next().await {
        let (protocol, cb, userdata) = {
            let handlers = broker.handlers.lock().expect("l2p: broker lock");
            match handlers.get(&handler_id) {
                Some(h) => (h.protocol.clone(), h.cb, h.userdata),
                None => continue, // handler unregistered: drop the stream
            }
        };
        let stream_id = broker.next_stream.fetch_add(1, Ordering::Relaxed) as i64;
        let (op_tx, op_rx) = mpsc::channel::<StreamOp>(8);
        broker.streams.lock().expect("l2p: broker lock").insert(stream_id, op_tx);
        broker.rt.spawn(stream_task(s, op_rx));
        broker.push_event(json!({
            "type": "stream_inbound", "peer_id": peer.to_string(),
            "protocol": protocol, "stream_id": stream_id,
        }));
        if let Some(cb) = cb {
            let _ = broker.cb_tx.lock().expect("l2p: broker lock").send(CallbackJob {
                cb,
                userdata,
                peer: cstring_lossy(&peer.to_string()),
                protocol: cstring_lossy(&protocol),
                stream_id,
            });
        }
    }
}

pub struct L2pSwarm {
    cmd_tx: mpsc::UnboundedSender<Command>,
    ev_rx: Mutex<std::sync::mpsc::Receiver<String>>,
    next_id: AtomicU64,
    local_peer_id: String,
    broker: Arc<StreamBroker>,
    validator: Arc<Mutex<Option<ValidatorEntry>>>,
    rt: Arc<tokio::runtime::Runtime>,
    gate: Arc<Mutex<Option<GateEntry>>>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

fn addr_with_peer(addr: &Multiaddr) -> Option<PeerId> {
    addr.iter().find_map(|p| {
        if let Protocol::P2p(id) = p {
            Some(id)
        } else {
            None
        }
    })
}

// ---------------------------------------------------------------------------
// config
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(default)]
struct Config {
    listen: Option<Vec<String>>,
    enable_mdns: Option<bool>,
    enable_kad: Option<bool>,
    kad_mode: Option<String>,
    enable_identify: Option<bool>,
    enable_ping: Option<bool>,
    enable_gossipsub: Option<bool>,
    enable_request_response: Option<bool>,
    request_response_protocol: Option<String>,
    request_response_protocols: Option<Vec<String>>,
    rr_request_timeout_secs: Option<u64>,
    rr_max_concurrent_streams: Option<usize>,
    tcp_ttl: Option<u32>,
    tcp_nodelay: Option<bool>,
    yamux_max_num_streams: Option<usize>,
    mdns_ttl_secs: Option<u64>,
    mdns_query_interval_secs: Option<u64>,
    mdns_enable_ipv6: Option<bool>,
    autonat_timeout_secs: Option<u64>,
    autonat_boot_delay_secs: Option<u64>,
    autonat_refresh_interval_secs: Option<u64>,
    autonat_retry_interval_secs: Option<u64>,
    autonat_use_connected: Option<bool>,
    autonat_confidence_max: Option<usize>,
    enable_relay_client: Option<bool>,
    enable_relay_server: Option<bool>,
    enable_dcutr: Option<bool>,
    enable_autonat: Option<bool>,
    enable_upnp: Option<bool>,
    agent_version: Option<String>,
    idle_connection_timeout_secs: Option<u64>,
    ping_interval_secs: Option<u64>,
    gossipsub_heartbeat_ms: Option<u64>,
    gossipsub_mesh_n: Option<usize>,
    gossipsub_mesh_n_low: Option<usize>,
    gossipsub_mesh_n_high: Option<usize>,
    gossipsub_max_transmit_size: Option<usize>,
    gossipsub_validation_mode: Option<String>,
    gossipsub_validate_messages: Option<bool>,
    gossipsub_flood_publish: Option<bool>,
    identify_interval_secs: Option<u64>,
    identify_cache_size: Option<usize>,
    identify_hide_listen_addrs: Option<bool>,
    identify_push_listen_addr_updates: Option<bool>,
    kad_bootstrap_peers: Option<Vec<String>>,
    kad_query_timeout_secs: Option<u64>,
    kad_parallelism: Option<usize>,
    dial_concurrency_factor: Option<u8>,
    max_negotiating_inbound_streams: Option<usize>,
    security: Option<String>,
    external_addresses: Option<Vec<String>>,
    max_established_connections: Option<u32>,
    max_pending_incoming_per_source: Option<u32>,
    max_pending_outgoing: Option<u32>,
    max_established_per_peer: Option<u32>,
    max_established_incoming: Option<u32>,
    max_established_outgoing: Option<u32>,
    max_memory_bytes: Option<usize>,
    relay_max_reservations: Option<usize>,
    relay_max_reservations_per_peer: Option<usize>,
    relay_reservation_duration_secs: Option<u64>,
    relay_max_circuits: Option<usize>,
    relay_max_circuits_per_peer: Option<usize>,
    relay_max_circuit_duration_secs: Option<u64>,
    relay_max_circuit_bytes: Option<u64>,
    runtime_worker_threads: Option<usize>,
    runtime_max_blocking_threads: Option<usize>,
    runtime_thread_name: Option<String>,
    runtime_thread_keep_alive_secs: Option<u64>,
}

fn opt_bool(v: Option<bool>, default: bool) -> bool {
    v.unwrap_or(default)
}

// ---------------------------------------------------------------------------
// behaviour & swarm construction
// ---------------------------------------------------------------------------

#[derive(NetworkBehaviour)]
#[behaviour(prelude = "libp2p::swarm::derive_prelude")]
struct Behaviour {
    identify: Toggle<identify::Behaviour>,
    ping: Toggle<ping::Behaviour>,
    gossipsub: Toggle<gossipsub::Behaviour>,
    kad: Toggle<kad::Behaviour<kad::store::MemoryStore>>,
    request_response: Toggle<request_response::Behaviour<request_response::cbor::codec::Codec<Vec<u8>, Vec<u8>>>>,
    mdns: Toggle<mdns::tokio::Behaviour>,
    relay_client: Toggle<relay::client::Behaviour>,
    relay_server: Toggle<relay::Behaviour>,
    dcutr: Toggle<dcutr::Behaviour>,
    autonat: Toggle<autonat::v1::Behaviour>,
    upnp: Toggle<upnp::tokio::Behaviour>,
    limits: libp2p::connection_limits::Behaviour,
    mem_limits: Toggle<libp2p::memory_connection_limits::Behaviour>,
    stream: stream::Behaviour,
    gate: GateBehaviour,
}

fn parse_addr(s: &str) -> Result<Multiaddr, String> {
    s.parse::<Multiaddr>()
        .map_err(|e| format!("invalid multiaddr '{}': {}", s, e))
}

fn parse_peer(s: &str) -> Result<PeerId, String> {
    s.parse::<PeerId>()
        .map_err(|e| format!("invalid peer id '{}': {}", s, e))
}

fn yamux_config(max_streams: Option<usize>) -> yamux::Config {
    let mut c = yamux::Config::default();
    if let Some(n) = max_streams { c.set_max_num_streams(n); }
    c
}

fn parse_key(hex_str: &str) -> Result<libp2p::identity::Keypair, String> {
    let bytes = hex::decode(hex_str).map_err(|e| format!("invalid key hex: {}", e))?;
    libp2p::identity::Keypair::from_protobuf_encoding(&bytes)
        .map_err(|e| format!("invalid key bytes: {}", e))
}

async fn build_swarm(
    keypair: libp2p::identity::Keypair,
    cfg: &Config,
) -> Result<Swarm<Behaviour>, String> {
    let local_peer_id = keypair.public().to_peer_id();

    let mut ping_cfg = ping::Config::new();
    if let Some(secs) = cfg.ping_interval_secs {
        ping_cfg = ping_cfg.with_interval(Duration::from_secs(secs));
    }

    let mut identify_cfg = identify::Config::new("l2p/1.0".to_string(), keypair.public());
    if let Some(agent) = &cfg.agent_version {
        identify_cfg = identify_cfg.with_agent_version(agent.clone());
    }
    if let Some(secs) = cfg.identify_interval_secs {
        identify_cfg = identify_cfg.with_interval(Duration::from_secs(secs));
    }
    if let Some(n) = cfg.identify_cache_size {
        identify_cfg = identify_cfg.with_cache_size(n);
    }
    if let Some(v) = cfg.identify_hide_listen_addrs {
        identify_cfg = identify_cfg.with_hide_listen_addrs(v);
    }
    if let Some(v) = cfg.identify_push_listen_addr_updates {
        identify_cfg = identify_cfg.with_push_listen_addr_updates(v);
    }

    let gossipsub_cfg = {
        let mut b = gossipsub::ConfigBuilder::default();
        if let Some(ms) = cfg.gossipsub_heartbeat_ms {
            b.heartbeat_interval(Duration::from_millis(ms));
        }
        if let Some(v) = cfg.gossipsub_mesh_n { b.mesh_n(v); }
        if let Some(v) = cfg.gossipsub_mesh_n_low { b.mesh_n_low(v); }
        if let Some(v) = cfg.gossipsub_mesh_n_high { b.mesh_n_high(v); }
        if let Some(v) = cfg.gossipsub_max_transmit_size { b.max_transmit_size(v); }
        if let Some(v) = cfg.gossipsub_flood_publish { b.flood_publish(v); }
        if opt_bool(cfg.gossipsub_validate_messages, false) { b.validate_messages(); }
        match cfg.gossipsub_validation_mode.as_deref() {
            Some("strict") => { b.validation_mode(gossipsub::ValidationMode::Strict); }
            Some("permissive") => { b.validation_mode(gossipsub::ValidationMode::Permissive); }
            Some("anonymous") => { b.validation_mode(gossipsub::ValidationMode::Anonymous); }
            Some("none") => { b.validation_mode(gossipsub::ValidationMode::None); }
            Some(other) if !other.is_empty() => return Err(format!("gossipsub validation mode: {}", other)),
            _ => {}
        }
        b.build().map_err(|e| format!("gossipsub config: {}", e))?
    };

    let gossipsub = if opt_bool(cfg.enable_gossipsub, true) {
        Some(
            gossipsub::Behaviour::new(
                gossipsub::MessageAuthenticity::Signed(keypair.clone()),
                gossipsub_cfg,
            )
            .map_err(|e| format!("gossipsub init: {}", e))?,
        )
    } else {
        None
    };

    let rr_codec = request_response::cbor::codec::Codec::<Vec<u8>, Vec<u8>>::default();
    let request_response = if opt_bool(cfg.enable_request_response, false) {
        let mut protos: Vec<String> = cfg.request_response_protocols.clone().unwrap_or_default();
        if let Some(p) = &cfg.request_response_protocol { protos.push(p.clone()); }
        if protos.is_empty() { protos.push("/l2p/req/1".to_string()); }
        let mut entries = Vec::new();
        for p in protos {
            let proto = StreamProtocol::try_from_owned(p)
                .map_err(|e| format!("invalid request-response protocol: {}", e))?;
            entries.push((proto, request_response::ProtocolSupport::Full));
        }
        let mut rr_cfg = request_response::Config::default();
        if let Some(secs) = cfg.rr_request_timeout_secs { rr_cfg = rr_cfg.with_request_timeout(Duration::from_secs(secs)); }
        if let Some(n) = cfg.rr_max_concurrent_streams { rr_cfg = rr_cfg.with_max_concurrent_streams(n); }
        Some(request_response::Behaviour::with_codec(
            rr_codec,
            entries,
            rr_cfg,
        ))
    } else {
        None
    };

    let mdns_b = if opt_bool(cfg.enable_mdns, false) {
        let mut mc = mdns::Config::default();
        if let Some(v) = cfg.mdns_ttl_secs { mc.ttl = Duration::from_secs(v); }
        if let Some(v) = cfg.mdns_query_interval_secs { mc.query_interval = Duration::from_secs(v); }
        if let Some(v) = cfg.mdns_enable_ipv6 { mc.enable_ipv6 = v; }
        Some(
            mdns::tokio::Behaviour::new(mc, local_peer_id)
                .map_err(|e| format!("mdns init: {}", e))?,
        )
    } else {
        None
    };

    let behaviour = Behaviour {
        identify: Toggle::from(
            opt_bool(cfg.enable_identify, true).then(|| identify::Behaviour::new(identify_cfg)),
        ),
        ping: Toggle::from(
            opt_bool(cfg.enable_ping, true).then(|| ping::Behaviour::new(ping_cfg)),
        ),
        gossipsub: Toggle::from(gossipsub),
        kad: Toggle::from(opt_bool(cfg.enable_kad, true).then(|| {
            let mut k = kad::Behaviour::<kad::store::MemoryStore>::with_config(
                local_peer_id,
                kad::store::MemoryStore::new(local_peer_id),
                {
                    let mut kad_cfg = kad::Config::default();
                    if let Some(secs) = cfg.kad_query_timeout_secs {
                        kad_cfg.set_query_timeout(Duration::from_secs(secs));
                    }
                    if let Some(p) = cfg.kad_parallelism.and_then(std::num::NonZeroUsize::new) {
                        kad_cfg.set_parallelism(p);
                    }
                    kad_cfg
                },
            );
            k.set_mode(match cfg.kad_mode.as_deref() {
                Some("server") => Some(kad::Mode::Server),
                _ => Some(kad::Mode::Client),
            });
            k
        })),
        request_response: Toggle::from(request_response),
        mdns: Toggle::from(mdns_b),
        relay_client: Toggle::from(None),
        relay_server: Toggle::from(
            opt_bool(cfg.enable_relay_server, false)
                .then(|| relay::Behaviour::new(local_peer_id, {
                    let mut rc = relay::Config::default();
                    if let Some(v) = cfg.relay_max_reservations { rc.max_reservations = v; }
                    if let Some(v) = cfg.relay_max_reservations_per_peer { rc.max_reservations_per_peer = v; }
                    if let Some(v) = cfg.relay_reservation_duration_secs { rc.reservation_duration = Duration::from_secs(v); }
                    if let Some(v) = cfg.relay_max_circuits { rc.max_circuits = v; }
                    if let Some(v) = cfg.relay_max_circuits_per_peer { rc.max_circuits_per_peer = v; }
                    if let Some(v) = cfg.relay_max_circuit_duration_secs { rc.max_circuit_duration = Duration::from_secs(v); }
                    if let Some(v) = cfg.relay_max_circuit_bytes { rc.max_circuit_bytes = v; }
                    rc
                })),
        ),
        dcutr: Toggle::from(
            opt_bool(cfg.enable_dcutr, true).then(|| dcutr::Behaviour::new(local_peer_id)),
        ),
        autonat: Toggle::from(opt_bool(cfg.enable_autonat, true).then(|| {
            let mut ac = autonat::v1::Config::default();
            if let Some(v) = cfg.autonat_timeout_secs { ac.timeout = Duration::from_secs(v); }
            if let Some(v) = cfg.autonat_boot_delay_secs { ac.boot_delay = Duration::from_secs(v); }
            if let Some(v) = cfg.autonat_refresh_interval_secs { ac.refresh_interval = Duration::from_secs(v); }
            if let Some(v) = cfg.autonat_retry_interval_secs { ac.retry_interval = Duration::from_secs(v); }
            if let Some(v) = cfg.autonat_use_connected { ac.use_connected = v; }
            if let Some(v) = cfg.autonat_confidence_max { ac.confidence_max = v; }
            autonat::v1::Behaviour::new(local_peer_id, ac)
        })),
        upnp: Toggle::from(opt_bool(cfg.enable_upnp, true).then(upnp::tokio::Behaviour::default)),
        limits: libp2p::connection_limits::Behaviour::new({
            let mut l = libp2p::connection_limits::ConnectionLimits::default();
            if let Some(v) = cfg.max_established_connections { l = l.with_max_established(Some(v)); }
            if let Some(v) = cfg.max_pending_incoming_per_source { l = l.with_max_pending_incoming(Some(v)); }
            if let Some(v) = cfg.max_pending_outgoing { l = l.with_max_pending_outgoing(Some(v)); }
            if let Some(v) = cfg.max_established_per_peer { l = l.with_max_established_per_peer(Some(v)); }
            if let Some(v) = cfg.max_established_incoming { l = l.with_max_established_incoming(Some(v)); }
            if let Some(v) = cfg.max_established_outgoing { l = l.with_max_established_outgoing(Some(v)); }
            l
        }),
        mem_limits: Toggle::from(cfg.max_memory_bytes.map(libp2p::memory_connection_limits::Behaviour::with_max_bytes)),
        stream: stream::Behaviour::new(),
        gate: GateBehaviour { gate: Arc::new(Mutex::new(None)) },
    };

    let idle_secs = cfg.idle_connection_timeout_secs.unwrap_or(0);
    let idle = if idle_secs == 0 {
        Duration::from_secs(u64::MAX)
    } else {
        Duration::from_secs(idle_secs)
    };

    let mut swarm = if cfg.security.as_deref() == Some("tls") {
        let b = SwarmBuilder::with_existing_identity(keypair)
            .with_tokio()
            .with_tcp(
                {
                    let mut c = tcp::Config::default();
                    if let Some(v) = cfg.tcp_ttl { c = c.ttl(v); }
                    if let Some(v) = cfg.tcp_nodelay { c = c.nodelay(v); }
                    c
                },
                libp2p::tls::Config::new,
                || yamux_config(cfg.yamux_max_num_streams),
            )
            .map_err(|e| format!("tcp transport: {}", e))?
            .with_quic()
            .with_dns()
            .map_err(|e| format!("dns: {}", e))?;
        let b = b.with_websocket(libp2p::tls::Config::new, || yamux_config(cfg.yamux_max_num_streams))
            .await
            .map_err(|e| format!("websocket: {}", e))?;
        if opt_bool(cfg.enable_relay_client, false) {
            b.with_relay_client(libp2p::tls::Config::new, || yamux_config(cfg.yamux_max_num_streams))
                .map_err(|e| format!("relay client transport: {}", e))?
                .with_behaviour(|_, relay| Behaviour {
                    relay_client: Toggle::from(Some(relay)),
                    ..behaviour
                })
                .map_err(|e| format!("behaviour: {}", e))?
                .with_swarm_config(|mut c| {
                    c = c.with_idle_connection_timeout(idle);
                    if let Some(f) = cfg.dial_concurrency_factor.and_then(std::num::NonZeroU8::new) {
                        c = c.with_dial_concurrency_factor(f);
                    }
                    if let Some(v) = cfg.max_negotiating_inbound_streams {
                        c = c.with_max_negotiating_inbound_streams(v);
                    }
                    c
                })
                .build()
        } else {
            b.with_behaviour(|_| behaviour)
                .map_err(|e| format!("behaviour: {}", e))?
                .with_swarm_config(|mut c| {
                    c = c.with_idle_connection_timeout(idle);
                    if let Some(f) = cfg.dial_concurrency_factor.and_then(std::num::NonZeroU8::new) {
                        c = c.with_dial_concurrency_factor(f);
                    }
                    if let Some(v) = cfg.max_negotiating_inbound_streams {
                        c = c.with_max_negotiating_inbound_streams(v);
                    }
                    c
                })
                .build()
        }
    } else {
        let b = SwarmBuilder::with_existing_identity(keypair)
            .with_tokio()
            .with_tcp(
                {
                    let mut c = tcp::Config::default();
                    if let Some(v) = cfg.tcp_ttl { c = c.ttl(v); }
                    if let Some(v) = cfg.tcp_nodelay { c = c.nodelay(v); }
                    c
                },
                noise::Config::new,
                || yamux_config(cfg.yamux_max_num_streams),
            )
            .map_err(|e| format!("tcp transport: {}", e))?
            .with_quic()
            .with_dns()
            .map_err(|e| format!("dns: {}", e))?;
        let b = b.with_websocket(noise::Config::new, || yamux_config(cfg.yamux_max_num_streams))
            .await
            .map_err(|e| format!("websocket: {}", e))?;
        if opt_bool(cfg.enable_relay_client, false) {
            b.with_relay_client(noise::Config::new, || yamux_config(cfg.yamux_max_num_streams))
                .map_err(|e| format!("relay client transport: {}", e))?
                .with_behaviour(|_, relay| Behaviour {
                    relay_client: Toggle::from(Some(relay)),
                    ..behaviour
                })
                .map_err(|e| format!("behaviour: {}", e))?
                .with_swarm_config(|mut c| {
                    c = c.with_idle_connection_timeout(idle);
                    if let Some(f) = cfg.dial_concurrency_factor.and_then(std::num::NonZeroU8::new) {
                        c = c.with_dial_concurrency_factor(f);
                    }
                    if let Some(v) = cfg.max_negotiating_inbound_streams {
                        c = c.with_max_negotiating_inbound_streams(v);
                    }
                    c
                })
                .build()
        } else {
            b.with_behaviour(|_| behaviour)
                .map_err(|e| format!("behaviour: {}", e))?
                .with_swarm_config(|mut c| {
                    c = c.with_idle_connection_timeout(idle);
                    if let Some(f) = cfg.dial_concurrency_factor.and_then(std::num::NonZeroU8::new) {
                        c = c.with_dial_concurrency_factor(f);
                    }
                    if let Some(v) = cfg.max_negotiating_inbound_streams {
                        c = c.with_max_negotiating_inbound_streams(v);
                    }
                    c
                })
                .build()
        }
    };

    if let Some(addrs) = &cfg.external_addresses {
        for s in addrs {
            swarm.add_external_address(parse_addr(s)?);
        }
    }

    if let Some(peers) = &cfg.kad_bootstrap_peers {
        if let Some(k) = swarm.behaviour_mut().kad.as_mut() {
            for s in peers {
                let addr = parse_addr(s)?;
                match addr_with_peer(&addr) {
                    Some(peer) => { k.add_address(&peer, addr); }
                    None => return Err(format!("kad bootstrap peer needs /p2p/<id>: {}", s)),
                }
            }
            let _ = k.bootstrap();
        }
    }
    Ok(swarm)
}


// ---------------------------------------------------------------------------
// swarm task (event loop)
// ---------------------------------------------------------------------------

struct TaskState {
    pending: HashMap<u64, Pending>,
    by_conn: HashMap<libp2p::swarm::ConnectionId, u64>,
    by_listener: HashMap<ListenerId, u64>,
    by_query: HashMap<kad::QueryId, u64>,
    provider_acc: HashMap<kad::QueryId, Vec<String>>,
    by_req: HashMap<request_response::OutboundRequestId, u64>,
    ping_waiters: HashMap<PeerId, u64>,
    ident_waiters: HashMap<PeerId, u64>,
    relay_waiters: HashMap<PeerId, u64>,
    ident_cache: HashMap<PeerId, serde_json::Value>,
    inbound: HashMap<u64, request_response::ResponseChannel<Vec<u8>>>,
    inbound_seed: u64,
    listeners: HashMap<String, ListenerId>,
    nat_status: String,
    relay_reservations: Vec<String>,
    rtt: HashMap<PeerId, f64>,
    validator: Arc<Mutex<Option<ValidatorEntry>>>,
}

impl TaskState {
    fn push_event(&self, ev_tx: &std::sync::mpsc::SyncSender<String>, value: serde_json::Value) {
        if ev_tx.try_send(value.to_string()).is_err() {
            let _ = ev_tx.try_send(json!({"type":"overflow"}).to_string());
        }
    }

    /// Completes a pending command: oneshot first (if blocking), then the
    /// command_result event (so a timed-out blocking call still gets it).
    fn complete(&mut self, ev_tx: &std::sync::mpsc::SyncSender<String>, id: u64, outcome: Result<Outcome, String>) {
        let ok = outcome.is_ok();
        let mut payload = serde_json::Map::new();
        match &outcome {
            Ok(Outcome::Str(s)) => { payload.insert("data".into(), Value::String(s.clone())); }
            Ok(Outcome::Bytes(b)) => { payload.insert("data_base64".into(), Value::String(base64::engine::general_purpose::STANDARD.encode(b))); }
            Ok(Outcome::Null) => {}
            Err(e) => { payload.insert("error".into(), Value::String(split_err(e.clone()).1)); }
        }
        if let Some(p) = self.pending.remove(&id) {
            if let Some(tx) = p.reply {
                let _ = tx.send(outcome);
            }
        }
        let mut ev = serde_json::Map::new();
        ev.insert("type".into(), Value::String("command_result".into()));
        ev.insert("command_id".into(), json!(id));
        ev.insert("ok".into(), json!(ok));
        for (k, v) in payload { ev.insert(k, v); }
        self.push_event(ev_tx, Value::Object(ev));
    }
}

async fn run_task(
    mut swarm: Swarm<Behaviour>,
    mut cmd_rx: mpsc::UnboundedReceiver<Command>,
    ev_tx: std::sync::mpsc::SyncSender<String>,
    validator: Arc<Mutex<Option<ValidatorEntry>>>,
) {
    let mut st = TaskState {
        pending: HashMap::new(),
        by_conn: HashMap::new(),
        by_listener: HashMap::new(),
        by_query: HashMap::new(),
        provider_acc: HashMap::new(),
        by_req: HashMap::new(),
        ping_waiters: HashMap::new(),
        ident_waiters: HashMap::new(),
        relay_waiters: HashMap::new(),
        ident_cache: HashMap::new(),
        inbound: HashMap::new(),
        inbound_seed: 0,
        listeners: HashMap::new(),
        nat_status: "unknown".to_string(),
        relay_reservations: Vec::new(),
        rtt: HashMap::new(),
        validator,
    };
    loop {
        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    None => break,
                    Some(Command::Shutdown(ack)) => { let _ = ack.send(()); break; }
                    Some(c) => {
                        if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| handle_command(&mut swarm, c, &mut st, &ev_tx))) {
                            st.push_event(&ev_tx, json!({"type":"internal_error","where":"command","error":panic_msg(panic)}));
                        }
                    }
                }
            }
            ev = swarm.select_next_some() => {
                if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| on_event(&mut swarm, ev, &mut st, &ev_tx))) {
                    st.push_event(&ev_tx, json!({"type":"internal_error","where":"event","error":panic_msg(panic)}));
                }
            }
        }
    }
}

fn info_json(info: &identify::Info) -> serde_json::Value {
    json!({
        "protocol_version": info.protocol_version,
        "agent_version": info.agent_version,
        "public_key_hex": hex::encode(info.public_key.encode_protobuf()),
        "listen_addrs": info.listen_addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "protocols": info.protocols.iter().map(|p| p.to_string()).collect::<Vec<_>>(),
        "observed_addr": info.observed_addr.to_string(),
    })
}

fn reply_now(st: &mut TaskState, ev_tx: &std::sync::mpsc::SyncSender<String>, pending: Pending, outcome: Result<Outcome, String>) {
    if let Some(tx) = pending.reply {
        let _ = tx.send(outcome);
    }
    let _ = st;
    let _ = ev_tx;
}

fn handle_command(swarm: &mut Swarm<Behaviour>, cmd: Command, st: &mut TaskState, ev_tx: &std::sync::mpsc::SyncSender<String>) {
    match cmd {
        Command::Listen { addr, pending } => {
            match parse_addr(&addr).and_then(|a| swarm.listen_on(a).map_err(|e| e.to_string())) {
                Ok(listener_id) => {
                    st.listeners.insert(addr, listener_id);
                    st.by_listener.insert(listener_id, pending.id);
                    st.pending.insert(pending.id, pending);
                }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_listen('{}'): {}", addr, e))),
            }
        }
        Command::StopListen { addr, pending } => {
            match st.listeners.remove(&addr) {
                Some(listener_id) => {
                    swarm.remove_listener(listener_id);
                    reply_now(st, ev_tx, pending, Ok(Outcome::Null));
                }
                None => reply_now(st, ev_tx, pending, Err(format!("l2p_stop_listen('{}'): not listening", addr))),
            }
        }
        Command::Dial { addr, pending } => {
            let addr_res = match parse_addr(&addr) {
                Ok(a) => a,
                Err(e) => { reply_now(st, ev_tx, pending, Err(format!("l2p_dial: {}", e))); return; }
            };
            let opts = match addr_with_peer(&addr_res) {
                Some(peer) => DialOpts::peer_id(peer).addresses(vec![addr_res]).build(),
                None => DialOpts::unknown_peer_id().address(addr_res).build(),
            };
            let conn_id = opts.connection_id();
            match swarm.dial(opts) {
                Ok(()) => {
                    st.by_conn.insert(conn_id, pending.id);
                    st.pending.insert(pending.id, pending);
                }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_dial('{}'): {}", addr, e))),
            }
        }
        Command::Disconnect { peer, pending } => {
            match swarm.disconnect_peer_id(peer) {
                Ok(()) => reply_now(st, ev_tx, pending, Ok(Outcome::Null)),
                Err(()) => reply_now(st, ev_tx, pending, Err(err_notconn(format!("l2p_disconnect('{}'): not connected", peer)))),
            }
        }
        Command::Ping { peer, pending } => {
            if st.ping_waiters.contains_key(&peer) {
                reply_now(st, ev_tx, pending, Err(format!("l2p_ping('{}'): another ping is already waiting", peer)));
            } else {
                st.ping_waiters.insert(peer, pending.id);
                st.pending.insert(pending.id, pending);
            }
        }
        Command::Identify { peer, pending } => {
            match st.ident_cache.get(&peer) {
                Some(info) => reply_now(st, ev_tx, pending, Ok(Outcome::Str(info.to_string()))),
                None if st.ident_waiters.contains_key(&peer) => {
                    reply_now(st, ev_tx, pending, Err(format!("l2p_identify_peer('{}'): another identify is already waiting", peer)))
                }
                None => {
                    st.ident_waiters.insert(peer, pending.id);
                    st.pending.insert(pending.id, pending);
                }
            }
        }
        Command::IdentifyPush { peer, pending } => {
            match swarm.behaviour_mut().identify.as_mut() {
                Some(k) => {
                    k.push(std::iter::once(peer));
                    reply_now(st, ev_tx, pending, Ok(Outcome::Null));
                }
                None => reply_now(st, ev_tx, pending, Err(err_notsup("identify disabled"))),
            }
        }
        Command::PeerInfo { peer, pending } => {
            match st.ident_cache.get(&peer) {
                Some(info) => reply_now(st, ev_tx, pending, Ok(Outcome::Str(info.to_string()))),
                None => reply_now(st, ev_tx, pending, Err(format!("l2p_peer_info('{}'): no cached identify info", peer))),
            }
        }
        Command::GossipsubSubscribe { topic, pending } => {
            let t = gossipsub::IdentTopic::new(&topic);
            match swarm.behaviour_mut().gossipsub.as_mut().ok_or_else(|| err_notsup("gossipsub disabled")).and_then(|g| g.subscribe(&t).map_err(|e| e.to_string())) {
                Ok(_) => reply_now(st, ev_tx, pending, Ok(Outcome::Null)),
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_gossipsub_subscribe('{}'): {}", topic, e))),
            }
        }
        Command::GossipsubUnsubscribe { topic, pending } => {
            let t = gossipsub::IdentTopic::new(&topic);
            match swarm.behaviour_mut().gossipsub.as_mut().ok_or_else(|| err_notsup("gossipsub disabled")).map(|g| g.unsubscribe(&t)) {
                Ok(_) => reply_now(st, ev_tx, pending, Ok(Outcome::Null)),
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_gossipsub_unsubscribe('{}'): {}", topic, e))),
            }
        }
        Command::GossipsubPublish { topic, data, pending } => {
            let t = gossipsub::IdentTopic::new(&topic);
            match swarm.behaviour_mut().gossipsub.as_mut().ok_or_else(|| err_notsup("gossipsub disabled")).and_then(|g| g.publish(t, data).map_err(|e| e.to_string())) {
                Ok(_) => reply_now(st, ev_tx, pending, Ok(Outcome::Null)),
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_gossipsub_publish('{}'): {}", topic, e))),
            }
        }
        Command::GossipsubReportValidation { message_id, propagation_source, acceptance, pending } => {
            let acc = match acceptance.as_str() {
                "accept" => gossipsub::MessageAcceptance::Accept,
                "reject" => gossipsub::MessageAcceptance::Reject,
                "ignore" => gossipsub::MessageAcceptance::Ignore,
                other => { reply_now(st, ev_tx, pending, Err(format!("l2p_gossipsub_report_validation('{}'): invalid acceptance", other))); return; }
            };
            match swarm.behaviour_mut().gossipsub.as_mut() {
                Some(g) => {
                    let mid = gossipsub::MessageId::new(&message_id);
                    let known = g.report_message_validation_result(&mid, &propagation_source, acc);
                    reply_now(st, ev_tx, pending, Ok(Outcome::Str(known.to_string())))
                }
                None => reply_now(st, ev_tx, pending, Err(err_notsup("gossipsub disabled"))),
            }
        }
        Command::Request { peer, data, pending } => {
            match swarm.behaviour_mut().request_response.as_mut().ok_or_else(|| "request-response disabled".to_string()).map(|rr| rr.send_request(&peer, data)) {
                Ok(req_id) => {
                    st.by_req.insert(req_id, pending.id);
                    st.pending.insert(pending.id, pending);
                }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_request('{}'): {}", peer, e))),
            }
        }
        Command::Respond { channel, data, pending } => {
            match st.inbound.remove(&channel) {
                None => reply_now(st, ev_tx, pending, Err(format!("l2p_response({}): unknown channel", channel))),
                Some(ch) => {
                    match data {
                        None => { drop(ch); reply_now(st, ev_tx, pending, Ok(Outcome::Null)); } // decline
                        Some(d) => match swarm.behaviour_mut().request_response.as_mut()
                            .ok_or_else(|| "request-response disabled".to_string())
                            .and_then(|rr| rr.send_response(ch, d).map_err(|_| "send_response failed".to_string()))
                        {
                            Ok(()) => reply_now(st, ev_tx, pending, Ok(Outcome::Null)),
                            Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_response({}): {}", channel, e))),
                        },
                    }
                }
            }
        }
        Command::KadAddAddress { peer, addr, pending } => {
            match parse_addr(&addr) {
                Ok(a) => match swarm.behaviour_mut().kad.as_mut().ok_or_else(|| err_notsup("kad disabled")).map(|k| k.add_address(&peer, a)) {
                    Ok(_) => reply_now(st, ev_tx, pending, Ok(Outcome::Null)),
                    Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_add_address: {}", e))),
                },
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_add_address: {}", e))),
            }
        }
        Command::KadBootstrap { pending } => {
            match swarm.behaviour_mut().kad.as_mut().ok_or_else(|| err_notsup("kad disabled")).and_then(|k| k.bootstrap().map_err(|e| e.to_string())) {
                Ok(query_id) => { st.by_query.insert(query_id, pending.id); st.pending.insert(pending.id, pending); }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_bootstrap: {}", e))),
            }
        }
        Command::KadGetRecord { key, pending } => {
            match swarm.behaviour_mut().kad.as_mut().ok_or_else(|| err_notsup("kad disabled")).map(|k| k.get_record(kad::RecordKey::new(&key))) {
                Ok(query_id) => { st.by_query.insert(query_id, pending.id); st.pending.insert(pending.id, pending); }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_get_record: {}", e))),
            }
        }
        Command::KadPutRecord { key, value, pending } => {
            match swarm.behaviour_mut().kad.as_mut().ok_or_else(|| err_notsup("kad disabled"))
                .and_then(|k| k.put_record(kad::Record::new(kad::RecordKey::new(&key), value), kad::Quorum::One).map_err(|e| e.to_string())) {
                Ok(query_id) => { st.by_query.insert(query_id, pending.id); st.pending.insert(pending.id, pending); }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_put_record: {}", e))),
            }
        }
        Command::KadClosest { peer, pending } => {
            match swarm.behaviour_mut().kad.as_mut().ok_or_else(|| err_notsup("kad disabled")).map(|k| k.get_closest_peers(peer)) {
                Ok(query_id) => { st.by_query.insert(query_id, pending.id); st.pending.insert(pending.id, pending); }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_get_closest_peers: {}", e))),
            }
        }
        Command::KadGetProviders { key, pending } => {
            match swarm.behaviour_mut().kad.as_mut().ok_or_else(|| err_notsup("kad disabled"))
                .map(|k| k.get_providers(kad::RecordKey::new(&key)))
            {
                Ok(query_id) => { st.by_query.insert(query_id, pending.id); st.pending.insert(pending.id, pending); }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_get_providers: {}", e))),
            }
        }
        Command::Query { kind, pending } => {
            let outcome = match kind {
                QueryKind::ConnectedPeers => {
                    let list: Vec<Value> = swarm.connected_peers().map(|p| Value::String(p.to_string())).collect();
                    Ok(Outcome::Str(Value::Array(list).to_string()))
                }
                QueryKind::ListenAddrs => {
                    let list: Vec<Value> = swarm.listeners().map(|a| Value::String(a.to_string())).collect();
                    Ok(Outcome::Str(Value::Array(list).to_string()))
                }
                QueryKind::ExternalAddrs => {
                    let list: Vec<Value> = swarm.external_addresses().map(|a| Value::String(a.to_string())).collect();
                    Ok(Outcome::Str(Value::Array(list).to_string()))
                }
                QueryKind::GossipsubTopics => match swarm.behaviour().gossipsub.as_ref() {
                    Some(g) => {
                        let mut map: HashMap<String, Vec<String>> = HashMap::new();
                        for (peer, topics) in g.all_peers() {
                            for t in topics {
                                map.entry(t.to_string()).or_default().push(peer.to_string());
                            }
                        }
                        Ok(Outcome::Str(serde_json::to_string(&map).unwrap_or_else(|_| "{}".to_string())))
                    }
                    None => Err(err_notsup("gossipsub disabled")),
                },
                QueryKind::RoutingPeers => {
                    let mut list: Vec<String> = Vec::new();
                    if let Some(k) = swarm.behaviour_mut().kad.as_mut() {
                        for bucket in k.kbuckets() {
                            for entry in bucket.iter() {
                                list.push(entry.node.key.preimage().to_string());
                            }
                        }
                    }
                    Ok(Outcome::Str(Value::Array(list.into_iter().map(Value::String).collect()).to_string()))
                }
                QueryKind::NetworkInfo => {
                    let info = swarm.network_info();
                    let c = info.connection_counters();
                    Ok(Outcome::Str(json!({
                        "num_peers": info.num_peers(),
                        "num_connections": c.num_connections(),
                        "num_pending": c.num_pending(),
                        "num_pending_incoming": c.num_pending_incoming(),
                        "num_pending_outgoing": c.num_pending_outgoing(),
                        "num_established": c.num_established(),
                        "num_established_incoming": c.num_established_incoming(),
                        "num_established_outgoing": c.num_established_outgoing(),
                    }).to_string()))
                }
                QueryKind::NatStatus => {
                    let addrs: Vec<String> = swarm.external_addresses().map(|a| a.to_string()).collect();
                    Ok(Outcome::Str(json!({
                        "autonat": st.nat_status,
                        "external_addrs": addrs,
                        "relay_reservations": st.relay_reservations,
                    }).to_string()))
                }
                QueryKind::KadStoreRecords => match swarm.behaviour_mut().kad.as_mut() {
                    Some(k) => {
                        let records: Vec<Value> = k.store_mut().records().map(|r| json!({
                            "key_hex": hex::encode(r.key.as_ref()),
                            "value_base64": base64::engine::general_purpose::STANDARD.encode(&r.value),
                            "publisher": r.publisher.map(|p| p.to_string()).unwrap_or_default(),
                        })).collect();
                        Ok(Outcome::Str(Value::Array(records).to_string()))
                    }
                    None => Err(err_notsup("kad disabled")),
                },
            };
            reply_now(st, ev_tx, pending, outcome);
        }
        Command::IsConnected { peer, pending } => {
            reply_now(st, ev_tx, pending, Ok(Outcome::Str(swarm.is_connected(&peer).to_string())));
        }
        Command::AddPeerAddress { peer, addr, pending } => {
            match parse_addr(&addr) {
                Ok(a) => { swarm.add_peer_address(peer, a); reply_now(st, ev_tx, pending, Ok(Outcome::Null)); }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_swarm_add_peer_address: {}", e))),
            }
        }
        Command::DialPeer { peer, pending } => {
            let opts = DialOpts::peer_id(peer).build();
            let conn_id = opts.connection_id();
            match swarm.dial(opts) {
                Ok(()) => { st.by_conn.insert(conn_id, pending.id); st.pending.insert(pending.id, pending); }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_swarm_dial_peer('{}'): {}", peer, e))),
            }
        }
        Command::GossipsubMeshPeers { topic, pending } => {
            match swarm.behaviour_mut().gossipsub.as_mut() {
                Some(g) => {
                    let th = gossipsub::IdentTopic::new(&topic).hash();
                    let list: Vec<String> = g.mesh_peers(&th).map(|p| p.to_string()).collect();
                    reply_now(st, ev_tx, pending, Ok(Outcome::Str(Value::Array(list.into_iter().map(Value::String).collect()).to_string())));
                }
                None => reply_now(st, ev_tx, pending, Err(err_notsup("gossipsub disabled"))),
            }
        }
        Command::GossipsubPeerProtocols { pending } => {
            match swarm.behaviour_mut().gossipsub.as_mut() {
                Some(g) => {
                    let obj: serde_json::Map<String, Value> = g.peer_protocol()
                        .map(|(p, k)| (p.to_string(), Value::String(format!("{:?}", k)))).collect();
                    reply_now(st, ev_tx, pending, Ok(Outcome::Str(Value::Object(obj).to_string())));
                }
                None => reply_now(st, ev_tx, pending, Err(err_notsup("gossipsub disabled"))),
            }
        }
        Command::GossipsubBlacklist { peer, pending } => {
            match swarm.behaviour_mut().gossipsub.as_mut() {
                Some(g) => { g.blacklist_peer(&peer); reply_now(st, ev_tx, pending, Ok(Outcome::Null)); }
                None => reply_now(st, ev_tx, pending, Err(err_notsup("gossipsub disabled"))),
            }
        }
        Command::GossipsubAddExplicit { peer, pending } => {
            match swarm.behaviour_mut().gossipsub.as_mut() {
                Some(g) => { g.add_explicit_peer(&peer); reply_now(st, ev_tx, pending, Ok(Outcome::Null)); }
                None => reply_now(st, ev_tx, pending, Err(err_notsup("gossipsub disabled"))),
            }
        }
        Command::GossipsubRemoveExplicit { peer, pending } => {
            match swarm.behaviour_mut().gossipsub.as_mut() {
                Some(g) => { g.remove_explicit_peer(&peer); reply_now(st, ev_tx, pending, Ok(Outcome::Null)); }
                None => reply_now(st, ev_tx, pending, Err(err_notsup("gossipsub disabled"))),
            }
        }
        Command::PeerstorePeer { peer, pending } => {
            let identify = st.ident_cache.get(&peer).cloned();
            let rtt = st.rtt.get(&peer).copied();
            let connected = swarm.is_connected(&peer);
            let addrs: Vec<String> = identify.as_ref()
                .and_then(|v| v.get("listen_addrs"))
                .and_then(|v| v.as_array())
                .map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect())
                .unwrap_or_default();
            let out = json!({
                "peer_id": peer.to_string(),
                "connected": connected,
                "rtt_ms": rtt,
                "addrs": addrs,
                "identify": identify,
            });
            reply_now(st, ev_tx, pending, Ok(Outcome::Str(out.to_string())));
        }
        Command::KadProvide { key, pending } => {
            match swarm.behaviour_mut().kad.as_mut().ok_or_else(|| err_notsup("kad disabled")).and_then(|k| k.start_providing(kad::RecordKey::new(&key)).map_err(|e| e.to_string())) {
                Ok(query_id) => { st.by_query.insert(query_id, pending.id); st.pending.insert(pending.id, pending); }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_start_providing: {}", e))),
            }
        }
        Command::KadUnprovide { key, pending } => {
            match swarm.behaviour_mut().kad.as_mut() {
                Some(k) => {
                    k.stop_providing(&kad::RecordKey::new(&key));
                    reply_now(st, ev_tx, pending, Ok(Outcome::Null));
                }
                None => reply_now(st, ev_tx, pending,
                    Err(err_notsup("l2p_kad_stop_providing: kad disabled"))),
            }
        }
        Command::KadSetMode { mode, pending } => {
            let m = match mode.as_str() { "server" => kad::Mode::Server, "client" => kad::Mode::Client, _ => { reply_now(st, ev_tx, pending, Err(format!("l2p_kad_set_mode('{}'): invalid mode", mode))); return; } };
            match swarm.behaviour_mut().kad.as_mut() {
                Some(k) => {
                    k.set_mode(Some(m));
                    reply_now(st, ev_tx, pending, Ok(Outcome::Null));
                }
                None => reply_now(st, ev_tx, pending,
                    Err(err_notsup("l2p_kad_set_mode: kad disabled"))),
            }
        }
        Command::KadRemoveAddress { peer, addr, pending } => {
            let res = parse_addr(&addr).and_then(|a| {
                swarm.behaviour_mut().kad.as_mut()
                    .ok_or_else(|| err_notsup("kad disabled"))
                    .map(|k| k.remove_address(&peer, &a))
            });
            match res {
                Ok(Some(_)) => reply_now(st, ev_tx, pending, Ok(Outcome::Null)),
                Ok(None) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_remove_address('{}'): address not found", peer))),
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_kad_remove_address: {}", e))),
            }
        }
        Command::RelayReserve { relay_peer, pending } => {
            if st.relay_waiters.contains_key(&relay_peer) {
                reply_now(st, ev_tx, pending, Err(format!("l2p_relay_reserve('{}'): another reservation is already waiting", relay_peer)));
                return;
            }
            // dial the relay's circuit address; reservation completes via
            // relay client event ReservationReqAccepted
            let addr_str = format!("/p2p-circuit/p2p/{}", relay_peer);
            match parse_addr(&addr_str) {
                Ok(a) => {
                    let opts = DialOpts::peer_id(relay_peer).addresses(vec![a]).build();
                    let conn_id = opts.connection_id();
                    match swarm.dial(opts) {
                        Ok(()) => {
                            st.by_conn.insert(conn_id, pending.id);
                            st.relay_waiters.insert(relay_peer, pending.id);
                            st.pending.insert(pending.id, pending);
                        }
                        Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_relay_reserve('{}'): {}", relay_peer, e))),
                    }
                }
                Err(e) => reply_now(st, ev_tx, pending, Err(format!("l2p_relay_reserve: {}", e))),
            }
        }
        Command::RelayCancel { relay_peer, pending } => {
            // relay client has no explicit cancel; drop the circuit by
            // disconnecting from the relay peer
            match swarm.disconnect_peer_id(relay_peer) {
                Ok(()) => reply_now(st, ev_tx, pending, Ok(Outcome::Null)),
                Err(()) => reply_now(st, ev_tx, pending, Err(err_notconn(format!("l2p_relay_cancel('{}'): not connected", relay_peer)))),
            }
        }
        Command::Shutdown(_) => unreachable!(),
    }
}

fn on_event(
    swarm: &mut Swarm<Behaviour>,
    ev: SwarmEvent<BehaviourEvent>,
    st: &mut TaskState,
    ev_tx: &std::sync::mpsc::SyncSender<String>,
) {
    match ev {
        SwarmEvent::NewListenAddr { listener_id, address, .. } => {
            if let Some(id) = st.by_listener.remove(&listener_id) {
                st.complete(ev_tx, id, Ok(Outcome::Str(address.to_string())));
            }
            st.push_event(ev_tx, json!({"type":"new_listen_addr","address": address.to_string(),"listener_id": format!("{:?}", listener_id)}));
        }
        SwarmEvent::ExpiredListenAddr { listener_id, address, .. } => {
            if let Some(id) = st.by_listener.remove(&listener_id) {
                st.complete(ev_tx, id, Err(format!("l2p_listen: expired: {}", address)));
            }
            st.push_event(ev_tx, json!({"type":"expired_listen_addr","address": address.to_string(),"listener_id": format!("{:?}", listener_id)}));
        }
        SwarmEvent::ListenerError { listener_id, error, .. } => {
            if let Some(id) = st.by_listener.remove(&listener_id) {
                st.complete(ev_tx, id, Err(format!("l2p_listen: {}", error)));
            }
            st.push_event(ev_tx, json!({"type":"listener_error","error": error.to_string(),"listener_id": format!("{:?}", listener_id)}));
        }
        SwarmEvent::ListenerClosed { listener_id, reason, .. } => {
            if let Some(id) = st.by_listener.remove(&listener_id) {
                st.complete(ev_tx, id, Err(format!("l2p_listen: listener closed: {:?}", reason)));
            }
            st.push_event(ev_tx, json!({"type":"listener_closed","listener_id": format!("{:?}", listener_id),"reason": reason.map(|_| "closed".to_string()).unwrap_or_default()}));
        }
        SwarmEvent::ConnectionEstablished { peer_id, connection_id, endpoint, num_established, .. } => {
            if let Some(id) = st.by_conn.remove(&connection_id) {
                // relay 预留由 relay 事件完成，而不是拨号成功
                if !st.relay_waiters.values().any(|v| *v == id) {
                    st.complete(ev_tx, id, Ok(Outcome::Null));
                }
            }
            let local_addr = match &endpoint {
                ConnectedPoint::Listener { local_addr, .. } => local_addr.to_string(),
                _ => String::new(),
            };
            st.push_event(ev_tx, json!({
                "type":"connection_established","peer_id": peer_id.to_string(),
                "endpoint": { "dialer": endpoint.get_remote_address().to_string(), "listener": local_addr },
                "num_established": num_established,
            }));
        }
        SwarmEvent::ConnectionClosed { peer_id, connection_id, num_established, cause, .. } => {
            st.push_event(ev_tx, json!({
                "type":"connection_closed","peer_id": peer_id.to_string(),
                "num_established": num_established,
                "cause": cause.map(|c| c.to_string()).unwrap_or_default(),
            }));
            let _ = connection_id;
        }
        SwarmEvent::IncomingConnection { local_addr, send_back_addr, connection_id, .. } => {
            let _ = connection_id;
            st.push_event(ev_tx, json!({"type":"incoming_connection","local_addr": local_addr.to_string(),"send_back_addr": send_back_addr.to_string()}));
        }
        SwarmEvent::IncomingConnectionError { local_addr, send_back_addr, error, .. } => {
            st.push_event(ev_tx, json!({"type":"incoming_connection_error","local_addr": local_addr.to_string(),"send_back_addr": send_back_addr.to_string(),"error": error.to_string()}));
        }
        SwarmEvent::OutgoingConnectionError { connection_id, peer_id, error, .. } => {
            if let Some(id) = st.by_conn.remove(&connection_id) {
                st.relay_waiters.retain(|_, v| *v != id);
                st.complete(ev_tx, id, Err(format!("l2p_dial: {}", error)));
            }
            st.push_event(ev_tx, json!({
                "type":"outgoing_connection_error","error": error.to_string(),
                "peer_id": peer_id.map(|p| p.to_string()).unwrap_or_default(),
            }));
        }
        SwarmEvent::Dialing { peer_id, connection_id, .. } => {
            let _ = connection_id;
            st.push_event(ev_tx, json!({"type":"dialing","peer_id": peer_id.map(|p| p.to_string()).unwrap_or_default()}));
        }
        SwarmEvent::NewExternalAddrCandidate { address } => {
            st.push_event(ev_tx, json!({"type":"new_external_addr_candidate","address": address.to_string()}));
        }
        SwarmEvent::ExternalAddrConfirmed { address } => {
            st.push_event(ev_tx, json!({"type":"external_addr_confirmed","address": address.to_string()}));
        }
        SwarmEvent::ExternalAddrExpired { address } => {
            st.push_event(ev_tx, json!({"type":"external_addr_expired","address": address.to_string()}));
        }
        SwarmEvent::NewExternalAddrOfPeer { peer_id, address } => {
            st.push_event(ev_tx, json!({"type":"new_external_addr_of_peer","peer_id": peer_id.to_string(),"address": address.to_string()}));
        }
        SwarmEvent::Behaviour(be) => on_behaviour_event(swarm, be, st, ev_tx),
        other => {
            st.push_event(ev_tx, json!({"type":"other","debug": format!("{:?}", other)}));
        }
    }
}

fn on_behaviour_event(
    swarm: &mut Swarm<Behaviour>,
    be: BehaviourEvent,
    st: &mut TaskState,
    ev_tx: &std::sync::mpsc::SyncSender<String>,
) {
    match be {
        BehaviourEvent::Ping(ev) => {
            let peer_id = ev.peer;
            let (rtt_ms, err) = match ev.result {
                Ok(d) => (Some(d.as_secs_f64() * 1000.0), None),
                Err(e) => (None, Some(e.to_string())),
            };
            if let Some(ms) = rtt_ms { st.rtt.insert(peer_id, ms); }
            if let Some(id) = st.ping_waiters.remove(&peer_id) {
                let outcome = match (rtt_ms, &err) {
                    (Some(ms), _) => Ok(Outcome::Str(format!("{:.3}", ms))),
                    (None, Some(e)) => Err(format!("l2p_ping('{}'): {}", peer_id, e)),
                    (None, None) => Err(format!("l2p_ping('{}'): ping failed", peer_id)),
                };
                st.complete(ev_tx, id, outcome);
            }
            let mut ev = serde_json::Map::new();
            ev.insert("type".into(), Value::String("ping".into()));
            ev.insert("peer_id".into(), Value::String(peer_id.to_string()));
            if let Some(ms) = rtt_ms { ev.insert("rtt_ms".into(), json!(ms)); }
            else { ev.insert("error".into(), json!(err.unwrap_or_else(|| "ping failed".to_string()))); }
            st.push_event(ev_tx, Value::Object(ev));
        }
        BehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. }) => {
            let mut v = info_json(&info);
            st.ident_cache.insert(peer_id, v.clone());
            if let Some(id) = st.ident_waiters.remove(&peer_id) {
                st.complete(ev_tx, id, Ok(Outcome::Str(v.to_string())));
            }
            let mut ev = serde_json::Map::new();
            ev.insert("type".into(), Value::String("identify".into()));
            ev.insert("peer_id".into(), Value::String(peer_id.to_string()));
            if let Value::Object(m) = v { for (k, val) in m { ev.insert(k, val); } }
            st.push_event(ev_tx, Value::Object(ev));
        }
        BehaviourEvent::Identify(identify::Event::Sent { peer_id, .. }) => {
            st.push_event(ev_tx, json!({"type":"identify_sent","peer_id": peer_id.to_string()}));
        }
        BehaviourEvent::Identify(identify::Event::Pushed { peer_id, info, .. }) => {
            st.push_event(ev_tx, json!({"type":"identify_pushed","peer_id": peer_id.to_string(),"info": info_json(&info)}));
        }
        BehaviourEvent::Identify(identify::Event::Error { peer_id, error, .. }) => {
            if let Some(id) = st.ident_waiters.remove(&peer_id) {
                st.complete(ev_tx, id, Err(format!("l2p_identify_peer('{}'): {}", peer_id, error)));
            }
            st.push_event(ev_tx, json!({"type":"identify_error","peer_id": peer_id.to_string(),"error": error.to_string()}));
        }
        BehaviourEvent::Gossipsub(gossipsub::Event::Message { propagation_source, message_id, message, .. }) => {
            let verdict = {
                let guard = st.validator.lock().expect("l2p: validator lock");
                match guard.as_ref() {
                    Some(v) => {
                        let topic = cstring_lossy(&message.topic.to_string());
                        let source = cstring_lossy(&message.source.map(|p| p.to_string()).unwrap_or_default());
                        let data = message.data.clone();
                        let r = catch_unwind(AssertUnwindSafe(|| {
                            (v.cb)(v.userdata as *mut c_void, topic.as_ptr(), source.as_ptr(),
                                   data.as_ptr(), data.len())
                        }));
                        Some(r.unwrap_or(-1))
                    }
                    None => None,
                }
            };
            if let Some(v) = verdict {
                if let Some(g) = swarm.behaviour_mut().gossipsub.as_mut() {
                    let acc = match v {
                        1 => gossipsub::MessageAcceptance::Accept,
                        0 => gossipsub::MessageAcceptance::Reject,
                        _ => gossipsub::MessageAcceptance::Ignore,
                    };
                    let _ = g.report_message_validation_result(&message_id, &propagation_source, acc);
                }
            }
            st.push_event(ev_tx, json!({
                "type":"gossipsub_message",
                "topic": message.topic.to_string(),
                "message_id": hex::encode(&message_id.0),
                "source": message.source.map(|p| p.to_string()).unwrap_or_default(),
                "propagation_source": propagation_source.to_string(),
                "sequence_number": message.sequence_number,
                "data_base64": base64::engine::general_purpose::STANDARD.encode(&message.data),
            }));
        }
        BehaviourEvent::Gossipsub(gossipsub::Event::Subscribed { peer_id, topic }) => {
            st.push_event(ev_tx, json!({"type":"gossipsub_subscribed","peer_id": peer_id.to_string(),"topic": topic.to_string()}));
        }
        BehaviourEvent::Gossipsub(gossipsub::Event::Unsubscribed { peer_id, topic }) => {
            st.push_event(ev_tx, json!({"type":"gossipsub_unsubscribed","peer_id": peer_id.to_string(),"topic": topic.to_string()}));
        }
        BehaviourEvent::Gossipsub(other) => {
            st.push_event(ev_tx, json!({"type":"gossipsub_other","debug": format!("{:?}", other)}));
        }
        BehaviourEvent::Kad(kad::Event::OutboundQueryProgressed { id, result, .. }) => {
            let pid = st.by_query.remove(&id);
            match result {
                kad::QueryResult::Bootstrap(Ok(_)) => {
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Ok(Outcome::Null)); }
                }
                kad::QueryResult::GetRecord(Ok(kad::GetRecordOk::FoundRecord(record))) => {
                    st.push_event(ev_tx, json!({
                        "type":"kad_record","key_hex": hex::encode(record.record.key.as_ref()),
                        "data_base64": base64::engine::general_purpose::STANDARD.encode(&record.record.value),
                    }));
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Ok(Outcome::Bytes(record.record.value))); }
                }
                kad::QueryResult::GetRecord(Ok(kad::GetRecordOk::FinishedWithNoAdditionalRecord { .. })) => {
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Ok(Outcome::Null)); }
                }
                kad::QueryResult::GetRecord(Err(e)) => {
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Err(format!("l2p_kad_get_record: {}", e))); }
                }
                kad::QueryResult::PutRecord(Ok(_)) => {
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Ok(Outcome::Null)); }
                }
                kad::QueryResult::PutRecord(Err(e)) => {
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Err(format!("l2p_kad_put_record: {}", e))); }
                }
                kad::QueryResult::GetClosestPeers(Ok(peers)) => {
                    let list: Vec<Value> = peers.peers.iter().map(|p| json!({
                        "peer_id": p.peer_id.to_string(),
                        "addrs": p.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
                    })).collect();
                    if let Some(pid) = pid {
                        st.complete(ev_tx, pid, Ok(Outcome::Str(Value::Array(list).to_string())));
                    }
                }
                kad::QueryResult::GetClosestPeers(Err(e)) => {
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Err(format!("l2p_kad_get_closest_peers: {}", e))); }
                }
                kad::QueryResult::GetProviders(Ok(kad::GetProvidersOk::FoundProviders { providers, .. })) => {
                    st.provider_acc.entry(id).or_default()
                        .extend(providers.iter().map(|p| p.to_string()));
                    // 查询尚未结束：保留 pending，等 FinishedWithNoAdditionalRecord 汇总
                    if let Some(pid) = pid { st.by_query.insert(id, pid); }
                }
                kad::QueryResult::GetProviders(Ok(kad::GetProvidersOk::FinishedWithNoAdditionalRecord { .. })) => {
                    let list = st.provider_acc.remove(&id).unwrap_or_default();
                    if let Some(pid) = pid {
                        let arr = Value::Array(list.into_iter().map(Value::String).collect());
                        st.complete(ev_tx, pid, Ok(Outcome::Str(arr.to_string())));
                    }
                }
                kad::QueryResult::GetProviders(Err(e)) => {
                    st.provider_acc.remove(&id);
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Err(format!("l2p_kad_get_providers: {}", e))); }
                }
                kad::QueryResult::StartProviding(Ok(_)) => {
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Ok(Outcome::Null)); }
                }
                kad::QueryResult::StartProviding(Err(e)) => {
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Err(format!("l2p_kad_start_providing: {}", e))); }
                }
                other => {
                    if let Some(pid) = pid { st.complete(ev_tx, pid, Ok(Outcome::Null)); }
                    st.push_event(ev_tx, json!({"type":"kad_query_progressed","debug": format!("{:?}", other)}));
                }
            }
        }
        BehaviourEvent::Kad(kad::Event::RoutingUpdated { peer, addresses, .. }) => {
            st.push_event(ev_tx, json!({
                "type":"kad_routing_updated","peer_id": peer.to_string(),
                "addresses": addresses.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
            }));
        }
        BehaviourEvent::Kad(other) => {
            st.push_event(ev_tx, json!({"type":"kad_other","debug": format!("{:?}", other)}));
        }
        BehaviourEvent::RequestResponse(request_response::Event::Message { peer, message, .. }) => {
            match message {
                request_response::Message::Request { request_id, request, channel } => {
                    st.inbound_seed += 1;
                    let channel_id = st.inbound_seed;
                    st.inbound.insert(channel_id, channel);
                    st.push_event(ev_tx, json!({
                        "type":"request_response_inbound",
                        "peer_id": peer.to_string(),
                        "channel_id": channel_id,
                        "data_base64": base64::engine::general_purpose::STANDARD.encode(&request),
                    }));
                }
                request_response::Message::Response { request_id, response, .. } => {
                    if let Some(id) = st.by_req.remove(&request_id) {
                        st.complete(ev_tx, id, Ok(Outcome::Bytes(response)));
                    } else {
                        st.push_event(ev_tx, json!({"type":"request_response_outbound","debug":"response without pending command"}));
                    }
                }
            }
        }
        BehaviourEvent::RequestResponse(request_response::Event::OutboundFailure { peer, request_id, error, .. }) => {
            if let Some(id) = st.by_req.remove(&request_id) {
                st.complete(ev_tx, id, Err(format!("l2p_request('{}'): {}", peer, error)));
            }
            st.push_event(ev_tx, json!({"type":"request_response_outbound_failure","peer_id":peer.to_string(),"request_id":format!("{:?}", request_id),"error":error.to_string()}));
        }
        BehaviourEvent::RequestResponse(request_response::Event::InboundFailure { peer, request_id, error, .. }) => {
            st.push_event(ev_tx, json!({"type":"request_response_inbound_failure","peer_id":peer.to_string(),"request_id":format!("{:?}", request_id),"error":error.to_string()}));
        }
        BehaviourEvent::RequestResponse(request_response::Event::ResponseSent { peer, request_id, .. }) => {
            st.push_event(ev_tx, json!({"type":"request_response_response_sent","peer_id":peer.to_string(),"request_id":format!("{:?}", request_id)}));
        }
        BehaviourEvent::Mdns(mdns::Event::Discovered(peers)) => {
            st.push_event(ev_tx, json!({
                "type":"mdns_discovered",
                "peers": peers.into_iter().map(|(p, a)| json!({"peer_id": p.to_string(),"addr": a.to_string()})).collect::<Vec<_>>(),
            }));
        }
        BehaviourEvent::Mdns(mdns::Event::Expired(peers)) => {
            st.push_event(ev_tx, json!({
                "type":"mdns_expired",
                "peers": peers.into_iter().map(|(p, a)| json!({"peer_id": p.to_string(),"addr": a.to_string()})).collect::<Vec<_>>(),
            }));
        }
        BehaviourEvent::RelayClient(relay::client::Event::ReservationReqAccepted { relay_peer_id, .. }) => {
            if !st.relay_reservations.contains(&relay_peer_id.to_string()) {
                st.relay_reservations.push(relay_peer_id.to_string());
            }
            if let Some(id) = st.relay_waiters.remove(&relay_peer_id) {
                st.complete(ev_tx, id, Ok(Outcome::Null));
            }
            st.push_event(ev_tx, json!({"type":"relay_reservation_accepted","relay_peer_id": relay_peer_id.to_string()}));
        }
        BehaviourEvent::RelayClient(other) => {
            st.push_event(ev_tx, json!({"type":"relay_client_event","debug": format!("{:?}", other)}));
        }
        BehaviourEvent::RelayServer(ev) => {
            let kind = match &ev {
                relay::Event::ReservationReqAccepted { .. } => "relay_server_reservation_accepted",
                relay::Event::ReservationReqAcceptFailed { .. } => "relay_server_reservation_accept_failed",
                relay::Event::ReservationReqDenied { .. } => "relay_server_reservation_denied",
                relay::Event::ReservationReqDenyFailed { .. } => "relay_server_reservation_deny_failed",
                relay::Event::ReservationClosed { .. } => "relay_server_reservation_closed",
                relay::Event::ReservationTimedOut { .. } => "relay_server_reservation_timed_out",
                relay::Event::CircuitReqAccepted { .. } => "relay_server_circuit_accepted",
                relay::Event::CircuitReqAcceptFailed { .. } => "relay_server_circuit_accept_failed",
                relay::Event::CircuitReqDenied { .. } => "relay_server_circuit_denied",
                relay::Event::CircuitReqDenyFailed { .. } => "relay_server_circuit_deny_failed",
                relay::Event::CircuitReqOutboundConnectFailed { .. } => "relay_server_circuit_outbound_connect_failed",
                relay::Event::CircuitClosed { .. } => "relay_server_circuit_closed",
                _ => "relay_server_event",
            };
            st.push_event(ev_tx, json!({"type": kind, "debug": format!("{:?}", ev)}));
        }
        BehaviourEvent::Upnp(upnp::Event::NewExternalAddr { .. }) => {
            st.push_event(ev_tx, json!({"type":"upnp_new_external_addr"}));
        }
        BehaviourEvent::Upnp(upnp::Event::GatewayNotFound) => {
            st.push_event(ev_tx, json!({"type":"upnp_gateway_not_found"}));
        }
        BehaviourEvent::Upnp(upnp::Event::NonRoutableGateway) => {
            st.push_event(ev_tx, json!({"type":"upnp_non_routable_gateway"}));
        }
        BehaviourEvent::Autonat(autonat::v1::Event::StatusChanged { old, new }) => {
            st.nat_status = format!("{:?}", new).to_lowercase();
            st.push_event(ev_tx, json!({"type":"autonat_status_changed","old":format!("{:?}", old),"new":format!("{:?}", new)}));
        }
        BehaviourEvent::Autonat(other) => {
            st.push_event(ev_tx, json!({"type":"autonat_event","debug": format!("{:?}", other)}));
        }
        BehaviourEvent::Dcutr(ev) => {
            match &ev.result {
                Ok(_) => st.push_event(ev_tx, json!({"type":"dcutr_hole_punched","peer_id": ev.remote_peer_id.to_string()})),
                Err(e) => st.push_event(ev_tx, json!({"type":"dcutr_hole_punch_failed","peer_id": ev.remote_peer_id.to_string(),"error": e.to_string()})),
            }
        }
        other => {
            st.push_event(ev_tx, json!({"type":"other","debug": format!("{:?}", other)}));
        }
    }
}

// ---------------------------------------------------------------------------
// FFI plumbing
// ---------------------------------------------------------------------------

const ERR_NOTSUP: &str = "ENOTSUP: ";
const ERR_NOTCONN: &str = "ENOTCONN: ";

fn err_notsup(msg: impl Into<String>) -> String { format!("{}{}", ERR_NOTSUP, msg.into()) }
fn err_notconn(msg: impl Into<String>) -> String { format!("{}{}", ERR_NOTCONN, msg.into()) }

/// (code, message)：内部错误前缀 -> 对外错误码。
fn split_err(msg: String) -> (i64, String) {
    if let Some(rest) = msg.strip_prefix(ERR_NOTSUP) {
        (LP2P_ENOTSUP, rest.to_string())
    } else if let Some(rest) = msg.strip_prefix(ERR_NOTCONN) {
        (LP2P_ENOTCONN, rest.to_string())
    } else {
        (LP2P_ERR, msg)
    }
}

fn panic_msg(p: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

fn outcome_to_l2p(outcome: Result<Outcome, String>) -> L2pResult {
    match outcome {
        Ok(Outcome::Null) => ok_null(),
        Ok(Outcome::Str(s)) => ok_str(&s),
        Ok(Outcome::Bytes(b)) => ok_bytes(b),
        Err(msg) => { let (code, text) = split_err(msg); fail(code, text) }
    }
}

fn send_async(
    swarm: &L2pSwarm,
    make: impl FnOnce(u64, Reply) -> Command,
) -> L2pResult {
    let id = swarm.next_id.fetch_add(1, Ordering::Relaxed);
    let (_, _) = (id, ());
    let cmd = make(id, None);
    if swarm.cmd_tx.send(cmd).is_err() {
        return fail(LP2P_ERR, "l2p: event loop terminated".to_string());
    }
    ok_str(&format!("{}", id))
}

fn send_blocking(
    swarm: &L2pSwarm,
    fname: &'static str,
    timeout_ms: i64,
    make: impl FnOnce(u64, Reply) -> Command,
) -> L2pResult {
    let id = swarm.next_id.fetch_add(1, Ordering::Relaxed);
    let (tx, rx) = oneshot::channel::<Result<Outcome, String>>();
    let cmd = make(id, Some(tx));
    if swarm.cmd_tx.send(cmd).is_err() {
        return fail(LP2P_ERR, format!("{}: event loop terminated", fname));
    }
    let res = if timeout_ms < 0 {
        match swarm.rt.handle().block_on(rx) {
            Ok(outcome) => outcome,
            Err(_) => return fail(LP2P_ERR, format!("{}: event loop terminated", fname)),
        }
    } else {
        match swarm.rt.handle().block_on(async {
            tokio::time::timeout(Duration::from_millis(timeout_ms as u64), rx).await
        }) {
            Err(_) => return fail(LP2P_ETIMEOUT, format!("{}: timeout ({} ms); result will still arrive as a command_result event", fname, timeout_ms)),
            Ok(Err(_)) => return fail(LP2P_ERR, format!("{}: event loop terminated", fname)),
            Ok(Ok(outcome)) => outcome,
        }
    };
    outcome_to_l2p(res)
}

// ---------------------------------------------------------------------------
// exported API: identity keys
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_key_new() -> L2pResult {
    guard("l2p_key_new", || {
        let key = libp2p::identity::Keypair::generate_ed25519();
        let bytes = key.to_protobuf_encoding().expect("ed25519 encoding");
        ok_str(&hex::encode(bytes))
    })
}

#[no_mangle]
pub extern "C" fn l2p_key_from_bytes(key_hex: *const c_char) -> L2pResult {
    guard("l2p_key_from_bytes", || {
        let s = match unsafe { arg_str(key_hex) } {
            Ok(v) => v,
            Err(r) => return r,
        };
        match parse_key(&s) {
            Ok(key) => {
                let bytes = key.to_protobuf_encoding().expect("ed25519 encoding");
                ok_str(&hex::encode(bytes))
            }
            Err(e) => fail(LP2P_ERR, format!("l2p_key_from_bytes: {}", e)),
        }
    })
}

#[no_mangle]
pub extern "C" fn l2p_key_from_seed(seed_hex: *const c_char) -> L2pResult {
    guard("l2p_key_from_seed", || {
        let s = match unsafe { arg_str(seed_hex) } {
            Ok(v) => v,
            Err(r) => return r,
        };
        let seed = match hex::decode(&s) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_key_from_seed: invalid seed hex: {}", e)),
        };
        if seed.len() != 32 {
            return fail(LP2P_ERR, format!("l2p_key_from_seed: seed must be 32 bytes, got {}", seed.len()));
        }
        match libp2p::identity::Keypair::ed25519_from_bytes(seed) {
            Ok(key) => ok_str(&hex::encode(key.to_protobuf_encoding().expect("ed25519 encoding"))),
            Err(e) => fail(LP2P_ERR, format!("l2p_key_from_seed: {}", e)),
        }
    })
}

#[no_mangle]
pub extern "C" fn l2p_key_new_secp256k1() -> L2pResult {
    guard("l2p_key_new_secp256k1", || {
        let key = libp2p::identity::Keypair::generate_secp256k1();
        ok_str(&hex::encode(key.to_protobuf_encoding().expect("key encoding")))
    })
}

#[no_mangle]
pub extern "C" fn l2p_key_new_ecdsa() -> L2pResult {
    guard("l2p_key_new_ecdsa", || {
        let key = libp2p::identity::Keypair::generate_ecdsa();
        ok_str(&hex::encode(key.to_protobuf_encoding().expect("key encoding")))
    })
}

#[no_mangle]
pub extern "C" fn l2p_key_peer_id(key_hex: *const c_char) -> L2pResult {
    guard("l2p_key_peer_id", || {
        let s = match unsafe { arg_str(key_hex) } {
            Ok(v) => v,
            Err(r) => return r,
        };
        match parse_key(&s) {
            Ok(key) => ok_str(&key.public().to_peer_id().to_string()),
            Err(e) => fail(LP2P_ERR, format!("l2p_key_peer_id: {}", e)),
        }
    })
}

// ---------------------------------------------------------------------------
// exported API: swarm lifecycle
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_swarm_new(
    key_hex: *const c_char,
    config_json: *const c_char,
    out: *mut *mut L2pSwarm,
) -> L2pResult {
    guard("l2p_swarm_new", || unsafe {
        if out.is_null() {
            return einval();
        }
        let key_s = match arg_str(key_hex) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let cfg_s = match arg_str(config_json) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let keypair = match parse_key(&key_s) {
            Ok(k) => k,
            Err(e) => return fail(LP2P_ERR, format!("l2p_swarm_new: {}", e)),
        };
        let cfg: Config = if cfg_s.trim().is_empty() {
            Config::default()
        } else {
            match serde_json::from_str(&cfg_s) {
                Ok(c) => c,
                Err(e) => return fail(LP2P_ERR, format!("l2p_swarm_new: invalid config json: {}", e)),
            }
        };
        let listen_addrs = cfg.listen.clone().unwrap_or_default();
        let rt = match make_runtime(&cfg) {
            Ok(r) => Arc::new(r),
            Err(e) => return fail(LP2P_ERR, format!("l2p_swarm_new: {}", e)),
        };
        let mut swarm = match rt.handle().block_on(build_swarm(keypair.clone(), &cfg)) {
            Ok(s) => s,
            Err(e) => return fail(LP2P_ERR, format!("l2p_swarm_new: {}", e)),
        };
        let gate = swarm.behaviour().gate.gate.clone();
        let local_peer_id = swarm.local_peer_id().to_string();
        for addr in listen_addrs {
            match parse_addr(&addr).and_then(|a| swarm.listen_on(a).map_err(|e| e.to_string())) {
                Ok(_) => {}
                Err(e) => return fail(LP2P_ERR, format!("l2p_swarm_new: listen '{}': {}", addr, e)),
            }
        }
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<Command>();
        let (ev_tx, ev_rx) = std::sync::mpsc::sync_channel::<String>(EVENT_QUEUE_CAP);
        let broker = StreamBroker::new(swarm.behaviour().stream.new_control(), rt.clone());
        broker.set_event_sender(ev_tx.clone());
        let validator: Arc<Mutex<Option<ValidatorEntry>>> = Arc::new(Mutex::new(None));
        let task = rt.spawn(run_task(swarm, cmd_rx, ev_tx, validator.clone()));
        *out = Box::into_raw(Box::new(L2pSwarm {
            cmd_tx,
            ev_rx: Mutex::new(ev_rx),
            next_id: AtomicU64::new(1),
            local_peer_id,
            broker,
            validator,
            rt,
            gate,
            task: Mutex::new(Some(task)),
        }));
        ok_null()
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_local_peer_id(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_swarm_local_peer_id", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        ok_str(&swarm.local_peer_id)
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_free(s: *mut L2pSwarm) {
    if s.is_null() {
        return;
    }
    unsafe {
        let swarm = Box::from_raw(s);
        let (ack_tx, ack_rx) = oneshot::channel::<()>();
        if swarm.cmd_tx.send(Command::Shutdown(ack_tx)).is_ok() {
            let _ = swarm.rt.handle().block_on(async {
                tokio::time::timeout(Duration::from_secs(5), ack_rx).await
            });
            if let Some(task) = swarm.task.lock().expect("l2p: task lock").take() {
                task.abort();
            }
        }
        drop(swarm);
    }
}

#[no_mangle]
pub extern "C" fn l2p_next_event(s: *mut L2pSwarm, timeout_ms: i64) -> L2pResult {
    guard("l2p_next_event", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let rx = swarm.ev_rx.lock().expect("l2p: event lock poisoned");
        let json = if timeout_ms < 0 {
            match rx.recv() {
                Ok(v) => v,
                Err(_) => return fail(LP2P_ERR, "l2p_next_event: event loop terminated".to_string()),
            }
        } else if timeout_ms == 0 {
            match rx.try_recv() {
                Ok(v) => v,
                Err(std::sync::mpsc::TryRecvError::Empty) => return ok_null(),
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    return fail(LP2P_ERR, "l2p_next_event: event loop terminated".to_string())
                }
            }
        } else {
            match rx.recv_timeout(Duration::from_millis(timeout_ms as u64)) {
                Ok(v) => v,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return ok_null(),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return fail(LP2P_ERR, "l2p_next_event: event loop terminated".to_string())
                }
            }
        };
        ok_str(&json)
    })
}

// ---------------------------------------------------------------------------
// exported API: network commands
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_listen(s: *mut L2pSwarm, addr: *const c_char, timeout_ms: i64) -> L2pResult {
    guard("l2p_listen", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let a = match arg_str(addr) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_blocking(swarm, "l2p_listen", timeout_ms, |id, reply| Command::Listen {
            addr: a.clone(),
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_listen_async(s: *mut L2pSwarm, addr: *const c_char) -> L2pResult {
    guard("l2p_listen_async", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let a = match arg_str(addr) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_async(swarm, |id, reply| Command::Listen {
            addr: a.clone(),
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_stop_listen(s: *mut L2pSwarm, addr: *const c_char) -> L2pResult {
    guard("l2p_stop_listen", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let a = match arg_str(addr) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_blocking(swarm, "l2p_stop_listen", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::StopListen { addr: a.clone(), pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_dial(s: *mut L2pSwarm, addr: *const c_char, timeout_ms: i64) -> L2pResult {
    guard("l2p_dial", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let a = match arg_str(addr) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_blocking(swarm, "l2p_dial", timeout_ms, |id, reply| Command::Dial {
            addr: a.clone(),
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_dial_async(s: *mut L2pSwarm, addr: *const c_char) -> L2pResult {
    guard("l2p_dial_async", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let a = match arg_str(addr) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_async(swarm, |id, reply| Command::Dial {
            addr: a.clone(),
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_disconnect(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_disconnect", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_disconnect: {}", e)),
        };
        send_blocking(swarm, "l2p_disconnect", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::Disconnect { peer, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_ping(s: *mut L2pSwarm, peer_id: *const c_char, timeout_ms: i64) -> L2pResult {
    guard("l2p_ping", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_ping: {}", e)),
        };
        send_blocking(swarm, "l2p_ping", timeout_ms, |id, reply| Command::Ping {
            peer,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_ping_async(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_ping_async", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_ping_async: {}", e)),
        };
        send_async(swarm, |id, reply| Command::Ping {
            peer,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_identify_peer(s: *mut L2pSwarm, peer_id: *const c_char, timeout_ms: i64) -> L2pResult {
    guard("l2p_identify_peer", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_identify_peer: {}", e)),
        };
        send_blocking(swarm, "l2p_identify_peer", timeout_ms, |id, reply| Command::Identify {
            peer,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_identify_peer_async(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_identify_peer_async", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_identify_peer_async: {}", e)),
        };
        send_async(swarm, |id, reply| Command::Identify {
            peer,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_identify_push(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_identify_push", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_identify_push: {}", e)),
        };
        send_blocking(swarm, "l2p_identify_push", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::IdentifyPush { peer, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_peer_info(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_peer_info", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_peer_info: {}", e)),
        };
        send_blocking(swarm, "l2p_peer_info", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::PeerInfo { peer, pending: Pending { id, reply } }
        })
    })
}

// ---------------------------------------------------------------------------
// exported API: state queries
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_swarm_connected_peers(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_swarm_connected_peers", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_swarm_connected_peers", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::Query { kind: QueryKind::ConnectedPeers, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_listen_addrs(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_swarm_listen_addrs", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_swarm_listen_addrs", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::Query { kind: QueryKind::ListenAddrs, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_external_addrs(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_swarm_external_addrs", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_swarm_external_addrs", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::Query { kind: QueryKind::ExternalAddrs, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_peer_topics(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_gossipsub_peer_topics", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_gossipsub_peer_topics", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::Query { kind: QueryKind::GossipsubTopics, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_routing_peers(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_swarm_routing_peers", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_swarm_routing_peers", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::Query { kind: QueryKind::RoutingPeers, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_network_info(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_swarm_network_info", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_swarm_network_info", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::Query { kind: QueryKind::NetworkInfo, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_nat_status(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_swarm_nat_status", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_swarm_nat_status", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::Query { kind: QueryKind::NatStatus, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_is_connected(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_swarm_is_connected", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let p = match arg_str(peer_id) { Ok(v) => v, Err(r) => return r };
        let peer = match parse_peer(&p) { Ok(v) => v, Err(e) => return fail(LP2P_ERR, format!("l2p_swarm_is_connected: {}", e)) };
        send_blocking(swarm, "l2p_swarm_is_connected", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::IsConnected { peer, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_add_peer_address(s: *mut L2pSwarm, peer_id: *const c_char, addr: *const c_char) -> L2pResult {
    guard("l2p_swarm_add_peer_address", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let p = match arg_str(peer_id) { Ok(v) => v, Err(r) => return r };
        let a = match arg_str(addr) { Ok(v) => v, Err(r) => return r };
        let peer = match parse_peer(&p) { Ok(v) => v, Err(e) => return fail(LP2P_ERR, format!("l2p_swarm_add_peer_address: {}", e)) };
        send_blocking(swarm, "l2p_swarm_add_peer_address", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::AddPeerAddress { peer, addr: a, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_swarm_dial_peer(s: *mut L2pSwarm, peer_id: *const c_char, timeout_ms: i64) -> L2pResult {
    guard("l2p_swarm_dial_peer", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let p = match arg_str(peer_id) { Ok(v) => v, Err(r) => return r };
        let peer = match parse_peer(&p) { Ok(v) => v, Err(e) => return fail(LP2P_ERR, format!("l2p_swarm_dial_peer: {}", e)) };
        send_blocking(swarm, "l2p_swarm_dial_peer", timeout_ms, |id, reply| {
            Command::DialPeer { peer, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_store_records(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_kad_store_records", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_kad_store_records", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::Query { kind: QueryKind::KadStoreRecords, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_mesh_peers(s: *mut L2pSwarm, topic: *const c_char) -> L2pResult {
    guard("l2p_gossipsub_mesh_peers", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let t = match arg_str(topic) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_gossipsub_mesh_peers", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::GossipsubMeshPeers { topic: t, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_peer_protocols(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_gossipsub_peer_protocols", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        send_blocking(swarm, "l2p_gossipsub_peer_protocols", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::GossipsubPeerProtocols { pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_blacklist(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_gossipsub_blacklist", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let p = match arg_str(peer_id) { Ok(v) => v, Err(r) => return r };
        let peer = match parse_peer(&p) { Ok(v) => v, Err(e) => return fail(LP2P_ERR, format!("l2p_gossipsub_blacklist: {}", e)) };
        send_blocking(swarm, "l2p_gossipsub_blacklist", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::GossipsubBlacklist { peer, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_add_explicit_peer(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_gossipsub_add_explicit_peer", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let p = match arg_str(peer_id) { Ok(v) => v, Err(r) => return r };
        let peer = match parse_peer(&p) { Ok(v) => v, Err(e) => return fail(LP2P_ERR, format!("l2p_gossipsub_add_explicit_peer: {}", e)) };
        send_blocking(swarm, "l2p_gossipsub_add_explicit_peer", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::GossipsubAddExplicit { peer, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_remove_explicit_peer(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_gossipsub_remove_explicit_peer", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let p = match arg_str(peer_id) { Ok(v) => v, Err(r) => return r };
        let peer = match parse_peer(&p) { Ok(v) => v, Err(e) => return fail(LP2P_ERR, format!("l2p_gossipsub_remove_explicit_peer: {}", e)) };
        send_blocking(swarm, "l2p_gossipsub_remove_explicit_peer", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::GossipsubRemoveExplicit { peer, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_set_validator(s: *mut L2pSwarm, cb: Option<L2pValidatorCb>, userdata: *mut c_void) -> L2pResult {
    guard("l2p_gossipsub_set_validator", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        *swarm.validator.lock().expect("l2p: validator lock") =
            cb.map(|cb| ValidatorEntry { cb, userdata: userdata as usize });
        ok_null()
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_clear_validator(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_gossipsub_clear_validator", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        *swarm.validator.lock().expect("l2p: validator lock") = None;
        ok_null()
    })
}

#[no_mangle]
pub extern "C" fn l2p_set_connection_gater(s: *mut L2pSwarm, cb: Option<L2pGateCb>, userdata: *mut c_void) -> L2pResult {
    guard("l2p_set_connection_gater", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        *swarm.gate.lock().expect("l2p: gate lock") =
            cb.map(|cb| GateEntry { cb, userdata: userdata as usize });
        ok_null()
    })
}

#[no_mangle]
pub extern "C" fn l2p_clear_connection_gater(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_clear_connection_gater", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        *swarm.gate.lock().expect("l2p: gate lock") = None;
        ok_null()
    })
}

#[no_mangle]
pub extern "C" fn l2p_multiaddr_valid(addr: *const c_char) -> L2pResult {
    guard("l2p_multiaddr_valid", || {
        match unsafe { arg_str(addr) } {
            Ok(s) => ok_str(&s.parse::<Multiaddr>().is_ok().to_string()),
            Err(r) => r,
        }
    })
}

#[no_mangle]
pub extern "C" fn l2p_peer_id_valid(peer_id: *const c_char) -> L2pResult {
    guard("l2p_peer_id_valid", || {
        match unsafe { arg_str(peer_id) } {
            Ok(s) => ok_str(&s.parse::<PeerId>().is_ok().to_string()),
            Err(r) => r,
        }
    })
}

#[no_mangle]
pub extern "C" fn l2p_peerstore_peer(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_peerstore_peer", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let p = match arg_str(peer_id) { Ok(v) => v, Err(r) => return r };
        let peer = match parse_peer(&p) { Ok(v) => v, Err(e) => return fail(LP2P_ERR, format!("l2p_peerstore_peer: {}", e)) };
        send_blocking(swarm, "l2p_peerstore_peer", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::PeerstorePeer { peer, pending: Pending { id, reply } }
        })
    })
}

// ---------------------------------------------------------------------------
// exported API: gossipsub
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_gossipsub_subscribe(s: *mut L2pSwarm, topic: *const c_char) -> L2pResult {
    guard("l2p_gossipsub_subscribe", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let t = match arg_str(topic) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_blocking(swarm, "l2p_gossipsub_subscribe", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::GossipsubSubscribe { topic: t.clone(), pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_unsubscribe(s: *mut L2pSwarm, topic: *const c_char) -> L2pResult {
    guard("l2p_gossipsub_unsubscribe", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let t = match arg_str(topic) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_blocking(swarm, "l2p_gossipsub_unsubscribe", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::GossipsubUnsubscribe { topic: t.clone(), pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_publish(
    s: *mut L2pSwarm,
    topic: *const c_char,
    data: *const u8,
    len: usize,
) -> L2pResult {
    guard("l2p_gossipsub_publish", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let t = match arg_str(topic) {
            Ok(v) => v,
            Err(r) => return r,
        };
        if len > 0 && data.is_null() {
            return einval();
        }
        let payload = if len == 0 {
            Vec::new()
        } else {
            std::slice::from_raw_parts(data, len).to_vec()
        };
        send_blocking(swarm, "l2p_gossipsub_publish", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::GossipsubPublish {
                topic: t.clone(),
                data: payload,
                pending: Pending { id, reply },
            }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_gossipsub_report_validation(
    s: *mut L2pSwarm,
    message_id_hex: *const c_char,
    propagation_source: *const c_char,
    acceptance: *const c_char,
) -> L2pResult {
    guard("l2p_gossipsub_report_validation", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let mh = match arg_str(message_id_hex) { Ok(v) => v, Err(r) => return r };
        let ps = match arg_str(propagation_source) { Ok(v) => v, Err(r) => return r };
        let acc = match arg_str(acceptance) { Ok(v) => v, Err(r) => return r };
        let message_id = match hex::decode(&mh) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_gossipsub_report_validation: invalid message id hex: {}", e)),
        };
        let propagation_source = match parse_peer(&ps) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_gossipsub_report_validation: {}", e)),
        };
        send_blocking(swarm, "l2p_gossipsub_report_validation", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::GossipsubReportValidation { message_id, propagation_source, acceptance: acc, pending: Pending { id, reply } }
        })
    })
}

// ---------------------------------------------------------------------------
// exported API: request-response
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_request(
    s: *mut L2pSwarm,
    peer_id: *const c_char,
    req: *const u8,
    len: usize,
    timeout_ms: i64,
) -> L2pResult {
    guard("l2p_request", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        if len > 0 && req.is_null() {
            return einval();
        }
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_request: {}", e)),
        };
        let payload = if len == 0 {
            Vec::new()
        } else {
            std::slice::from_raw_parts(req, len).to_vec()
        };
        send_blocking(swarm, "l2p_request", timeout_ms, |id, reply| Command::Request {
            peer,
            data: payload,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_request_async(
    s: *mut L2pSwarm,
    peer_id: *const c_char,
    req: *const u8,
    len: usize,
) -> L2pResult {
    guard("l2p_request_async", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        if len > 0 && req.is_null() {
            return einval();
        }
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_request_async: {}", e)),
        };
        let payload = if len == 0 {
            Vec::new()
        } else {
            std::slice::from_raw_parts(req, len).to_vec()
        };
        send_async(swarm, |id, reply| Command::Request {
            peer,
            data: payload,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_response(
    s: *mut L2pSwarm,
    channel_id: i64,
    resp: *const u8,
    len: usize,
) -> L2pResult {
    guard("l2p_response", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        if channel_id < 0 {
            return einval();
        }
        if len > 0 && resp.is_null() {
            return einval();
        }
        let payload = if len == 0 {
            None // decline (drop the channel)
        } else {
            Some(std::slice::from_raw_parts(resp, len).to_vec())
        };
        send_blocking(swarm, "l2p_response", LP2P_TIMEOUT_FOREVER, |id, reply| Command::Respond {
            channel: channel_id as u64,
            data: payload,
            pending: Pending { id, reply },
        })
    })
}

// ---------------------------------------------------------------------------
// exported API: kad DHT
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_kad_add_address(
    s: *mut L2pSwarm,
    peer_id: *const c_char,
    addr: *const c_char,
) -> L2pResult {
    guard("l2p_kad_add_address", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let a = match arg_str(addr) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_add_address: {}", e)),
        };
        send_blocking(swarm, "l2p_kad_add_address", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::KadAddAddress { peer, addr: a.clone(), pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_bootstrap(s: *mut L2pSwarm, timeout_ms: i64) -> L2pResult {
    guard("l2p_kad_bootstrap", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_blocking(swarm, "l2p_kad_bootstrap", timeout_ms, |id, reply| {
            Command::KadBootstrap { pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_bootstrap_async(s: *mut L2pSwarm) -> L2pResult {
    guard("l2p_kad_bootstrap_async", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_async(swarm, |id, reply| Command::KadBootstrap { pending: Pending { id, reply } })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_get_record(s: *mut L2pSwarm, key_hex: *const c_char, timeout_ms: i64) -> L2pResult {
    guard("l2p_kad_get_record", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let k = match arg_str(key_hex) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let key = match hex::decode(&k) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_get_record: invalid key hex: {}", e)),
        };
        send_blocking(swarm, "l2p_kad_get_record", timeout_ms, |id, reply| Command::KadGetRecord {
            key,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_get_record_async(s: *mut L2pSwarm, key_hex: *const c_char) -> L2pResult {
    guard("l2p_kad_get_record_async", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let k = match arg_str(key_hex) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let key = match hex::decode(&k) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_get_record_async: invalid key hex: {}", e)),
        };
        send_async(swarm, |id, reply| Command::KadGetRecord {
            key,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_put_record(
    s: *mut L2pSwarm,
    key_hex: *const c_char,
    val: *const u8,
    len: usize,
    timeout_ms: i64,
) -> L2pResult {
    guard("l2p_kad_put_record", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let k = match arg_str(key_hex) {
            Ok(v) => v,
            Err(r) => return r,
        };
        if len > 0 && val.is_null() {
            return einval();
        }
        let key = match hex::decode(&k) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_put_record: invalid key hex: {}", e)),
        };
        let value = if len == 0 {
            Vec::new()
        } else {
            std::slice::from_raw_parts(val, len).to_vec()
        };
        send_blocking(swarm, "l2p_kad_put_record", timeout_ms, |id, reply| Command::KadPutRecord {
            key,
            value,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_put_record_async(
    s: *mut L2pSwarm,
    key_hex: *const c_char,
    val: *const u8,
    len: usize,
) -> L2pResult {
    guard("l2p_kad_put_record_async", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let k = match arg_str(key_hex) {
            Ok(v) => v,
            Err(r) => return r,
        };
        if len > 0 && val.is_null() {
            return einval();
        }
        let key = match hex::decode(&k) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_put_record_async: invalid key hex: {}", e)),
        };
        let value = if len == 0 {
            Vec::new()
        } else {
            std::slice::from_raw_parts(val, len).to_vec()
        };
        send_async(swarm, |id, reply| Command::KadPutRecord {
            key,
            value,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_get_closest_peers(
    s: *mut L2pSwarm,
    peer_id: *const c_char,
    timeout_ms: i64,
) -> L2pResult {
    guard("l2p_kad_get_closest_peers", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_get_closest_peers: {}", e)),
        };
        send_blocking(swarm, "l2p_kad_get_closest_peers", timeout_ms, |id, reply| {
            Command::KadClosest { peer, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_get_closest_peers_async(s: *mut L2pSwarm, peer_id: *const c_char) -> L2pResult {
    guard("l2p_kad_get_closest_peers_async", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_get_closest_peers_async: {}", e)),
        };
        send_async(swarm, |id, reply| Command::KadClosest {
            peer,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_get_providers(
    s: *mut L2pSwarm,
    key_hex: *const c_char,
    timeout_ms: i64,
) -> L2pResult {
    guard("l2p_kad_get_providers", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let k = match arg_str(key_hex) { Ok(v) => v, Err(r) => return r };
        let key = match hex::decode(&k) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_get_providers: invalid key hex: {}", e)),
        };
        send_blocking(swarm, "l2p_kad_get_providers", timeout_ms, |id, reply| Command::KadGetProviders {
            key,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_get_providers_async(s: *mut L2pSwarm, key_hex: *const c_char) -> L2pResult {
    guard("l2p_kad_get_providers_async", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let k = match arg_str(key_hex) { Ok(v) => v, Err(r) => return r };
        let key = match hex::decode(&k) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_get_providers_async: invalid key hex: {}", e)),
        };
        send_async(swarm, |id, reply| Command::KadGetProviders {
            key,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_remove_address(
    s: *mut L2pSwarm,
    peer_id: *const c_char,
    addr: *const c_char,
) -> L2pResult {
    guard("l2p_kad_remove_address", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let p = match arg_str(peer_id) { Ok(v) => v, Err(r) => return r };
        let a = match arg_str(addr) { Ok(v) => v, Err(r) => return r };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_remove_address: {}", e)),
        };
        send_blocking(swarm, "l2p_kad_remove_address", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::KadRemoveAddress { peer, addr: a, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_start_providing(s: *mut L2pSwarm, key_hex: *const c_char) -> L2pResult {
    guard("l2p_kad_start_providing", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let k = match arg_str(key_hex) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let key = match hex::decode(&k) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_start_providing: invalid key hex: {}", e)),
        };
        send_blocking(swarm, "l2p_kad_start_providing", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::KadProvide { key, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_stop_providing(s: *mut L2pSwarm, key_hex: *const c_char) -> L2pResult {
    guard("l2p_kad_stop_providing", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let k = match arg_str(key_hex) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let key = match hex::decode(&k) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_kad_stop_providing: invalid key hex: {}", e)),
        };
        send_blocking(swarm, "l2p_kad_stop_providing", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::KadUnprovide { key, pending: Pending { id, reply } }
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_kad_set_mode(s: *mut L2pSwarm, mode: *const c_char) -> L2pResult {
    guard("l2p_kad_set_mode", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let m = match arg_str(mode) {
            Ok(v) => v,
            Err(r) => return r,
        };
        send_blocking(swarm, "l2p_kad_set_mode", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::KadSetMode { mode: m.clone(), pending: Pending { id, reply } }
        })
    })
}

// ---------------------------------------------------------------------------
// exported API: relay
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_relay_reserve(
    s: *mut L2pSwarm,
    relay_peer_id: *const c_char,
    timeout_ms: i64,
) -> L2pResult {
    guard("l2p_relay_reserve", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(relay_peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let relay_peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_relay_reserve: {}", e)),
        };
        send_blocking(swarm, "l2p_relay_reserve", timeout_ms, |id, reply| Command::RelayReserve {
            relay_peer,
            pending: Pending { id, reply },
        })
    })
}

#[no_mangle]
pub extern "C" fn l2p_relay_cancel(s: *mut L2pSwarm, relay_peer_id: *const c_char) -> L2pResult {
    guard("l2p_relay_cancel", || unsafe {
        let swarm = match swarm_ref(s) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let p = match arg_str(relay_peer_id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let relay_peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_relay_cancel: {}", e)),
        };
        send_blocking(swarm, "l2p_relay_cancel", LP2P_TIMEOUT_FOREVER, |id, reply| {
            Command::RelayCancel { relay_peer, pending: Pending { id, reply } }
        })
    })
}

// ---------------------------------------------------------------------------
// exported API: custom stream protocols
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_stream_handler_register(
    s: *mut L2pSwarm,
    protocol: *const c_char,
    cb: Option<L2pStreamCb>,
    userdata: *mut c_void,
) -> L2pResult {
    guard("l2p_stream_handler_register", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let proto = match arg_str(protocol) { Ok(v) => v, Err(r) => return r };
        let handler_id = swarm.broker.next_handler.fetch_add(1, Ordering::Relaxed) as i64;
        swarm.broker.handlers.lock().expect("l2p: broker lock")
            .insert(handler_id, HandlerEntry { protocol: proto.clone(), cb, userdata: userdata as usize });
        match swarm.broker.accept(proto) {
            Ok(incoming) => {
                swarm.rt.spawn(stream_acceptor(swarm.broker.clone(), handler_id, incoming));
                ok_str(&handler_id.to_string())
            }
            Err(e) => {
                swarm.broker.handlers.lock().expect("l2p: broker lock").remove(&handler_id);
                fail(LP2P_ERR, format!("l2p_stream_handler_register: {}", e))
            }
        }
    })
}

#[no_mangle]
pub extern "C" fn l2p_stream_handler_unregister(s: *mut L2pSwarm, handler_id: i64) -> L2pResult {
    guard("l2p_stream_handler_unregister", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        if swarm.broker.handlers.lock().expect("l2p: broker lock").remove(&handler_id).is_some() {
            ok_null()
        } else {
            fail(LP2P_ERR, format!("l2p_stream_handler_unregister: unknown handler {}", handler_id))
        }
    })
}

#[no_mangle]
pub extern "C" fn l2p_stream_open(
    s: *mut L2pSwarm,
    peer_id: *const c_char,
    protocol: *const c_char,
    timeout_ms: i64,
) -> L2pResult {
    guard("l2p_stream_open", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        let p = match arg_str(peer_id) { Ok(v) => v, Err(r) => return r };
        let proto = match arg_str(protocol) { Ok(v) => v, Err(r) => return r };
        let peer = match parse_peer(&p) {
            Ok(v) => v,
            Err(e) => return fail(LP2P_ERR, format!("l2p_stream_open: {}", e)),
        };
        let (tx, rx) = oneshot::channel();
        if swarm.broker.service_tx.send(ServiceCmd::Open { peer, protocol: proto, reply: tx }).is_err() {
            return fail(LP2P_ERR, "l2p_stream_open: stream service terminated".to_string());
        }
        let res = if timeout_ms < 0 {
            swarm.rt.handle().block_on(rx)
        } else {
            match swarm.rt.handle().block_on(async { tokio::time::timeout(Duration::from_millis(timeout_ms as u64), rx).await }) {
                Ok(r) => r,
                Err(_) => return fail(LP2P_ETIMEOUT, format!("l2p_stream_open: timeout ({} ms)", timeout_ms)),
            }
        };
        let op_tx = match res {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => return fail(LP2P_ERR, format!("l2p_stream_open: {}", e)),
            Err(_) => return fail(LP2P_ERR, "l2p_stream_open: stream service terminated".to_string()),
        };
        let stream_id = swarm.broker.next_stream.fetch_add(1, Ordering::Relaxed) as i64;
        swarm.broker.streams.lock().expect("l2p: broker lock").insert(stream_id, op_tx);
        ok_str(&stream_id.to_string())
    })
}

fn stream_op(
    swarm: &L2pSwarm,
    fname: &'static str,
    stream_id: i64,
    timeout_ms: i64,
    terminal: bool,
    make: impl FnOnce(oneshot::Sender<Result<Outcome, String>>) -> StreamOp,
) -> L2pResult {
    let tx = match swarm.broker.streams.lock().expect("l2p: broker lock").get(&stream_id).cloned() {
        Some(t) => t,
        None => return fail(LP2P_ERR, format!("{}: unknown stream {}", fname, stream_id)),
    };
    let (reply_tx, reply_rx) = oneshot::channel();
    if swarm.rt.handle().block_on(tx.send(make(reply_tx))).is_err() {
        return fail(LP2P_ERR, format!("{}: stream closed", fname));
    }
    let res = if timeout_ms < 0 {
        swarm.rt.handle().block_on(reply_rx)
    } else {
        match swarm.rt.handle().block_on(async { tokio::time::timeout(Duration::from_millis(timeout_ms as u64), reply_rx).await }) {
            Ok(r) => r,
            Err(_) => return fail(LP2P_ETIMEOUT, format!("{}: timeout ({} ms)", fname, timeout_ms)),
        }
    };
    if terminal {
        swarm.broker.streams.lock().expect("l2p: broker lock").remove(&stream_id);
    }
    match res {
        Ok(Ok(outcome)) => outcome_to_l2p(Ok(outcome)),
        Ok(Err(e)) => fail(LP2P_ERR, format!("{}: {}", fname, e)),
        Err(_) => fail(LP2P_ERR, format!("{}: stream closed", fname)),
    }
}

#[no_mangle]
pub extern "C" fn l2p_stream_read(s: *mut L2pSwarm, stream_id: i64, max: usize, timeout_ms: i64) -> L2pResult {
    guard("l2p_stream_read", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        stream_op(swarm, "l2p_stream_read", stream_id, timeout_ms, false, |reply| StreamOp::Read { max, reply })
    })
}

#[no_mangle]
pub extern "C" fn l2p_stream_write(
    s: *mut L2pSwarm,
    stream_id: i64,
    data: *const u8,
    len: usize,
    timeout_ms: i64,
) -> L2pResult {
    guard("l2p_stream_write", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        if len > 0 && data.is_null() {
            return einval();
        }
        let payload = if len == 0 { Vec::new() } else { std::slice::from_raw_parts(data, len).to_vec() };
        stream_op(swarm, "l2p_stream_write", stream_id, timeout_ms, false, |reply| StreamOp::Write { data: payload, reply })
    })
}

#[no_mangle]
pub extern "C" fn l2p_stream_close(s: *mut L2pSwarm, stream_id: i64) -> L2pResult {
    guard("l2p_stream_close", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        stream_op(swarm, "l2p_stream_close", stream_id, LP2P_TIMEOUT_FOREVER, true, |reply| StreamOp::Close { reply })
    })
}

#[no_mangle]
pub extern "C" fn l2p_stream_reset(s: *mut L2pSwarm, stream_id: i64) -> L2pResult {
    guard("l2p_stream_reset", || unsafe {
        let swarm = match swarm_ref(s) { Ok(v) => v, Err(r) => return r };
        stream_op(swarm, "l2p_stream_reset", stream_id, LP2P_TIMEOUT_FOREVER, true, |reply| StreamOp::Reset { reply })
    })
}

// ---------------------------------------------------------------------------
// exported API: freeing & errors
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn l2p_free_result(r: *mut L2pResult) {
    if r.is_null() {
        return;
    }
    unsafe {
        let result = &mut *r;
        if !result.errmsg.is_null() {
            drop(CString::from_raw(result.errmsg));
            result.errmsg = ptr::null_mut();
        }
        if !result.data.is_null() {
            let slice = ptr::slice_from_raw_parts_mut(result.data as *mut u8, result.len);
            drop(Box::from_raw(slice));
            result.data = ptr::null_mut();
        }
        result.len = 0;
        result.code = LP2P_OK;
    }
}

#[no_mangle]
pub extern "C" fn l2p_free_string(s: *mut c_char) {
    if !s.is_null() {
        unsafe { drop(CString::from_raw(s)) };
    }
}

#[no_mangle]
pub extern "C" fn l2p_free_bytes(p: *mut c_void, len: usize) {
    if p.is_null() {
        return;
    }
    unsafe {
        let slice = ptr::slice_from_raw_parts_mut(p as *mut u8, len);
        drop(Box::from_raw(slice));
    }
}

#[no_mangle]
pub extern "C" fn l2p_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| match &*slot.borrow() {
        Some(msg) => msg.as_ptr(),
        None => ptr::null(),
    })
}

