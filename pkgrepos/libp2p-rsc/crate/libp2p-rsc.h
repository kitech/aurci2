/*
 * libp2p-rsc.h - C API for the Rust libp2p crate (0.57.1), via the
 * libp2p-rsc package.  Full contract: /usr/share/doc/libp2p-rsc/detail.md
 * (source package ships detail.md next to the crate).
 *
 * Model: every swarm runs a background task; commands go in through the
 * API (blocking variants await the final result, `_async` variants return
 * a command_id string), and all completions are additionally delivered as
 * JSON events via l2p_next_event().
 *
 * Encodings: function binary args are raw bytes + len; event payloads are
 * base64 ("*_base64"); keys and kad keys are hex ("*_hex"); PeerId,
 * Multiaddr, topic and mode are UTF-8 strings.
 *
 * Naming: Cargo-internal library name is p2p_rsc; the installed files are
 * libp2p-rsc.so / libp2p-rsc.a (link with -lp2p-rsc).
 */
#ifndef LIBP2P_RSC_H
#define LIBP2P_RSC_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---- error codes (l2p_result.code) -------------------------------------- */

#define LP2P_OK         0   /* success */
#define LP2P_ERR       -1   /* failed (network/protocol/parse); errmsg set */
#define LP2P_EINVAL    -2   /* NULL handle/ptr or bad enum; errmsg NOT set */
#define LP2P_EPANIC    -3   /* Rust panic caught at FFI boundary; errmsg set */
#define LP2P_ETIMEOUT  -4   /* blocking wait timed out; errmsg set;
                            * the result is NOT lost: it still arrives as a
                            * {"type":"command_result"} event */
#define LP2P_ENOTSUP   -5   /* feature not enabled in this swarm (kad/gossipsub/
                            * identify); errmsg set */
#define LP2P_ENOTCONN  -6   /* peer not connected; errmsg set */

/* l2p_* timeout_ms argument: < 0 = wait forever (LP2P_TIMEOUT_FOREVER),
 * > 0 = wait that many milliseconds; 0 is only valid for l2p_next_event
 * (non-blocking poll). */
#define LP2P_TIMEOUT_FOREVER (-1)

/* ---- opaque handles ------------------------------------------------------ */

typedef struct l2p_swarm l2p_swarm;

/* ---- result struct (returned by value) ----------------------------------- */

typedef struct l2p_result {
    int64_t  code;    /* LP2P_* */
    char    *errmsg;  /* NULL on LP2P_OK / LP2P_EINVAL */
    void    *data;    /* see per-function table below; NULL unless noted */
    size_t   len;
} l2p_result;

/*
 * data/len semantics by function:
 *
 *   l2p_key_new / l2p_key_from_bytes   canonical hex private key (NUL-term.) len=strlen+1
 *   l2p_key_from_seed                 canonical hex private key (NUL-term.) len=strlen+1
 *   l2p_swarm_connected_peers          JSON array of peer ids             len=strlen+1
 *   l2p_swarm_listen_addrs             JSON array of multiaddrs           len=strlen+1
 *   l2p_swarm_external_addrs           JSON array of multiaddrs           len=strlen+1
 *   l2p_gossipsub_peer_topics          JSON object topic -> [peer ids]    len=strlen+1
 *   l2p_gossipsub_report_validation    "true"/"false" (消息是否在缓存中)  len=strlen+1
 *   l2p_kad_get_providers              JSON array of peer ids             len=strlen+1
 *   l2p_stream_handler_register       handler id decimal string           len=strlen+1
 *   l2p_stream_open                   stream id decimal string            len=strlen+1
 *   l2p_stream_read                   raw bytes                          len=bytes
 *   l2p_swarm_routing_peers            JSON array of peer ids             len=strlen+1
 *   l2p_swarm_network_info             JSON object of connection counters  len=strlen+1
 *   l2p_swarm_nat_status              JSON object of NAT/relay state      len=strlen+1
 *   l2p_key_new_secp256k1 / _ecdsa     canonical hex private key (NUL-term.) len=strlen+1
 *   l2p_key_peer_id                    PeerId string (NUL-terminated)      len=strlen+1
 *   l2p_swarm_local_peer_id            PeerId string (NUL-terminated)      len=strlen+1
 *   l2p_peer_info                      identify info JSON (NUL-terminated) len=strlen+1
 *   l2p_*_async                        command_id decimal string           len=strlen+1
 *   l2p_listen                         confirmed listen multiaddr          len=strlen+1
 *   l2p_ping                           RTT milliseconds decimal string     len=strlen+1
 *   l2p_identify_peer                  identify info JSON                  len=strlen+1
 *   l2p_kad_get_record                 record value raw bytes              len=bytes
 *   l2p_kad_get_closest_peers          JSON array of {peer_id,addrs}        len=strlen+1
 *   l2p_next_event                     JSON event; no event = data NULL    len=strlen+1
 *   everything else on success, and
 *   all functions on failure           data NULL                            len=0
 *
 * Ownership: l2p_free_result() releases errmsg and data and zeroes the
 * struct (reusable).  It must not be mixed with l2p_free_string /
 * l2p_free_bytes (double free).
 */

/* ---- dual-track error reporting ------------------------------------------
 * Besides l2p_result.errmsg (a copy you must free), the library keeps a
 * thread-local message readable with l2p_last_error() (no free needed;
 * invalidated by the next call on the same thread).  Format:
 *   "l2p_<fn>(...): <original error>"
 *   "l2p_<fn>: panic (bug, please report)"
 */

/* ---- identity keys (ed25519 only; hex = libp2p-identity protobuf
 *       encoding of the private key) --------------------------------------- */

l2p_result l2p_key_new(void);
l2p_result l2p_key_new_secp256k1(void);
l2p_result l2p_key_new_ecdsa(void);
l2p_result l2p_key_from_bytes(const char *hex);
l2p_result l2p_key_from_seed(const char *seed_hex);
l2p_result l2p_key_peer_id(const char *key_hex);

/* ---- swarm lifecycle ------------------------------------------------------
 * config_json: all fields optional ({"listen":[...], "enable_mdns":false,
 * "enable_kad":true, "kad_mode":"client" (client|server), "enable_identify":true,
 * "enable_ping":true, "enable_gossipsub":true,
 * "enable_request_response":false, "request_response_protocol":"/app/req/1",
 * "enable_relay_client":false, "enable_relay_server":false,
 * "enable_dcutr":true, "enable_autonat":true, "enable_upnp":true,
 * "agent_version":"l2p-app/1.0", "idle_connection_timeout_secs":0,
 * "ping_interval_secs":15, "gossipsub_heartbeat_ms":1000,
 * "gossipsub_mesh_n":6, "gossipsub_mesh_n_low":5, "gossipsub_mesh_n_high":12,
 * "gossipsub_max_transmit_size":1048576,
 * "gossipsub_validation_mode":"strict" (strict|permissive|anonymous|none),
 * "gossipsub_flood_publish":false, "gossipsub_validate_messages":false,
 * "kad_bootstrap_peers":["/ip4/1.2.3.4/tcp/4001/p2p/12D3Koo..."],
 * "kad_query_timeout_secs":60, "kad_parallelism":3,
 * "identify_interval_secs":300, "identify_cache_size":100,
 * "identify_hide_listen_addrs":false, "identify_push_listen_addr_updates":true,
 * "dial_concurrency_factor":8, "max_negotiating_inbound_streams":128,
 * "runtime_worker_threads":4, "runtime_max_blocking_threads":64,
 * "runtime_thread_name":"l2p", "runtime_thread_keep_alive_secs":10,
 * "tcp_ttl":64, "tcp_nodelay":true, "yamux_max_num_streams":8192,
 * "mdns_ttl_secs":360, "mdns_query_interval_secs":300, "mdns_enable_ipv6":false,
 * "autonat_timeout_secs":10, "autonat_boot_delay_secs":10,
 * "autonat_refresh_interval_secs":1800, "autonat_retry_interval_secs":60,
 * "autonat_use_connected":true, "autonat_confidence_max":3,
 * "security":"noise" (noise|tls),
 * "external_addresses":["/ip4/1.2.3.4/tcp/4001"],
 * "max_established_connections":256, "max_pending_incoming_per_source":8,
 * "max_pending_outgoing":64, "max_established_per_peer":4,
 * "max_established_incoming":128, "max_established_outgoing":128,
 * "max_memory_bytes":536870912}).
 * idle_connection_timeout_secs: 0 = no idle timeout.
 */

l2p_result l2p_swarm_new(const char *key_hex, const char *config_json,
                         l2p_swarm **out);
l2p_result l2p_swarm_local_peer_id(l2p_swarm *s);
void       l2p_swarm_free(l2p_swarm *s);            /* NULL-safe */
l2p_result l2p_next_event(l2p_swarm *s, int64_t timeout_ms);

/* ---- network commands -----------------------------------------------------
 * identify has no active request API (exchanged automatically on connect):
 * l2p_identify_peer returns the cached info or registers a pending waiter
 * for the next identify exchange.  l2p_ping waits for the next RTT sample
 * from the periodic ping behaviour.
 */

l2p_result l2p_listen(l2p_swarm *s, const char *addr, int64_t timeout_ms);
l2p_result l2p_listen_async(l2p_swarm *s, const char *addr);
l2p_result l2p_stop_listen(l2p_swarm *s, const char *addr);
l2p_result l2p_dial(l2p_swarm *s, const char *addr, int64_t timeout_ms);
l2p_result l2p_dial_async(l2p_swarm *s, const char *addr);
l2p_result l2p_disconnect(l2p_swarm *s, const char *peer_id);
l2p_result l2p_ping(l2p_swarm *s, const char *peer_id, int64_t timeout_ms);
l2p_result l2p_ping_async(l2p_swarm *s, const char *peer_id);
l2p_result l2p_identify_peer(l2p_swarm *s, const char *peer_id, int64_t timeout_ms);
l2p_result l2p_identify_peer_async(l2p_swarm *s, const char *peer_id);
l2p_result l2p_identify_push(l2p_swarm *s, const char *peer_id);
l2p_result l2p_peer_info(l2p_swarm *s, const char *peer_id);

/* ---- state queries (immediate) ------------------------------------------- */

l2p_result l2p_swarm_connected_peers(l2p_swarm *s);
l2p_result l2p_swarm_listen_addrs(l2p_swarm *s);
l2p_result l2p_swarm_external_addrs(l2p_swarm *s);
l2p_result l2p_gossipsub_peer_topics(l2p_swarm *s);
l2p_result l2p_swarm_routing_peers(l2p_swarm *s);
l2p_result l2p_swarm_network_info(l2p_swarm *s);
l2p_result l2p_swarm_nat_status(l2p_swarm *s);   /* {"autonat":..,"external_addrs":..,"relay_reservations":..} */
l2p_result l2p_swarm_is_connected(l2p_swarm *s, const char *peer_id);   /* "true"/"false" */
l2p_result l2p_swarm_add_peer_address(l2p_swarm *s, const char *peer_id, const char *addr);
l2p_result l2p_swarm_dial_peer(l2p_swarm *s, const char *peer_id, int64_t timeout_ms);
l2p_result l2p_kad_store_records(l2p_swarm *s);                          /* JSON array */
l2p_result l2p_gossipsub_mesh_peers(l2p_swarm *s, const char *topic);     /* JSON array */
l2p_result l2p_gossipsub_peer_protocols(l2p_swarm *s);                    /* JSON object */
l2p_result l2p_gossipsub_blacklist(l2p_swarm *s, const char *peer_id);
l2p_result l2p_gossipsub_add_explicit_peer(l2p_swarm *s, const char *peer_id);
l2p_result l2p_gossipsub_remove_explicit_peer(l2p_swarm *s, const char *peer_id);

/* GossipSub message validator (optional). The callback runs on the swarm task
 * thread: return quickly and do not call back into this library.
 * Return 1 = accept, 0 = reject, anything else = ignore.
 * Only effective with "gossipsub_validate_messages":true. */
typedef int32_t (*l2p_validator_cb)(void *userdata, const char *topic,
                                   const char *source, const uint8_t *data, size_t len);

l2p_result l2p_gossipsub_set_validator(l2p_swarm *s, l2p_validator_cb cb, void *userdata);
l2p_result l2p_gossipsub_clear_validator(l2p_swarm *s);
l2p_result l2p_multiaddr_valid(const char *addr);       /* "true"/"false" */
l2p_result l2p_peer_id_valid(const char *peer_id);      /* "true"/"false" */
l2p_result l2p_peerstore_peer(l2p_swarm *s, const char *peer_id);  /* JSON */

/* Connection gater (optional). The callback runs on the swarm task thread:
 * return quickly and do not call back into this library.
 * Return 0 to deny an inbound connection, anything else to accept. */
typedef int32_t (*l2p_gate_cb)(void *userdata, const char *remote_addr);

l2p_result l2p_set_connection_gater(l2p_swarm *s, l2p_gate_cb cb, void *userdata);
l2p_result l2p_clear_connection_gater(l2p_swarm *s);

/* ---- gossipsub (local, immediate) ---------------------------------------- */

l2p_result l2p_gossipsub_subscribe(l2p_swarm *s, const char *topic);
l2p_result l2p_gossipsub_unsubscribe(l2p_swarm *s, const char *topic);
l2p_result l2p_gossipsub_publish(l2p_swarm *s, const char *topic,
                                 const unsigned char *data, size_t len);
l2p_result l2p_gossipsub_report_validation(l2p_swarm *s, const char *message_id_hex,
                                          const char *propagation_source,
                                          const char *acceptance); /* accept|reject|ignore */

/* ---- request-response ------------------------------------------------------
 * Inbound requests arrive as {"type":"request_response_inbound",
 * "channel_id":N,"data_base64":...} events.  l2p_response() with
 * resp=NULL, len=0 declines (the channel is dropped; the requester sees a
 * broken stream).  Unanswered channels are dropped at l2p_swarm_free().
 */

l2p_result l2p_request(l2p_swarm *s, const char *peer_id,
                       const unsigned char *req, size_t len, int64_t timeout_ms);
l2p_result l2p_request_async(l2p_swarm *s, const char *peer_id,
                             const unsigned char *req, size_t len);
l2p_result l2p_response(l2p_swarm *s, int64_t channel_id,
                        const unsigned char *resp, size_t len);

/* ---- kad DHT ---------------------------------------------------------------
 * key_hex = hex of the raw record key bytes.
 */

l2p_result l2p_kad_add_address(l2p_swarm *s, const char *peer_id, const char *addr);
l2p_result l2p_kad_bootstrap(l2p_swarm *s, int64_t timeout_ms);
l2p_result l2p_kad_bootstrap_async(l2p_swarm *s);
l2p_result l2p_kad_get_record(l2p_swarm *s, const char *key_hex, int64_t timeout_ms);
l2p_result l2p_kad_get_record_async(l2p_swarm *s, const char *key_hex);
l2p_result l2p_kad_put_record(l2p_swarm *s, const char *key_hex,
                              const unsigned char *val, size_t len, int64_t timeout_ms);
l2p_result l2p_kad_put_record_async(l2p_swarm *s, const char *key_hex,
                                    const unsigned char *val, size_t len);
l2p_result l2p_kad_get_closest_peers(l2p_swarm *s, const char *peer_id, int64_t timeout_ms);
l2p_result l2p_kad_get_closest_peers_async(l2p_swarm *s, const char *peer_id);
l2p_result l2p_kad_get_providers(l2p_swarm *s, const char *key_hex, int64_t timeout_ms);
l2p_result l2p_kad_get_providers_async(l2p_swarm *s, const char *key_hex);
l2p_result l2p_kad_remove_address(l2p_swarm *s, const char *peer_id, const char *addr);
l2p_result l2p_kad_start_providing(l2p_swarm *s, const char *key_hex);
l2p_result l2p_kad_stop_providing(l2p_swarm *s, const char *key_hex);
l2p_result l2p_kad_set_mode(l2p_swarm *s, const char *mode); /* "server"/"client" */

/* ---- relay ------------------------------------------------------------------
 * l2p_relay_reserve dials the relay and completes when the reservation is
 * accepted (relay client event).  l2p_relay_cancel disconnects from the
 * relay peer (the client API has no explicit cancel).
 */

l2p_result l2p_relay_reserve(l2p_swarm *s, const char *relay_peer_id, int64_t timeout_ms);
l2p_result l2p_relay_cancel(l2p_swarm *s, const char *relay_peer_id);

/* ---- custom stream protocols -----------------------------------------------
 * Inbound callback: runs on a dedicated dispatch thread, never on the swarm
 * task. Return quickly; do I/O with l2p_stream_*(). The string arguments are
 * only valid during the callback.
 * Inbound streams are also delivered as
 * {"type":"stream_inbound","peer_id":...,"protocol":...,"stream_id":N}.
 * l2p_stream_read returns raw bytes; l2p_stream_handler_register returns the
 * handler id and l2p_stream_open the stream id (both decimal strings).
 */

typedef void (*l2p_stream_cb)(void *userdata, const char *peer_id,
                             const char *protocol, int64_t stream_id);

l2p_result l2p_stream_handler_register(l2p_swarm *s, const char *protocol,
                                      l2p_stream_cb cb, void *userdata);
l2p_result l2p_stream_handler_unregister(l2p_swarm *s, int64_t handler_id);
l2p_result l2p_stream_open(l2p_swarm *s, const char *peer_id,
                          const char *protocol, int64_t timeout_ms);
l2p_result l2p_stream_read(l2p_swarm *s, int64_t stream_id,
                          size_t max, int64_t timeout_ms);
l2p_result l2p_stream_write(l2p_swarm *s, int64_t stream_id,
                            const unsigned char *data, size_t len, int64_t timeout_ms);
l2p_result l2p_stream_close(l2p_swarm *s, int64_t stream_id);
l2p_result l2p_stream_reset(l2p_swarm *s, int64_t stream_id);

/* ---- freeing & errors (all NULL-safe) ------------------------------------- */

void       l2p_free_result(l2p_result *r);
void       l2p_free_string(char *s);
void       l2p_free_bytes(void *p, size_t len);
const char *l2p_last_error(void);

#ifdef __cplusplus
}
#endif

#endif /* LIBP2P_RSC_H */
