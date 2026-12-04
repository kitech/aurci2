# libcfd-rsc 需求与设计记录

基于 crate [`libcfd` 0.3.1](https://github.com/apersomany/libcfd)（Apache-2.0）。
上游是 Cloudflare Tunnel 客户端库，提供 QUIC / HTTP/2 edge 传输、
Quick Tunnel / Named Tunnel、HTTP/WebSocket/TCP origin 抽象。

本包同时产出两套 ABI：

- `libcfd-rsc.so`：本仓库 `crate/` 中的 C ABI 封装（cdylib）。
- `libcfd-rsn.so`：上游 crate 自身的 Rust ABI dylib（crate 身份仍是 `libcfd`）。

## 1. 命名与产物

| 产物 | 来源 | 用途 |
|---|---|---|
| `libcfd-rsc.so` | `crate/`（Cargo lib 名 `cfd_rsc`） | C ABI |
| `libcfd-rsn.so` | 上游 `crates/libcfd`，`crate-type=["dylib"]` | Rust ABI |
| `libcfd-rsc.h` | `crate/libcfd-rsc.h` | C 头文件 |
| `libcfd-rsc.pc` | `crate/libcfd-rsc.pc` | pkg-config |
| `/usr/bin/libcfd-*` | 上游 examples | 示例程序 |

- 上游 crate 名是 `libcfd`，Cargo 产物是 `liblibcfd.so`；构建时 `cp` 成
  `libcfd-rsn.so`，**不改上游 `[lib] name`**，以免 dylib 的 Rust crate
  身份改变。
- wrapper crate 的 `[lib] name = "cfd_rsc"`，产物 `libcfd_rsc.so`，`cp` 成
  `libcfd-rsc.so`。
- 两个 `.so` 构建后都用 `patchelf --set-soname` 对齐安装名。
- 不使用 `.a` / `.rlib` 作为安装产物。

## 2. 三遍构建

上游 `crates/libcfd/Cargo.toml` 没有 `[lib]` 段，也没有 `crate-type`。
构建时每遍从备份恢复 manifest，再按需追加：

| 遍 | 工作目录 / manifest | 产物 |
|---|---|---|
| 1. wrapper cdylib | `$srcdir/libcfd-capi`（复制自 `crate/`） | `target-capi/release/libcfd_rsc.so` |
| 2. 上游 dylib | 上游 manifest 追加 `[lib] crate-type=["dylib"]` | `target/release/liblibcfd.so` |
| 3. 上游 examples | 恢复默认 rlib | `target/release/examples/*` |

要点：

- wrapper 以路径依赖 `../libcfd/crates/libcfd` 引用上游源码；复制到
  `$srcdir/libcfd-capi` 后正好解析到 `$srcdir/libcfd`。
- wrapper 使用独立 `$srcdir/target-capi`；上游 dylib/examples 共用
  `$srcdir/target`。
- `crate-type=["cdylib"]` 不产生可链接 rlib（cargo#6659），所以 examples
  必须单独用默认 rlib 构建。
- Cargo 禁止同一 crate 同时声明 `["cdylib","dylib"]`，因此 wrapper 与上游
  dylib 必须分开。
- 上游 examples 的 `required-features` 由默认 features +
  `axum-origin` 覆盖。

## 3. C ABI 契约

头文件：`/usr/include/libcfd-rsc.h`。

### 3.1 返回值

`struct cfd_result { int64_t code; char *errmsg; void *data; size_t len; }`

- `CFD_OK`：成功；`data` 为 NULL（`len==0`）或以 NUL 结尾的字符串，
  `len` 含结尾 NUL。
- `CFD_ERR`：网络/隧道/origin 错误；`errmsg` 有值。
- `CFD_EINVAL`：参数错误；不设置 `errmsg`，并清空 `cfd_last_error()`。
- `CFD_EPANIC`：FFI 边界捕获到 Rust panic（bug）。
- `errmsg` / `data` 由库分配，统一用 `cfd_free_result()` 释放；每个结果只释放一次。
- `cfd_last_error()` 返回线程本地借用指针，下一次同线程调用后失效，
  调用方不得释放。

### 3.2 句柄

```c
cfd_result cfd_quick_tunnel_create(const cfd_quick_tunnel_options *, cfd_tunnel **);
cfd_result cfd_named_tunnel_from_file(const char *path, cfd_tunnel **);
cfd_result cfd_named_tunnel_from_token(const char *token, cfd_tunnel **);
void       cfd_tunnel_free(cfd_tunnel *);

cfd_result cfd_origin_new(cfd_http_handler, void *userdata, cfd_origin **);
cfd_result cfd_origin_set_websocket(cfd_origin *, cfd_ws_handler, void *userdata);
cfd_result cfd_origin_set_tcp(cfd_origin *, cfd_tcp_handler, void *userdata);
void       cfd_origin_free(cfd_origin *);

cfd_result cfd_connector_new(const cfd_edge_options *, cfd_connector **);
void       cfd_connector_free(cfd_connector *);

cfd_result cfd_stop_new(cfd_stop **);
void       cfd_stop_fire(cfd_stop *);
void       cfd_stop_free(cfd_stop *);

cfd_result cfd_run(cfd_connector *, cfd_tunnel *, cfd_origin *, cfd_stop *);
```

- `cfd_quick_tunnel_create` 与 `cfd_run` 使用库内全局 Tokio runtime 并阻塞；
  从 Tokio 上下文（包括 origin 回调）调用会返回 `CFD_ERR`。
- `cfd_named_tunnel_from_*` 不访问网络、不阻塞。
- `cfd_run` 在 `cfd_stop_fire` 或永久错误时返回；句柄必须存活到返回。
- stop token 使用 `watch::Sender<bool>` + `send_replace(true)`：
  即使 `cfd_stop_fire` 发生在 `cfd_run` 之前，状态也会保留，
  后续 `subscribe()` 能看到 `true`。
- `cfd_tunnel_url` 对 Named Tunnel 返回成功且 `data==NULL`（没有公开 URL）。
- `cfd_tunnel_identifier` / `cfd_tunnel_account_tag` 对两种隧道都有效。

### 3.3 EdgeOptions / Transport

`cfd_edge_options` 零初始化即默认值：

- `transport`：`CFD_TRANSPORT_AUTO`（默认）/ `QUIC` / `H2`。
- `connect_timeout_ms` / `backoff_ms` / `grace_period_ms`：0 表示默认
  （15000 / 1000 / 30000 ms）。
- `maximum_quic_failures`：0 表示默认 5；1..255 显式；负数非法。
- `ca_cert_pem`、`configuration_json`：按 `ptr + len` 复制；NULL 使用默认。
- `on_connected`、`on_remote_configuration` 在 Tokio worker 线程调用，
  不得阻塞；`hostnames`/`services` 数组只在回调期间有效。

### 3.4 回调、线程与 body

- HTTP / WebSocket / TCP 回调都在 Tokio worker 线程执行，**禁止阻塞**。
  回调可能并发执行，`userdata` 与回调访问的数据必须线程安全；回调不得
  抛出 C++ 异常或跨 C ABI unwind。
- 请求 body 在调用 C 回调之前整体读入内存，上限 **64 MiB**；超过上限
  直接失败，不调用回调。
- `cfd_http_request` 的 `method` / `uri` / headers / body 只在回调期间
  有效，需要保留时必须复制。
- `cfd_header` 的值是 NUL 结尾字符串；不可打印字节按 UTF-8 lossy 处理。
- responder 单次使用，可在任意单一线程使用、可在回调返回后使用；同一个
  responder 不得并发调用。由 `cfd_http_respond`/`cfd_http_fail`（以及
  ws/tcp 对应函数）消费并释放。
- 重复使用同一 responder，或使用已消费的指针，属于未定义行为。
- responder 一直不使用会让请求挂到隧道关闭，并泄漏该 responder 分配。

### 3.5 HTTP / WebSocket / TCP

```c
void cfd_http_respond(cfd_http_responder *, int status,
                      const cfd_header *, size_t, const uint8_t *, size_t);
void cfd_http_fail(cfd_http_responder *, const char *);

void cfd_ws_upgrade(cfd_ws_responder *, const cfd_header *, size_t, cfd_stream *);
void cfd_ws_fail(cfd_ws_responder *, const char *);

void cfd_tcp_stream(cfd_tcp_responder *, cfd_stream *);
void cfd_tcp_fail(cfd_tcp_responder *, const char *);
```

- `cfd_ws_upgrade` 固定返回 101；调用方通过 headers 提供
  `Sec-WebSocket-Accept` 等响应头。
- `cfd_websocket_accept(key)` 计算 `Sec-WebSocket-Accept`，结果为 NUL
  结尾字符串。
- `cfd_tcp_stream` 直接把原始字节流交给 transport；代理 ack 由 transport
  负责。

### 3.6 流

```c
cfd_result cfd_stream_from_tcp_fd(int fd, cfd_stream **out);
void       cfd_stream_free(cfd_stream *);
```

- 只接受已连接、拥有所有权的 TCP fd；调用成功取得所有权后，fd 在 stream
  释放时关闭，`set_nonblocking`/`from_std` 失败也会关闭；参数校验失败
  （`out==NULL`、`fd<0`）或缺少 Tokio 上下文时不触碰 fd。
- 内部执行 `from_raw_fd` → `set_nonblocking(true)` → `TcpStream::from_std`
  → `tokio_util::compat::TokioAsyncReadCompatExt::compat()` →
  `libcfd::Stream::from_io`。
- 需要 Tokio runtime 上下文，因此应在 origin 回调内调用。
- stream 被 `cfd_ws_upgrade` / `cfd_tcp_stream` 消费；不使用时用
  `cfd_stream_free` 释放。

## 4. 构建与安装

- `source=("libcfd::git+https://github.com/apersomany/libcfd.git#tag=${pkgver}")`
- features：默认 `quick-tunnel named-tunnel quic-edge h2-edge`，再显式加
  `axum-origin`。
- `CARGO_PROFILE_RELEASE_STRIP=debuginfo`：保留 dylib 的符号与 `.rustc`；
  `options=('!strip')` 阻止 makepkg 二次 strip。
- `package()` 对 `libcfd-rsc.so` 与 examples 执行 `strip --strip-unneeded`；
  `libcfd-rsn.so` 不 strip。
- 依赖：`depends=('glibc' 'gcc-libs')`；`makedepends=('rust' 'cargo' 'git'
  'gcc' 'patchelf')`。
- `libcfd-rpc` 有 `pregenerated/` capnp 代码，`build.rs` 检测不到 `capnp` 时
  直接复制，故不需要 `capnproto`。
- 默认传输用 `quinn` + `rustls/ring`（纯 Rust），不需要 OpenSSL。

安装清单：

```
/usr/lib/libcfd-rsc.so
/usr/lib/libcfd-rsn.so
/usr/include/libcfd-rsc.h
/usr/lib/pkgconfig/libcfd-rsc.pc
/usr/bin/libcfd-quick-tunnel
/usr/bin/libcfd-h2-tunnel
/usr/bin/libcfd-named-tunnel
/usr/bin/libcfd-origin-ws-tcp
/usr/bin/libcfd-axum-tunnel
```

examples 运行需要网络（Quick Tunnel 会请求 trycloudflare.com；Named Tunnel
需要 token/credentials）。打包只保证编译与安装，不在构建期运行。

## 5. 风险与静态核对

- 未下载/编译，运行时 ABI、SONAME、示例链接、wrapper 实际构建均未验证。
- 构建后应检查：
  - `readelf -d usr/lib/libcfd-rsc.so | grep SONAME` → `libcfd-rsc.so`
  - `readelf -d usr/lib/libcfd-rsn.so | grep SONAME` → `libcfd-rsn.so`
  - `readelf -S usr/lib/libcfd-rsn.so | grep .rustc` 存在
  - `nm -D usr/lib/libcfd-rsc.so | grep ' cfd_'` 包含头文件中的全部符号
  - `pkg-config --libs --cflags libcfd-rsc` 正常
  - `ldd` 无 openssl
  - 5 个 `/usr/bin/libcfd-*` 都存在且可执行
- 头文件与 Rust 导出符号必须逐一对齐；新增 API 时同步更新
  `crate/src/lib.rs`、`crate/libcfd-rsc.h` 和本文件。
- 首次构建通过后再加入 CI 包列表。
