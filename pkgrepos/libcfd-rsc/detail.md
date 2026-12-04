# libcfd-rsc 需求与设计记录

基于 crate [`libcfd` 0.3.1](https://github.com/apersomany/libcfd)（Apache-2.0）。
上游是 Cloudflare Tunnel 客户端库，提供 QUIC / HTTP/2 edge 传输、
Quick Tunnel / Named Tunnel、HTTP/WebSocket/TCP origin 抽象。

## 0. 两个阶段

- **Step A（本次）**：只做打包骨架。产出 `libcfd-rsc.so`（cdylib）与
  `libcfd-rsn.so`（dylib），并把上游 5 个 examples 编译成可执行文件安装。
  上游没有 C ABI，因此本阶段 cdylib 暂无导出 C 符号，也不安装头文件与 `.pc`。
- **Step B（下一次）**：新增 `extern "C"` 封装 crate，暴露 `EdgeConnector` /
  `Transport` / `QuickTunnel` / `NamedTunnel` / `HttpOrigin` / `StreamOrigin` /
  responder 等，补 `libcfd-rsc.h` 与 `libcfd-rsc.pc`。

## 1. 命名

- 包名：`libcfd-rsc`
- 库文件：`libcfd-rsc.so`（cdylib，C ABI）/ `libcfd-rsn.so`（dylib，Rust ABI）
- Cargo 内部 crate 名保持 `libcfd`，产物是 `liblibcfd.so`（Cargo 的 `lib` 前缀
  叠加包名 `libcfd`）；构建时 `cp` 成安装名，**不改 `[lib] name`**，以免 dylib
  的 Rust crate 身份从 `libcfd` 变成别的名字。
- SONAME：两遍 `.so` 构建后都用 `patchelf --set-soname` 对齐安装名。
- Step A 不安装 `.h` / `.pc`；Step B 补。

## 2. 为什么三遍构建

1. **cdylib 遍**：C ABI 动态库。
2. **dylib 遍**：Rust ABI 动态库。
3. **examples 遍**：上游 5 个 examples 要链接 `libcfd` 的 rlib；而
   `crate-type = ["cdylib"]` 不产生可链接 rlib（cargo#6659），所以 examples
   必须单独用默认 crate-type（rlib）构建。
4. Cargo 禁止同一 crate 同时声明 `crate-type = ["cdylib","dylib"]`，前两遍
   也只能分开。

上游 `crates/libcfd/Cargo.toml` **没有 `[lib]` 段、也没有 `crate-type`**，
所以每遍都从备份恢复原 manifest，再追加 `[lib]`：

| 遍 | manifest | 产物 |
|---|---|---|
| cdylib | 追加 `[lib] crate-type=["cdylib"]` | `target/release/liblibcfd.so` |
| dylib | 追加 `[lib] crate-type=["dylib"]` | `target/release/liblibcfd.so` |
| examples | 恢复原 manifest（默认 rlib） | `target/release/examples/*` |

三遍共用 `$srcdir/target`；crate-type 参与 Cargo fingerprint，会重编顶层
crate，依赖复用。

## 3. 构建与安装

- `source=("libcfd::git+https://github.com/apersomany/libcfd.git#tag=${pkgver}")`
- features：默认 `quick-tunnel named-tunnel quic-edge h2-edge`，再显式加
  `axum-origin`，覆盖全部 5 个 examples 的 `required-features`。
- `CARGO_PROFILE_RELEASE_STRIP=debuginfo`：上游 manifest 没设 strip，这里显式
  保留 dylib 的符号与 `.rustc`；`options=('!strip')` 阻止 makepkg 二次 strip。
- `package()` 对 cdylib 与 examples 执行 `strip --strip-unneeded`；dylib 不 strip。
- 依赖：`depends=('glibc' 'gcc-libs')`；`makedepends=('rust' 'cargo' 'git'
  'gcc' 'patchelf')`。
- `libcfd-rpc` 有 `pregenerated/` capnp 代码，`build.rs` 检测不到 `capnp` 时
  直接复制，故不需要 `capnproto`。
- 默认传输用 `quinn` + `rustls/ring`（纯 Rust），不需要 OpenSSL。

## 4. examples 安装

| 上游 example | 安装到 |
|---|---|
| `quick_tunnel` | `/usr/bin/libcfd-quick-tunnel` |
| `h2_tunnel` | `/usr/bin/libcfd-h2-tunnel` |
| `named_tunnel` | `/usr/bin/libcfd-named-tunnel` |
| `origin_ws_tcp` | `/usr/bin/libcfd-origin-ws-tcp` |
| `axum_tunnel` | `/usr/bin/libcfd-axum-tunnel` |

这些是上游示例程序，运行需要网络（Quick Tunnel 会请求 trycloudflare.com；
Named Tunnel 需要 token/credentials）。打包只保证编译与安装，不在构建期运行。

## 5. 安装清单

```
/usr/lib/libcfd-rsc.so
/usr/lib/libcfd-rsn.so
/usr/bin/libcfd-quick-tunnel
/usr/bin/libcfd-h2-tunnel
/usr/bin/libcfd-named-tunnel
/usr/bin/libcfd-origin-ws-tcp
/usr/bin/libcfd-axum-tunnel
```

## 6. 风险与静态核对

- 未下载/编译，运行时 ABI、SONAME、示例链接未验证。
- 构建后应检查：
  - `readelf -d usr/lib/libcfd-rsc.so | grep SONAME` → `libcfd-rsc.so`
  - `readelf -d usr/lib/libcfd-rsn.so | grep SONAME` → `libcfd-rsn.so`
  - `readelf -S usr/lib/libcfd-rsn.so | grep .rustc` 存在
  - `ldd` 无 openssl
  - 5 个 `/usr/bin/libcfd-*` 都存在且可执行
- Step A 暂不加入 CI 包列表；首次构建通过后再加。

## 7. Step B 预告

新增 C ABI 封装 crate（`crate/`），产出真正的 C API：隧道创建/运行、edge
连接器、Transport 选择、HTTP/WebSocket/TCP origin 回调、responder 生命周期、
错误码与线程模型；同时补 `libcfd-rsc.h`、`libcfd-rsc.pc`，复用本包的两遍
`.so` 构建方式。具体契约在 Step B 单独评审。
