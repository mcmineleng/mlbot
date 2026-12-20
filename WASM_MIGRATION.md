# mlbot 纯 Wasm 插件改造 — 进度与契约（实验期）

> 状态：**骨架已落地，未编译验证**（沙箱无 Rust 工具链）。请本地 `cargo build` 校验。

## 已完成

- 子进程插件模型**整体废弃**：旧 `plugin.rs` 备份为 `plugin_subprocess_legacy.rs.bak`（不参与编译）。
- `daemon/src/plugin.rs` → 纯 Wasm `PluginManager`，公共 API 与旧版一致
  (`new/start_all/start_by_id/stop_one/reload_one/restart_one/shutdown_all/is_owned_pid`)，
  `main.rs`/`server.rs` 调用点无需改。`is_owned_pid` 恒 `false`。
- `daemon/src/wasm/engine.rs`：全局唯一 `Engine`（Cranelift JIT + cache + epoch 打断 + 栈上限），
  `ModuleCache`（编译一次进程级缓存，restart 不重编译；预留 AOT `deserialize`），
  `WasmPlugin` = **一插件一 Store**（`drop` Store 即真卸载）。
- `daemon/src/wasm/host.rs`：WASI 全权限授予（fs/sockets/env/stdio，插件目录 preopen `/plugin`），
  注入 `mlbot` 命名空间宿主函数；进程函数 `spawn/wait/kill` 返回**真 PID**（裸 `fork` 故意不暴露）。
  `host_exec`(=`exec_self`) / `host_plugin_exec` 为**危险函数**，仅打 WARN 不拦截。
- `daemon/src/wasm/abi.rs`：UMO 主键、`InMessage`/`InCommand`（接收大写组件）、
  `OutMessage`（发送小写组件）、事件信封、`MsgStoreRecord`（receive/send 存储信封）、
  `RegisterDecl`、`QueryCond`。
- `plugins/sdk/`：Rust 插件 SDK（`host_*` 绑定 + `plugin_main!`/`plugin_events!`/`plugin_bus_handler!` 宏）。
- `plugins/webui/`：改为 Wasm 示例插件（注册 `/hello` + 声明 http 根路由），manifest 指向 `plugin.wasm`。

## 关键口径

- 安全**只防插件缺陷**（Trap→Err，不连累宿主；epoch 打断死循环），**不防权限**（全授予）。
- UMO `platform:message_type:session_id`，本版仅 `onebotv11`。
- 接收组件大写 `Plain/At/Image`，发送组件小写 `plain/at/image`。
- 字符串跨边界：`ptr(i64)+len(i32)`；宿主返回串打包为 `(len<<32)|ptr`，空串→0。
- `host_exec` / `plugin_exec` 危险：README 必须写明“确认知道自己在干什么再调用”。
- 控制接口（WS/mlbotctl、启停、config、KV、log/message 查询）保留在 `ws.rs`/`server.rs`，
  与插件运行载体解耦；WS 侧免注册收全部事件，config/KV 查询显式指定 scope/target。

## 未完成 / TODO（下一步）

1. **编译验证**：本地 `cargo build`（daemon 依赖 wasmtime 28，特性 cache/cranelift/component-model/async）。
2. `host.rs::write_return_str` 仍是空实现 → 返回字符串给插件不可用；需落地返回值回写
   （建议：宿主持有 per-call 返回缓冲区，把 ptr/len 写进 Wasm 线性内存或用 wasi:io 流）。
3. `engine.rs::dispatch_event` / `call_with_str` 为 TODO 桩 → 事件投递链路未通。
4. `plugin.rs::stop_one` 目前靠 `stop_flag` + 全局 epoch 递增打断，**未调用插件 `plugin_stop`**
   （Store 在线程内，需经 epoch 回调或 channel 让线程内先 call_stop 再 drop Store）。
5. `reload_one` 仅打日志，未真正调 `plugin_reload`。
6. 存储层（`log.store` NDJSON 定期批写 / `message.ram_store` 三模式 / `message.store` 直通落盘
   + receive/send 信封）与匹配查询：未实现。
7. HTTP/WS 路由注册（覆盖/模糊/强制）与 `wasi:http/incoming-handler`、自定义 `mlbot:websocket` WIT：未实现。
8. UDS over WS tunnel：未实现（TCP/UDP 用原生 wasi:sockets，已授予）。
9. webui 的 HTTP 应答（Hello MLBot + Basic Auth）待 wasi:http 接好后补全。
10. README 危险函数告示、config 改名 `connect.event`→`connect.control`。

## 本地验证建议

```bash
cd daemon && cargo build            # 校验宿主侧 wasmtime 集成
rustup target add wasm32-wasip2
cd ../plugins/sdk && cargo build --target wasm32-wasip2 --release
cd ../webui   && cargo build --target wasm32-wasip2 --release
# 产物 plugins/webui/target/wasm32-wasip2/release/webui.wasm -> 重命名为 plugin.wasm 放进插件目录
```
