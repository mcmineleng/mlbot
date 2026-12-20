//! 万能 socket 服务：真正的 WebSocket over UDS/TCP，统一根端点（不再按 path 分流）。
//! - 文本帧：一条 WS Text message 承载 `{"type":"event","data":<Envelope>}` 或
//!   `{"type":"onebot:v11","data":<OB11帧>}`（顶层严格两字段，回包同理）。
//! - 二进制帧：16 字节裸 UUID + 归档字节，仅用于流式安装。
//! 负责：插件注册、HTTP/WS 回包关联、action 响应回收、事件广播入口、
//! 流式安装会话、插件管理控制、框架生命周期信号。

use crate::log;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

use crate::bus::Bus;
use crate::codec;
use crate::install_stream::{InstallFailure, InstallManager};
use crate::net::Listener;
use crate::pluginsock::PluginSockAlloc;
use crate::proto::{
    CtlCmd, CtlResp, Envelope, HttpReady, InstallBeginResp, InstallEnd, InstallResp, PluginCtl,
    PluginCtlResp, RegisterOk, StorageReq, StorageResp,
};
use crate::storage::{self, Action as StorageAction, Kind as StorageKind};

/// 框架自身生命周期动作，由 ctl 文本帧转换后交给主循环执行。
#[derive(Debug, Clone, Copy)]
pub enum CtlAction {
    Shutdown,
    Restart,
    Reload,
}

type OutTx = mpsc::Sender<Envelope>;

static CONN_SEQ: AtomicU64 = AtomicU64::new(1);

/// 启动框架通信 Socket 监听。listener 由调用方在启动/重载路径上同步绑定。
#[allow(clippy::too_many_arguments)]
pub async fn serve(
    listener: crate::net::Listener,
    uri: String,
    bus: Bus,
    mut cancel: oneshot::Receiver<()>,
    conns: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
    socks: PluginSockAlloc,
    mlbot_socket: String,
    plugins_dir: PathBuf,
    base_dir: PathBuf,
    install_mgr: Arc<InstallManager>,
    pm: crate::plugin::PluginManager,
    ctl_tx: mpsc::Sender<CtlAction>,
) -> anyhow::Result<()> {
    log::emit(log::Ev::UniversalListen { uri: uri.clone() });
    loop {
        tokio::select! {
            _ = &mut cancel => {
                for h in conns.lock().unwrap().drain(..) {
                    h.abort();
                }
                log::emit(log::Ev::UniversalClose { uri });
                return Ok(());
            }
            accepted = accept_one(&listener) => {
                let stream = accepted?;
                // 传输类型 + 对端 PID（Linux SO_PEERCRED）。
                // UDS 可按 PID 分级；TCP 无 peercred，放弃进程身份验证（仅靠注册 id）。
                let is_unix = stream.is_unix();
                let peer_pid = stream.peer_pid();
                // 统一根端点：不再按 WS path 分流。所有文本帧顶层用 type 区分
                // "event"（Envelope 控制/业务）/ "onebot:v11"（原始 OB11），回包同理包一层。
                let accept = tokio_tungstenite::accept_async(stream).await;
                match accept {
                    Ok(ws) => {
                        let bus = bus.clone();
                        let socks = socks.clone();
                        let mlbot_socket = mlbot_socket.clone();
                        let plugins_dir = plugins_dir.clone();
                        let base_dir = base_dir.clone();
                        let install_mgr = install_mgr.clone();
                        let pm = pm.clone();
                        let ctl_tx = ctl_tx.clone();
                        let h = tokio::spawn(async move {
                            if let Err(e) = handle_conn(
                                ws, is_unix, peer_pid, bus, socks, mlbot_socket, plugins_dir,
                                base_dir, install_mgr, pm, ctl_tx,
                            ).await {
                                log::emit(log::Ev::PluginConnEnd { reason: e.to_string() });
                            }
                        }).abort_handle();
                        conns.lock().unwrap().push(h);
                    }
                    Err(e) => {
                        log::emit(log::Ev::BadFrame {
                            reason: format!("WS 握手失败: {e}"),
                            line: String::new(),
                        });
                    }
                }
            }
        }
    }
}

async fn accept_one(listener: &Listener) -> anyhow::Result<crate::net::Stream> {
    listener.accept().await
}

type WsStream = tokio_tungstenite::WebSocketStream<crate::net::Stream>;

/// 解析插件在统一端点上回发的 OB11 帧（已在 data 内）：
/// 只处理 action（带 `action` 字段）；事件/响应等来自适配器方向的帧直接忽略。
async fn handle_ob11_value(bus: &Bus, v: &serde_json::Value) {
    let Some(action) = v
        .get("action")
        .and_then(|a| a.as_str())
        .map(|s| s.to_string())
    else {
        return;
    };
    let params = v.get("params").cloned().unwrap_or(serde_json::Value::Null);
    // echo 由插件给出则透传作为关联 id；无则生成，便于适配器回包回收。
    let id = v
        .get("echo")
        .and_then(|e| e.as_str())
        .map(|s| s.to_string())
        .unwrap_or_else(crate::proto::Envelope::new_id);
    // adapter_id 由插件在 action 帧顶层给出，作为 platform 路由提示。
    let platform = v
        .get("adapter_id")
        .and_then(|a| a.as_str())
        .map(|s| s.to_string());
    let call = crate::proto::ActionCall {
        r#type: "action".into(),
        id,
        action,
        params,
        platform,
    };
    bus.emit_action(call).await;
}

async fn handle_conn(
    ws: WsStream,
    is_unix: bool,
    peer_pid: Option<u32>,
    bus: Bus,
    socks: PluginSockAlloc,
    mlbot_socket: String,
    plugins_dir: PathBuf,
    base_dir: PathBuf,
    install_mgr: Arc<InstallManager>,
    pm: crate::plugin::PluginManager,
    ctl_tx: mpsc::Sender<CtlAction>,
) -> anyhow::Result<()> {
    let owner = CONN_SEQ.fetch_add(1, Ordering::Relaxed);
    // 连接身份：对端 PID 命中框架已 spawn 的插件 PID 集合 => 插件进程；否则外部连接。
    // 外部连接（如 mlbotctl）只开放控制/查询类帧，禁止插件注册、指令注册、日志上报。
    let is_plugin_proc = peer_pid.map(|pid| pm.is_owned_pid(pid)).unwrap_or(false);
    let (mut sink, mut source) = ws.split();
    // 有界出队列：bus 注册的插件回包走 mpsc::Sender；满时写循环会背压到生产者。
    let (out_tx, mut out_rx) = mpsc::channel::<Envelope>(256);
    // 统一端点上每条连接都订阅适配器聚合来的 OB11 帧，按 type="onebot:v11" 包一层推回。
    let mut ob11_rx = bus.ob11_sub_add(owner);
    let registered = Arc::new(tokio::sync::Mutex::new(Option::<String>::None));

    loop {
        tokio::select! {
            maybe_env = out_rx.recv() => {
                let Some(env) = maybe_env else { break };
                let text = match codec::wrap_envelope(&env) {
                    Ok(t) => t,
                    Err(e) => {
                        log::emit(log::Ev::SerializeFailed { reason: e.to_string() });
                        continue;
                    }
                };
                if sink.send(Message::Text(text)).await.is_err() {
                    break;
                }
            }
            maybe_ob11 = ob11_rx.recv() => {
                let Some(frame) = maybe_ob11 else { break };
                let text = match codec::wrap_ob11(&frame) {
                    Ok(t) => t,
                    Err(e) => {
                        log::emit(log::Ev::SerializeFailed { reason: e.to_string() });
                        continue;
                    }
                };
                if sink.send(Message::Text(text)).await.is_err() {
                    break;
                }
            }
            msg = source.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        if codec::text_too_large(&text) {
                            log::emit(log::Ev::BadFrame {
                                reason: "文本帧超过上限".into(),
                                line: text.chars().take(200).collect(),
                            });
                            continue;
                        }
                        // 顶层严格 {type, data}：按 type 分流到 Envelope 或 OB11 action。
                        match codec::parse_frame(&text) {
                            Ok((kind, data)) if kind == codec::FRAME_EVENT => {
                                match serde_json::from_value::<Envelope>(data) {
                                    Ok(env) => {
                                        dispatch_text(
                                            env, owner, is_unix, is_plugin_proc, out_tx.clone(), bus.clone(),
                                            socks.clone(), mlbot_socket.clone(), plugins_dir.clone(),
                                            base_dir.clone(), install_mgr.clone(), pm.clone(),
                                            ctl_tx.clone(), registered.clone(),
                                        ).await;
                                    }
                                    Err(e) => log::emit(log::Ev::BadFrame {
                                        reason: format!("event.data 非法: {e}"),
                                        line: text.chars().take(200).collect(),
                                    }),
                                }
                            }
                            Ok((kind, data)) if kind == codec::FRAME_OB11 => {
                                handle_ob11_value(&bus, &data).await;
                            }
                            Ok((kind, _)) => log::emit(log::Ev::BadFrame {
                                reason: format!("未知帧 type: {kind}"),
                                line: text.chars().take(200).collect(),
                            }),
                            Err(e) => log::emit(log::Ev::BadFrame {
                                reason: e.to_string(),
                                line: text.chars().take(200).collect(),
                            }),
                        }
                    }
                    Some(Ok(Message::Binary(bytes))) => {
                        match codec::split_install_binary(&bytes) {
                            Some((session, payload)) => {
                                if let Err(e) = install_mgr.feed(session, owner, &payload).await {
                                    let _ = out_tx.send(install_error(&session, e)).await;
                                }
                            }
                            None => log::emit(log::Ev::BadFrame {
                                reason: "二进制安装帧不足 16 字节 UUID".into(),
                                line: String::new(),
                            }),
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(e)) => {
                        log::emit(log::Ev::ReadConnEnd { reason: e.to_string() });
                        break;
                    }
                }
            }
        }
    }

    bus.ob11_sub_remove(owner);
    if let Some(id) = registered.lock().await.take() {
        bus.unregister(&id);
        socks.drop_plugin(&id).await;
    }
    Ok(())
}

fn install_error(session: &[u8; 16], e: InstallFailure) -> Envelope {
    Envelope::InstallError(crate::proto::InstallError {
        r#type: "install_error".into(),
        id: String::new(),
        session: hex::encode(session),
        code: e.code,
        msg: e.msg,
    })
}

/// 文本帧分发。耗时操作（会话创建、解包等待、插件管理）spawn，避免阻塞读循环导致进度帧发不出去。
#[allow(clippy::too_many_arguments)]
async fn dispatch_text(
    env: Envelope,
    owner: u64,
    is_unix: bool,
    is_plugin_proc: bool,
    out: OutTx,
    bus: Bus,
    socks: PluginSockAlloc,
    mlbot_socket: String,
    plugins_dir: PathBuf,
    base_dir: PathBuf,
    install_mgr: Arc<InstallManager>,
    pm: crate::plugin::PluginManager,
    ctl_tx: mpsc::Sender<CtlAction>,
    registered: Arc<tokio::sync::Mutex<Option<String>>>,
) {
    // 连接身份门禁：三类帧受限——插件注册、指令注册、日志上报。
    // 其余（ctl/plugins 管理/查询/install/event/action/http/ws 回包）所有连接均可用。
    if !gate_frame(&env, is_unix, is_plugin_proc, &registered, &out).await {
        return;
    }
    // 配置 / KV / RAMKV / 数据目录：统一走 storage 引擎。
    // 文件 IO 是同步的，放到 blocking 线程，避免卡住 WS 读写循环。
    if let Some((job, resp_type, req)) = storage_call_of(&env) {
        let id = req.id.clone();
        let out = out.clone();
        let base = base_dir.clone();
        let reg = registered.clone();
        tokio::spawn(async move {
            let self_id = reg.lock().await.clone();
            let result = tokio::task::spawn_blocking(move || match job {
                StorageJob::Frame(kind, action) => {
                    storage::execute(kind, action, &base, self_id.as_deref(), &req)
                }
                StorageJob::DataDir => storage::data_dir_reply(&base, self_id.as_deref(), &req),
            })
            .await;
            let resp = match result {
                Ok(Ok(reply)) => reply.into_resp(resp_type, &id),
                Ok(Err(e)) => storage::err_resp(resp_type, &id, e),
                Err(e) => storage::err_resp(resp_type, &id, e),
            };
            let _ = out.send(storage_envelope(resp_type, resp)).await;
        });
        return;
    }
    match env {
        Envelope::InstallBegin(req) => {
            tokio::spawn(async move {
                let id = req.id.clone();
                let out_tx = out.clone();
                let mgr = install_mgr.clone();
                let resp = match mgr.begin(req, owner, out.clone()).await {
                    Ok(session) => InstallBeginResp {
                        r#type: "install_begin_resp".into(),
                        id,
                        ok: true,
                        session: Some(hex::encode(session)),
                        error: None,
                    },
                    Err(e) => InstallBeginResp {
                        r#type: "install_begin_resp".into(),
                        id,
                        ok: false,
                        session: None,
                        error: Some(format!("{}: {}", e.code, e.msg)),
                    },
                };
                let _ = out_tx.send(Envelope::InstallBeginResp(resp)).await;
            });
        }
        Envelope::InstallEnd(InstallEnd {
            id,
            session,
            sha256,
            ..
        }) => {
            tokio::spawn(async move {
                let parsed = parse_session(&session);
                let resp = match parsed {
                    Err(e) => InstallResp {
                        r#type: "install_resp".into(),
                        id,
                        ok: false,
                        dir: None,
                        error: Some(format!("bad_session: {e}")),
                    },
                    Ok(bytes) => match install_mgr.commit(bytes, owner, sha256.as_deref()).await {
                        Ok(dir) => InstallResp {
                            r#type: "install_resp".into(),
                            id,
                            ok: true,
                            dir: Some(dir.display().to_string()),
                            error: None,
                        },
                        Err(e) => InstallResp {
                            r#type: "install_resp".into(),
                            id,
                            ok: false,
                            dir: None,
                            error: Some(format!("{}: {}", e.code, e.msg)),
                        },
                    },
                };
                let _ = out.send(Envelope::InstallResp(resp)).await;
            });
        }
        Envelope::InstallAbort(abort) => {
            if let Ok(bytes) = parse_session(&abort.session) {
                install_mgr.abort(bytes, abort.reason.as_deref().unwrap_or("客户端中止"));
            }
        }
        Envelope::PluginCtl(PluginCtl {
            id, op, plugin_id, ..
        }) => {
            tokio::spawn(async move {
                let result = handle_plugin_ctl(&op, &plugin_id, &base_dir, &plugins_dir, &pm).await;
                let _ = out
                    .send(Envelope::PluginCtlResp(PluginCtlResp {
                        r#type: "plugin_ctl_resp".into(),
                        id,
                        ok: result.is_ok(),
                        error: result.err().map(|e| e.to_string()),
                    }))
                    .await;
            });
        }
        Envelope::CtlCmd(CtlCmd { id, op, .. }) => {
            tokio::spawn(async move {
                let action = match op.as_str() {
                    "stop" => Some(CtlAction::Shutdown),
                    "restart" => Some(CtlAction::Restart),
                    "reload" => Some(CtlAction::Reload),
                    _ => None,
                };
                let (ok, error) = match action {
                    Some(a) => match ctl_tx.send(a).await {
                        Ok(()) => (true, None),
                        Err(_) => (false, Some("框架控制通道已关闭".to_string())),
                    },
                    None => (false, Some(format!("未知操作 {op}"))),
                };
                let _ = out
                    .send(Envelope::CtlResp(CtlResp {
                        r#type: "ctl_resp".into(),
                        id,
                        ok,
                        error,
                    }))
                    .await;
            });
        }
        other => {
            tokio::spawn(async move {
                dispatch_legacy(
                    other,
                    owner,
                    out,
                    bus,
                    socks,
                    mlbot_socket,
                    plugins_dir,
                    registered,
                )
                .await;
            });
        }
    }
}

/// 连接身份门禁。返回 true 放行，false 表示已拒绝并处理（回包/丢弃）。
/// 受限帧：Register（仅插件进程）、CommandRegister / Log（仅插件进程且已完成 Register）。
/// 外部进程（ctl/第三方）保留控制、查询、安装、插件管理等全部其它能力。
///
/// 身份校验的适用条件：
///   Linux + UDS  —— 走 SO_PEERCRED，仅框架 spawn 的插件进程可注册（严格）。
///   Linux + TCP  —— TCP 无 peercred，放弃进程身份校验，任何程序均可注册，
///                   source 取注册时声明的 id（用户明确要求）。
///   非 Linux（Windows）—— 不做身份识别，任何程序均可注册。
async fn gate_frame(
    env: &Envelope,
    is_unix: bool,
    is_plugin_proc: bool,
    registered: &Arc<tokio::sync::Mutex<Option<String>>>,
    out: &OutTx,
) -> bool {
    let is_registered = registered.lock().await.is_some();
    // 是否允许"以某个 id 注册"：仅 Linux+UDS 需要 peercred 命中；
    // TCP 或非 Linux 一律放行，日志 source 取注册 id。
    let may_register = !crate::net::PEERCRED_IDENTITY || !is_unix || is_plugin_proc;
    match env {
        Envelope::Register(reg) => {
            if may_register {
                true
            } else {
                let _ = out
                    .send(Envelope::RegisterOk(RegisterOk {
                        r#type: "register_ok".into(),
                        id: reg.id.clone(),
                        socket: String::new(),
                        http_sock: None,
                        command_results: Vec::new(),
                        warn: None,
                        error: Some(
                            "外部连接禁止插件注册（unix 连接需为框架子进程；tcp 连接可注册）"
                                .into(),
                        ),
                    }))
                    .await;
                false
            }
        }
        Envelope::CommandRegister(req) => {
            if may_register && is_registered {
                true
            } else {
                let reason = if !may_register {
                    "外部连接禁止指令注册"
                } else {
                    "插件尚未注册，禁止指令注册"
                };
                let _ = out
                    .send(Envelope::CommandRegisterResp(
                        crate::proto::CommandRegisterResp {
                            r#type: "command_register_resp".into(),
                            id: req.id.clone(),
                            ok: false,
                            results: Vec::new(),
                            warn: None,
                            error: Some(reason.into()),
                        },
                    ))
                    .await;
                false
            }
        }
        Envelope::Log(_) => {
            // 未注册前只能用 stderr（由 plugin.rs pump_stderr 捕获，不走此 WS 路径）：
            // 没有注册 id 就没有可信 source。Linux 上外部连接同样不收。
            // Windows 上任何程序注册成功后即可上报，source = 其注册 id。
            may_register && is_registered
        }
        _ => true,
    }
}

/// storage 帧分派用的作业描述。
#[derive(Clone, Copy)]
enum StorageJob {
    Frame(StorageKind, StorageAction),
    DataDir,
}

/// 把 Envelope 里的 storage 帧归约成 (作业, 回包 type, 请求体)。非 storage 帧返回 None。
fn storage_call_of(env: &Envelope) -> Option<(StorageJob, &'static str, StorageReq)> {
    Some(match env {
        Envelope::ConfigGet(r) => (
            StorageJob::Frame(StorageKind::Config, StorageAction::Get),
            "config_get_resp",
            r.clone(),
        ),
        Envelope::ConfigEdit(r) => (
            StorageJob::Frame(StorageKind::Config, StorageAction::Edit),
            "config_edit_resp",
            r.clone(),
        ),
        Envelope::KvGet(r) => (
            StorageJob::Frame(StorageKind::Kv, StorageAction::Get),
            "kv_get_resp",
            r.clone(),
        ),
        Envelope::KvEdit(r) => (
            StorageJob::Frame(StorageKind::Kv, StorageAction::Edit),
            "kv_edit_resp",
            r.clone(),
        ),
        Envelope::RamkvGet(r) => (
            StorageJob::Frame(StorageKind::Ramkv, StorageAction::Get),
            "ramkv_get_resp",
            r.clone(),
        ),
        Envelope::RamkvEdit(r) => (
            StorageJob::Frame(StorageKind::Ramkv, StorageAction::Edit),
            "ramkv_edit_resp",
            r.clone(),
        ),
        Envelope::DataDir(r) => (StorageJob::DataDir, "data_dir_resp", r.clone()),
        _ => return None,
    })
}

/// 回包 type -> 对应 Envelope 变体（StorageResp 是共用的）。
fn storage_envelope(typ: &str, resp: StorageResp) -> Envelope {
    match typ {
        "config_get_resp" => Envelope::ConfigGetResp(resp),
        "config_edit_resp" => Envelope::ConfigEditResp(resp),
        "kv_get_resp" => Envelope::KvGetResp(resp),
        "kv_edit_resp" => Envelope::KvEditResp(resp),
        "ramkv_get_resp" => Envelope::RamkvGetResp(resp),
        "ramkv_edit_resp" => Envelope::RamkvEditResp(resp),
        "data_dir_resp" => Envelope::DataDirResp(resp),
        _ => Envelope::ConfigGetResp(resp),
    }
}

fn parse_session(s: &str) -> anyhow::Result<[u8; 16]> {
    let bytes = hex::decode(s)?;
    let arr: [u8; 16] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| anyhow::anyhow!("session 必须是 32 位 hex（16 字节）"))?;
    Ok(arr)
}

async fn handle_plugin_ctl(
    op: &str,
    plugin_id: &str,
    base_dir: &PathBuf,
    plugins_dir: &PathBuf,
    pm: &crate::plugin::PluginManager,
) -> anyhow::Result<()> {
    match op {
        "enable" | "disable" => {
            crate::config::set_plugin_enabled(base_dir, plugin_id, op == "enable")
        }
        "start" => pm.start_by_id(plugins_dir, plugin_id).await,
        "stop" => pm.stop_one(plugin_id).await,
        "restart" => {
            pm.stop_one(plugin_id).await?;
            pm.start_by_id(plugins_dir, plugin_id).await
        }
        "reload" => pm.reload_one(plugin_id).await,
        "remove" => {
            pm.stop_one(plugin_id).await?;
            crate::config::remove_plugin_entry(base_dir, plugin_id)?;
            let dir = plugins_dir.join(plugin_id);
            if dir.exists() {
                std::fs::remove_dir_all(&dir)?;
            }
            Ok(())
        }
        other => anyhow::bail!("未知插件操作 {other}"),
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_legacy(
    env: Envelope,
    owner: u64,
    out: OutTx,
    bus: Bus,
    socks: PluginSockAlloc,
    mlbot_socket: String,
    plugins_dir: PathBuf,
    registered: Arc<tokio::sync::Mutex<Option<String>>>,
) {
    match env {
        Envelope::Register(reg_msg) => {
            let id = reg_msg.id.clone();
            let caps = reg_msg.capabilities.clone();
            let ok = bus.register(reg_msg, out.clone());
            let reply = match ok {
                Ok(report) => {
                    // 绑定该连接的 OB11 订阅到插件 id，供 command 归属判定。
                    bus.ob11_sub_bind(owner, &id);
                    *registered.lock().await = Some(id.clone());
                    let wants_http = caps.iter().any(|c| c == crate::proto::CAP_HTTP)
                        || caps.iter().any(|c| c == crate::proto::CAP_WS);
                    let http_sock = if wants_http {
                        match socks.allocate(&id).await {
                            Ok(p) => Some(p),
                            Err(e) => {
                                log::emit(log::Ev::HttpConnError {
                                    local: id.clone(),
                                    reason: format!("分配插件 UDS 失败: {e}"),
                                });
                                None
                            }
                        }
                    } else {
                        None
                    };
                    Envelope::RegisterOk(RegisterOk {
                        r#type: "register_ok".into(),
                        id,
                        socket: mlbot_socket.clone(),
                        http_sock,
                        command_results: report.command_results,
                        warn: report.warn,
                        error: None,
                    })
                }
                Err(e) => Envelope::RegisterOk(RegisterOk {
                    r#type: "register_ok".into(),
                    id,
                    socket: String::new(),
                    http_sock: None,
                    command_results: Vec::new(),
                    warn: None,
                    error: Some(e),
                }),
            };
            let _ = out.send(reply).await;
        }
        Envelope::HttpReady(HttpReady {
            id,
            sock,
            capabilities,
            ..
        }) => {
            let caps = if capabilities.is_empty() {
                vec![
                    crate::proto::CAP_HTTP.to_string(),
                    crate::proto::CAP_WS.to_string(),
                ]
            } else {
                capabilities
            };
            match socks.mark_ready(&id, sock, &caps) {
                Ok(rec) => log::emit(log::Ev::PluginHttpReady {
                    id: rec.id,
                    sock: rec.sock,
                    ws: rec.ws,
                }),
                Err(e) => log::emit(log::Ev::HttpConnError {
                    local: id,
                    reason: format!("http_ready 处理失败: {e}"),
                }),
            }
        }
        Envelope::HttpResponse(resp) => bus.fulfill(&resp.id.clone(), Envelope::HttpResponse(resp)),
        Envelope::ActionResponse(ar) => bus.fulfill(&ar.id.clone(), Envelope::ActionResponse(ar)),
        Envelope::Action(act) => bus.emit_action(act).await,
        Envelope::WsFrame(f) => {
            if let Some(tx) = bus.ws_conn_tx(&f.id) {
                let _ = tx.send(Envelope::WsFrame(f)).await;
            }
        }
        Envelope::WsClose(c) => {
            if let Some(tx) = bus.ws_conn_tx(&c.id) {
                let _ = tx.send(Envelope::WsClose(c)).await;
            }
        }
        Envelope::CommandRegister(req) => {
            let plugin_id = registered.lock().await.clone().unwrap_or_default();
            let resp = bus.command_register(&plugin_id, &req);
            let _ = out.send(Envelope::CommandRegisterResp(resp)).await;
        }
        Envelope::CommandList(req) => {
            let resp = bus.command_list(&req);
            let _ = out.send(Envelope::CommandListResp(resp)).await;
        }
        Envelope::LogQuery(q) => {
            use crate::log::LogFilter;
            let flt = LogFilter {
                latest: q.latest,
                earliest: q.earliest,
                from: q.from,
                to: q.to,
                since: q.since.clone(),
                until: q.until.clone(),
                min_level: q.min_level.clone(),
                source: q.source.clone(),
                target: q.target.clone(),
                asc: q.asc,
            };
            let logs = log::query_logs(&flt);
            let total = logs.len();
            let _ = out
                .send(Envelope::LogQueryResp(crate::proto::LogQueryResp {
                    r#type: "log_query_resp".into(),
                    id: q.id.clone(),
                    ok: true,
                    data: serde_json::json!({ "logs": logs, "count": total }),
                }))
                .await;
        }
        Envelope::Event(ev) => {
            let bus2 = bus.clone();
            let prefix = bus.command_prefix();
            tokio::spawn(async move { crate::dispatch::dispatch(&bus2, &prefix, &ev).await });
        }
        Envelope::Log(entry) => {
            let plugin_id = registered.lock().await.clone().unwrap_or_default();
            log::emit_plugin(entry, &plugin_id);
        }
        Envelope::Install(req) => {
            let opts = crate::install::InstallOpts {
                zip: PathBuf::from(&req.zip),
                into: req.into.as_ref().map(PathBuf::from),
            };
            let resp = match crate::install::run(opts, &plugins_dir).await {
                Ok(dir) => InstallResp {
                    r#type: "install_resp".into(),
                    id: req.id.clone(),
                    ok: true,
                    dir: Some(dir.display().to_string()),
                    error: None,
                },
                Err(e) => InstallResp {
                    r#type: "install_resp".into(),
                    id: req.id.clone(),
                    ok: false,
                    dir: None,
                    error: Some(format!("{e:#}")),
                },
            };
            let _ = out.send(Envelope::InstallResp(resp)).await;
        }
        _ => {}
    }
}
