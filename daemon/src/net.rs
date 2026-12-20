//! 监听工厂：把 Endpoint 变成实际监听器。
//! 万能 socket 支持 UDS（Unix 上是路径 socket，Windows 上是具名 UDS）与 TCP。
//! UDS 可用 SO_PEERCRED 取对端 PID 做身份分级；TCP 无此能力，故 TCP 连接放弃
//! 进程身份验证，仅靠注册时声明的 id 判定（见 server::gate_frame）。
//! 注意：HTTP 监听器（listen_http）与万能 socket 无关，始终支持 TCP。

use tokio::net::{TcpListener, UnixListener};

use crate::config::{Endpoint, SchemeEndpoint};

/// 是否启用基于 SO_PEERCRED 的连接身份识别（仅 Linux + UDS 支持）。
/// true（Linux）：UDS 连接仅框架 spawn 的插件进程可 Register；TCP 连接免检。
/// false（Windows/其它）：不做身份识别，任何程序均可 Register；
///   日志 source 完全取注册时声明的 id（见 server::gate_frame / log::emit_plugin）。
#[cfg(target_os = "linux")]
pub const PEERCRED_IDENTITY: bool = true;
#[cfg(not(target_os = "linux"))]
pub const PEERCRED_IDENTITY: bool = false;

pub enum Listener {
    Tcp(TcpListener),
    Unix(UnixListener),
}

impl Listener {
    pub async fn accept(&self) -> anyhow::Result<Stream> {
        Ok(match self {
            Listener::Tcp(l) => {
                let (s, _) = l.accept().await?;
                Stream::Tcp(s)
            }
            Listener::Unix(l) => {
                let (s, _) = l.accept().await?;
                Stream::Unix(s)
            }
        })
    }
}

pub enum Stream {
    Tcp(tokio::net::TcpStream),
    Unix(tokio::net::UnixStream),
}

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// 万能 socket 升级为真正的 WebSocket 后，握手需要同时持有读写两半。
/// 因此为 Stream 直接实现 AsyncRead/AsyncWrite（Tcp/Unix 均已实现）。
impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Stream::Unix(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            Stream::Unix(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_flush(cx),
            Stream::Unix(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            Stream::Unix(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

impl Stream {
    /// 是否 UDS 连接。只有 UDS 才可能有 SO_PEERCRED，TCP 恒 false。
    pub fn is_unix(&self) -> bool {
        matches!(self, Stream::Unix(_))
    }

    /// 取对端进程 PID（Linux SO_PEERCRED）。TCP 连接无此能力，恒 None；
    /// 非 Linux / 取不到也返回 None。用于区分框架 spawn 的插件进程与外部连接。
    #[cfg(target_os = "linux")]
    pub fn peer_pid(&self) -> Option<u32> {
        use std::os::unix::io::AsRawFd;
        match self {
            Stream::Tcp(_) => None,
            Stream::Unix(s) => {
                let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
                let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
                let ret = unsafe {
                    libc::getsockopt(
                        s.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_PEERCRED,
                        &mut cred as *mut _ as *mut libc::c_void,
                        &mut len,
                    )
                };
                if ret == 0 && len as usize >= std::mem::size_of::<libc::ucred>() {
                    Some(cred.pid as u32)
                } else {
                    None
                }
            }
        }
    }

    /// 非 Linux 无 SO_PEERCRED：一律视为未知身份（外部连接）。
    #[cfg(not(target_os = "linux"))]
    pub fn peer_pid(&self) -> Option<u32> {
        None
    }
}

/// 依据端点建立万能 socket 监听器。支持 UDS（unix:/path）与 TCP（tcp://host:port）。
/// fd 端点不支持。若 unix path 已存在则先删除 socket 文件（仅 Unix 有意义）。
pub fn listen(ep: &Endpoint) -> anyhow::Result<Listener> {
    Ok(match ep {
        Endpoint::Tcp { host, port, .. } => {
            let std_l = std::net::TcpListener::bind((host.as_str(), *port))?;
            std_l.set_nonblocking(true)?;
            Listener::Tcp(TcpListener::from_std(std_l)?)
        }
        Endpoint::Unix { path } => Listener::Unix(bind_unix(path)?),
        #[cfg(unix)]
        Endpoint::Fd { .. } => {
            anyhow::bail!("万能 socket 不支持 unix:fd:N：仅允许 unix:/path 或 tcp://host:port")
        }
    })
}

/// 供 axum 使用的监听器归一化（http/ws 复用）。
pub enum HttpListener {
    Tcp(TcpListener),
    Unix(#[allow(dead_code)] UnixListener),
}

pub fn listen_http(se: &SchemeEndpoint) -> anyhow::Result<HttpListener> {
    Ok(match &se.ep {
        Endpoint::Tcp { host, port, .. } => {
            let std_l = std::net::TcpListener::bind((host.as_str(), *port))?;
            std_l.set_nonblocking(true)?;
            HttpListener::Tcp(TcpListener::from_std(std_l)?)
        }
        Endpoint::Unix { path } => HttpListener::Unix(bind_unix(path)?),
        #[cfg(unix)]
        Endpoint::Fd { fd } => {
            use std::os::unix::io::FromRawFd;
            let std_l = unsafe { std::net::TcpListener::from_raw_fd(*fd) };
            std_l.set_nonblocking(true)?;
            HttpListener::Tcp(TcpListener::from_std(std_l)?)
        }
    })
}

/// 绑定 UDS。Unix 上删除已存在 socket 文件；Windows 用具名 UDS（不删文件）。
fn bind_unix(path: &str) -> anyhow::Result<UnixListener> {
    #[cfg(unix)]
    {
        let p = std::path::Path::new(path);
        if p.exists() {
            let _ = std::fs::remove_file(p);
        }
        let std_l = std::os::unix::net::UnixListener::bind(p)?;
        std_l.set_nonblocking(true)?;
        Ok(UnixListener::from_std(std_l)?)
    }
    #[cfg(windows)]
    {
        // Windows 具名 UDS：路径可含盘符（如 C:/tmp/x.sock），反斜杠已在配置层归一化为 /。
        // tokio 的 UnixListener 在 Windows 上基于 AF_UNIX，接受该路径。
        let std_l = std::os::windows::io::UnixListener::bind(path)?;
        std_l.set_nonblocking(true)?;
        Ok(UnixListener::from_std(std_l)?)
    }
}
