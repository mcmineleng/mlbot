//! 监听工厂：把 Endpoint 变成实际监听器。
//! Tcp / Unix / Fd（fd 视为已 bind+listen 的 socket）。
//! Fd 上建 UDS 仅 Unix；Windows 编译期剥除，仅支持具名 UDS（有名字的路径）。

use tokio::net::{TcpListener, UnixListener};

use crate::config::{Endpoint, SchemeEndpoint};

pub enum Listener {
    Tcp(TcpListener),
    Unix(UnixListener),
}

impl Listener {
    #[allow(dead_code)] // 预留：Listener 统一 accept 封装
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

use tokio::io::{AsyncRead, AsyncWrite};

impl Stream {
    pub fn split(self) -> (Box<dyn AsyncRead + Send + Unpin>, Box<dyn AsyncWrite + Send + Unpin>) {
        match self {
            Stream::Tcp(s) => {
                let (r, w) = s.into_split();
                (Box::new(r), Box::new(w))
            }
            Stream::Unix(s) => {
                let (r, w) = s.into_split();
                (Box::new(r), Box::new(w))
            }
        }
    }
}

/// 依据端点建立监听器。若 unix path 已存在则先删除 socket 文件（仅 Unix 有意义）。
pub fn listen(ep: &Endpoint) -> anyhow::Result<Listener> {
    Ok(match ep {
        Endpoint::Tcp { host, port, .. } => {
            let std_l = std::net::TcpListener::bind((host.as_str(), *port))?;
            std_l.set_nonblocking(true)?;
            Listener::Tcp(TcpListener::from_std(std_l)?)
        }
        Endpoint::Unix { path } => {
            bind_unix(path)?
        }
        #[cfg(unix)]
        Endpoint::Fd { fd } => {
            use std::os::unix::io::FromRawFd;
            let std_l = unsafe { std::net::TcpListener::from_raw_fd(*fd) };
            std_l.set_nonblocking(true)?;
            Listener::Tcp(TcpListener::from_std(std_l)?)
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
        Endpoint::Unix { path } => {
            match bind_unix(path)? {
                Listener::Unix(l) => HttpListener::Unix(l),
                Listener::Tcp(_) => unreachable!(),
            }
        }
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
fn bind_unix(path: &str) -> anyhow::Result<Listener> {
    #[cfg(unix)]
    {
        let p = std::path::Path::new(path);
        if p.exists() {
            let _ = std::fs::remove_file(p);
        }
        let std_l = std::os::unix::net::UnixListener::bind(p)?;
        std_l.set_nonblocking(true)?;
        Ok(Listener::Unix(UnixListener::from_std(std_l)?))
    }
    #[cfg(windows)]
    {
        // Windows 具名 UDS：路径可含盘符（如 C:/tmp/x.sock），反斜杠已在配置层归一化为 /。
        // tokio 的 UnixListener 在 Windows 上基于 AF_UNIX，接受该路径。
        let std_l = std::os::windows::io::UnixListener::bind(path)?;
        std_l.set_nonblocking(true)?;
        Ok(Listener::Unix(UnixListener::from_std(std_l)?))
    }
}
