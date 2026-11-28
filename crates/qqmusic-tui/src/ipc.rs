//! 基于系统本地 socket（Unix domain socket / Windows 命名管道）的 IPC。
//!
//! 协议为按行分隔的 JSON：客户端发送 [`Command`]，守护进程推送 [`Event`]。

use std::io;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use interprocess::local_socket::tokio::prelude::*;
use interprocess::local_socket::tokio::{Listener, RecvHalf, SendHalf, Stream};
use interprocess::local_socket::{GenericFilePath, GenericNamespaced, ListenerOptions, Name};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

use crate::paths::Paths;
use crate::protocol::{Command, Event};

/// 单条 IPC JSON 行最大字节数（4 MiB），防止恶意或损坏帧导致 OOM。
pub const MAX_IPC_FRAME_BYTES: usize = 4 * 1024 * 1024;
/// 单次 IPC 写入超时，避免慢客户端阻塞守护进程广播任务。
const IPC_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// 守护进程日志文件轮转阈值（2 MiB）。
const MAX_DAEMON_LOG_BYTES: u64 = 2 * 1024 * 1024;

fn socket_name(paths: &Paths) -> io::Result<Name<'static>> {
    let name = paths.socket();
    if cfg!(windows) { name.to_ns_name::<GenericNamespaced>() } else { name.to_fs_name::<GenericFilePath>() }
}

/// 获取守护进程独占锁；若已有守护进程持有锁，返回 `Ok(None)`。
pub fn try_acquire_daemon_lock(paths: &Paths) -> io::Result<Option<std::fs::File>> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(paths.daemon_lock())?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    }
}

/// 创建监听端（守护进程使用）；会覆盖残留的 socket 文件，并在 Unix 下收紧为 0600。
pub fn listen(paths: &Paths) -> io::Result<Listener> {
    let listener = ListenerOptions::new().name(socket_name(paths)?).try_overwrite(true).create_tokio()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(paths.socket(), std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(listener)
}

/// 按行读取 JSON 消息（带单行长度上限）。
#[derive(Debug)]
pub struct MessageReader {
    reader: BufReader<RecvHalf>,
    buf: Vec<u8>,
}

impl MessageReader {
    /// 读取下一条消息；连接关闭时返回 `None`，超长或无法解析的行会被跳过。
    pub async fn recv<T: DeserializeOwned>(&mut self) -> io::Result<Option<T>> {
        loop {
            self.buf.clear();
            let mut limited = (&mut self.reader).take((MAX_IPC_FRAME_BYTES as u64) + 1);
            let n = limited.read_until(b'\n', &mut self.buf).await?;
            if n == 0 {
                return Ok(None);
            }
            if self.buf.len() > MAX_IPC_FRAME_BYTES {
                // 丢弃本行剩余字节直到换行或 EOF，防止下一条消息错位。
                if !self.buf.ends_with(b"\n") {
                    let mut discard = Vec::new();
                    loop {
                        discard.clear();
                        let skipped = (&mut self.reader).take(64 * 1024).read_until(b'\n', &mut discard).await?;
                        if skipped == 0 || discard.ends_with(b"\n") {
                            break;
                        }
                    }
                }
                eprintln!("忽略超长 IPC 消息（超过 {MAX_IPC_FRAME_BYTES} 字节）");
                continue;
            }
            let Ok(line) = std::str::from_utf8(&self.buf) else {
                eprintln!("忽略非 UTF-8 的 IPC 消息（{} 字节）", self.buf.len());
                continue;
            };
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str(line) {
                Ok(message) => return Ok(Some(message)),
                // 只记录消息类型，不把整行内容（可能很长）写进日志。
                Err(e) => eprintln!("忽略无法解析的 IPC 消息: {e}（{} 字节）", line.len()),
            }
        }
    }
}

/// 按行写入 JSON 消息（带写入超时）。
#[derive(Debug)]
pub struct MessageWriter {
    half: SendHalf,
}

impl MessageWriter {
    /// 发送一条消息。
    pub async fn send<T: Serialize>(&mut self, message: &T) -> io::Result<()> {
        let mut line = serde_json::to_vec(message).map_err(io::Error::other)?;
        if line.len() > MAX_IPC_FRAME_BYTES {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "IPC 消息超过最大长度限制"));
        }
        line.push(b'\n');
        tokio::time::timeout(IPC_WRITE_TIMEOUT, self.half.write_all(&line))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC 写入超时"))?
    }
}

/// 拆分一个连接为读写两端。
pub fn split(stream: Stream) -> (MessageReader, MessageWriter) {
    let (recv, send) = stream.split();
    (MessageReader { reader: BufReader::new(recv), buf: Vec::new() }, MessageWriter { half: send })
}

/// 连接守护进程的客户端。
#[derive(Debug)]
pub struct IpcClient {
    reader: MessageReader,
    writer: MessageWriter,
}

impl IpcClient {
    /// 连接正在运行的守护进程。
    pub async fn connect(paths: &Paths) -> io::Result<Self> {
        let stream = Stream::connect(socket_name(paths)?).await?;
        let (reader, writer) = split(stream);
        Ok(Self { reader, writer })
    }

    /// 发送指令。
    pub async fn send(&mut self, command: &Command) -> io::Result<()> {
        self.writer.send(command).await
    }

    /// 接收事件；连接关闭时返回 `None`。
    pub async fn recv(&mut self) -> io::Result<Option<Event>> {
        self.reader.recv().await
    }

    /// 拆分为读写两端，便于在不同任务中使用。
    pub fn into_split(self) -> (MessageReader, MessageWriter) {
        (self.reader, self.writer)
    }
}

/// 以分离进程方式启动守护进程：`program args...`，标准错误写入数据目录下的日志。
///
/// 子进程通过 `QQM_HOME` 使用同一数据目录，并脱离当前终端的进程组（Unix）/
/// 控制台（Windows），TUI 退出后继续运行。
pub fn spawn_detached(paths: &Paths, program: &Path, args: &[&str]) -> io::Result<()> {
    let log_path = paths.daemon_log();
    if let Ok(meta) = std::fs::metadata(&log_path)
        && meta.len() >= MAX_DAEMON_LOG_BYTES
    {
        let backup = log_path.with_extension("log.old");
        let _ = std::fs::rename(&log_path, &backup);
    }
    let mut log_opts = std::fs::OpenOptions::new();
    log_opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        log_opts.mode(0o600);
    }
    let log = log_opts.open(&log_path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = log.set_permissions(std::fs::Permissions::from_mode(0o600));
    }
    let mut command = std::process::Command::new(program);
    command.args(args).stdin(Stdio::null()).stdout(Stdio::null()).stderr(log);
    if std::env::var_os("QQM_HOME").is_some() || paths.runtime_dir() == paths.root() {
        command.env("QQM_HOME", paths.root());
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        command.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }
    command.spawn().map(drop)
}

/// 连接守护进程，未运行时用 `program args...` 启动并等待其就绪。
pub async fn connect_or_spawn(paths: &Paths, program: &Path, args: &[&str]) -> io::Result<IpcClient> {
    if let Ok(client) = IpcClient::connect(paths).await {
        return Ok(client);
    }
    spawn_detached(paths, program, args)?;
    let mut last = None;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        match IpcClient::connect(paths).await {
            Ok(client) => return Ok(client),
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap_or_else(|| io::Error::other("守护进程启动超时")))
}
