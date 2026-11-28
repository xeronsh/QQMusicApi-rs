//! 数据目录与 IPC 端点。

use std::io;
use std::path::{Path, PathBuf};

const APP: &str = "qqm";

/// 应用数据目录（凭证、设备信息、配置、日志、IPC socket）。
#[derive(Debug, Clone)]
pub struct Paths {
    root: PathBuf,
    runtime_dir: PathBuf,
}

fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

impl Paths {
    /// 默认位置：环境变量 `QQM_HOME`，否则数据目录用 `$XDG_DATA_HOME/qqm`，
    /// 运行时目录（IPC socket、锁文件）优先用 `$XDG_RUNTIME_DIR/qqm`。
    pub fn new() -> io::Result<Self> {
        if let Some(dir) = std::env::var_os("QQM_HOME") {
            return Self::with_root(PathBuf::from(dir));
        }
        let root = dirs::data_dir()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "无法确定系统数据目录"))?
            .join(APP);
        ensure_private_dir(&root)?;
        let runtime_dir = dirs::runtime_dir()
            .map(|d| d.join(APP))
            .filter(|d| ensure_private_dir(d).is_ok())
            .unwrap_or_else(|| root.clone());
        Ok(Self { root, runtime_dir })
    }

    /// 指定根目录（不存在则创建，权限收敛为 0700）。
    pub fn with_root(root: impl Into<PathBuf>) -> io::Result<Self> {
        let root = root.into();
        ensure_private_dir(&root)?;
        let runtime_dir = root.clone();
        Ok(Self { root, runtime_dir })
    }

    /// 根目录。
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// 运行时目录（存放 IPC socket 与守护进程锁文件）。
    pub fn runtime_dir(&self) -> &Path {
        &self.runtime_dir
    }

    /// 守护进程独占锁文件。
    pub fn daemon_lock(&self) -> PathBuf {
        self.runtime_dir.join("daemon.lock")
    }

    /// 登录凭证。
    pub fn credential(&self) -> PathBuf {
        self.root.join("credential.json")
    }

    /// 模拟设备信息。
    pub fn device(&self) -> PathBuf {
        self.root.join("device.json")
    }

    /// 播放器配置（音质、音量、播放模式）。
    pub fn config(&self) -> PathBuf {
        self.root.join("config.json")
    }

    /// 守护进程日志。
    pub fn daemon_log(&self) -> PathBuf {
        self.root.join("daemon.log")
    }

    /// 搜索历史。
    pub fn search_history(&self) -> PathBuf {
        self.root.join("search_history.json")
    }

    /// 登录二维码图片保存目录。
    pub fn qrcode_dir(&self) -> PathBuf {
        self.root.join("qrcode")
    }

    /// IPC 端点：Unix 为运行时目录下的 socket 文件，Windows 为按用户区分的命名管道。
    pub fn socket(&self) -> String {
        if cfg!(windows) {
            let user = std::env::var("USERNAME").unwrap_or_default();
            format!("{APP}-{user}.sock")
        } else {
            self.runtime_dir.join("player.sock").to_string_lossy().into_owned()
        }
    }
}
