//! `qqm` 命令行入口。

use std::io;
use std::process::ExitCode;

use qqmusic_tui::daemon;
use qqmusic_tui::ipc::IpcClient;
use qqmusic_tui::paths::Paths;
use qqmusic_tui::protocol::{Command, Event, quality_label};
use qqmusic_tui::tui::{self, Launcher};

const USAGE: &str = "\
用法:
  qqm                    打开终端界面（自动启动后台播放进程）
  qqm daemon             前台运行播放进程
  qqm ctl <指令>         控制正在运行的播放进程:
                         toggle | play | pause | next | prev | stop |
                         status [--json] | volume <0-100> | quit

环境变量:
  QQM_HOME               数据目录（默认为 $XDG_DATA_HOME/qqm；未设置时 socket 在 $XDG_RUNTIME_DIR/qqm）";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = Paths::new().and_then(|paths| match args.first().map(String::as_str) {
        None | Some("tui") => runtime()?.block_on(tui::run(paths, Launcher::current_exe()?)),
        Some("daemon") => daemon::run(paths),
        Some("ctl") => runtime()?.block_on(ctl(paths, &args[1..])),
        Some("-h" | "--help" | "help") => {
            println!("{USAGE}");
            Ok(())
        }
        Some(other) => Err(io::Error::new(io::ErrorKind::InvalidInput, format!("未知命令 {other}\n\n{USAGE}"))),
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

fn runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()
}

async fn ctl(paths: Paths, args: &[String]) -> io::Result<()> {
    let action = args.first().map(String::as_str).unwrap_or("status");
    let extra = args.get(1).map(String::as_str);
    let json_output = action == "status" && matches!(extra, Some("--json" | "-j"));
    let command = match action {
        "toggle" => Some(Command::Toggle),
        "play" => Some(Command::Resume),
        "pause" => Some(Command::Pause),
        "next" => Some(Command::Next),
        "prev" => Some(Command::Prev),
        "stop" => Some(Command::Stop),
        "quit" => Some(Command::Shutdown),
        "volume" => {
            let raw = extra.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "用法: qqm ctl volume <0-100>"))?;
            let volume: u8 = raw
                .parse()
                .ok()
                .filter(|v| *v <= 100)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, format!("无效音量（需 0..=100）: {raw}")))?;
            Some(Command::SetVolume { volume })
        }
        "status" if extra.is_none() || json_output => None,
        other => return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("未知指令 {other}\n\n{USAGE}"))),
    };
    let mut client =
        IpcClient::connect(&paths).await.map_err(|e| io::Error::new(e.kind(), format!("播放进程未运行: {e}")))?;
    if let Some(command) = command {
        return client.send(&command).await;
    }
    while let Some(event) = client.recv().await? {
        if let Event::State(state) = event {
            if json_output {
                let text = serde_json::to_string(&*state).map_err(io::Error::other)?;
                println!("{text}");
                break;
            }
            let track = state.track.map_or_else(|| "-".to_string(), |t| format!("{} - {}", t.name, t.singers));
            let quality = state.playing_quality.unwrap_or(state.quality);
            println!(
                "{:?} {track} [{}/{}s] [{}] [{}] [音量 {}]",
                state.status,
                state.position_ms / 1000,
                state.duration_ms / 1000,
                quality_label(quality),
                state.mode.label(),
                state.volume
            );
            break;
        }
    }
    Ok(())
}
