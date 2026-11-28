//! `qqm` 命令行入口（无头音频守护进程 + JSON 音乐控制 CLI，供 `niri-island` 灵动岛原生调用）。

use std::io::{self, Read as _, Write as _};
use std::process::ExitCode;
use std::time::Duration;

use futures::StreamExt as _;
use qqmusic_api::models::login::{QrCodeLoginEvent, QrLoginType};
use qqmusic_api::modules::lyric::LyricOptions;
use qqmusic_api::modules::search::{SearchOptions, SearchType};
use qqmusic_api::modules::songlist::{LIKE_DIRID, SonglistDetailOptions};
use qqmusic_tui::daemon;
use qqmusic_tui::ipc::{self, IpcClient};
use qqmusic_tui::paths::Paths;
use qqmusic_tui::protocol::{Command, Event, PlayMode, Track, quality_label};
use serde::{Deserialize, Serialize};

const USAGE: &str = "\
用法:
  qqm daemon                         前台运行后台播放守护进程
  qqm ctl <指令>                     控制播放与 QQ 音乐 API:
    toggle | play | pause | next | prev | stop | quit
    status [--json] | volume <0-100> | seek <ms>
    mode <order|loop|single|shuffle|next>
    search <关键词>                  搜索单曲并输出 JSON 数组
    lyric <song_mid>                 拉取 LRC 同步歌词 JSON 数组
    liked                            拉取「我喜欢的音乐」JSON 数组
    playlists                        拉取自建与收藏歌单 JSON 数组
    playlist <tid>                   拉取指定歌单歌曲 JSON 数组
    recommend                        拉取猜你喜欢推荐歌曲 JSON 数组
    like <song_id> <song_type>       收藏歌曲到「我喜欢」
    unlike <song_id> <song_type>     从「我喜欢」移除歌曲
    play-json                        从 stdin 读取 {\"tracks\":[...],\"index\":0} 并立即播放
    account                          查询登录状态与已收藏 song_id 集合（JSON）
    login-qr <qq|wx>                 生成扫码二维码并按行输出登录事件 JSON
    logout                           退出登录并删除本地凭证";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = Paths::new().and_then(|paths| match args.first().map(String::as_str) {
        Some("daemon") => daemon::run(paths),
        Some("ctl") => runtime()?.block_on(ctl(paths, &args[1..])),
        #[cfg(feature = "tui")]
        None | Some("tui") => runtime()?.block_on(qqmusic_tui::tui::run(paths, qqmusic_tui::tui::Launcher::current_exe()?)),
        #[cfg(not(feature = "tui"))]
        None => {
            println!("{USAGE}");
            Ok(())
        }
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

#[derive(Deserialize)]
struct PlayJsonPayload {
    tracks: Vec<Track>,
    #[serde(default)]
    index: usize,
}

#[derive(Serialize)]
struct AccountSummary {
    logged_in: bool,
    musicid: i64,
    liked_ids: Vec<i64>,
}

#[derive(Serialize)]
struct PlaylistSummary {
    id: i64,
    dirid: i64,
    title: String,
    cover: String,
    song_count: i64,
    kind: &'static str,
}

#[derive(Serialize)]
struct LyricLineJson {
    time_ms: u64,
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    trans: Option<String>,
}

fn parse_lrc_time(tag: &str) -> Option<u64> {
    let (min, rest) = tag.split_once(':')?;
    let min: u64 = min.trim().parse().ok()?;
    let (sec, frac) = rest.split_once(['.', ':']).unwrap_or((rest, "0"));
    let sec: u64 = sec.trim().parse().ok()?;
    let frac = frac.trim();
    let ms = match frac.len() {
        0 => 0,
        1 => frac.parse::<u64>().ok()? * 100,
        2 => frac.parse::<u64>().ok()? * 10,
        _ => frac[..3].parse::<u64>().ok()?,
    };
    Some(min * 60_000 + sec * 1000 + ms)
}

fn parse_lrc_lines(lrc: &str) -> Vec<(u64, String)> {
    let mut out = Vec::new();
    for line in lrc.lines() {
        let mut rest = line.trim();
        let mut times = Vec::new();
        while let Some(stripped) = rest.strip_prefix('[') {
            let Some(end) = stripped.find(']') else { break };
            if let Some(t) = parse_lrc_time(&stripped[..end]) {
                times.push(t);
            }
            rest = &stripped[end + 1..];
        }
        let text = rest.trim();
        if !text.is_empty() {
            for t in times {
                out.push((t, text.to_string()));
            }
        }
    }
    out.sort_by_key(|(t, _)| *t);
    out
}

fn emit_json_line(val: &serde_json::Value) {
    if let Ok(s) = serde_json::to_string(val) {
        println!("{s}");
        let _ = io::stdout().flush();
    }
}

async fn ctl(paths: Paths, args: &[String]) -> io::Result<()> {
    let action = args.first().map(String::as_str).unwrap_or("status");
    let extra = args.get(1).map(String::as_str);

    match action {
        "search" => {
            let keyword = args[1..].join(" ");
            let keyword = keyword.trim();
            if keyword.is_empty() {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "用法: qqm ctl search <关键词>"));
            }
            let client = qqmusic_tui::build_client(&paths).map_err(io::Error::other)?;
            let opts = SearchOptions {
                search_type: SearchType::Song,
                num: 20,
                highlight: false,
                ..Default::default()
            };
            let mut pager = client.search().search_by_type_with(keyword, opts).pager(None);
            let mut tracks = Vec::new();
            let mut seen = std::collections::HashSet::new();
            if let Some(page) = pager.next_page().await {
                let page = page.map_err(|e| io::Error::other(qqmusic_tui::redact(&e.to_string())))?;
                for item in &page.song {
                    if !item.song.mid.is_empty() && seen.insert(item.song.mid.clone()) {
                        tracks.push(Track::from(&item.song));
                    }
                }
            }
            println!("{}", serde_json::to_string(&tracks).map_err(io::Error::other)?);
            return Ok(());
        }
        "lyric" => {
            let mid = extra.unwrap_or("").trim();
            if mid.is_empty() {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "用法: qqm ctl lyric <song_mid>"));
            }
            let client = qqmusic_tui::build_client(&paths).map_err(io::Error::other)?;
            let resp = client
                .lyric()
                .get_lyric_with(mid, LyricOptions { trans: true, ..Default::default() })
                .await
                .map_err(|e| io::Error::other(qqmusic_tui::redact(&e.to_string())))?;
            let trans = parse_lrc_lines(&resp.trans);
            let lines: Vec<LyricLineJson> = parse_lrc_lines(&resp.lyric)
                .into_iter()
                .map(|(time_ms, text)| {
                    let tr = trans
                        .iter()
                        .find(|(t, s)| *t == time_ms && !s.is_empty() && s != "//")
                        .map(|(_, s)| s.clone());
                    LyricLineJson { time_ms, text, trans: tr }
                })
                .collect();
            println!("{}", serde_json::to_string(&lines).map_err(io::Error::other)?);
            return Ok(());
        }
        "liked" => {
            let client = qqmusic_tui::build_client(&paths).map_err(io::Error::other)?;
            let cred = client.credential();
            if !cred.is_valid() {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied, "尚未登录 QQ 音乐"));
            }
            let mut pager = client.user().get_fav_song(&cred.encrypt_uin, 1, 100, None).pager(None);
            let mut tracks = Vec::new();
            let mut seen = std::collections::HashSet::new();
            if let Some(page) = pager.next_page().await {
                let page = page.map_err(|e| io::Error::other(qqmusic_tui::redact(&e.to_string())))?;
                for song in &page.songs {
                    if !song.mid.is_empty() && seen.insert(song.mid.clone()) {
                        tracks.push(Track::from(song));
                    }
                }
            }
            println!("{}", serde_json::to_string(&tracks).map_err(io::Error::other)?);
            return Ok(());
        }
        "playlists" => {
            let client = qqmusic_tui::build_client(&paths).map_err(io::Error::other)?;
            let cred = client.credential();
            if !cred.is_valid() {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied, "尚未登录 QQ 音乐"));
            }
            let mut out = Vec::new();
            let mut seen = std::collections::HashSet::new();
            if let Ok(created) = client.user().get_created_songlist(cred.musicid, None).send().await {
                for item in created.playlists {
                    let sl = item.songlist;
                    if sl.id > 0 && !sl.title.is_empty() && seen.insert(sl.id) {
                        out.push(PlaylistSummary {
                            id: sl.id,
                            dirid: sl.dirid,
                            title: sl.title,
                            cover: if !sl.picurl.is_empty() { sl.picurl } else { item.album_pic_url },
                            song_count: sl.songnum,
                            kind: "created",
                        });
                    }
                }
            }
            let mut fav_pager = client.user().get_fav_songlist(&cred.encrypt_uin, 1, 50, None).pager(None);
            if let Some(Ok(page)) = fav_pager.next_page().await {
                for item in page.playlists {
                    let sl = item.songlist;
                    if sl.id > 0 && !sl.title.is_empty() && seen.insert(sl.id) {
                        out.push(PlaylistSummary {
                            id: sl.id,
                            dirid: sl.dirid,
                            title: sl.title,
                            cover: if !sl.picurl.is_empty() { sl.picurl } else { item.album_pic_url },
                            song_count: sl.songnum,
                            kind: "fav",
                        });
                    }
                }
            }
            println!("{}", serde_json::to_string(&out).map_err(io::Error::other)?);
            return Ok(());
        }
        "playlist" => {
            let tid: i64 = extra
                .and_then(|s| s.trim().parse().ok())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "用法: qqm ctl playlist <tid>"))?;
            let client = qqmusic_tui::build_client(&paths).map_err(io::Error::other)?;
            let opts = SonglistDetailOptions { num: 100, ..Default::default() };
            let mut pager = client.songlist().get_detail_with(tid, opts).pager(None);
            let mut tracks = Vec::new();
            let mut seen = std::collections::HashSet::new();
            if let Some(page) = pager.next_page().await {
                let page = page.map_err(|e| io::Error::other(qqmusic_tui::redact(&e.to_string())))?;
                for song in &page.songs {
                    if !song.mid.is_empty() && seen.insert(song.mid.clone()) {
                        tracks.push(Track::from(song));
                    }
                }
            }
            println!("{}", serde_json::to_string(&tracks).map_err(io::Error::other)?);
            return Ok(());
        }
        "recommend" => {
            let client = qqmusic_tui::build_client(&paths).map_err(io::Error::other)?;
            let resp = client
                .recommend()
                .get_guess_recommend(None)
                .send()
                .await
                .map_err(|e| io::Error::other(qqmusic_tui::redact(&e.to_string())))?;
            let mut tracks = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for song in &resp.songs {
                if !song.mid.is_empty() && seen.insert(song.mid.clone()) {
                    tracks.push(Track::from(song));
                }
            }
            println!("{}", serde_json::to_string(&tracks).map_err(io::Error::other)?);
            return Ok(());
        }
        "like" | "unlike" => {
            let id: i64 = args
                .get(1)
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, format!("用法: qqm ctl {action} <song_id> <song_type>")))?;
            let song_type: i64 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(0);
            let client = qqmusic_tui::build_client(&paths).map_err(io::Error::other)?;
            if !client.credential().is_valid() {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied, "尚未登录 QQ 音乐"));
            }
            let sl = client.songlist();
            let outcome = if action == "like" {
                sl.add_songs_outcome(LIKE_DIRID, &[(id, song_type)], 0, None).await
            } else {
                sl.del_songs_outcome(LIKE_DIRID, &[(id, song_type)], 0, None).await
            }
            .map_err(|e| io::Error::other(qqmusic_tui::redact(&e.to_string())))?;
            let ok = outcome.is_confirmed();
            println!("{}", serde_json::json!({ "ok": ok, "liked": action == "like" }));
            return Ok(());
        }
        "play-json" => {
            let mut buf = String::new();
            io::stdin().read_to_string(&mut buf)?;
            let payload: PlayJsonPayload = serde_json::from_str(&buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("无效 JSON: {e}")))?;
            if payload.tracks.is_empty() {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "tracks 不能为空"));
            }
            let exe = std::env::current_exe()?;
            let mut client = ipc::connect_or_spawn(&paths, &exe, &["daemon"]).await?;
            let index = payload.index.min(payload.tracks.len().saturating_sub(1));
            client
                .send(&Command::Play { tracks: payload.tracks, index, recommendation: None })
                .await?;
            println!("{}", serde_json::json!({ "ok": true }));
            return Ok(());
        }
        "account" => {
            let client = qqmusic_tui::build_client(&paths).map_err(io::Error::other)?;
            let cred = client.credential();
            let logged_in = cred.is_valid();
            let mut liked_ids = Vec::new();
            if logged_in {
                let mut pager = client.user().get_fav_song(&cred.encrypt_uin, 1, 100, None).pager(None);
                if let Some(Ok(page)) = pager.next_page().await {
                    liked_ids = page.songs.iter().map(|s| s.id).collect();
                }
            }
            let summary = AccountSummary { logged_in, musicid: if logged_in { cred.musicid } else { 0 }, liked_ids };
            println!("{}", serde_json::to_string(&summary).map_err(io::Error::other)?);
            return Ok(());
        }
        "login-qr" => {
            let kind = match extra.unwrap_or("qq") {
                "wx" | "wechat" => QrLoginType::Wx,
                _ => QrLoginType::Qq,
            };
            let client = qqmusic_tui::build_client(&paths).map_err(io::Error::other)?;
            let mut session = client.login().qrcode_session(kind).timeout(Duration::from_secs(180));
            let qrcode = session
                .get_qrcode()
                .await
                .map_err(|e| io::Error::other(qqmusic_tui::redact(&e.to_string())))?;
            let qr_path = paths.runtime_dir().join("login-qr.png");
            std::fs::write(&qr_path, &qrcode.data)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&qr_path, std::fs::Permissions::from_mode(0o600));
            }
            emit_json_line(&serde_json::json!({ "event": "qr", "path": qr_path.display().to_string() }));
            let mut events = session
                .events()
                .await
                .map_err(|e| io::Error::other(qqmusic_tui::redact(&e.to_string())))?;
            while let Some(res) = events.next().await {
                match res {
                    Ok(ev) => match ev.event {
                        QrCodeLoginEvent::Done => {
                            let _ = std::fs::remove_file(&qr_path);
                            if let Some(cred) = ev.credential {
                                qqmusic_tui::save_credential(&paths, &cred)?;
                                if let Ok(mut ipc_client) = IpcClient::connect(&paths).await {
                                    let _ = ipc_client.send(&Command::ReloadCredential { tag: None }).await;
                                }
                                emit_json_line(&serde_json::json!({ "event": "done", "musicid": cred.musicid }));
                                return Ok(());
                            }
                        }
                        QrCodeLoginEvent::Scan => {
                            emit_json_line(&serde_json::json!({ "event": "status", "message": "请使用手机扫码" }));
                        }
                        QrCodeLoginEvent::Conf => {
                            emit_json_line(&serde_json::json!({ "event": "status", "message": "已扫码，请在手机确认" }));
                        }
                        QrCodeLoginEvent::Timeout => {
                            let _ = std::fs::remove_file(&qr_path);
                            emit_json_line(&serde_json::json!({ "event": "error", "message": "二维码已过期，请重试" }));
                            return Ok(());
                        }
                        QrCodeLoginEvent::Refuse => {
                            let _ = std::fs::remove_file(&qr_path);
                            emit_json_line(&serde_json::json!({ "event": "error", "message": "已在手机上取消登录" }));
                            return Ok(());
                        }
                    },
                    Err(e) => {
                        let _ = std::fs::remove_file(&qr_path);
                        emit_json_line(&serde_json::json!({
                            "event": "error",
                            "message": qqmusic_tui::redact(&e.to_string())
                        }));
                        return Ok(());
                    }
                }
            }
            let _ = std::fs::remove_file(&qr_path);
            return Ok(());
        }
        "logout" => {
            qqmusic_tui::remove_credential(&paths)?;
            if let Ok(mut client) = IpcClient::connect(&paths).await {
                let _ = client.send(&Command::ReloadCredential { tag: None }).await;
            }
            println!("{}", serde_json::json!({ "ok": true }));
            return Ok(());
        }
        _ => {}
    }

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
        "seek" => {
            let raw = extra.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "用法: qqm ctl seek <ms>"))?;
            let position_ms: u64 = raw
                .parse()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("无效毫秒数: {raw}")))?;
            Some(Command::Seek { position_ms })
        }
        "mode" => {
            let raw = extra.unwrap_or("next").trim().to_ascii_lowercase();
            let mut client =
                IpcClient::connect(&paths).await.map_err(|e| io::Error::new(e.kind(), format!("播放进程未运行: {e}")))?;
            let target = match raw.as_str() {
                "order" => PlayMode::Order,
                "loop" | "list" => PlayMode::Loop,
                "single" | "one" => PlayMode::Single,
                "shuffle" | "random" => PlayMode::Shuffle,
                "next" | "cycle" => {
                    let mut cur = PlayMode::Loop;
                    while let Some(ev) = client.recv().await? {
                        if let Event::State(st) = ev {
                            cur = st.mode;
                            break;
                        }
                    }
                    cur.next()
                }
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("无效循环模式 {other}（可选: order|loop|single|shuffle|next）"),
                    ));
                }
            };
            client.send(&Command::SetMode { mode: target }).await?;
            println!("{}", serde_json::json!({ "mode": target, "label": target.label() }));
            return Ok(());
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
