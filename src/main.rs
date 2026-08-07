use clap::{Parser, error::ErrorKind};
use futures::{SinkExt, StreamExt};
use portable_pty::{native_pty_system, CommandBuilder, PtySize};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::env;
use std::fs;
use std::io::{Read, Write};
use std::net::ToSocketAddrs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, Mutex};
use tokio::time;
use warp::reply::Reply;
use warp::Filter;
use warp::ws::Message;

include!(concat!(env!("OUT_DIR"), "/embedded_assets.rs"));

#[derive(Debug, Clone, Parser)]
#[command(name = "webterm")]
#[command(about = "Serve a terminal over WebSocket")]
struct CliArgs {
    #[arg(short = 'i', long, default_value = "0.0.0.0")]
    host: String,

    #[arg(short = 'p', long, default_value_t = 9999)]
    port: u16,

    #[arg(trailing_var_arg = true)]
    command: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AppConfig {
    host: String,
    port: u16,
    command: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default)]
struct TerminalConfig {
    #[serde(rename = "fontSize")]
    font_size: u32,
    #[serde(rename = "fontFamily")]
    font_family: String,
    #[serde(rename = "theme")]
    theme: serde_json::Value,
    #[serde(rename = "cursorBlink")]
    cursor_blink: bool,
    #[serde(rename = "cursorStyle")]
    cursor_style: String,
    #[serde(rename = "fullscreen")]
    fullscreen: bool,
    #[serde(rename = "enableSixel")]
    enable_sixel: bool,
}

impl Default for TerminalConfig {
    fn default() -> Self {
        Self {
            font_size: 14,
            font_family: "monospace".to_string(),
            theme: serde_json::json!({ "background": "#000000" }),
            cursor_blink: true,
            cursor_style: "block".to_string(),
            fullscreen: false,
            enable_sixel: true,
        }
    }
}

impl AppConfig {
    fn default_command() -> Vec<String> {
        let shell = env::var("SHELL").unwrap_or_else(|_| "sh".to_string());
        vec![shell]
    }
}

fn parse_config(args: impl IntoIterator<Item = impl Into<std::ffi::OsString> + Clone>) -> anyhow::Result<Option<AppConfig>> {
    let cli = match CliArgs::try_parse_from(args) {
        Ok(cli) => cli,
        Err(err) => match err.kind() {
            ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => {
                err.print()?;
                return Ok(None);
            }
            _ => return Err(err.into()),
        },
    };

    Ok(Some(AppConfig {
        host: cli.host,
        port: cli.port,
        command: cli.command,
    }))
}

fn terminal_config_path() -> PathBuf {
    env::var_os("HOME")
        .map(PathBuf::from)
        .map(|home| home.join(".config/webterm/config.json"))
        .unwrap_or_else(|| PathBuf::from(".config/webterm/config.json"))
}

fn load_terminal_config(path: &Path) -> anyhow::Result<Option<TerminalConfig>> {
    match fs::read_to_string(path) {
        Ok(contents) => match serde_json::from_str::<TerminalConfig>(&contents) {
            Ok(config) => Ok(Some(config)),
            Err(err) => {
                eprintln!("failed to parse terminal config {:?}: {err}", path);
                Ok(None)
            }
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

async fn watch_terminal_config_file(path: PathBuf, config_tx: broadcast::Sender<Option<TerminalConfig>>) {
    let mut previous_config = None;
    loop {
        time::sleep(Duration::from_secs(1)).await;
        match load_terminal_config(&path) {
            Ok(config) => {
                if previous_config != config {
                    previous_config = config.clone();
                    let _ = config_tx.send(config);
                }
            }
            Err(err) => eprintln!("failed to watch terminal config {:?}: {err}", path),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{load_terminal_config, parse_config};
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn uses_defaults_when_options_are_absent() {
        let config = parse_config(vec!["webterm"]).unwrap().unwrap();
        assert_eq!(config.host, "0.0.0.0");
        assert_eq!(config.port, 9999);
        assert!(config.command.is_empty());
    }

    #[test]
    fn parses_options_and_command() {
        let config = parse_config(vec!["webterm", "--host", "127.0.0.1", "--port", "8080", "pwd"])
            .unwrap()
            .unwrap();
        assert_eq!(config.host, "127.0.0.1");
        assert_eq!(config.port, 8080);
        assert_eq!(config.command, vec!["pwd"]);
    }

    #[test]
    fn parses_subcommand_with_args() {
        let config = parse_config(vec!["webterm", "--port", "9000", "ls", "--help"])
            .unwrap()
            .unwrap();
        assert_eq!(config.port, 9000);
        assert_eq!(config.command, vec!["ls", "--help"]);
    }

    #[test]
    fn help_requests_do_not_return_an_error() {
        let result = parse_config(vec!["webterm", "--help"]);
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn loads_terminal_config_with_camel_case_keys() {
        let unique_id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let temp_dir = std::env::temp_dir().join(format!("webterm-config-{unique_id}"));
        fs::create_dir_all(&temp_dir).unwrap();
        let config_path = temp_dir.join("config.json");

        fs::write(
            &config_path,
            r##"{"fontSize":20,"fontFamily":"Courier New","theme":{"background":"#111111"},"cursorBlink":false,"cursorStyle":"underline","fullscreen":true,"enableSixel":false}"##,
        )
        .unwrap();

        let config = load_terminal_config(&config_path).unwrap();
        assert!(config.is_some());
        let config = config.unwrap();
        assert_eq!(config.font_size, 20);
        assert_eq!(config.font_family, "Courier New");
        assert!(!config.cursor_blink);
        assert_eq!(config.cursor_style, "underline");
        assert!(config.fullscreen);
        assert!(!config.enable_sixel);

        fs::remove_dir_all(temp_dir).unwrap();
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Some(config) = parse_config(env::args())? else {
        return Ok(());
    };

    let terminal_config_path = terminal_config_path();
    let initial_terminal_config = load_terminal_config(&terminal_config_path)?;
    let (config_tx, _config_rx) = broadcast::channel(16);
    let watcher_tx = config_tx.clone();
    tokio::spawn(async move {
        watch_terminal_config_file(terminal_config_path, watcher_tx).await;
    });

    let web = warp::path::full()
        .and(warp::get())
        .and_then(handle_asset);

    let websocket = warp::path("ws")
        .and(warp::ws())
        .and_then(move |ws| {
            let command = if config.command.is_empty() {
                AppConfig::default_command()
            } else {
                config.command.clone()
            };
            let config_rx = config_tx.subscribe();
            let initial_terminal_config = initial_terminal_config.clone();
            async move { handle_ws(ws, command, initial_terminal_config, config_rx).await }
        });

    let routes = websocket.or(web).with(warp::cors().allow_any_origin());

    let addr = format!("{}:{}", config.host, config.port)
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| anyhow::anyhow!("could not resolve host {}", config.host))?;

    println!("Starting webterm on http://{}:{}", config.host, config.port);
    warp::serve(routes).run(addr).await;
    Ok(())
}

async fn handle_asset(full_path: warp::filters::path::FullPath) -> Result<impl warp::Reply, Infallible> {
    let path = full_path.as_str();
    let asset_path = if path == "/" { "/" } else { path };

    let body = get_asset(asset_path).or_else(|| {
        let fallback = path.trim_start_matches('/');
        get_asset(fallback)
    });

    let reply: warp::reply::Response = match body {
        Some(body) => {
            let mime = match asset_path {
                "/" | "/index.html" => "text/html; charset=utf-8",
                "/app.js" | "app.js" => "application/javascript; charset=utf-8",
                "/css/xterm.css" | "css/xterm.css" => "text/css; charset=utf-8",
                _ => "application/octet-stream",
            };
            warp::reply::with_header(body, "content-type", mime).into_response()
        }
        None => warp::reply::with_status("Not Found", warp::http::StatusCode::NOT_FOUND).into_response(),
    };

    Ok(reply)
}

async fn handle_ws(
    ws: warp::ws::Ws,
    command: Vec<String>,
    initial_terminal_config: Option<TerminalConfig>,
    config_rx: broadcast::Receiver<Option<TerminalConfig>>,
) -> Result<impl warp::Reply, Infallible> {
    Ok(ws.on_upgrade(move |socket| async move {
        if let Err(err) = run_pty_connection(socket, command, initial_terminal_config, config_rx).await {
            eprintln!("PTY connection error: {err}");
        }
    }))
}

#[derive(Deserialize)]
struct ClientEvent {
    #[serde(rename = "type")]
    kind: String,
    data: Option<String>,
    cols: Option<u16>,
    rows: Option<u16>,
}

#[derive(Debug)]
enum OutboundMessage {
    TerminalData(Vec<u8>),
    Config(Option<TerminalConfig>),
}

async fn run_pty_connection(
    socket: warp::ws::WebSocket,
    command: Vec<String>,
    initial_terminal_config: Option<TerminalConfig>,
    mut config_rx: broadcast::Receiver<Option<TerminalConfig>>,
) -> anyhow::Result<()> {
    let pair = native_pty_system().openpty(PtySize::default())?;
    let mut cmd = CommandBuilder::new(command.first().cloned().unwrap_or_else(|| env::var("SHELL").unwrap_or_else(|_| "sh".to_string())));
    for arg in command.iter().skip(1) {
        cmd.arg(arg);
    }
    let _child = pair.slave.spawn_command(cmd)?;
    let mut reader = pair.master.try_clone_reader()?;
    let writer = pair.master.take_writer()?;

    let master_control = Arc::new(Mutex::new(pair.master));
    let master_writer = Arc::new(Mutex::new(writer));
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<OutboundMessage>();
    let tx_clone = tx.clone();

    let terminal_config_path = terminal_config_path();
    let initial_terminal_config = load_terminal_config(&terminal_config_path)?;
    // Only send config if it exists
    if let Some(config) = initial_terminal_config {
        tx.send(OutboundMessage::Config(Some(config))).ok();
    }

    let read_task = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let mut buffer = [0u8; 4096];
        while let Ok(n) = reader.read(&mut buffer) {
            if n == 0 {
                break;
            }
            tx_clone.send(OutboundMessage::TerminalData(buffer[..n].to_vec())).ok();
        }
        Ok(())
    });

    let send_task = tokio::spawn(async move {
        while let Some(message) = rx.recv().await {
            match message {
                OutboundMessage::TerminalData(chunk) => {
                    if ws_tx.send(Message::binary(chunk)).await.is_err() {
                        break;
                    }
                }
                OutboundMessage::Config(config) => {
                    // Only send config if it exists
                    if let Some(config) = config {
                        let payload = serde_json::to_string(&serde_json::json!({
                            "type": "config",
                            "config": config,
                        }))
                        .unwrap_or_else(|_| "{\"type\":\"config\"}".to_string());
                        if ws_tx.send(Message::text(payload)).await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    });

    loop {
        tokio::select! {
            Some(result) = ws_rx.next() => {
                let msg = match result {
                    Ok(msg) => msg,
                    Err(err) => {
                        eprintln!("websocket receive error: {err}");
                        break;
                    }
                };
                if msg.is_text() {
                    let text = msg.to_str().unwrap_or_default();
                    if let Ok(event) = serde_json::from_str::<ClientEvent>(text) {
                        match event.kind.as_str() {
                            "resize" => {
                                if let (Some(cols), Some(rows)) = (event.cols, event.rows) {
                                    let guard = master_control.lock().await;
                                    guard.resize(PtySize {
                                        cols,
                                        rows,
                                        pixel_width: 0,
                                        pixel_height: 0,
                                    })?;
                                }
                            }
                            "input" => {
                                if let Some(data) = event.data {
                                    let mut guard = master_writer.lock().await;
                                    guard.write_all(data.as_bytes())?;
                                }
                            }
                            _ => {
                                let mut guard = master_writer.lock().await;
                                guard.write_all(text.as_bytes())?;
                            }
                        }
                    } else {
                        let mut guard = master_writer.lock().await;
                        guard.write_all(text.as_bytes())?;
                    }
                } else if msg.is_binary() {
                    let data = msg.as_bytes();
                    let mut guard = master_writer.lock().await;
                    guard.write_all(data)?;
                }

                if msg.is_close() {
                    break;
                }
            }
            Ok(config) = config_rx.recv() => {
                tx.send(OutboundMessage::Config(config)).ok();
            }
            else => break,
        }
    }

    drop(tx);
    send_task.await.ok();
    read_task.await??;
    Ok(())
}