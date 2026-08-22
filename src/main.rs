use axum::{
    extract::{ws::WebSocket, ws::Message, Request},
    extract::ws::WebSocketUpgrade,
    response::Response,
    routing::get,
    Router,
};
use axum::http::StatusCode;
use tower_http::cors::CorsLayer;
use clap::{Parser, error::ErrorKind};
use futures::{SinkExt, StreamExt};
use portable_pty::{native_pty_system, CommandBuilder, PtySize};
use std::env;
use std::fs;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, Mutex};
use tokio::time;
use tokio::signal;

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

fn load_terminal_config_file(path: &Path) -> anyhow::Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(contents) => Ok(Some(contents)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

async fn watch_terminal_config_file(path: PathBuf, config_tx: broadcast::Sender<Option<String>>) {
    let mut previous_file_hash = None;
    
    loop {
        time::sleep(Duration::from_secs(1)).await;
        
        match load_terminal_config_file(&path) {
            Ok(Some(contents)) => {
                // Calculate a simple hash/checksum of the file contents
                let current_hash = calculate_file_hash(&contents);
                
                // Only send if the file has changed
                if previous_file_hash != Some(current_hash) {
                    previous_file_hash = Some(current_hash);
                    let _ = config_tx.send(Some(contents));
                }
            }
            Ok(None) => {
                // File doesn't exist - send None if previously existed
                if previous_file_hash.is_some() {
                    previous_file_hash = None;
                    let _ = config_tx.send(None);
                }
            }
            Err(err) => eprintln!("failed to watch terminal config {:?}: {err}", path),
        }
    }
}

fn calculate_file_hash(contents: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    use std::collections::hash_map::DefaultHasher;
    
    let mut hasher = DefaultHasher::new();
    contents.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::{load_terminal_config_file, parse_config, calculate_file_hash};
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
    fn loads_terminal_config_file_contents() {
        let unique_id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let temp_dir = std::env::temp_dir().join(format!("webterm-config-{unique_id}"));
        fs::create_dir_all(&temp_dir).unwrap();
        let config_path = temp_dir.join("config.json");

        let config_content = r##"{"fontSize":20,"fontFamily":"Courier New","theme":{"background":"#111111"},"cursorBlink":false,"cursorStyle":"underline","fullscreen":true,"enableSixel":false}"##;
        fs::write(&config_path, config_content).unwrap();

        let config = load_terminal_config_file(&config_path).unwrap();
        assert!(config.is_some());
        let loaded_content = config.unwrap();
        assert_eq!(loaded_content, config_content);

        fs::remove_dir_all(temp_dir).unwrap();
    }

    #[test]
    fn calculates_file_hash() {
        let content1 = "test content";
        let content2 = "test content";
        let content3 = "different content";
        
        let hash1 = calculate_file_hash(content1);
        let hash2 = calculate_file_hash(content2);
        let hash3 = calculate_file_hash(content3);
        
        assert_eq!(hash1, hash2);
        assert_ne!(hash1, hash3);
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Some(config) = parse_config(env::args())? else {
        return Ok(());
    };

    let terminal_config_path = terminal_config_path();
    let (config_tx, _config_rx) = broadcast::channel(16);
    let watcher_tx = config_tx.clone();
    tokio::spawn(async move {
        watch_terminal_config_file(terminal_config_path, watcher_tx).await;
    });

    let app_config = Arc::new(config.clone());
    let config_tx_clone = config_tx.clone();

    let app = Router::new()
        .route("/ws", get(move |ws: WebSocketUpgrade| {
            let command = if app_config.command.is_empty() {
                AppConfig::default_command()
            } else {
                app_config.command.clone()
            };
            let config_rx = config_tx_clone.subscribe();
            async move {
                ws.on_upgrade(move |socket| async move {
                    if let Err(err) = run_pty_connection(socket, command, config_rx).await {
                        eprintln!("PTY connection error: {err}");
                    }
                })
            }
        }))
        .route("/*path", get(handle_asset))
        .route("/", get(handle_asset))
        .layer(CorsLayer::permissive());

    let addr = SocketAddr::from(([0, 0, 0, 0], config.port));

    println!("Starting webterm on http://{}:{}", config.host, config.port);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let server = axum::serve(listener, app);
    let handle = server.with_graceful_shutdown(shutdown_signal());
    handle.await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

async fn handle_asset(request: Request) -> Response {
    let path = request.uri().path();
    let asset_path = if path == "/" { "/" } else { path };

    let body = get_asset(asset_path).or_else(|| {
        let fallback = path.trim_start_matches('/');
        get_asset(fallback)
    });

    match body {
        Some(body) => {
            let mime = match asset_path {
                "/" | "/index.html" => "text/html; charset=utf-8",
                "/app.js" | "app.js" => "application/javascript; charset=utf-8",
                "/css/xterm.css" | "css/xterm.css" => "text/css; charset=utf-8",
                _ => "application/octet-stream",
            };
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", mime)
                .body(body.into())
                .unwrap()
        }
        None => Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body("Not Found".into())
            .unwrap(),
    }
}

#[derive(serde::Deserialize)]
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
    Config(Option<String>),
}

async fn run_pty_connection(
    socket: WebSocket,
    command: Vec<String>,
    mut config_rx: broadcast::Receiver<Option<String>>,
) -> anyhow::Result<()> {
    let pair = native_pty_system().openpty(PtySize::default())?;
    let mut cmd = CommandBuilder::new(command.first().cloned().unwrap_or_else(|| env::var("SHELL").unwrap_or_else(|_| "sh".to_string())));
    for arg in command.iter().skip(1) {
        cmd.arg(arg);
    }
    cmd.cwd(std::env::current_dir()?);
    let _child = pair.slave.spawn_command(cmd)?;
    let mut reader = pair.master.try_clone_reader()?;
    let writer = pair.master.take_writer()?;

    let master_control = Arc::new(Mutex::new(pair.master));
    let master_writer = Arc::new(Mutex::new(writer));
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<OutboundMessage>();
    let tx_clone = tx.clone();

    let terminal_config_path = terminal_config_path();
    let initial_terminal_config = load_terminal_config_file(&terminal_config_path)?;
    
    // Send initial config if file exists
    if let Some(config_content) = initial_terminal_config {
        tx.send(OutboundMessage::Config(Some(config_content))).ok();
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
                    if ws_tx.send(Message::Binary(chunk)).await.is_err() {
                        break;
                    }
                }
                OutboundMessage::Config(config) => {
                    let payload = match config {
                        Some(config_content) => {
                            // Send the raw JSON file content
                            serde_json::json!({
                                "type": "config",
                                "config": config_content,
                            }).to_string()
                        }
                        None => {
                            // Send empty config
                            serde_json::json!({
                                "type": "config",
                                "config": "",
                            }).to_string()
                        }
                    };
                    
                    if ws_tx.send(Message::Text(payload)).await.is_err() {
                        break;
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
                match msg {
                    Message::Text(text) => {
                        if let Ok(event) = serde_json::from_str::<ClientEvent>(&text) {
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
                    }
                    Message::Binary(data) => {
                        let mut guard = master_writer.lock().await;
                        guard.write_all(&data)?;
                    }
                    Message::Close(_) => {
                        break;
                    }
                    _ => {}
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