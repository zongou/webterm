use futures::{SinkExt, StreamExt};
use portable_pty::{native_pty_system, CommandBuilder, PtySize};
use serde::Deserialize;
use std::convert::Infallible;
use std::env;
use std::io::{Read, Write};
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use warp::filters::ws::Message;
use warp::reply::Reply;
use warp::Filter;

include!(concat!(env!("OUT_DIR"), "/embedded_assets.rs"));

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let web = warp::path::full()
        .and(warp::get())
        .and_then(handle_asset);

    let websocket = warp::path("ws")
        .and(warp::ws())
        .and_then(handle_ws);

    let routes = websocket.or(web).with(warp::cors().allow_any_origin());

    let port = env::var("PORT").ok().and_then(|port| port.parse().ok()).unwrap_or(3030);
    println!("Starting websh on http://127.0.0.1:{}", port);
    warp::serve(routes).run(([127, 0, 0, 1], port)).await;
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

async fn handle_ws(ws: warp::ws::Ws) -> Result<impl warp::Reply, Infallible> {
    Ok(ws.on_upgrade(|socket| async move {
        if let Err(err) = run_pty_connection(socket).await {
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

async fn run_pty_connection(socket: warp::ws::WebSocket) -> anyhow::Result<()> {
    let shell = env::var("SHELL").unwrap_or_else(|_| String::from("sh"));
    let pair = native_pty_system().openpty(PtySize::default())?;
    let cmd = CommandBuilder::new(shell);
    let _child = pair.slave.spawn_command(cmd)?;
    let mut reader = pair.master.try_clone_reader()?;

    let (mut ws_tx, mut ws_rx) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();

    let master_writer = Arc::new(Mutex::new(pair.master));
    let tx_clone = tx.clone();

    let read_task = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let mut buffer = [0u8; 4096];
        while let Ok(n) = reader.read(&mut buffer) {
            if n == 0 {
                break;
            }
            tx_clone.send(buffer[..n].to_vec()).ok();
        }
        Ok(())
    });

    let send_task = tokio::spawn(async move {
        while let Some(chunk) = rx.recv().await {
            if ws_tx.send(Message::binary(chunk)).await.is_err() {
                break;
            }
        }
    });

    while let Some(result) = ws_rx.next().await {
        let msg = result?;
        if msg.is_text() {
            let text = msg.to_str().unwrap_or_default();
            if let Ok(event) = serde_json::from_str::<ClientEvent>(text) {
                match event.kind.as_str() {
                    "resize" => {
                        if let (Some(cols), Some(rows)) = (event.cols, event.rows) {
                            let guard = master_writer.lock().await;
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

    drop(tx);
    send_task.await.ok();
    read_task.await??;
    Ok(())
}
