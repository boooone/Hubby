//! hubby: one API and web UI for Zigbee lights (via Zigbee2MQTT) and WLED controllers.
//!
//!   GET  /api/lights            -> all lights with current state
//!   POST /api/lights/{id}       -> {"on":true,"brightness":128,"color":"#ff8800","color_temp":370}
//!   POST /api/all               -> same body, applied to every light
//!   POST /api/control           -> {"lights":["lamp","lamp2"], ...same body} applied together
//!   GET/PUT /api/layouts        -> saved UI layouts (pages of tiles)
//!   GET  /api/scenes            -> saved scenes
//!   POST /api/scenes            -> {"name":"Movie","lights":[...]} saves current state (same name overwrites)
//!   POST /api/scenes/{id}/apply -> restore a scene
//!   DELETE /api/scenes/{id}
//!   GET  /ws                    -> live state, layout and scene updates (JSON)
//!   GET  /                      -> web UI

mod store;

use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::Context;
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, State,
    },
    http::StatusCode,
    response::{Html, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use futures_util::{future::join_all, SinkExt, StreamExt};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use store::{Layout, Scene, Store};
use tokio::sync::{broadcast, Mutex, RwLock};

// ---------- config ----------

#[derive(Deserialize)]
struct Config {
    listen: String,
    /// Where layouts and scenes are saved. Relative to the working directory.
    #[serde(default = "default_data_file")]
    data_file: String,
    mqtt: MqttConfig,
    lights: Vec<LightConfig>,
}

fn default_data_file() -> String {
    "hubby-data.json".into()
}

#[derive(Deserialize)]
struct MqttConfig {
    host: String,
    port: u16,
    base_topic: String,
}

#[derive(Deserialize, Clone)]
struct LightConfig {
    id: String,
    name: String,
    #[serde(flatten)]
    backend: Backend,
    #[serde(default)]
    color: bool,
    #[serde(default)]
    color_temp: bool,
}

/// The only place that knows which radio a light uses. To move a strip to
/// Zigbee later, change its `kind` in config.toml; nothing else changes.
#[derive(Deserialize, Clone)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum Backend {
    Zigbee { topic: String },
    Wled { host: String },
}

impl Backend {
    fn kind(&self) -> &'static str {
        match self {
            Backend::Zigbee { .. } => "zigbee",
            Backend::Wled { .. } => "wled",
        }
    }
}

// ---------- state & commands ----------

#[derive(Serialize, Clone, Default, PartialEq, Debug)]
struct LightState {
    online: bool,
    on: bool,
    brightness: u8, // 0-255
    #[serde(skip_serializing_if = "Option::is_none")]
    color: Option<String>, // "#rrggbb"
    #[serde(skip_serializing_if = "Option::is_none")]
    color_temp: Option<u16>, // mireds (153 cool .. 500 warm)
    /// Zigbee only: "xy"/"hs" when showing a color, "color_temp" when white.
    #[serde(skip_serializing_if = "Option::is_none")]
    color_mode: Option<String>,
}

#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub(crate) struct Command {
    #[serde(skip_serializing_if = "Option::is_none")]
    on: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    brightness: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    color: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    color_temp: Option<u16>,
}

#[derive(Deserialize)]
struct MultiCommand {
    lights: Vec<String>,
    #[serde(flatten)]
    cmd: Command,
}

#[derive(Deserialize)]
struct NewScene {
    name: String,
    /// Lights to include; all lights if omitted.
    lights: Option<Vec<String>>,
}

/// The command that would put a light back into `s`.
fn restore_command(l: &LightConfig, s: &LightState) -> Command {
    if !s.on {
        return Command { on: Some(false), ..Default::default() };
    }
    let white = s.color_mode.as_deref() == Some("color_temp");
    Command {
        on: Some(true),
        brightness: Some(s.brightness),
        color: if l.color && !white { s.color.clone() } else { None },
        color_temp: if l.color_temp && (white || !l.color) { s.color_temp } else { None },
    }
}

#[derive(Serialize, Clone)]
struct LightView {
    id: String,
    name: String,
    kind: &'static str,
    supports_color: bool,
    supports_color_temp: bool,
    state: LightState,
}

struct App {
    lights: Vec<LightConfig>,
    states: RwLock<HashMap<String, LightState>>,
    mqtt: AsyncClient,
    base_topic: String,
    http: reqwest::Client,
    tx: broadcast::Sender<String>,
    store: Mutex<Store>,
}

type Shared = Arc<App>;

impl App {
    fn light(&self, id: &str) -> Option<&LightConfig> {
        self.lights.iter().find(|l| l.id == id)
    }

    async fn view(&self, l: &LightConfig) -> LightView {
        let state = self.states.read().await.get(&l.id).cloned().unwrap_or_default();
        LightView {
            id: l.id.clone(),
            name: l.name.clone(),
            kind: l.backend.kind(),
            supports_color: l.color,
            supports_color_temp: l.color_temp,
            state,
        }
    }

    async fn all_views(&self) -> Vec<LightView> {
        let mut out = Vec::with_capacity(self.lights.len());
        for l in &self.lights {
            out.push(self.view(l).await);
        }
        out
    }

    /// Store a new state and push it to every connected UI if it changed.
    async fn set_state(&self, id: &str, new: LightState) {
        let changed = {
            let mut map = self.states.write().await;
            let old = map.insert(id.to_string(), new.clone());
            old.as_ref() != Some(&new)
        };
        if changed {
            if let Some(l) = self.light(id) {
                let msg = json!({ "type": "update", "light": self.view(l).await });
                let _ = self.tx.send(msg.to_string());
            }
        }
    }

    /// Sends commands to several lights at once, so they change together.
    async fn apply_many(&self, cmds: Vec<(LightConfig, Command)>) -> Result<(), String> {
        let results = join_all(cmds.iter().map(|(l, c)| async move {
            self.apply(l, c).await.map_err(|e| format!("{}: {e}", l.id))
        }))
        .await;
        let errors: Vec<String> = results.into_iter().filter_map(Result::err).collect();
        if errors.is_empty() { Ok(()) } else { Err(errors.join("\n")) }
    }

    fn notify(&self, kind: &str, data: Value) {
        let _ = self.tx.send(json!({ "type": kind, kind: data }).to_string());
    }

    async fn apply(&self, l: &LightConfig, cmd: &Command) -> anyhow::Result<()> {
        match &l.backend {
            Backend::Zigbee { topic } => {
                let mut body = serde_json::Map::new();
                if let Some(on) = cmd.on {
                    body.insert("state".into(), json!(if on { "ON" } else { "OFF" }));
                }
                if let Some(b) = cmd.brightness {
                    body.insert("brightness".into(), json!(b));
                }
                if let (Some(c), true) = (&cmd.color, l.color) {
                    body.insert("color".into(), json!({ "hex": c }));
                }
                if let (Some(t), true) = (cmd.color_temp, l.color_temp) {
                    body.insert("color_temp".into(), json!(t));
                }
                if body.is_empty() {
                    return Ok(());
                }
                // State comes back on the device's MQTT topic; no need to update here.
                self.mqtt
                    .publish(
                        format!("{}/{}/set", self.base_topic, topic),
                        QoS::AtLeastOnce,
                        false,
                        Value::Object(body).to_string(),
                    )
                    .await?;
            }
            Backend::Wled { host } => {
                let mut body = serde_json::Map::new();
                body.insert("v".into(), json!(true)); // ask WLED to reply with full state
                if let Some(on) = cmd.on {
                    body.insert("on".into(), json!(on));
                }
                if let Some(b) = cmd.brightness {
                    body.insert("bri".into(), json!(b));
                }
                if let Some(rgb) = cmd.color.as_deref().and_then(hex_to_rgb) {
                    body.insert("seg".into(), json!([{ "col": [rgb] }]));
                }
                let resp: Value = self
                    .http
                    .post(format!("http://{host}/json/state"))
                    .json(&Value::Object(body))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                let state = resp.get("state").unwrap_or(&resp);
                self.set_state(&l.id, parse_wled(state)).await;
            }
        }
        Ok(())
    }
}

// ---------- backend: Zigbee2MQTT ----------

async fn run_mqtt(app: Shared, mut eventloop: rumqttc::EventLoop) {
    let prefix = format!("{}/", app.base_topic);
    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                println!("mqtt: connected");
                for l in &app.lights {
                    if let Backend::Zigbee { topic } = &l.backend {
                        let t = format!("{prefix}{topic}");
                        let _ = app.mqtt.subscribe(&t, QoS::AtLeastOnce).await;
                        // Z2M doesn't retain state by default, so ask for it.
                        let get = json!({ "state": "", "brightness": "", "color": "", "color_temp": "" });
                        let _ = app
                            .mqtt
                            .publish(format!("{t}/get"), QoS::AtLeastOnce, false, get.to_string())
                            .await;
                    }
                }
            }
            Ok(Event::Incoming(Packet::Publish(p))) => {
                let Some(name) = p.topic.strip_prefix(&prefix) else { continue };
                let Some(l) = app.lights.iter().find(|l| matches!(&l.backend, Backend::Zigbee { topic } if topic == name)) else {
                    continue;
                };
                let Ok(v) = serde_json::from_slice::<Value>(&p.payload) else { continue };
                // Z2M sends partial updates, so merge into what we have.
                let mut s = app.states.read().await.get(&l.id).cloned().unwrap_or_default();
                merge_z2m(&mut s, &v);
                app.set_state(&l.id.clone(), s).await;
            }
            Ok(_) => {}
            Err(e) => {
                eprintln!("mqtt: {e}; retrying in 2s");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

fn merge_z2m(s: &mut LightState, v: &Value) {
    s.online = true;
    if let Some(st) = v.get("state").and_then(Value::as_str) {
        s.on = st.eq_ignore_ascii_case("ON");
    }
    if let Some(b) = v.get("brightness").and_then(Value::as_u64) {
        s.brightness = b.min(255) as u8;
    }
    if let Some(t) = v.get("color_temp").and_then(Value::as_u64) {
        s.color_temp = Some(t as u16);
    }
    if let Some(m) = v.get("color_mode").and_then(Value::as_str) {
        s.color_mode = Some(m.to_string());
    }
    // Only trust the color when the bulb is actually in color mode.
    let in_xy = v.get("color_mode").and_then(Value::as_str).map_or(true, |m| m != "color_temp");
    if let (Some(c), true) = (v.get("color"), in_xy) {
        if let (Some(x), Some(y)) = (c.get("x").and_then(Value::as_f64), c.get("y").and_then(Value::as_f64)) {
            s.color = Some(xy_to_hex(x, y));
        }
    }
}

/// CIE xy -> sRGB hex at full brightness (Philips' published conversion).
fn xy_to_hex(x: f64, y: f64) -> String {
    if y <= 0.0 {
        return "#ffffff".into();
    }
    let (yy, xx, zz) = (1.0, x / y, (1.0 - x - y) / y);
    let r = xx * 1.656492 - yy * 0.354851 - zz * 0.255038;
    let g = -xx * 0.707196 + yy * 1.655397 + zz * 0.036152;
    let b = xx * 0.051713 - yy * 0.121364 + zz * 1.011530;
    let gamma = |c: f64| if c <= 0.0031308 { 12.92 * c } else { 1.055 * c.powf(1.0 / 2.4) - 0.055 };
    let (r, g, b) = (gamma(r.max(0.0)), gamma(g.max(0.0)), gamma(b.max(0.0)));
    let m = r.max(g).max(b).max(1e-9);
    let to8 = |c: f64| ((c / m).clamp(0.0, 1.0) * 255.0).round() as u8;
    format!("#{:02x}{:02x}{:02x}", to8(r), to8(g), to8(b))
}

// ---------- backend: WLED ----------

async fn run_wled_poller(app: Shared) {
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    loop {
        tick.tick().await;
        for l in app.lights.clone() {
            let Backend::Wled { host } = &l.backend else { continue };
            let res = app
                .http
                .get(format!("http://{host}/json/state"))
                .send()
                .await
                .and_then(|r| r.error_for_status());
            let state = match res {
                Ok(r) => match r.json::<Value>().await {
                    Ok(v) => parse_wled(&v),
                    Err(_) => offline(&app, &l.id).await,
                },
                Err(_) => offline(&app, &l.id).await,
            };
            app.set_state(&l.id, state).await;
        }
    }
}

async fn offline(app: &App, id: &str) -> LightState {
    let mut s = app.states.read().await.get(id).cloned().unwrap_or_default();
    s.online = false;
    s
}

fn parse_wled(v: &Value) -> LightState {
    let color = v
        .pointer("/seg/0/col/0")
        .and_then(Value::as_array)
        .filter(|c| c.len() >= 3)
        .map(|c| {
            let ch = |i: usize| c[i].as_u64().unwrap_or(0).min(255);
            format!("#{:02x}{:02x}{:02x}", ch(0), ch(1), ch(2))
        });
    LightState {
        online: true,
        on: v.get("on").and_then(Value::as_bool).unwrap_or(false),
        brightness: v.get("bri").and_then(Value::as_u64).unwrap_or(0).min(255) as u8,
        color,
        color_temp: None,
        color_mode: None,
    }
}

fn hex_to_rgb(s: &str) -> Option<[u8; 3]> {
    let s = s.strip_prefix('#').unwrap_or(s);
    if s.len() != 6 {
        return None;
    }
    let p = |i: usize| u8::from_str_radix(&s[i..i + 2], 16).ok();
    Some([p(0)?, p(2)?, p(4)?])
}

// ---------- HTTP API ----------

async fn list(State(app): State<Shared>) -> Json<Vec<LightView>> {
    Json(app.all_views().await)
}

async fn control(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(cmd): Json<Command>,
) -> impl IntoResponse {
    let Some(l) = app.light(&id).cloned() else {
        return (StatusCode::NOT_FOUND, format!("no light '{id}'")).into_response();
    };
    match app.apply(&l, &cmd).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    }
}

fn done(r: Result<(), String>) -> axum::response::Response {
    match r {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, e).into_response(),
    }
}

async fn control_all(State(app): State<Shared>, Json(cmd): Json<Command>) -> impl IntoResponse {
    let cmds = app.lights.iter().map(|l| (l.clone(), cmd.clone())).collect();
    done(app.apply_many(cmds).await)
}

async fn control_many(State(app): State<Shared>, Json(m): Json<MultiCommand>) -> impl IntoResponse {
    let mut cmds = Vec::new();
    for id in &m.lights {
        match app.light(id) {
            Some(l) => cmds.push((l.clone(), m.cmd.clone())),
            None => return (StatusCode::NOT_FOUND, format!("no light '{id}'")).into_response(),
        }
    }
    done(app.apply_many(cmds).await)
}

// ---------- layouts & scenes ----------

async fn get_layouts(State(app): State<Shared>) -> Json<Vec<Layout>> {
    Json(app.store.lock().await.data.layouts.clone())
}

async fn put_layouts(State(app): State<Shared>, Json(layouts): Json<Vec<Layout>>) -> impl IntoResponse {
    let mut store = app.store.lock().await;
    store.data.layouts = layouts;
    if let Err(e) = store.save() {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("saving: {e}")).into_response();
    }
    app.notify("layouts", json!(store.data.layouts));
    StatusCode::NO_CONTENT.into_response()
}

async fn get_scenes(State(app): State<Shared>) -> Json<Vec<Scene>> {
    Json(app.store.lock().await.data.scenes.clone())
}

async fn save_scene(State(app): State<Shared>, Json(req): Json<NewScene>) -> impl IntoResponse {
    let name = req.name.trim().to_string();
    if name.is_empty() {
        return (StatusCode::BAD_REQUEST, "scene needs a name".to_string()).into_response();
    }
    let wanted: Vec<&LightConfig> = match &req.lights {
        Some(ids) => app.lights.iter().filter(|l| ids.contains(&l.id)).collect(),
        None => app.lights.iter().collect(),
    };
    let states = app.states.read().await;
    // Offline lights have no trustworthy state, so leave them out.
    let captured = wanted
        .into_iter()
        .filter_map(|l| states.get(&l.id).filter(|s| s.online).map(|s| (l.id.clone(), restore_command(l, s))))
        .collect::<std::collections::BTreeMap<_, _>>();
    drop(states);
    if captured.is_empty() {
        return (StatusCode::CONFLICT, "none of those lights are online".to_string()).into_response();
    }

    let mut store = app.store.lock().await;
    let scene = match store.data.scenes.iter_mut().find(|s| s.name.eq_ignore_ascii_case(&name)) {
        Some(existing) => {
            existing.states = captured;
            existing.clone()
        }
        None => {
            let s = Scene { id: store::new_id(), name, states: captured };
            store.data.scenes.push(s.clone());
            s
        }
    };
    if let Err(e) = store.save() {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("saving: {e}")).into_response();
    }
    app.notify("scenes", json!(store.data.scenes));
    Json(scene).into_response()
}

async fn apply_scene(State(app): State<Shared>, Path(id): Path<String>) -> impl IntoResponse {
    let Some(scene) = app.store.lock().await.data.scenes.iter().find(|s| s.id == id).cloned() else {
        return (StatusCode::NOT_FOUND, format!("no scene '{id}'")).into_response();
    };
    let cmds = scene
        .states
        .iter()
        .filter_map(|(lid, c)| app.light(lid).map(|l| (l.clone(), c.clone())))
        .collect();
    done(app.apply_many(cmds).await)
}

async fn delete_scene(State(app): State<Shared>, Path(id): Path<String>) -> impl IntoResponse {
    let mut store = app.store.lock().await;
    let before = store.data.scenes.len();
    store.data.scenes.retain(|s| s.id != id);
    if store.data.scenes.len() == before {
        return (StatusCode::NOT_FOUND, format!("no scene '{id}'")).into_response();
    }
    if let Err(e) = store.save() {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("saving: {e}")).into_response();
    }
    app.notify("scenes", json!(store.data.scenes));
    StatusCode::NO_CONTENT.into_response()
}

async fn ws(State(app): State<Shared>, upgrade: WebSocketUpgrade) -> impl IntoResponse {
    upgrade.on_upgrade(move |socket| ws_session(app, socket))
}

async fn ws_session(app: Shared, socket: WebSocket) {
    let (mut tx, mut rx) = socket.split();
    let mut updates = app.tx.subscribe();
    let (layouts, scenes) = {
        let s = app.store.lock().await;
        (s.data.layouts.clone(), s.data.scenes.clone())
    };
    let snapshot = json!({
        "type": "all",
        "lights": app.all_views().await,
        "layouts": layouts,
        "scenes": scenes,
    })
    .to_string();
    if tx.send(Message::Text(snapshot.into())).await.is_err() {
        return;
    }
    loop {
        tokio::select! {
            msg = updates.recv() => {
                let text = match msg {
                    Ok(t) => t,
                    // Fell behind: resend everything.
                    Err(broadcast::error::RecvError::Lagged(_)) =>
                        json!({ "type": "all", "lights": app.all_views().await }).to_string(),
                    Err(_) => return,
                };
                if tx.send(Message::Text(text.into())).await.is_err() { return; }
            }
            incoming = rx.next() => {
                if !matches!(incoming, Some(Ok(_))) { return; }
            }
        }
    }
}

// ---------- main ----------

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let path = std::env::args().nth(1).unwrap_or_else(|| "config.toml".into());
    let cfg: Config = toml::from_str(&std::fs::read_to_string(&path).with_context(|| format!("reading {path}"))?)
        .with_context(|| format!("parsing {path}"))?;

    let mut opts = MqttOptions::new("hubby", &cfg.mqtt.host, cfg.mqtt.port);
    opts.set_keep_alive(Duration::from_secs(30));
    let (mqtt, eventloop) = AsyncClient::new(opts, 64);

    let store = Store::open(&cfg.data_file).with_context(|| format!("reading {}", cfg.data_file))?;
    let (tx, _) = broadcast::channel(256);
    let app = Arc::new(App {
        lights: cfg.lights,
        states: RwLock::new(HashMap::new()),
        mqtt,
        base_topic: cfg.mqtt.base_topic,
        http: reqwest::Client::builder().timeout(Duration::from_millis(1500)).build()?,
        tx,
        store: Mutex::new(store),
    });

    tokio::spawn(run_mqtt(app.clone(), eventloop));
    tokio::spawn(run_wled_poller(app.clone()));

    let router = Router::new()
        .route("/", get(|| async { Html(include_str!("../static/index.html")) }))
        .route("/api/lights", get(list))
        .route("/api/lights/{id}", post(control))
        .route("/api/all", post(control_all))
        .route("/api/control", post(control_many))
        .route("/api/layouts", get(get_layouts).put(put_layouts))
        .route("/api/scenes", get(get_scenes).post(save_scene))
        .route("/api/scenes/{id}", axum::routing::delete(delete_scene))
        .route("/api/scenes/{id}/apply", post(apply_scene))
        .route("/ws", get(ws))
        .with_state(app);

    let listener = tokio::net::TcpListener::bind(&cfg.listen).await?;
    println!("hubby listening on http://{}", cfg.listen);
    axum::serve(listener, router).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_example_config() {
        let cfg: Config = toml::from_str(include_str!("../config.toml")).unwrap();
        assert_eq!(cfg.lights.len(), 3);
        assert!(matches!(cfg.lights[0].backend, Backend::Zigbee { .. }));
        assert!(matches!(cfg.lights[1].backend, Backend::Wled { .. }));
    }

    #[test]
    fn color_helpers() {
        assert_eq!(hex_to_rgb("#ff8000"), Some([255, 128, 0]));
        assert_eq!(hex_to_rgb("nope"), None);
        let red = xy_to_hex(0.6915, 0.3083);
        assert!(red.starts_with("#ff"), "{red}");
    }

    #[test]
    fn merges_partial_z2m_updates() {
        let mut s = LightState::default();
        merge_z2m(&mut s, &json!({"state":"ON","brightness":120,"color_temp":370,"color_mode":"color_temp"}));
        merge_z2m(&mut s, &json!({"brightness":200}));
        assert!(s.on && s.online);
        assert_eq!((s.brightness, s.color_temp), (200, Some(370)));
    }

    #[test]
    fn restore_commands_keep_the_active_mode() {
        let cfg: Config = toml::from_str(include_str!("../config.toml")).unwrap();
        let mut color_bulb = cfg.lights[0].clone();
        color_bulb.color = true;
        let white = LightState {
            online: true, on: true, brightness: 100,
            color: Some("#ff0000".into()), color_temp: Some(400), color_mode: Some("color_temp".into()),
        };
        let c = restore_command(&color_bulb, &white);
        assert_eq!((c.color, c.color_temp), (None, Some(400)));
        let red = LightState { color_mode: Some("xy".into()), ..white.clone() };
        let c = restore_command(&color_bulb, &red);
        assert_eq!((c.color.as_deref(), c.color_temp), (Some("#ff0000"), None));
        let off = LightState { on: false, ..white };
        assert_eq!(restore_command(&color_bulb, &off), Command { on: Some(false), ..Default::default() });
    }

    #[test]
    fn parses_wled_state() {
        let s = parse_wled(&json!({"on":true,"bri":90,"seg":[{"col":[[255,0,16],[0,0,0],[0,0,0]]}]}));
        assert_eq!((s.on, s.brightness, s.color.as_deref()), (true, 90, Some("#ff0010")));
    }
}
