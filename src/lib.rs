//! Denon / Marantz AV receivers over telnet (TCP 23) and the web API
//! (src/drivers/denon-avr.ts, where the protocol, the volume scale and the
//! "deaf after waking" behaviour are described). Same behaviour, same messages.
use anyhow::{anyhow, bail};
use async_trait::async_trait;
use hc_driver_sdk::Driver;
use hc_driver_sdk::ctx::Ctx;
use hc_driver_sdk::http;
use hc_driver_sdk::net;
use hc_driver_sdk::protocol::{Json, Level, Status, js_number, js_string};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;

struct Source {
    n: u32,
    code: &'static str,
    names: &'static [&'static str],
    video: bool,
}

const SOURCES: &[Source] = &[
    Source {
        n: 5,
        code: "CD",
        names: &[],
        video: true,
    },
    Source {
        n: 6,
        code: "DVD",
        names: &[],
        video: true,
    },
    Source {
        n: 8,
        code: "BD",
        names: &["BLU-RAY"],
        video: true,
    },
    Source {
        n: 9,
        code: "PHONO",
        names: &[],
        video: false,
    },
    Source {
        n: 10,
        code: "SAT/CBL",
        names: &["CBL/SAT"],
        video: true,
    },
    Source {
        n: 11,
        code: "TV",
        names: &["TV AUDIO"],
        video: true,
    },
    Source {
        n: 12,
        code: "GAME",
        names: &[],
        video: true,
    },
    Source {
        n: 13,
        code: "MPLAY",
        names: &["MEDIA PLAYER"],
        video: true,
    },
    Source {
        n: 15,
        code: "AUX1",
        names: &[],
        video: true,
    },
    Source {
        n: 16,
        code: "AUX2",
        names: &[],
        video: true,
    },
    Source {
        n: 27,
        code: "NET",
        names: &["HEOS MUSIC", "ONLINE MUSIC"],
        video: false,
    },
    Source {
        n: 31,
        code: "TUNER",
        names: &[],
        video: false,
    },
    Source {
        n: 90,
        code: "BT",
        names: &["BLUETOOTH"],
        video: true,
    },
];

/// Control4 input binding → the receiver's source code.
pub fn code_for_input(binding: f64) -> Option<&'static str> {
    if !(1000.0..4000.0).contains(&binding) {
        return None;
    }
    SOURCES
        .iter()
        .find(|s| f64::from(s.n) == binding % 1000.0)
        .map(|s| s.code)
}

fn source_named(name: &str) -> Option<&'static Source> {
    let c = name.trim().to_uppercase();
    SOURCES
        .iter()
        .find(|x| x.code == c || x.names.contains(&c.as_str()))
}

/// The receiver's source (code or web name) → the input binding shown.
pub fn input_for_code(code: &str) -> Option<u32> {
    source_named(code).map(|s| if s.video { 1000 } else { 3000 } + s.n)
}

/// A web status input name ("Blu-ray") → the source code ("BD"); unknown names pass through.
pub fn code_for_name(name: &str) -> String {
    source_named(name)
        .map(|s| s.code.to_string())
        .unwrap_or_else(|| name.trim().to_uppercase())
}

fn js_num(s: &str) -> f64 {
    js_number(Some(&Value::from(s)))
        .as_f64()
        .unwrap_or(f64::NAN)
}
/// JavaScript's Math.round.
fn round(x: f64) -> f64 {
    (x + 0.5).floor()
}

/// "45" → 45, "455" → 45.5 (the protocol's half steps).
pub fn parse_mv(v: &str) -> f64 {
    if v.chars().count() == 3 {
        js_num(v) / 10.0
    } else {
        js_num(v)
    }
}

/// 45 → "45", 45.5 → "455", 5 → "05".
pub fn format_mv(mv: f64) -> String {
    let half = round(mv * 2.0) / 2.0;
    let whole = half.floor();
    format!(
        "{:02}{}",
        whole as i64,
        if half % 1.0 != 0.0 { "5" } else { "" }
    )
}

pub fn level_from_mv(mv: f64, max: f64) -> f64 {
    round(mv / max * 100.0).clamp(0.0, 100.0)
}
pub fn mv_from_level(level: f64, max: f64) -> f64 {
    round(level.clamp(0.0, 100.0) / 100.0 * max * 2.0) / 2.0
}

/// Volume ceiling while the receiver's own limit is unknown (-10 dB).
const SAFE_MAX: f64 = 70.0;
/// How long the receiver may ignore commands after waking (see the TS driver).
const DEAF_MS: f64 = 85_000.0;
/// Denon's protocol: the next command goes out 1 second after a power on.
const AFTER_WAKE_MS: f64 = 1000.0;
/// For this long after waking, the receiver may drop its volume to 0 by itself,
/// even after reporting the right one (seen on the SR7012, about 2 s in).
const HOLD_MS: f64 = 15_000.0;

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64() * 1000.0)
        .unwrap_or(0.0)
}
async fn sleep_ms(ms: f64) {
    if ms > 0.0 {
        tokio::time::sleep(Duration::from_millis(ms as u64)).await;
    }
}

/// encodeURIComponent.
fn encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// `<Tag><value>…</value>` in the web status.
fn xml_value(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let mut from = 0;
    while let Some(rel) = xml[from..].find(&open) {
        let after = from + rel + open.len();
        from = after;
        let rest = xml[after..].trim_start();
        if let Some(v) = rest.strip_prefix("<value>") {
            let end = v.find('<')?;
            if v[end..].starts_with("</value>") {
                return Some(v[..end].trim().to_string());
            }
        }
    }
    None
}

/// The web status volume (dB, 0 dB = 80) on the receiver's scale. At its very
/// lowest (0.0 on the display) the receiver says "--", as it does in standby.
fn web_volume(v: Option<&str>, on: bool) -> Option<f64> {
    match v {
        Some("--") => on.then_some(0.0),
        Some(v) if !v.is_empty() => Some(js_num(v) + 80.0).filter(|n| n.is_finite()),
        _ => None,
    }
}

#[derive(Default, Clone)]
struct AvState {
    power: Option<bool>,
    code: Option<String>,
    mv: Option<f64>,
    max: Option<f64>,
    mute: Option<bool>,
    surround: Option<String>,
    preset: Option<f64>,
}

#[derive(Default)]
struct Patch {
    power: Option<bool>,
    code: Option<String>,
    mv: Option<f64>,
    max: Option<f64>,
    mute: Option<bool>,
    surround: Option<String>,
    preset: Option<f64>,
}

/// A volume and/or mute being set, and the volume it was before.
struct Sound {
    mv: Option<f64>,
    mute: Option<bool>,
    was: Option<f64>,
    /// Until then, a drop to 0 is the receiver's own doing: set it again.
    hold_until: f64,
    vol_intent: u64,
    mute_intent: u64,
}

impl Sound {
    fn pending(&self) -> bool {
        self.mv.is_some() || self.mute.is_some()
    }
}

impl std::fmt::Display for Sound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mute = self.mute.map(|m| if m { "mute" } else { "unmute" });
        match (self.mv, mute) {
            (Some(v), Some(m)) => write!(f, "volume {v} and {m}"),
            (Some(v), None) => write!(f, "volume {v}"),
            (None, m) => f.write_str(m.unwrap_or("nothing")),
        }
    }
}

pub struct Denon {
    me: OnceLock<Weak<Denon>>,
    ctx: Ctx,
    r: u32,
    tuner: Option<u32>,
    bt: Option<u32>,
    telnet_port: u16,
    http_port: u16,
    mac: String,
    use_telnet: bool,
    deaf_ms: f64,
    host: Mutex<String>,
    st: Mutex<AvState>,
    woke_at: Mutex<f64>,
    /// The telnet connection: its generation (to tell a stale close apart) and writer.
    sock: tokio::sync::Mutex<Option<(u64, OwnedWriteHalf)>>,
    sock_up: AtomicBool,
    sock_gen: AtomicU64,
    buf: Mutex<String>,
    stopped: AtomicBool,
    failures: AtomicU32,
    last_write: Mutex<f64>,
    write_chain: tokio::sync::Mutex<()>,
    linking: tokio::sync::Mutex<()>,
    link_gen: AtomicU64,
    intent: AtomicU64,
    /// Bumped by every volume / mute command, so an older retry of it stops.
    vol_intent: AtomicU64,
    mute_intent: AtomicU64,
}

impl Denon {
    pub fn new(ctx: Ctx) -> Self {
        let by = |t: &str| {
            ctx.device()
                .proxies
                .iter()
                .find(|p| p.kind == t)
                .map(|p| p.binding_id)
        };
        let r = by("receiver").unwrap_or(5001);
        let (tuner, bt) = (by("tuner"), by("media_player"));
        let port_or = |name: &str, d: u16| {
            let v = ctx.prop(name);
            if v.is_empty() {
                d
            } else {
                v.trim().parse().unwrap_or(d)
            }
        };
        let telnet_port = port_or("IP Port", 23);
        let http_port = port_or("HTTP Port", 8080);
        let mac = {
            let m = ctx.prop("MAC Address");
            if m.is_empty() {
                ctx.prop("Ether MAC Address")
            } else {
                m
            }
        };
        let control = if ctx.has_prop("Control") {
            ctx.prop("Control")
        } else {
            "Web".into()
        };
        let use_telnet = control.to_lowercase().starts_with("tel");
        let deaf_raw = ctx.prop("Deaf After Wake (ms)");
        let deaf_ms = if !deaf_raw.is_empty() && js_num(&deaf_raw) >= 0.0 {
            js_num(&deaf_raw)
        } else {
            DEAF_MS
        };
        let host = ctx.prop("Host");
        Denon {
            me: OnceLock::new(),
            ctx,
            r,
            tuner,
            bt,
            telnet_port,
            http_port,
            mac,
            use_telnet,
            deaf_ms,
            host: Mutex::new(host),
            st: Mutex::new(AvState::default()),
            woke_at: Mutex::new(0.0),
            sock: tokio::sync::Mutex::new(None),
            sock_up: AtomicBool::new(false),
            sock_gen: AtomicU64::new(0),
            buf: Mutex::new(String::new()),
            stopped: AtomicBool::new(false),
            failures: AtomicU32::new(0),
            last_write: Mutex::new(0.0),
            write_chain: tokio::sync::Mutex::new(()),
            linking: tokio::sync::Mutex::new(()),
            link_gen: AtomicU64::new(0),
            intent: AtomicU64::new(0),
            vol_intent: AtomicU64::new(0),
            mute_intent: AtomicU64::new(0),
        }
    }

    fn me(&self) -> Arc<Denon> {
        self.me.get().and_then(Weak::upgrade).expect("started")
    }
    fn host(&self) -> String {
        self.host.lock().unwrap().clone()
    }
    fn sock_up(&self) -> bool {
        self.sock_up.load(Ordering::SeqCst)
    }
    fn st(&self) -> AvState {
        self.st.lock().unwrap().clone()
    }

    fn max_volume(&self) -> f64 {
        let user = js_num(&self.ctx.prop("Max Volume"));
        // In standby the receiver doesn't say its limit: until it does, stay well under 0 dB (80).
        let st_max = self.st.lock().unwrap().max.unwrap_or(SAFE_MAX);
        st_max.min(if user > 0.0 { user } else { 98.0 })
    }

    fn publish(&self, p: Patch) {
        let (before, now) = {
            let mut st = self.st.lock().unwrap();
            let before = st.clone();
            if p.power.is_some() {
                st.power = p.power;
            }
            if p.code.is_some() {
                st.code = p.code.clone();
            }
            if p.mv.is_some() {
                st.mv = p.mv;
            }
            if p.max.is_some() {
                st.max = p.max;
            }
            if p.mute.is_some() {
                st.mute = p.mute;
            }
            if p.surround.is_some() {
                st.surround = p.surround.clone();
            }
            if p.preset.is_some() {
                st.preset = p.preset;
            }
            (before, st.clone())
        };
        // Woken by anyone (its remote, HDMI-CEC, us): the deaf spell starts now.
        if p.power == Some(true) && before.power == Some(false) {
            *self.woke_at.lock().unwrap() = now_ms();
        }
        let input = now.code.as_deref().and_then(input_for_code);
        let input_v = input.map(Value::from).unwrap_or(Value::Null);
        let mut r = Json::new();
        if p.power.is_some() && p.power != before.power {
            r.insert("power".into(), json!(p.power));
        }
        if p.code.is_some() && p.code != before.code {
            r.insert("input".into(), input_v.clone());
        }
        if p.mute.is_some() && p.mute != before.mute {
            r.insert("mute".into(), json!(p.mute));
        }
        if p.surround.is_some() && p.surround != before.surround {
            r.insert("surround".into(), json!(p.surround));
        }
        let mv_changed = p.mv.is_some() && p.mv != before.mv;
        let max_changed = p.max.is_some() && p.max != before.max;
        if mv_changed || max_changed {
            let max = self.max_volume();
            if let Some(mv) = now.mv {
                r.insert("volume".into(), json!(level_from_mv(mv, max) as i64));
            }
            r.insert("maxVolume".into(), hc_driver_sdk::protocol::num(max));
        }
        let has = |k: &str| r.contains_key(k);
        let (h_power, h_input, h_volume, h_mute, h_surround) = (
            has("power"),
            has("input"),
            has("volume"),
            has("mute"),
            has("surround"),
        );
        let volume = r.get("volume").cloned();
        if !r.is_empty() {
            self.ctx.update_state(self.r, r);
        }
        if h_power && before.power.is_some() {
            self.ctx.emit(
                self.r,
                if now.power == Some(true) {
                    "POWER_ON"
                } else {
                    "POWER_OFF"
                },
                None,
            );
        }
        if h_input {
            self.ctx.emit(
                self.r,
                "INPUT_CHANGED",
                Some(obj(
                    json!({ "input": input_v, "source": now.code.clone().unwrap_or_default() }),
                )),
            );
        }
        if h_volume && p.mv.is_some() {
            self.ctx.emit(
                self.r,
                "VOLUME_LEVEL_CHANGED",
                Some(obj(json!({ "level": volume }))),
            );
        }
        if h_mute {
            self.ctx.emit(
                self.r,
                "MUTE_CHANGED",
                Some(obj(json!({ "mute": now.mute }))),
            );
        }
        if h_surround {
            self.ctx.emit(
                self.r,
                "SURROUND_MODE_CHANGED",
                Some(obj(json!({ "mode": now.surround }))),
            );
        }
        // The tuner and Bluetooth proxies are "on" while they're the receiver's input.
        let on = now.power == Some(true);
        if let Some(t) = self.tuner {
            let mut s = obj(json!({ "power": on && now.code.as_deref() == Some("TUNER") }));
            if let Some(pr) = now.preset.filter(|p| *p != 0.0 && !p.is_nan()) {
                s.insert("preset".into(), hc_driver_sdk::protocol::num(pr));
            }
            self.ctx.update_state(t, s);
        }
        if let Some(b) = self.bt {
            self.ctx.update_state(
                b,
                obj(json!({ "power": on && now.code.as_deref() == Some("BT") })),
            );
        }
    }

    /// One line from the receiver (telnet push or reply).
    fn on_line(&self, line: &str) {
        let digits = |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit());
        if line.starts_with("ZM") {
            self.publish(Patch {
                power: Some(line == "ZMON"),
                ..Default::default()
            });
            // The volume limit only comes with a volume answer while it's on.
            if line == "ZMON" && self.st.lock().unwrap().max.is_none() {
                let me = self.me();
                tokio::spawn(async move {
                    let _ = me.send("MV?").await;
                });
            }
        } else if line == "PWSTANDBY" {
            self.publish(Patch {
                power: Some(false),
                ..Default::default()
            });
        } else if let Some(c) = line.strip_prefix("SI") {
            self.publish(Patch {
                code: Some(c.to_string()),
                ..Default::default()
            });
        } else if let Some(m) = line.strip_prefix("MVMAX") {
            self.publish(Patch {
                max: Some(parse_mv(m.trim())),
                ..Default::default()
            });
        } else if line.strip_prefix("MV").is_some_and(digits) {
            self.publish(Patch {
                mv: Some(parse_mv(&line[2..])),
                ..Default::default()
            });
        } else if line == "MUON" || line == "MUOFF" {
            self.publish(Patch {
                mute: Some(line == "MUON"),
                ..Default::default()
            });
        } else if line.starts_with("MS") && !line.starts_with("MSQUICK") {
            self.publish(Patch {
                surround: Some(line[2..].to_string()),
                ..Default::default()
            });
        } else if line.strip_prefix("TPAN").is_some_and(digits) {
            self.publish(Patch {
                preset: Some(js_num(&line[4..])),
                ..Default::default()
            });
        }
    }

    async fn resolve_host(&self) -> String {
        let configured = self.ctx.prop("Host");
        if !configured.is_empty() {
            return configured;
        }
        let probe = net::TcpProbe::new(self.http_port, Duration::from_millis(1500));
        let current = self.host();
        let remember = |found: &str, how: &str| {
            if found != current {
                self.ctx.info(format!("found the receiver at {found}{how}"));
            }
            if Some(found.to_string()) != self.ctx.secret("last_host") {
                self.ctx.set_secret("last_host", found);
            }
        };
        let uuid = self.ctx.prop("SSDP UUID").trim().to_string();
        if !uuid.is_empty() {
            if let Some(ip) = net::find_by_ssdp_uuid(&uuid, &probe).await {
                remember(&ip, " (SSDP)");
                return ip;
            }
        }
        if !self.mac.is_empty() {
            if let Some(ip) = net::find_by_mac(&self.mac, &probe, true).await {
                remember(&ip, "");
                return ip;
            }
        }
        // Asleep and unknown: the address it last had (DHCP usually gives it back).
        if !current.is_empty() {
            return current;
        }
        self.ctx
            .secret("last_host")
            .filter(|h| !h.is_empty())
            .or_else(|| self.ctx.device().address.clone())
            .unwrap_or_default()
    }

    async fn connect_telnet(&self) -> anyhow::Result<()> {
        let host = self.host();
        let s = tokio::time::timeout(
            Duration::from_secs(4),
            TcpStream::connect((host.as_str(), self.telnet_port)),
        )
        .await
        .map_err(|_| anyhow!("timed out"))?
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::ConnectionRefused => {
                anyhow!("connect ECONNREFUSED {host}:{}", self.telnet_port)
            }
            _ => anyhow!(e),
        })?;
        let ka = socket2::TcpKeepalive::new().with_time(Duration::from_secs(15));
        let _ = socket2::SockRef::from(&s).set_tcp_keepalive(&ka);
        let (mut rd, wr) = s.into_split();
        let generation = self.sock_gen.fetch_add(1, Ordering::SeqCst) + 1;
        *self.sock.lock().await = Some((generation, wr));
        self.sock_up.store(true, Ordering::SeqCst);
        self.buf.lock().unwrap().clear();
        let me = self.me();
        self.ctx.spawn(async move {
            let mut chunk = [0u8; 2048];
            loop {
                let n = rd.read(&mut chunk).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                let lines: Vec<String> = {
                    let mut buf = me.buf.lock().unwrap();
                    buf.extend(chunk[..n].iter().map(|b| char::from(*b)));
                    let mut parts: Vec<String> = buf.split('\r').map(str::to_string).collect();
                    *buf = parts.pop().unwrap_or_default();
                    parts
                };
                for p in lines {
                    let t = p.trim();
                    if !t.is_empty() {
                        me.on_line(t);
                    }
                }
            }
            // Closed: if it's still the current connection, reconnect in a while.
            let mut sock = me.sock.lock().await;
            if sock.as_ref().is_some_and(|(g, _)| *g == generation) {
                *sock = None;
                me.sock_up.store(false, Ordering::SeqCst);
                drop(sock);
                if !me.stopped.load(Ordering::SeqCst) {
                    let again = me.clone();
                    me.ctx.spawn(async move {
                        tokio::time::sleep(Duration::from_secs(3)).await;
                        again.link().await;
                    });
                }
            }
        });
        Ok(())
    }

    /// Keep the telnet link up; while it's down, the web API stands in.
    /// Concurrent calls share one run, like the TypeScript promise.
    fn link(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        // Boxed: link reconnects through spawned tasks that call link again.
        Box::pin(async move {
            let seen = self.link_gen.load(Ordering::SeqCst);
            let _one = self.linking.lock().await;
            if self.link_gen.load(Ordering::SeqCst) != seen {
                return; // a run finished while we waited: that was ours too
            }
            self.link_once().await;
            self.link_gen.fetch_add(1, Ordering::SeqCst);
        })
    }

    async fn link_once(&self) {
        if self.stopped.load(Ordering::SeqCst) || self.sock_up() {
            return;
        }
        if self.host().is_empty() || self.failures.load(Ordering::SeqCst) >= 3 {
            let h = self.resolve_host().await;
            *self.host.lock().unwrap() = h;
            self.failures.store(0, Ordering::SeqCst);
        }
        let host = self.host();
        if host.is_empty() {
            self.ctx.set_status(
                Status::Error,
                Some("no address: set the receiver's address or MAC address".into()),
            );
            return;
        }
        if !self.use_telnet {
            if self.poll_http().await {
                self.failures.store(0, Ordering::SeqCst);
                self.ctx.set_status(Status::Online, None);
            } else {
                self.failures.fetch_add(1, Ordering::SeqCst);
                self.ctx.set_status(
                    Status::Offline,
                    Some(format!("receiver not answering at {host}")),
                );
            }
            return;
        }
        match self.connect_telnet().await {
            Ok(()) => {
                self.failures.store(0, Ordering::SeqCst);
                self.ctx.set_status(Status::Online, None);
                for q in ["ZM?", "SI?", "MV?", "MU?", "MS?"] {
                    let _ = self.send(q).await;
                }
            }
            Err(e) => {
                let f = self.failures.fetch_add(1, Ordering::SeqCst) + 1;
                self.ctx
                    .debug(format!("telnet {host}:{}: {e:#}", self.telnet_port));
                // Busy (another controller holds the one telnet slot) or off the network.
                if self.poll_http().await {
                    self.ctx
                        .set_status(Status::Online, Some("web control (telnet busy)".into()));
                } else {
                    self.ctx.set_status(
                        Status::Offline,
                        Some(format!("receiver not answering at {host}")),
                    );
                }
                if !self.stopped.load(Ordering::SeqCst) {
                    let me = self.me();
                    let wait = (5000 * u64::from(f)).min(60_000);
                    self.ctx.spawn(async move {
                        tokio::time::sleep(Duration::from_millis(wait)).await;
                        me.link().await;
                    });
                }
            }
        }
    }

    async fn http(&self, path: &str) -> anyhow::Result<String> {
        let r = http::request(
            &self.host(),
            self.http_port,
            "GET",
            path,
            None,
            Duration::from_secs(4),
        )
        .await?;
        if !(200..300).contains(&r.status) {
            bail!("HTTP {}", r.status);
        }
        Ok(r.body)
    }

    /// Status through the web API; false when that's down too.
    async fn poll_http(&self) -> bool {
        if self.host().is_empty() {
            return false;
        }
        let Ok(x) = self
            .http("/goform/formMainZone_MainZoneXmlStatusLite.xml")
            .await
        else {
            return false;
        };
        let vol = xml_value(&x, "MasterVolume");
        let on = xml_value(&x, "Power").as_deref() == Some("ON");
        let mv = web_volume(vol.as_deref(), on);
        let input = xml_value(&x, "InputFuncSelect").filter(|v| !v.is_empty());
        self.publish(Patch {
            power: Some(on),
            code: input.map(|n| code_for_name(&n)),
            mv,
            mute: Some(xml_value(&x, "Mute").as_deref() == Some("on")),
            ..Default::default()
        });
        true
    }

    /// Send one command, spaced the way the protocol asks (≥50 ms apart).
    async fn send(&self, cmd: &str) -> anyhow::Result<()> {
        let _turn = self.write_chain.lock().await;
        let gap = 120.0 - (now_ms() - *self.last_write.lock().unwrap());
        sleep_ms(gap).await;
        *self.last_write.lock().unwrap() = now_ms();
        {
            let mut sock = self.sock.lock().await;
            if let Some((_, w)) = sock.as_mut() {
                let _ = w.write_all(format!("{cmd}\r").as_bytes()).await;
                return Ok(());
            }
        }
        self.http(&format!("/goform/formiPhoneAppDirect.xml?{}", encode(cmd)))
            .await
            .map(|_| ())
    }

    /// Wait until state says so (telnet pushes; the web API is asked).
    async fn until(&self, ok: impl Fn(&AvState) -> bool, ms: f64, every_ms: f64) -> bool {
        let end = now_ms() + ms;
        while now_ms() < end {
            if ok(&self.st()) {
                return true;
            }
            if !self.sock_up() {
                self.poll_http().await;
            }
            sleep_ms(if self.sock_up() { 100.0 } else { every_ms }).await;
        }
        ok(&self.st())
    }

    fn deaf_until(&self) -> f64 {
        *self.woke_at.lock().unwrap() + self.deaf_ms
    }
    fn woke_secs(&self) -> i64 {
        round((now_ms() - *self.woke_at.lock().unwrap()) / 1000.0) as i64
    }

    async fn power_on(&self, code: Option<&str>) -> anyhow::Result<()> {
        if self.st().power == Some(true) {
            return Ok(());
        }
        self.send(
            &code
                .map(|c| format!("SI{c}"))
                .unwrap_or_else(|| "ZMON".into()),
        )
        .await?;
        if !self.until(|s| s.power == Some(true), 8000.0, 200.0).await {
            bail!("receiver did not turn on");
        }
        // It comes back as it was left: at the turn-on volume, and never muted.
        let v = self.ctx.prop("Turn-On Volume").trim().to_string();
        let mv =
            (!v.is_empty() && js_num(&v).is_finite()).then(|| js_num(&v).min(self.max_volume()));
        let mute = (self.st().mute == Some(true)).then_some(false);
        if mv.is_some() || mute.is_some() {
            let woke = *self.woke_at.lock().unwrap();
            sleep_ms(woke + AFTER_WAKE_MS - now_ms()).await;
        }
        self.set_sound(mv, mute, 3000.0, HOLD_MS).await
    }

    /// Set the volume and/or mute. Soon after waking the receiver may ignore
    /// that (see DEAF_MS): if it hasn't taken within `wait_ms`, keep asking in
    /// the background until it does, or until someone else changes the volume.
    async fn set_sound(
        &self,
        mv: Option<f64>,
        mute: Option<bool>,
        wait_ms: f64,
        hold_ms: f64,
    ) -> anyhow::Result<()> {
        let was = self.st().mv;
        let bump = |want: bool, n: &AtomicU64| {
            if want {
                n.fetch_add(1, Ordering::SeqCst) + 1
            } else {
                0
            }
        };
        let mut want = Sound {
            mv,
            mute,
            was,
            hold_until: now_ms() + hold_ms,
            vol_intent: bump(mv.is_some(), &self.vol_intent),
            mute_intent: bump(mute.is_some(), &self.mute_intent),
        };
        if !want.pending() {
            return Ok(());
        }
        self.send_sound(&want).await?;
        if !self.sock_up() {
            self.poll_http().await;
        }
        let end = now_ms() + wait_ms;
        while self.still_wanted(&mut want) && !self.in_place(&want) && now_ms() < end {
            sleep_ms(if self.sock_up() { 100.0 } else { 300.0 }).await;
            if !self.sock_up() {
                self.poll_http().await;
            }
        }
        if !want.pending() || now_ms() >= self.deaf_until().max(want.hold_until) {
            return Ok(());
        }
        if !self.in_place(&want) {
            self.ctx.info(format!(
            "{want}: not taken yet (the receiver woke {} s ago; it can ignore commands for a while), retrying",
            self.woke_secs()
        ));
        }
        let me = self.me();
        self.ctx.spawn(async move {
            let mut tries = 1;
            while !me.stopped.load(Ordering::SeqCst)
                && me.st().power == Some(true)
                && now_ms() < me.deaf_until().max(want.hold_until) + 5000.0
            {
                sleep_ms(1500.0).await;
                // Ask first: someone may have picked up the remote meanwhile.
                if !me.sock_up() {
                    me.poll_http().await;
                }
                if !me.still_wanted(&mut want) {
                    me.ctx.info(format!(
                        "volume settled after {tries} tries (woke {} s ago)",
                        me.woke_secs()
                    ));
                    return;
                }
                if me.in_place(&want) {
                    continue;
                }
                tries += 1;
                let _ = me.send_sound(&want).await;
                if !me.sock_up() {
                    me.poll_http().await;
                }
            }
            if me.still_wanted(&mut want) && me.st().power == Some(true) {
                me.ctx.log(
                    Level::Warn,
                    format!("{want} didn't take after {tries} tries"),
                );
            }
        });
        Ok(())
    }

    async fn send_sound(&self, want: &Sound) -> anyhow::Result<()> {
        if let Some(mv) = want.mv {
            self.send(&format!("MV{}", format_mv(mv))).await?;
        }
        if let Some(on) = want.mute {
            self.send(if on { "MUON" } else { "MUOFF" }).await?;
        }
        Ok(())
    }

    /// Drop what has taken, was replaced by a newer command, or was overruled
    /// at the receiver (its volume moved to something else); true if any is left.
    fn still_wanted(&self, want: &mut Sound) -> bool {
        let st = self.st();
        if let Some(mv) = want.mv {
            let holding = now_ms() < want.hold_until;
            let there = st.mv.is_some_and(|v| (v - mv).abs() < 0.6);
            if there || (holding && st.mv == Some(0.0)) {
                want.was = st.mv;
            }
            let taken = there && !holding;
            let moved = want.was.is_some() && st.mv != want.was;
            if taken || moved || self.vol_intent.load(Ordering::SeqCst) != want.vol_intent {
                want.mv = None;
            }
        }
        if want.mute.is_some()
            && (st.mute == want.mute || self.mute_intent.load(Ordering::SeqCst) != want.mute_intent)
        {
            want.mute = None;
        }
        want.pending()
    }

    /// The receiver reports what's wanted right now.
    fn in_place(&self, want: &Sound) -> bool {
        let st = self.st();
        want.mv
            .is_none_or(|mv| st.mv.is_some_and(|v| (v - mv).abs() < 0.6))
            && want.mute.is_none_or(|m| st.mute == Some(m))
    }

    async fn select_source(&self, code: &str) -> anyhow::Result<()> {
        let mine = self.intent.fetch_add(1, Ordering::SeqCst) + 1;
        self.power_on(Some(code)).await?;
        if self.st().code.as_deref() == Some(code) {
            return Ok(());
        }
        // Inside the deaf spell after waking, keep asking until it confirms.
        let end = (now_ms() + 12_000.0).max(self.deaf_until() + 5000.0);
        let mut tries = 0;
        let started = now_ms();
        while now_ms() < end && mine == self.intent.load(Ordering::SeqCst) {
            self.send(&format!("SI{code}")).await?;
            if self
                .until(|s| s.code.as_deref() == Some(code), 2500.0, 700.0)
                .await
            {
                if tries > 0 {
                    self.ctx.info(format!(
                        "switched to {code} after {} tries, {} s (woke {} s ago)",
                        tries + 1,
                        round((now_ms() - started) / 1000.0) as i64,
                        self.woke_secs()
                    ));
                }
                return Ok(());
            }
            tries += 1;
            if tries == 1 {
                self.ctx.info(format!(
                    "switching to {code}: not taken yet (the receiver woke {} s ago; it can ignore commands for a while), retrying",
                    self.woke_secs()
                ));
            }
        }
        if mine != self.intent.load(Ordering::SeqCst) {
            return Ok(());
        }
        bail!(
            "receiver did not switch to {code} (it reports {})",
            self.st().code.unwrap_or_else(|| "nothing".into())
        )
    }

    async fn power_off(&self) -> anyhow::Result<()> {
        let mine = self.intent.fetch_add(1, Ordering::SeqCst) + 1;
        if self.st().power == Some(false) {
            return Ok(());
        }
        self.send("ZMOFF").await?;
        let deaf = now_ms() < self.deaf_until();
        if self
            .until(
                |s| s.power == Some(false),
                if deaf { 1500.0 } else { 5000.0 },
                700.0,
            )
            .await
            || !deaf
        {
            return Ok(());
        }
        // Turned off soon after waking: it'll ignore that for a while. Keep at it
        // in the background (the room is already off) unless something turns it back on.
        self.ctx.info(format!(
            "turning off: the receiver woke {} s ago and ignores commands for a while, retrying",
            self.woke_secs()
        ));
        let me = self.me();
        self.ctx.spawn(async move {
            while !me.stopped.load(Ordering::SeqCst)
                && mine == me.intent.load(Ordering::SeqCst)
                && me.st().power != Some(false)
                && now_ms() < me.deaf_until() + 10_000.0
            {
                let _ = me.send("ZMOFF").await;
                me.until(|s| s.power == Some(false), 3000.0, 700.0).await;
            }
        });
        Ok(())
    }
}

fn obj(v: Value) -> Json {
    match v {
        Value::Object(m) => m,
        _ => Json::new(),
    }
}

#[async_trait]
impl Driver for Denon {
    async fn start(self: Arc<Self>) -> anyhow::Result<()> {
        let _ = self.me.set(Arc::downgrade(&self));
        self.link().await;
        if !self.use_telnet {
            // Web control: ask for status on a short interval (re-finding the receiver if it stops answering).
            let every = {
                let v = self.ctx.prop("Poll Interval (ms)");
                let n = if v.is_empty() { 2000.0 } else { js_num(&v) };
                (if n.is_nan() { 2000.0 } else { n }).max(500.0)
            };
            let me = self.clone();
            self.ctx
                .every(Duration::from_millis(every as u64), move || {
                    let me = me.clone();
                    async move { me.link().await }
                });
            return Ok(());
        }
        // A quiet socket can die without a close (receiver rebooted): ask now and then.
        let me = self.clone();
        self.ctx.every(Duration::from_secs(30), move || {
            let me = me.clone();
            async move {
                if me.sock_up() {
                    let _ = me.send("ZM?").await;
                } else {
                    me.link().await;
                }
            }
        });
        Ok(())
    }

    async fn command(&self, b: u32, command: &str, p: &Json) -> anyhow::Result<()> {
        if Some(b) == self.tuner {
            return match command {
                "ON" => self.select_source("TUNER").await,
                "OFF" => self.power_off().await,
                "SET_PRESET" => {
                    self.select_source("TUNER").await?;
                    let n = js_string(Some(&js_number(p.get("PRESET"))));
                    self.send(&format!("TPAN{n:0>2}")).await
                }
                other => Err(anyhow!("{other} is not supported on the tuner")),
            };
        }
        if Some(b) == self.bt {
            let key = match command {
                "PLAY" => Some("NS9A"),
                "PAUSE" => Some("NS9B"),
                "STOP" => Some("NS9C"),
                "SKIP_FWD" => Some("NS9D"),
                "SKIP_REV" => Some("NS9E"),
                _ => None,
            };
            return match command {
                "ON" => self.select_source("BT").await,
                "OFF" => self.power_off().await,
                "PLAY_PAUSE" => {
                    self.send(if self.st().code.as_deref() == Some("BT") {
                        "NS94"
                    } else {
                        "NS9A"
                    })
                    .await
                }
                _ if key.is_some() => self.send(key.unwrap()).await,
                other => Err(anyhow!("{other} is not supported for Bluetooth")),
            };
        }
        let num = |k: &str| js_number(p.get(k)).as_f64().unwrap_or(f64::NAN);
        match command {
            "ON" => {
                // The room engine says which input comes next: wake straight onto it.
                let code = if p.contains_key("NEXT_INPUT") {
                    code_for_input(num("NEXT_INPUT"))
                } else {
                    None
                };
                self.intent.fetch_add(1, Ordering::SeqCst);
                self.power_on(code).await
            }
            "OFF" => self.power_off().await,
            "SET_INPUT" => {
                let code = code_for_input(num("INPUT")).ok_or_else(|| {
                    anyhow!(
                        "input {} isn't one of this receiver's inputs",
                        js_string(p.get("INPUT"))
                    )
                })?;
                self.select_source(code).await
            }
            "SET_VOLUME_LEVEL" => {
                let mv = mv_from_level(num("LEVEL"), self.max_volume());
                self.set_sound(Some(mv), None, 0.0, 0.0).await
            }
            "MUTE_ON" | "MUTE_OFF" => {
                self.set_sound(None, Some(command == "MUTE_ON"), 0.0, 0.0)
                    .await
            }
            "SET_SURROUND_MODE" => {
                self.send(&format!("MS{}", js_string(p.get("MODE")).to_uppercase()))
                    .await
            }
            other => Err(anyhow!("{other} is not supported by this receiver")),
        }
    }

    async fn property_changed(&self, name: &str, _value: &str) -> anyhow::Result<()> {
        // A new limit rescales the volume shown.
        if name == "Max Volume" {
            if let Some(mv) = self.st().mv {
                let max = self.max_volume();
                self.ctx.update_state(self.r, obj(json!({ "volume": level_from_mv(mv, max) as i64, "maxVolume": hc_driver_sdk::protocol::num(max) })));
            }
        }
        Ok(())
    }

    async fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Some((_, mut w)) = self.sock.lock().await.take() {
            let _ = w.shutdown().await;
        }
        self.sock_up.store(false, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inputs_volume_scale_and_web_values() {
        assert_eq!(code_for_input(1008.0), Some("BD"));
        assert_eq!(code_for_input(3031.0), Some("TUNER"));
        assert_eq!(code_for_input(8.0), None);
        assert_eq!(input_for_code("Blu-ray"), Some(1008));
        assert_eq!(input_for_code("HEOS Music"), Some(3027));
        assert_eq!(code_for_name("cbl/sat"), "SAT/CBL");
        assert_eq!(code_for_name("Mystery"), "MYSTERY");
        assert_eq!((parse_mv("45"), parse_mv("455")), (45.0, 45.5));
        assert_eq!(
            (format_mv(45.0), format_mv(45.5), format_mv(5.0)),
            ("45".into(), "455".into(), "05".into())
        );
        assert_eq!(level_from_mv(33.0, 66.0), 50.0);
        assert_eq!(mv_from_level(50.0, 66.0), 33.0);
        assert_eq!(encode("SISAT/CBL"), "SISAT%2FCBL");
        assert_eq!(encode("MSDOLBY DIGITAL"), "MSDOLBY%20DIGITAL");
        assert_eq!(
            xml_value("<item><Power><value>ON</value></Power><MasterVolume> <value>-55.0</value></MasterVolume></item>", "MasterVolume").as_deref(),
            Some("-55.0")
        );
        assert_eq!(xml_value("<Power><value>ON</value></Power>", "Mute"), None);
        assert_eq!(web_volume(Some("-50.0"), true), Some(30.0));
        assert_eq!(
            web_volume(Some("--"), true),
            Some(0.0),
            "0.0 on the display"
        );
        assert_eq!(web_volume(Some("--"), false), None, "standby");
        assert_eq!(web_volume(None, true), None);
    }

    /// A receiver on the web API: left at 0 and muted, and deaf for a while
    /// from the moment it wakes (its volume and mute, not its input).
    struct Fake {
        on: bool,
        mv: f64,
        mute: bool,
        woke: f64,
        deaf_ms: f64,
        /// Drops to 0 by itself this long after waking, once.
        drop_ms: Option<f64>,
        /// When the first command after waking came, in ms.
        first: Option<f64>,
        got: Vec<String>,
    }

    async fn fake(deaf_ms: f64) -> (u16, Arc<Mutex<Fake>>) {
        let f = Arc::new(Mutex::new(Fake {
            on: false,
            mv: 0.0,
            mute: true,
            woke: 0.0,
            deaf_ms,
            drop_ms: None,
            first: None,
            got: vec![],
        }));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let st = f.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let mut req = Vec::new();
                let mut b = [0u8; 1024];
                while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                    match c.read(&mut b).await {
                        Ok(n) if n > 0 => req.extend_from_slice(&b[..n]),
                        _ => break,
                    }
                }
                let req = String::from_utf8_lossy(&req).to_string();
                let path = req.split(' ').nth(1).unwrap_or("").to_string();
                let body = {
                    let mut s = st.lock().unwrap();
                    let up = now_ms() - s.woke;
                    if s.on && s.drop_ms.is_some_and(|ms| up > ms) {
                        s.mv = 0.0;
                        s.drop_ms = None;
                    }
                    if s.on && path.contains('?') && s.first.is_none() {
                        s.first = Some(up);
                    }
                    if let Some((_, cmd)) = path.split_once('?') {
                        s.got.push(cmd.to_string());
                        let deaf = s.on && now_ms() - s.woke < s.deaf_ms;
                        if !s.on && cmd == "ZMON" {
                            s.on = true;
                            s.woke = now_ms();
                        } else if deaf {
                        } else if let Some(v) = cmd.strip_prefix("MV") {
                            s.mv = parse_mv(v);
                        } else if let Some(v) = cmd.strip_prefix("MU") {
                            s.mute = v == "ON";
                        }
                        String::new()
                    } else {
                        let on = |b| if b { "ON" } else { "OFF" };
                        let vol = if s.on && s.mv > 0.0 {
                            format!("{:.1}", s.mv - 80.0)
                        } else {
                            "--".into()
                        };
                        format!(
                            "<item><Power><value>{}</value></Power><InputFuncSelect><value>Blu-ray</value></InputFuncSelect><MasterVolume><value>{vol}</value></MasterVolume><Mute><value>{}</value></Mute></item>",
                            on(s.on),
                            on(s.mute).to_lowercase()
                        )
                    }
                };
                let _ = c
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            }
        });
        (port, f)
    }

    async fn driver(port: u16) -> Arc<Denon> {
        use hc_driver_sdk::protocol::{DeviceConfig, ProxyBinding};
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let properties = [
            ("Host", "127.0.0.1".to_string()),
            ("HTTP Port", port.to_string()),
            ("Turn-On Volume", "30".into()),
            ("Deaf After Wake (ms)", "9000".into()),
            ("Poll Interval (ms)", "500".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        let device = DeviceConfig {
            device_id: 1,
            name: "AVR".into(),
            address: None,
            properties,
            proxies: vec![ProxyBinding {
                proxy_id: 10,
                kind: "receiver".into(),
                binding_id: 5001,
                name: "AVR".into(),
            }],
        };
        let d = Arc::new(Denon::new(Ctx::new(1, tx, device, Default::default())));
        d.clone().start().await.unwrap();
        d
    }

    async fn wait(what: &str, ms: f64, ok: impl Fn() -> bool) {
        let end = now_ms() + ms;
        while !ok() {
            assert!(now_ms() < end, "timed out waiting for {what}");
            sleep_ms(50.0).await;
        }
    }

    #[tokio::test]
    async fn turn_on_volume_and_unmute_are_retried_until_it_listens() {
        let (port, f) = fake(5000.0).await;
        let d = driver(port).await;
        d.command(5001, "ON", &Json::new()).await.unwrap();
        assert_eq!(d.st().mv, Some(0.0), "shows 0, not an old volume");
        assert_eq!(f.lock().unwrap().mv, 0.0, "the first try was ignored");
        wait("volume 30, unmuted", 9000.0, || {
            let s = f.lock().unwrap();
            s.mv == 30.0 && !s.mute
        })
        .await;
        // Taken: it leaves the volume alone from then on.
        f.lock().unwrap().mv = 12.0;
        f.lock().unwrap().got.clear();
        sleep_ms(3500.0).await;
        assert_eq!(f.lock().unwrap().mv, 12.0);
        assert!(f.lock().unwrap().got.is_empty());
        d.stop().await;
        d.ctx.abort_all();
    }

    #[tokio::test]
    async fn a_drop_to_zero_right_after_waking_is_put_right() {
        // As seen on the SR7012: left at 30, reports 30, then 0.0 two seconds in.
        let (port, f) = fake(0.0).await;
        {
            let mut s = f.lock().unwrap();
            (s.mv, s.mute, s.drop_ms) = (30.0, false, Some(1800.0));
        }
        let d = driver(port).await;
        d.command(5001, "ON", &Json::new()).await.unwrap();
        wait("the drop", 5000.0, || f.lock().unwrap().drop_ms.is_none()).await;
        wait("30 again", 5000.0, || f.lock().unwrap().mv == 30.0).await;
        let first = f.lock().unwrap().first.unwrap();
        assert!(first >= 800.0, "first command {first} ms after waking");
        // Someone turning it to anything else in that time is left alone.
        sleep_ms(1000.0).await;
        f.lock().unwrap().mv = 22.0;
        sleep_ms(4000.0).await;
        assert_eq!(f.lock().unwrap().mv, 22.0);
        d.stop().await;
        d.ctx.abort_all();
    }

    #[tokio::test]
    async fn a_volume_set_meanwhile_wins_over_the_turn_on_volume() {
        // With the remote.
        let (port, f) = fake(5000.0).await;
        let d = driver(port).await;
        d.command(5001, "ON", &Json::new()).await.unwrap();
        f.lock().unwrap().mv = 10.0;
        // In HomeControl: retried too, since the receiver ignores it as well.
        let (port2, f2) = fake(5000.0).await;
        let d2 = driver(port2).await;
        d2.command(5001, "ON", &Json::new()).await.unwrap();
        let level = json!({ "LEVEL": 20 });
        d2.command(5001, "SET_VOLUME_LEVEL", level.as_object().unwrap())
            .await
            .unwrap();
        wait("14 (20% of 70)", 9000.0, || f2.lock().unwrap().mv == 14.0).await;
        sleep_ms(3500.0).await;
        assert_eq!(f2.lock().unwrap().mv, 14.0);
        assert_eq!(f.lock().unwrap().mv, 10.0, "the remote's volume stays");
        assert!(!f.lock().unwrap().mute, "still unmuted");
        for d in [d, d2] {
            d.stop().await;
            d.ctx.abort_all();
        }
    }
}
