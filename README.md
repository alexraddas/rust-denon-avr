# rust-denon-avr

Denon / Marantz AV receivers: telnet control plus the web API, SSDP/MAC discovery.

A [HomeControl](https://github.com/alexraddas) device driver in Rust, published so it can be reused as a starting point in other projects. It implements the `Driver` trait from [rust-driver-sdk](https://github.com/alexraddas/rust-driver-sdk) and has no dependency on the rest of HomeControl.

## What it does

Denon / Marantz AV receivers over telnet (TCP 23) and the web API
(src/drivers/denon-avr.ts, where the protocol, the volume scale and the
"deaf after waking" behaviour are described). Same behaviour, same messages.

## Notes

telnet + web API, SSDP/MAC discovery, deaf-after-wake retries

Turning it on sets `Turn-On Volume` (if any) and unmutes it. Volume and mute commands the receiver ignores while it wakes are retried in the background until they take, or until someone changes the volume at the receiver. The first command waits 1 second after power on (as the protocol document asks), and for 15 seconds after waking a drop to 0 is treated as the receiver's own and put right.

## Interface

- Driver id: `denon-avr` (device: one instance per device, commands are addressed by binding id)
- Settings read (`ctx.prop`): `Control`, `Deaf After Wake (ms)`, `Ether MAC Address`, `Host`, `MAC Address`, `Max Volume`, `Poll Interval (ms)`, `SSDP UUID`, `Turn-On Volume`
- Secrets kept (`ctx.secret`): `last_host`
- Commands handled: `MUTE_ON`, `OFF`, `PAUSE`, `PLAY`, `PLAY_PAUSE`, `SET_INPUT`, `SET_PRESET`, `SET_SURROUND_MODE`, `SET_VOLUME_LEVEL`, `SKIP_FWD`, `SKIP_REV`, `STOP`

## Using it in your own program

```toml
[dependencies]
rust-denon-avr = { git = "https://github.com/alexraddas/rust-denon-avr" }
hc-driver-sdk = { git = "https://github.com/alexraddas/rust-driver-sdk", tag = "v0.1.0" }
tokio = { version = "1", features = ["full"] }
```

```rust
use hc_driver_sdk::{Driver, ctx::Ctx};
use hc_driver_sdk::protocol::{DeviceConfig, ProxyBinding};
use std::{collections::HashMap, sync::Arc};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Everything the driver reports arrives here as one JSON line each:
    // {"id":1,"m":{"t":"state","proxyId":..,"patch":{..}}}, events, status, logs.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let settings: HashMap<String, String> = HashMap::from([("Control".into(), "...".into())]);
    // One device: its settings and the proxies (controls) it reports on.
    let proxies = vec![ProxyBinding { proxy_id: 10, kind: "proxy_type".into(), binding_id: 1, name: "Main".into() }];
    let device = DeviceConfig { device_id: 1, name: "My denon-avr".into(), address: None, properties: settings, proxies };
    let ctx = Ctx::new(1, tx, device, HashMap::new());
    let driver: Arc<dyn Driver> = Arc::new(denon::Denon::new(ctx.clone()));
    driver.clone().start().await?;
    tokio::spawn(async move { while let Some(line) = rx.recv().await { println!("{line}"); } });
    // driver.command(target, "SOME_COMMAND", &params).await?;
    tokio::signal::ctrl_c().await?;
    driver.stop().await;
    Ok(())
}
```

See the [rust-driver-sdk README](https://github.com/alexraddas/rust-driver-sdk#readme) for the message format and the `Ctx` API.

## Development

```sh
cargo test
cargo clippy --all-targets -- -D warnings
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
