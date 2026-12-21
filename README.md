# lightd

One web page and API for Hue bulbs (through Zigbee2MQTT) and WLED controllers.

## Setup on the Pi

```bash
# 1. Install Rust (once)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source ~/.cargo/env

# 2. Build (first build takes a few minutes on a Pi)
cd ~/lightd
cargo build --release

# 3. Edit config.toml: Zigbee2MQTT friendly names and WLED IPs
nano config.toml

# 4. Run
./target/release/lightd config.toml
```

Open `http://lightpi.local:3000` on your phone, then use "Add to Home Screen"
so it opens like an app.

## Config

- `kind = "zigbee"`: `topic` is the friendly name you gave the device in Zigbee2MQTT.
- `kind = "wled"`: `host` is the controller's IP. Give the controllers fixed IPs
  (a DHCP reservation in your router) so they don't change.
- `color` / `color_temp` turn on the color picker and warmth slider for that light.

## Run on boot

`/etc/systemd/system/lightd.service` (change `jarod` to your username):

```ini
[Unit]
Description=lightd
After=network-online.target docker.service
Wants=network-online.target

[Service]
User=jarod
WorkingDirectory=/home/jarod/lightd
ExecStart=/home/jarod/lightd/target/release/lightd config.toml
Restart=always

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now lightd
journalctl -u lightd -f      # logs
```

## API

```bash
curl localhost:3000/api/lights
curl -X POST localhost:3000/api/lights/lamp   -H 'content-type: application/json' -d '{"on":true,"brightness":80,"color_temp":400}'
curl -X POST localhost:3000/api/lights/strip1 -H 'content-type: application/json' -d '{"color":"#ff6a00"}'
curl -X POST localhost:3000/api/all           -H 'content-type: application/json' -d '{"on":false}'
```

Fields are all optional: `on`, `brightness` (0-255), `color` ("#rrggbb"),
`color_temp` (mireds, 153 cool to 500 warm; Zigbee lights only).
`GET /ws` streams live state as JSON.

## Adding a backend

Each light's radio is the `Backend` enum in `src/main.rs`. When a strip moves
to an ESP32-C6 on Zigbee, change its `kind` to `zigbee` in `config.toml`.
