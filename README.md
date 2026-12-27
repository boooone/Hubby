# hubby

One web page and API for Hue bulbs (through Zigbee2MQTT) and WLED controllers.

## Setup on the Pi

```bash
# 1. Install Rust (once)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source ~/.cargo/env

# 2. Build (first build takes a few minutes on a Pi)
cd ~/hubby
cargo build --release

# 3. Edit config.toml: Zigbee2MQTT friendly names and WLED IPs
nano config.toml

# 4. Run
./target/release/hubby config.toml
```

Open `http://lightpi.local:3000` on your phone, then use "Add to Home Screen"
so it opens like an app.

## Config

- `kind = "zigbee"`: `topic` is the friendly name you gave the device in Zigbee2MQTT.
- `kind = "wled"`: `host` is the controller's IP. Give the controllers fixed IPs
  (a DHCP reservation in your router) so they don't change.
- `color` / `color_temp` turn on the color picker and warmth slider for that light.

## Run on boot

`/etc/systemd/system/hubby.service` (change `jarod` to your username):

```ini
[Unit]
Description=hubby
After=network-online.target docker.service
Wants=network-online.target

[Service]
User=jarod
WorkingDirectory=/home/jarod/hubby
ExecStart=/home/jarod/hubby/target/release/hubby config.toml
Restart=always

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now hubby
journalctl -u hubby -f      # logs
```

## API

```bash
curl localhost:3000/api/lights
curl -X POST localhost:3000/api/lights/lamp   -H 'content-type: application/json' -d '{"on":true,"brightness":80,"color_temp":400}'
curl -X POST localhost:3000/api/lights/strip1 -H 'content-type: application/json' -d '{"color":"#ff6a00"}'
curl -X POST localhost:3000/api/all           -H 'content-type: application/json' -d '{"on":false}'
```

Groups, layouts and scenes:

```bash
# control several lights together
curl -X POST localhost:3000/api/control -H 'content-type: application/json' -d '{"lights":["lamp","lamp2"],"brightness":120,"color":"#ff3300"}'
# save the current look of some lights as a scene (same name overwrites), then restore it
curl -X POST localhost:3000/api/scenes -H 'content-type: application/json' -d '{"name":"Movie","lights":["lamp","strip1"]}'
curl localhost:3000/api/scenes
curl -X POST localhost:3000/api/scenes/<id>/apply
```

Fields are all optional: `on`, `brightness` (0-255), `color` ("#rrggbb"),
`color_temp` (mireds, 153 cool to 500 warm; Zigbee lights only).
`GET /ws` streams live state as JSON.

## Layouts, groups and scenes

In the web page, tap **Edit** to:
- add tiles: pick one light, or several to control them together. Only controls that
  every light in the tile supports can be shown (e.g. two color bulbs get color, a
  mix of bulbs and strips gets brightness only), and you can turn off any of them.
- reorder, edit or remove tiles, and create, rename or delete layouts (shown as tabs).
- delete scenes (the × on each scene).

**+ Save scene** saves how the chosen lights look right now. Tap a scene to restore it.
Offline lights are skipped when saving.

Layouts and scenes are saved in `hubby-data.json` (set `data_file` in `config.toml`
to move it). It isn't in git, so `git pull` never touches it. Back it up if you care
about your scenes.

## Adding a backend

Each light's radio is the `Backend` enum in `src/main.rs`. When a strip moves
to an ESP32-C6 on Zigbee, change its `kind` to `zigbee` in `config.toml`.
