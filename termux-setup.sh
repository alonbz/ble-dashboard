#!/data/data/com.termux/files/usr/bin/bash
# AG-Sense - runs the iGS03MP MQTT decoder on an Android device with Termux.
#
#   pkg install -y curl
#   curl -fsSLO https://raw.githubusercontent.com/alonbz/ble-dashboard/main/termux-setup.sh
#   bash termux-setup.sh
#
# Re-running it updates the decoder and restarts it; the saved password is kept.
set -e

REPO_RAW="${REPO_RAW:-https://raw.githubusercontent.com/alonbz/ble-dashboard/main}"
D="$HOME/agsense"

echo "== Installing Python"
pkg update -y
pkg install -y python procps curl

echo "== Installing MQTT library"
pip install --quiet --upgrade paho-mqtt certifi

echo "== Getting the decoder"
mkdir -p "$D/data" "$HOME/.termux/boot"
curl -fsSL "$REPO_RAW/igs_mqtt_decoder.py" -o "$D/igs_mqtt_decoder.py"

if [ ! -f "$D/mqtt.pass" ]; then
  echo "== MQTT login"
  read -rp  "MQTT username [igs03mp]: " U; U=${U:-igs03mp}
  read -rsp "MQTT password: " P; echo
  printf '%s' "$U" > "$D/mqtt.user"
  printf '%s' "$P" > "$D/mqtt.pass"
  chmod 600 "$D/mqtt.user" "$D/mqtt.pass"
fi

echo "== Creating runner"
cat > "$D/run.sh" <<'EOF'
#!/data/data/com.termux/files/usr/bin/bash
# keeps the decoder running; restarts it 10 s after any exit
D="$HOME/agsense"
termux-wake-lock
while true; do
  echo "$(date '+%F %T') starting" >> "$D/data/service.log"
  python "$D/igs_mqtt_decoder.py" --data-dir "$D/data" --csv "readings-{date}.csv" --quiet \
    mqtt --user "$(cat "$D/mqtt.user")" --password-file "$D/mqtt.pass" >> "$D/data/service.log" 2>&1
  echo "$(date '+%F %T') stopped, restarting in 10 s" >> "$D/data/service.log"
  sleep 10
done
EOF
chmod +x "$D/run.sh"

# auto-start after the device reboots (needs the Termux:Boot app, opened once)
cat > "$HOME/.termux/boot/agsense.sh" <<EOF
#!/data/data/com.termux/files/usr/bin/bash
nohup "$D/run.sh" > /dev/null 2>&1 &
EOF
chmod +x "$HOME/.termux/boot/agsense.sh"

echo "== Starting"
pkill -f "agsense/run.sh" 2>/dev/null || true
pkill -f "igs_mqtt_decoder.py" 2>/dev/null || true
sleep 1
nohup "$D/run.sh" > /dev/null 2>&1 &
sleep 10
echo
tail -n 5 "$D/data/service.log" || true
cat <<EOF

Done. The decoder keeps running in the background.
  Live log:   tail -f ~/agsense/data/service.log      (Ctrl+C to leave; it keeps running)
  Files:      ls ~/agsense/data                        (events.csv, state.json, readings-*.csv)
  Stop:       pkill -f agsense/run.sh; pkill -f igs_mqtt_decoder.py
  Start:      nohup ~/agsense/run.sh >/dev/null 2>&1 &
EOF
