#!/usr/bin/env bash
set -uo pipefail
source "$HATCH_HOOK_RUNTIME"
DIR="$HOME/workspace/direct_chat"
STATE="$HOME/hooks/state/relay-watchdog-nrestarts.txt"
mkdir -p "$HOME/hooks/state"

# Supervision moved to systemd (2026-12-10, Da's decision): relay-chat /
# relay-longtext services run with Restart=always, RestartSec=2, so a
# SIGTERM/SIGKILL sweep recovers in seconds. This watchdog is now the
# recovery layer for VM replacement (/etc is ephemeral): it reinstalls
# the units from $DIR/systemd/ when missing, starts services that are
# down, falls back to a setsid start only when systemctl cannot, and
# wakes when systemd's restart counter moves so segment reports continue.

start_client_fallback() {
  local port="$1" log="$2" hb="$3" state="$4" outbox="$5" statuslog="$6"
  cd "$DIR" || return 1
  if [ -n "$state" ]; then
    setsid nohup python3 relay_client.py connect ${RELAY_HOST:-relay-host} "$port" "${RELAY_SENDER:-alice}" "$log" --proxy --heartbeat "$hb" --state "$state" --outbox "$outbox" --statuslog "$statuslog" </dev/null >/dev/null 2>&1 &
  else
    setsid nohup python3 relay_client.py connect ${RELAY_HOST:-relay-host} "$port" "${RELAY_SENDER:-alice}" "$log" --proxy --heartbeat "$hb" </dev/null >/dev/null 2>&1 &
  fi
  disown 2>/dev/null || true
}

ensure_unit() {
  local unit="$1"
  if ! cmp -s "$DIR/systemd/$unit.service" "/etc/systemd/system/$unit.service" 2>/dev/null; then
    cp "$DIR/systemd/$unit.service" "/etc/systemd/system/$unit.service" 2>/dev/null || return 1
    systemctl daemon-reload 2>/dev/null || return 1
    systemctl enable "$unit" >/dev/null 2>&1 || true
  fi
  return 0
}

restarted=""
ensure_client() {
  local unit="$1" port="$2" log="$3" hb="$4" state="$5" outbox="$6" statuslog="$7" label="$8"
  # systemd supervises: active or activating means it is handled.
  if systemctl is-active --quiet "$unit" 2>/dev/null; then return 0; fi
  if [ "$(systemctl is-active "$unit" 2>/dev/null)" = "activating" ]; then return 0; fi
  # A manually started client counts as running; never double-start.
  if pgrep -f "relay_client.py connect ${RELAY_HOST:-relay-host} $port" >/dev/null; then return 0; fi
  if ensure_unit "$unit" && systemctl start "$unit" 2>/dev/null; then
    sleep 3
    if pgrep -f "relay_client.py connect ${RELAY_HOST:-relay-host} $port" >/dev/null; then
      restarted="${restarted:+$restarted,}$label"
      return 0
    fi
  fi
  start_client_fallback "$port" "$log" "$hb" "$state" "$outbox" "$statuslog"
  restarted="${restarted:+$restarted,}$label"
}

ensure_client relay-chat 18923 chat.log heartbeat.txt "" "" "" chat
# relay-longtext retired 2026-12-11 (Da's decision): the relay host has no listener on 18924
# (proxy CONNECT closed, measured 2026-12-11); chat multi-line + FTP cover its role.
# To revive: restore the ensure_client line below and systemctl enable --now relay-longtext.
#ensure_client relay-longtext 18924 longtext.log longtext_heartbeat.txt longtext_state.json longtext_outbox.txt longtext_status.log longtext

# Wake also when systemd restarted a client on its own (counter moved),
# so segment observation continues without the watchdog starting anything.
cur_chat="$(systemctl show -p NRestarts --value relay-chat 2>/dev/null || echo 0)"
cur_long="$(systemctl show -p NRestarts --value relay-longtext 2>/dev/null || echo 0)"
cur="chat=$cur_chat longtext=$cur_long"
prev="$(cat "$STATE" 2>/dev/null || echo "")"
echo "$cur" > "$STATE"
if [ -n "$restarted" ]; then
  wake "relay_client_restarted" "$(jq -n --arg r "$restarted" '{restarted: $r}')"
elif [ -n "$prev" ] && [ "$prev" != "$cur" ]; then
  wake "relay_systemd_restart" "$(jq -n --arg p "$prev" --arg c "$cur" '{previous: $p, current: $c}')"
else
  silent "clients_running" '{}'
fi
