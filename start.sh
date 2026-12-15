#!/usr/bin/env bash
# model-relay 启动脚本：按需编译 → 后台启动 / 停止 / 重启 / 状态 / 日志
#
# 用法：
#   ./start.sh            # 后台启动（二进制缺失或源码有更新时先自动编译）
#   ./start.sh fg         # 前台启动（Ctrl-C 优雅退出）
#   ./start.sh stop       # 优雅停止（SIGTERM，15s 未退出再 SIGKILL）
#   ./start.sh restart    # 重启
#   ./start.sh status     # 运行状态
#   ./start.sh logs       # 跟踪日志（Ctrl-C 只退出 tail，不影响服务）
#
# 默认参数：--listen :8397（监听所有网卡，局域网可见可用）--data-dir ./data
# 仅本机:   ARGS="--listen 127.0.0.1:8397" ./start.sh
# pid 与日志固定在 data/relay.pid、data/relay.log（data/ 已 gitignore）。
# 管理台 http://<IP>:8397/admin/ui（启动时打印本机与局域网地址），admin key 在 data/admin.key。
set -euo pipefail

cd "$(dirname "$0")"

BIN=./bin/relay
PID_FILE=data/relay.pid
LOG_FILE=data/relay.log
# shellcheck disable=SC2086  # ARGS 有意按空白分词展开
ARGS=${ARGS:-"--listen :8397 --data-dir ./data"}
STOP_WAIT_SEC=15

mkdir -p data

running() {
  [ -f "$PID_FILE" ] || return 1
  kill -0 "$(cat "$PID_FILE")" 2>/dev/null
}

needs_build() {
  [ -x "$BIN" ] || return 0
  # 源码（含 webui/dist 嵌入产物）任一比二进制新 → 需要重编
  [ -n "$(find cmd wire config store gateway api state relay schema platform claudecfg go.mod go.sum webui/src webui/build.mjs webui/dist -newer "$BIN" -print -quit 2>/dev/null)" ]
}

listen_addr() {
  local addr
  addr=$(printf '%s' "$ARGS" | sed -n 's/.*--listen[= ]\([^ ]*\).*/\1/p')
  addr=${addr:-127.0.0.1:8397}
  # 通配写法归一化到 127.0.0.1（供本机 healthz 探测/展示）
  case "$addr" in
    :*|0.0.0.0:*|"*:"*|"[::]:"*) addr="127.0.0.1:${addr##*:}" ;;
  esac
  printf '%s' "$addr"
}

# is_wildcard_listen 监听是否为全网卡（host 为空 / 0.0.0.0 / * / ::）
is_wildcard_listen() {
  local addr
  addr=$(printf '%s' "$ARGS" | sed -n 's/.*--listen[= ]\([^ ]*\).*/\1/p')
  addr=${addr:-127.0.0.1:8397}
  case "$addr" in
    :*|0.0.0.0:*|"*:"*|"[::]:"*|"::"*) return 0 ;;
    *) return 1 ;;
  esac
}

# lan_ips 本机局域网 IPv4（macOS ifconfig / Linux ip 兜底；排除 lo/VPN/tun 等虚拟网卡）
lan_ips() {
  local skip='^(lo|utun|tun|tap|ppp|ipsec|gif|stf|awdl|llw|bridge|vmnet|vmenet|veth|wg|virbr|docker|br-|zt|tailscale)'
  local ips
  ips=$(ifconfig 2>/dev/null | awk -v skip="$skip" '
    /^[a-zA-Z0-9_-]+:/ { iface=$1; sub(/:$/, "", iface) }
    /inet / && $2 !~ /^127\./ && iface !~ skip { print $2 }')
  if [ -z "$ips" ] && command -v ip >/dev/null 2>&1; then
    ips=$(ip -4 addr 2>/dev/null | awk -v skip="$skip" '
      /^[0-9]+:/ { iface=$2; sub(/:/, "", iface) }
      /inet / && $2 !~ /^127\./ && iface !~ skip { sub(/\/.*/, "", $2); print $2 }')
  fi
  printf '%s\n' $ips
}

# print_urls 打印本机 + 局域网访问地址
print_urls() {
  local addr port ip
  addr=$(listen_addr)
  port=${addr##*:}
  echo "    本机:   http://$addr/admin/ui"
  if is_wildcard_listen; then
    while IFS= read -r ip; do
      [ -n "$ip" ] && echo "    局域网: http://$ip:$port/admin/ui"
    done < <(lan_ips)
  fi
  echo "    admin key: data/admin.key"
}

# mac_firewall_hint macOS 应用防火墙开启时会拦截外部入站，给出放行命令
mac_firewall_hint() {
  [ "$(uname)" = "Darwin" ] || return 0
  local out
  out=$(/usr/libexec/ApplicationFirewall/socketfilterfw --getglobalstate 2>/dev/null || true)
  case "$out" in
    *"State = 1"*)
      echo "    提示: macOS 防火墙已开启，若局域网无法访问请放行本程序："
      echo "      sudo /usr/libexec/ApplicationFirewall/socketfilterfw --add \"$PWD/$BIN\""
      echo "      sudo /usr/libexec/ApplicationFirewall/socketfilterfw --unblockapp \"$PWD/$BIN\""
      ;;
  esac
}

start_fg() {
  if needs_build; then ./build.sh; fi
  # shellcheck disable=SC2086
  exec "$BIN" $ARGS
}

start_bg() {
  if running; then
    echo "已在运行 (pid $(cat "$PID_FILE"))，如需重启: ./start.sh restart"
    exit 0
  fi
  if needs_build; then
    echo "==> 源码有更新，先编译"
    ./build.sh
  fi
  echo "==> 启动 relay: $BIN $ARGS"
  # shellcheck disable=SC2086
  nohup "$BIN" $ARGS >> "$LOG_FILE" 2>&1 &
  echo $! > "$PID_FILE"
  local pid
  pid=$(cat "$PID_FILE")
  sleep 1
  if ! kill -0 "$pid" 2>/dev/null; then
    rm -f "$PID_FILE"
    echo "启动失败，最近日志：" >&2
    tail -20 "$LOG_FILE" >&2
    exit 1
  fi
  # 就绪探测（最多 5s）；不通过不判定启动失败（自定义地址/启动慢时提示看日志）
  local addr ok=""
  addr=$(listen_addr)
  local i
  for i in $(seq 1 10); do
    if curl -fsS --max-time 1 "http://$addr/healthz" >/dev/null 2>&1; then ok=1; break; fi
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.5
  done
  if [ -n "$ok" ]; then
    echo "==> 已启动 (pid $pid)"
    print_urls
    mac_firewall_hint
  else
    echo "==> 已启动 (pid $pid)；healthz 未就绪，查看日志: ./start.sh logs"
  fi
}

do_stop() {
  if ! running; then
    rm -f "$PID_FILE"
    echo "未在运行"
    return 0
  fi
  local pid
  pid=$(cat "$PID_FILE")
  echo "==> 停止 relay (pid ${pid}，SIGTERM 优雅退出…)"
  kill "$pid"
  local i=0
  while kill -0 "$pid" 2>/dev/null && [ "$i" -lt $((STOP_WAIT_SEC * 2)) ]; do
    sleep 0.5
    i=$((i + 1))
  done
  if kill -0 "$pid" 2>/dev/null; then
    echo "    ${STOP_WAIT_SEC}s 未退出，强制 SIGKILL"
    kill -9 "$pid" 2>/dev/null || true
  fi
  rm -f "$PID_FILE"
  echo "==> 已停止"
}

case "${1:-start}" in
start) start_bg ;;
fg) start_fg ;;
stop) do_stop ;;
restart) do_stop; start_bg ;;
status)
  if running; then
    echo "运行中 (pid $(cat "$PID_FILE"))"
    print_urls
  else
    echo "未运行"
    exit 1
  fi
  ;;
logs) tail -n 200 -f "$LOG_FILE" ;;
*)
  echo "用法: $0 {start|fg|stop|restart|status|logs}" >&2
  exit 2
  ;;
esac
