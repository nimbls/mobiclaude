#!/usr/bin/env bash
# Перезапуск claude-webui с автооткатом.
#
# Claude, который правит webui, сам работает внутри этого сервиса и погибает при рестарте,
# поэтому скрипт запускается только отдельным юнитом systemd, с задержкой:
#   systemd-run --user --collect --unit=webui-deploy-$(date +%s) \
#       ~/mobiclaude/deploy-restart.sh <rollback-dir> [delay=60] [timeout=600]
#
# <rollback-dir> — рабочая прошлая версия: server.py, static/index.html, claude-webui.env.
# Если за timeout секунд после рестарта не было ни одного успешного входа по WebSocket
# (сервер трогает файл-метку), всё из <rollback-dir> возвращается на место и сервис
# перезапускается ещё раз. Неудачная версия сохраняется в <rollback-dir>/failed-<время>.
# Лог: journalctl --user -u 'webui-deploy-*'
set -u
RB=$1; DELAY=${2:-60}; TIMEOUT=${3:-600}
APP=${WEBUI_APP:-$(cd "$(dirname "$0")" && pwd)}
ENV_FILE=${WEBUI_ENV_FILE:-$HOME/.config/claude-webui.env}
MARK=${WEBUI_OK_MARK:-$HOME/.cache/claude-webui/ws-ok}

for f in server.py static/index.html claude-webui.env; do
  [[ -f $RB/$f ]] || { echo "Нет $RB/$f — без отката не перезапускаю"; exit 1; }
done

echo "Рестарт через $DELAY с"
sleep "$DELAY"
start=$(date +%s)
systemctl --user restart claude-webui
echo "Перезапущен, жду входа по WebSocket до $TIMEOUT с"
while (( $(date +%s) - start < TIMEOUT )); do
  if [[ -f $MARK ]] && (( $(stat -c %Y "$MARK") >= start )); then
    echo "OK: вход после рестарта есть, отката не будет"
    exit 0
  fi
  sleep 5
done

failed=$RB/failed-$(date +%Y%m%d-%H%M%S)
echo "Входа не было — откат из $RB, неудачная версия в $failed"
mkdir -p "$failed/static"
cp "$APP/server.py" "$failed/"; cp "$APP/static/index.html" "$failed/static/"; cp "$ENV_FILE" "$failed/"
cp "$RB/server.py" "$APP/server.py"
cp "$RB/static/index.html" "$APP/static/index.html"
cp "$RB/claude-webui.env" "$ENV_FILE"
systemctl --user restart claude-webui
echo "Откат выполнен"
