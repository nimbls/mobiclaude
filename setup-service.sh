#!/usr/bin/env bash
# Ставит webui как systemd user-сервис и открывает его через Tailscale (только внутри tailnet).
# Запуск: bash ~/mobiclaude/setup-service.sh
set -euo pipefail

ENV_FILE=~/.config/claude-webui.env
mkdir -p ~/.config/systemd/user

# Токен создаётся один раз; при повторном запуске сохраняется старый.
if [ ! -f "$ENV_FILE" ]; then
  (umask 077; cat > "$ENV_FILE" <<EOF
WEBUI_TOKEN=$(openssl rand -hex 16)
WEBUI_CWD=$HOME
WEBUI_HOST=127.0.0.1
WEBUI_PORT=8765
EOF
  )
fi
# ключ подписи cookie (добавляется и в старые env-файлы)
grep -q '^WEBUI_SECRET=' "$ENV_FILE" || echo "WEBUI_SECRET=$(openssl rand -hex 32)" >> "$ENV_FILE"
chmod 600 "$ENV_FILE"

cp ~/mobiclaude/claude-webui.service ~/.config/systemd/user/
sudo loginctl enable-linger "$USER"          # сервис живёт без активного входа
systemctl --user daemon-reload
systemctl --user enable --now claude-webui
systemctl --user restart claude-webui

sudo tailscale serve --bg 8765               # HTTPS только для устройств вашей сети Tailscale

sleep 3
echo
systemctl --user --no-pager status claude-webui | head -5
echo
tailscale serve status
echo
echo "Адрес: https://$(tailscale status --json | python3 -c 'import sys,json;print(json.load(sys.stdin)["Self"]["DNSName"].rstrip("."))')"
echo "Токен: $(grep WEBUI_TOKEN "$ENV_FILE" | cut -d= -f2)"
