"""Мобильный веб-интерфейс к Claude Code на этом сервере (Claude Agent SDK).

Несколько вкладок, у каждой свой диалог и свой процесс claude. Агенты работают в фоне
независимо от браузера: телефон может отключиться, а при переподключении получит
всю историю событий по всем вкладкам.
"""

import asyncio
import gzip
import fcntl
import hashlib
import hmac
import itertools
import json
import os
import pwd
import re
import secrets
import signal
import struct
import subprocess
import termios
import time
from contextlib import asynccontextmanager
from datetime import datetime
from urllib.parse import urlsplit
from pathlib import Path
from typing import Any

from claude_agent_sdk import (
    AssistantMessage,
    ClaudeAgentOptions,
    ClaudeSDKClient,
    PermissionResultAllow,
    PermissionResultDeny,
    RateLimitEvent,
    ResultMessage,
    StreamEvent,
    SystemMessage,
    TextBlock,
    ThinkingBlock,
    ToolPermissionContext,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
    get_session_info,
    get_session_messages,
    list_sessions,
    rename_session,
)
from claude_agent_sdk.types import PermissionUpdate
from fastapi import Cookie, Depends, FastAPI, HTTPException, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

TOKEN = os.environ.get("WEBUI_TOKEN", "")
# ключ подписи cookie, отдельно от токена: смена токена не разлогинивает устройства
SECRET = os.environ.get("WEBUI_SECRET", "")
# метка «был успешный вход по WebSocket» — по ней deploy-restart.sh решает, нужен ли откат
OK_MARK = Path(os.environ.get("WEBUI_OK_MARK", "~/.cache/claude-webui/ws-ok")).expanduser()
DEFAULT_CWD = os.environ.get("WEBUI_CWD", str(Path.home()))
# список вкладок переживает перезапуск сервиса
STATE = Path(os.environ.get("WEBUI_STATE", "~/.cache/claude-webui/tabs.json")).expanduser()
# каждая вкладка с запущенным claude — это ~250–300 МБ памяти, на сервере всего 3.8 ГБ
MAX_TABS = int(os.environ.get("WEBUI_MAX_TABS", "4"))
# простаивающий процесс claude останавливается; следующее сообщение поднимет его снова
IDLE_SEC = int(os.environ.get("WEBUI_IDLE_MIN", "30")) * 60
# загрузки с телефона: фото, скриншоты, документы — путь к файлу вставляется в сообщение
INCOMING = Path(os.environ.get("WEBUI_INCOMING", "~/incoming")).expanduser()
UPLOAD_MAX = int(os.environ.get("WEBUI_UPLOAD_MB", "100")) * 1024 * 1024
# предел одного сообщения от процесса claude; скриншоты идут в нём в base64
BUFFER_MAX = int(os.environ.get("WEBUI_BUFFER_MB", "2")) * 1024 * 1024
GIT_MAX = 512 * 1024  # сколько вывода git отдаём странице за раз
# последние известные лимиты подписки (5 часов и неделя): приходят от CLI с ответами Claude
LIMITS_FILE = Path(os.environ.get("WEBUI_LIMITS", "~/.cache/claude-webui/limits.json")).expanduser()
SESSIONS_DIR = Path("~/.claude/projects").expanduser()
CTX_TAIL = 1024 * 1024  # размер контекста ищем в последнем мегабайте файла сессии
# Web Push на заблокированный телефон: ключ VAPID создаётся один раз, подписки браузеров — в файле
PUSH_KEY = Path(os.environ.get("WEBUI_PUSH_KEY", "~/.config/claude-webui-vapid.pem")).expanduser()
PUSH_SUBS = Path(os.environ.get("WEBUI_PUSH_SUBS", "~/.cache/claude-webui/push-subs.json")).expanduser()
PUSH_WATCH_SEC = 120  # страница видна и её трогали за последние 2 мин — человек смотрит, push не нужен
PUBLIC_FILES = {"sw.js": "text/javascript", "manifest.webmanifest": "application/manifest+json",
                "icon-192.png": "image/png", "icon-512.png": "image/png", "badge-96.png": "image/png"}
# терминал вкладки: столько последнего вывода сервер помнит, чтобы показать его после переподключения
TERM_KEEP = 512 * 1024
IMAGE_TYPES = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif",
               ".webp": "image/webp", ".avif": "image/avif", ".bmp": "image/bmp", ".svg": "image/svg+xml"}
VENDOR_FILES = {"xterm.js": "text/javascript", "addon-fit.js": "text/javascript", "xterm.css": "text/css"}
PERMISSION_MODES = ["default", "acceptEdits", "plan", "auto", "bypassPermissions"]
# сколько свободы даёт режим: при переходе на более свободный открытые запросы разрешений перепроверяются
MODE_FREEDOM = {"plan": 0, "default": 1, "acceptEdits": 2, "auto": 3, "bypassPermissions": 4}
# режим новой вкладки; у сохранённых вкладок остаётся свой
DEFAULT_MODE = os.environ.get("WEBUI_DEFAULT_MODE", "auto")
if DEFAULT_MODE not in PERMISSION_MODES:
    DEFAULT_MODE = "default"
EFFORTS = ["low", "medium", "high", "xhigh", "max"]
# Модели и их уровни усилий присылает сам CLI при запуске; последний список хранится в файле.
# Пока ни один процесс claude не запускался, показываем основные псевдонимы.
MODELS_FILE = Path(os.environ.get("WEBUI_MODELS", "~/.cache/claude-webui/models.json")).expanduser()
MODELS_FALLBACK = [{"value": v, "displayName": n, "supportsEffort": True, "supportedEffortLevels": EFFORTS}
                   for v, n in (("default", "Default"), ("opus", "Opus"), ("sonnet", "Sonnet"),
                                ("haiku", "Haiku"), ("fable", "Fable"))]
STATIC = Path(__file__).parent / "static"
COOKIE = "webui_session"
COOKIE_MAX_AGE = 30 * 24 * 3600
# История вкладки помечена поколением: страница докачивает только пропущенное, пока поколение то же.
# После перезапуска сервиса история читается из файла и может отличаться, поэтому в поколении есть BOOT.
BOOT = secrets.token_hex(3)
GENS = itertools.count(1)
SNAPSHOT_CHUNK = 256 * 1024  # снимок идёт кусками: каждый кадр показывает странице, что связь жива
SEND_QUEUE = 5000  # столько событий ждёт отправки в один сокет; больше — сокет считаем зависшим
SEND_TIMEOUT = 60  # столько секунд может идти отправка одного кадра
CIDS_KEEP = 200    # сколько id сообщений помнит вкладка, чтобы повторная отправка не дошла до Claude дважды
# Результаты инструментов и большие поля их входа (Read, Write, Edit) уходят в браузер обрезанными:
# это ~2/3 истории, а на телефоне их почти не раскрывают. Целиком — по кнопке, через /api/event.
BTW_KEEP = 20      # столько вопросов в сторону помнит вкладка
BTW_TIMEOUT = 180  # столько секунд ждём ответа на вопрос в сторону
SLIM_CHARS = 400  # ~6–8 строк: снимок 473 → 174 КБ на трёх рабочих вкладках 2026-11-13

if not TOKEN:
    raise SystemExit("Задайте WEBUI_TOKEN (например: export WEBUI_TOKEN=$(openssl rand -hex 16))")
if not SECRET:
    raise SystemExit("Задайте WEBUI_SECRET (например: export WEBUI_SECRET=$(openssl rand -hex 32))")


def _text_of(content: Any) -> str:
    """Содержимое tool_result бывает строкой или списком блоков."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(c.get("text", "") for c in content if isinstance(c, dict))
    return "" if content is None else str(content)


def _resolve_dir(path: str) -> str:
    """Раскрывает ~ и проверяет, что папка существует."""
    p = Path(path).expanduser().resolve()
    if not p.is_dir():
        raise ValueError(f"Нет такой папки: {p}")
    return str(p)


def ctx_of(usage: dict) -> int:
    """Сколько входных токенов ушло в запрос — это и есть текущий размер диалога."""
    return sum(usage.get(k) or 0 for k in ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"))


def session_ctx(session_id: str | None) -> tuple[int, float]:
    """Размер контекста сессии по последнему ответу Claude в её файле и время этого ответа."""
    if not session_id:
        return 0, 0.0
    for f in SESSIONS_DIR.glob(f"*/{session_id}.jsonl"):
        try:
            with f.open("rb") as fh:
                fh.seek(max(0, f.stat().st_size - CTX_TAIL))
                lines = fh.read().splitlines()
        except OSError:
            continue
        for line in reversed(lines):
            if b'"usage"' not in line:
                continue
            try:
                d = json.loads(line)
            except ValueError:
                continue
            m = d.get("message")
            u = m.get("usage") if isinstance(m, dict) else None
            if not u or m.get("model") == "<synthetic>" or d.get("isSidechain"):
                continue
            try:
                at = datetime.fromisoformat(d.get("timestamp", "").replace("Z", "+00:00")).timestamp()
            except ValueError:
                at = f.stat().st_mtime
            return ctx_of(u), at
    return 0, 0.0


def load_limits() -> dict:
    try:
        return json.loads(LIMITS_FILE.read_text())
    except (OSError, ValueError):
        return {}


LIMITS = load_limits()


def load_models() -> list:
    try:
        models = json.loads(MODELS_FILE.read_text())
        return models if isinstance(models, list) and models else MODELS_FALLBACK
    except (OSError, ValueError):
        return MODELS_FALLBACK


MODELS = load_models()


def update_models(models: Any) -> None:
    """Список моделей из ответа CLI на initialize: значение, название, допустимые уровни усилий."""
    global MODELS
    if not isinstance(models, list) or not models or models == MODELS:
        return
    MODELS = [m for m in models if isinstance(m, dict) and m.get("value")]
    try:
        MODELS_FILE.parent.mkdir(parents=True, exist_ok=True)
        MODELS_FILE.write_text(json.dumps(MODELS, ensure_ascii=False))
    except OSError:
        pass


def clean_model(model: Any) -> str | None:
    """None — модель по умолчанию из настроек Claude Code. Иначе псевдоним или полный id."""
    m = str(model or "").strip()
    return m if m and m != "default" and re.fullmatch(r"[A-Za-z0-9._\-\[\]]{1,80}", m) else None


def clean_effort(effort: Any) -> str | None:
    return effort if effort in EFFORTS else None


def update_limits(raw: dict) -> None:
    """rate_limit_event: в unifiedWindows — загрузка и время сброса обоих окон."""
    windows = raw.get("unifiedWindows") or {}
    if not windows and raw.get("rateLimitType"):
        windows = {raw["rateLimitType"]: {k: raw.get(k) for k in ("utilization", "resetsAt", "status")}}
    LIMITS.setdefault("windows", {}).update({k: v for k, v in windows.items() if isinstance(v, dict)})
    LIMITS["at"] = time.time()
    try:
        LIMITS_FILE.parent.mkdir(parents=True, exist_ok=True)
        LIMITS_FILE.write_text(json.dumps(LIMITS))
    except OSError:
        pass


class Agent:
    """Одна вкладка: диалог, его история и процесс claude (запускается по требованию)."""

    def __init__(self, tab: str, cwd: str = DEFAULT_CWD, session_id: str | None = None,
                 mode: str = DEFAULT_MODE, pending_title: str | None = None, queue: list | None = None,
                 cids: list | None = None, model: str | None = None, effort: str | None = None) -> None:
        self.id = tab
        self.client: ClaudeSDKClient | None = None
        self.reader: asyncio.Task | None = None
        self.events: list[dict] = []
        self.pending: dict[str, asyncio.Future] = {}
        self.pending_kind: dict[str, str] = {}  # rid -> question | plan | permission
        self.ids = itertools.count(1)
        self.busy = False
        self.session_id = session_id
        self.cwd = cwd
        self.mode = mode if mode in PERMISSION_MODES else DEFAULT_MODE
        # модель меняется на ходу (set_model), усилия — только перезапуском процесса с resume
        self.model = clean_model(model)
        self.effort = clean_effort(effort)
        self.run_effort: str | None = None  # с какими усилиями запущен текущий процесс
        self.title: str | None = None
        self.pending_title = pending_title  # имя, заданное до появления session_id
        self.crashed = False  # процесс claude упал; поднимется при следующем сообщении
        self.lock = asyncio.Lock()
        # живой стриминг: недописанный текст и что агент делает прямо сейчас (в историю не идут)
        self.live = ""
        self.activity: dict = {}
        self.busy_since = 0.0
        self.tokens = 0       # выходные токены за текущий запрос
        self.tokens_base = 0  # из них — в уже законченных сообщениях
        self.last_active = time.time()  # для остановки простаивающего процесса
        # размер диалога в токенах: столько входных токенов стоит каждое следующее сообщение
        self.ctx, self.ctx_at = session_ctx(session_id)
        self.last_text = ""  # последний текст ответа — для push «Готово: …»
        # Очередь: пока Claude отвечает, новые сообщения ждут здесь, а не в stdin процесса claude.
        # Их видно на странице, можно отменить, поправить или отправить сразу (прервав ответ).
        self.queue: list[dict] = [q for q in queue or [] if isinstance(q, dict) and q.get("text")]
        self.qids = itertools.count(1)
        self.sending = False  # сообщение уже уходит (поднимается процесс), следующее — в очередь
        self.auto = True      # отправлять очередь после ответа; ■ ставит её на паузу
        self.gen = f"{BOOT}.{next(GENS)}"  # меняется, когда self.events заменяется целиком
        # id сообщений от страницы: True — принято, False — ещё обрабатывается
        self.cids: dict[str, bool] = dict.fromkeys(cids or [], True)
        # Вопросы в сторону (/btw): {id, q, a, error}. Только в памяти, в сессию claude не пишутся.
        self.btw: list[dict] = []
        self.btw_ids = itertools.count(1)
        self.asking = 0  # сколько вопросов в сторону ждут ответа — процесс не выгружаем

    def saved(self) -> dict:
        return {"id": self.id, "cwd": self.cwd, "session_id": self.session_id, "mode": self.mode,
                "model": self.model, "effort": self.effort, "pending_title": self.pending_title, "queue": self.queue,
                "cids": [c for c, done in self.cids.items() if done][-CIDS_KEEP:]}

    def load_history(self) -> None:
        """Восстановленная после перезапуска вкладка: история из файла сессии, без процесса."""
        if self.session_id:
            try:
                self.events = self._history(self.session_id)
            except Exception:
                self.events = []
            self.refresh_title()

    # --- рассылка событий в браузеры ---

    def status(self) -> dict:
        return {
            "type": "status",
            "tab": self.id,
            "busy": self.busy,
            "waiting": len(self.pending),
            "queued": len(self.queue),
            "session_id": self.session_id,
            "cwd": self.cwd,
            "mode": self.mode,
            "model": self.model,
            "effort": self.effort,
            "connected": self.client is not None,
            "alive": self.alive(),
            "crashed": self.crashed,
            "title": self.title,
            "busy_since": self.busy_since,
            "ctx": self.ctx,
            "ctx_at": self.ctx_at,
        }

    def alive(self) -> bool:
        """Процесс claude действительно жив, а не просто числится подключённым."""
        proc = getattr(getattr(self.client, "_transport", None), "_process", None)
        return proc is not None and proc.returncode is None

    def refresh_title(self) -> None:
        if not self.session_id:
            return
        if self.pending_title:
            try:
                rename_session(self.session_id, self.pending_title, directory=self.cwd)
                self.pending_title = None
            except (ValueError, OSError):
                return  # файла сессии ещё нет — попробуем после ответа
        try:
            info = get_session_info(self.session_id, directory=self.cwd)
        except Exception:
            return
        if info:
            self.title = info.custom_title or info.summary or info.first_prompt or self.title

    async def rename(self, title: str) -> None:
        title = " ".join(title.split())[:200]
        if not title:
            return
        self.title = title
        if self.session_id:
            rename_session(self.session_id, title, directory=self.cwd)
        else:
            self.pending_title = title
        save_tabs()
        await self.emit(self.status(), store=False)

    async def emit(self, event: dict, store: bool = True) -> None:
        if store:
            self.events.append(event)
            event = {**event, "seq": len(self.events)}
        await broadcast({**event, "tab": self.id})

    # --- разрешения и вопросы ---

    async def can_use_tool(
        self, tool: str, data: dict[str, Any], ctx: ToolPermissionContext
    ) -> PermissionResultAllow | PermissionResultDeny:
        rid = str(next(self.ids))
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self.pending[rid] = fut
        kind = {"AskUserQuestion": "question", "ExitPlanMode": "plan"}.get(tool, "permission")
        self.pending_kind[rid] = kind
        ev = {"type": kind, "id": rid, "tool": tool, "input": data}
        # человеческое описание запроса от CLI: фраза, причина вопроса, путь вне разрешённых папок
        for key, val in (("title", ctx.title), ("reason", ctx.decision_reason), ("blocked_path", ctx.blocked_path)):
            if val:
                ev[key] = val
        await self.emit(ev)
        if kind == "question":
            qs = data.get("questions") or [{}]
            push_soon(self, kind, "Задаёт вопрос: " + str(qs[0].get("question", "")), urgent=True)
        elif kind == "plan":
            push_soon(self, kind, "План готов, ждёт одобрения", urgent=True)
        else:
            what = data.get("command") or data.get("file_path") or data.get("url") or data.get("pattern") or ""
            push_soon(self, kind, f"Просит разрешение: {tool}" + (f" — {what}" if what else ""), urgent=True)
        try:
            answer = await fut
        finally:
            self.pending.pop(rid, None)
            self.pending_kind.pop(rid, None)
            await self.emit({"type": "resolved", "id": rid})
        if kind == "question":
            if answer.get("answers"):
                return PermissionResultAllow(updated_input={**data, "answers": answer["answers"]})
            return PermissionResultDeny(message="Пользователь не ответил на вопрос")
        if kind == "plan" and answer.get("allow"):
            # режим, в котором выполнять план, выбирает пользователь; CLI сам пришлёт новый режим в status
            mode = answer.get("mode")
            if mode in PERMISSION_MODES and mode != "plan":
                return PermissionResultAllow(
                    updated_permissions=[PermissionUpdate(type="setMode", mode=mode, destination="session")])
            return PermissionResultAllow()
        if answer.get("allow"):
            return PermissionResultAllow()
        if answer.get("retry"):
            # Пользователь сменил режим на более свободный. Спросить CLI «а теперь можно?» нельзя,
            # поэтому снимаем запрос и просим модель повторить вызов: CLI проверит его уже в новом
            # режиме и либо выполнит сразу, либо снова спросит разрешение.
            return PermissionResultDeny(message=(
                f"Запрос снят: пользователь переключил режим разрешений на {answer['retry']}, "
                "а не отклонил вызов. Повтори этот же вызов инструмента с теми же параметрами."))
        return PermissionResultDeny(message=answer.get("message") or "Пользователь отклонил")

    def answer(self, rid: str, payload: dict) -> None:
        fut = self.pending.get(rid)
        if fut and not fut.done():
            self.last_active = time.time()
            fut.set_result(payload)

    # --- жизненный цикл сессии ---

    async def start(self, cwd: str | None = None, resume: str | None = None) -> None:
        # проверяем до остановки, чтобы опечатка в пути не убивала текущую сессию
        new_cwd = _resolve_dir(cwd) if cwd else self.cwd
        async with self.lock:
            await self._start(new_cwd, resume)

    async def _start(self, cwd: str, resume: str | None) -> None:
        # тот же диалог (после падения, простоя или ленивый запуск вкладки): история уже
        # на экране, перерисовывать не нужно, имя до первого сообщения не теряется
        same = resume == self.session_id and cwd == self.cwd
        await self.stop()
        self.last_active = time.time()
        if not same:
            self.cwd = cwd
            self.events = []
            self.gen = f"{BOOT}.{next(GENS)}"
            self.session_id = resume
            self.ctx, self.ctx_at = session_ctx(resume)
            self.title = self.pending_title = None
            if resume:
                self.events = self._history(resume)
                self.refresh_title()
            save_tabs()
        options = ClaudeAgentOptions(
            include_partial_messages=True,
            cwd=self.cwd,
            resume=resume,
            permission_mode=self.mode,
            model=self.model,
            effort=self.effort,
            can_use_tool=self.can_use_tool,
            system_prompt={"type": "preset", "preset": "claude_code"},
            setting_sources=["user", "project", "local"],
            max_buffer_size=BUFFER_MAX,
        )
        self.client = ClaudeSDKClient(options)
        await self.client.connect()
        self.crashed = False
        self.run_effort = self.effort
        try:
            update_models(((await self.client.get_server_info()) or {}).get("models"))
        except Exception:
            pass
        self.reader = asyncio.create_task(self._read())
        if not same:
            await self.emit({"type": "reset", "gen": self.gen}, store=False)
            for i, ev in enumerate(self.events, 1):
                await self.emit({**ev, "seq": i}, store=False)
        await self.emit(self.status(), store=False)

    async def stop(self) -> None:
        for fut in self.pending.values():
            if not fut.done():
                fut.set_result({"allow": False, "message": "Сессия закрыта"})
        if self.reader:
            self.reader.cancel()
            self.reader = None
        if self.client:
            try:
                await self.client.disconnect()
            except Exception:
                pass
            self.client = None
        self.busy = False

    async def unload(self) -> None:
        """Останавливает простаивающий процесс claude; диалог остаётся во вкладке."""
        async with self.lock:
            if not self.client or self.busy or self.pending or self.asking:
                return
            await self.stop()
        await self.emit(self.status(), store=False)

    async def prompt(self, text: str) -> None:
        if self.busy or self.sending:
            # Claude ещё отвечает: сообщение ждёт в очереди и уйдёт после ответа
            self.queue.append({"id": f"q{next(self.qids)}-{int(time.time())}", "text": text})
            await self.queue_changed()
            return
        self.sending = True
        await self._send(text)

    async def prompt_once(self, cid: str, text: str) -> None:
        """Сообщение с id от страницы: она повторяет его, пока не получит ack, а выполняется оно один раз."""
        state = self.cids.get(cid)
        if state is None:
            self.cids[cid] = False
            while len(self.cids) > CIDS_KEEP:
                del self.cids[next(iter(self.cids))]
            try:
                await self.prompt(text)
            except Exception:
                self.cids.pop(cid, None)  # не дошло: страница оставит текст и даст отправить снова
                raise
            self.cids[cid] = True
            save_tabs()
            state = True
        # state False: первая копия ещё обрабатывается, ack разошлётся, когда она закончит
        if state:
            await broadcast({"type": "ack", "cid": cid})

    async def _send(self, text: str) -> None:
        """Отправляет сообщение в claude. Вызывающий уже поставил self.sending."""
        try:
            # под замком: чтобы выгрузка простаивающего процесса не выдернула его из-под запроса
            async with self.lock:
                if not self.client or not self.alive() or self.run_effort != self.effort:
                    # процесс claude не запущен, выгружен или умер, или сменились усилия:
                    # поднимаем и продолжаем тот же диалог
                    await self._start(self.cwd, self.session_id)
                self.busy, self.auto = True, True
                self.busy_since = self.last_active = time.time()
                self.live, self.activity, self.tokens, self.tokens_base = "", {}, 0, 0
                await self.emit({"type": "user", "text": text})
                await self.emit(self.status(), store=False)
                await self.client.query(text)
        finally:
            self.sending = False

    def _dispatch(self) -> None:
        """Ответ закончен: следующее сообщение из очереди уходит Claude."""
        if self.queue and self.auto and not self.busy and not self.sending:
            item = self.queue.pop(0)
            self.sending = True
            save_tabs()
            # отдельной задачей: _send может перезапустить процесс, а с ним и читателя, из которого нас вызвали
            asyncio.create_task(self._send_queued(item["text"]))

    async def _send_queued(self, text: str) -> None:
        await self.emit({"type": "queue", "items": self.queue}, store=False)
        try:
            await self._send(text)
        except Exception as e:
            await self.emit({"type": "error", "text": f"Не удалось отправить из очереди: {e}"})

    async def queue_changed(self) -> None:
        save_tabs()
        await self.emit({"type": "queue", "items": self.queue}, store=False)
        await self.emit(self.status(), store=False)

    async def queue_remove(self, qid: str) -> dict | None:
        item = next((q for q in self.queue if q["id"] == qid), None)
        if item:
            self.queue.remove(item)
            await self.queue_changed()
        return item

    async def queue_now(self, qid: str) -> None:
        """«Отправить сейчас»: прервать текущий ответ, это сообщение — первым в очередь."""
        item = await self.queue_remove(qid)
        if not item:
            return
        if self.busy or self.sending:
            self.queue.insert(0, item)
            self.auto = True
            await self.queue_changed()
            if self.client and self.busy:
                await self.client.interrupt()  # после прерывания придёт result, и _dispatch отправит его
        else:
            self.sending = True
            await self._send(item["text"])

    # --- вопросы в сторону (/btw) ---

    async def btw_changed(self) -> None:
        await self.emit({"type": "btw", "items": self.btw}, store=False)

    async def ask_side(self, text: str) -> None:
        """Вопрос в сторону: модель видит весь диалог, но без инструментов, и в сессию ничего не пишется.
        Работает и пока Claude отвечает: CLI выполняет side_question параллельно с ходом."""
        history = [{"question": b["q"], "response": b["a"]} for b in self.btw if b.get("a")]
        item = {"id": f"b{next(self.btw_ids)}", "q": text, "a": None, "error": None}
        self.btw.append(item)
        del self.btw[:-BTW_KEEP]
        await self.btw_changed()
        self.asking += 1
        try:
            async with self.lock:
                if not self.client or not self.alive():
                    await self._start(self.cwd, self.session_id)
            self.last_active = time.time()
            req: dict[str, Any] = {"subtype": "side_question", "question": text}
            if history:
                req["history"] = history
            r = await self.client._query._send_control_request(req, timeout=BTW_TIMEOUT)
            item["a"] = r.get("response") or None
            if not item["a"]:
                item["error"] = "Модель не дала ответа"
        except Exception as e:
            item["error"] = str(e) or type(e).__name__
        finally:
            self.asking -= 1
            self.last_active = time.time()
        await self.btw_changed()

    async def btw_clear(self) -> None:
        self.btw = []
        await self.btw_changed()

    async def interrupt(self) -> None:
        if self.client and self.busy:
            self.auto = False  # остановили — очередь сама не уходит, её отправят кнопкой
            await self.client.interrupt()

    async def set_mode(self, mode: str) -> None:
        if mode not in PERMISSION_MODES:
            return
        freer = MODE_FREEDOM[mode] > MODE_FREEDOM.get(self.mode, 1)
        self.mode = mode
        if self.client:
            await self.client.set_permission_mode(mode)
            if freer:
                # Открытые запросы разрешений — на повтор в новом режиме. Вопросы (AskUserQuestion)
                # и одобрение плана — решения пользователя, режим их не отменяет: остаются.
                for rid, kind in list(self.pending_kind.items()):
                    if kind == "permission":
                        self.answer(rid, {"retry": mode})
        save_tabs()
        await self.emit(self.status(), store=False)

    async def configure(self, model: Any, effort: Any) -> None:
        """Модель и усилия вкладки. Модель сразу уходит в живой процесс, усилия — со следующим сообщением."""
        model, effort = clean_model(model), clean_effort(effort)
        if model != self.model:
            self.model = model
            if self.client and self.alive():
                await self.client.set_model(model)
        self.effort = effort
        save_tabs()
        await self.emit(self.status(), store=False)

    async def _read(self) -> None:
        try:
            async for msg in self.client.receive_messages():
                if isinstance(msg, RateLimitEvent):
                    update_limits(msg.rate_limit_info.raw)
                    continue
                if isinstance(msg, StreamEvent):
                    for ev in self._stream(msg):
                        await self.emit(ev, store=False)
                    continue
                if isinstance(msg, AssistantMessage) and msg.parent_tool_use_id is None:
                    self.live = ""  # дописанный текст пришёл целиком, дальше он в истории
                for ev in self._convert(msg):
                    if ev["type"] == "text" and isinstance(msg, AssistantMessage) and msg.parent_tool_use_id is None:
                        self.last_text = ev["text"]
                    await self.emit(ev)
                if isinstance(msg, ResultMessage):
                    if msg.is_error:
                        push_soon(self, "result", "Ответ прерван или завершился ошибкой")
                    else:
                        push_soon(self, "result", "Готово: " + (self.last_text or "ответ без текста"))
                    self.busy = False
                    self.live, self.activity = "", {}
                    self.last_active = time.time()
                    self.session_id = msg.session_id
                    self.refresh_title()
                    save_tabs()
                    self._dispatch()
                    await self.emit(self.status(), store=False)
                elif isinstance(msg, SystemMessage) and msg.subtype == "init":
                    self.session_id = msg.data.get("session_id", self.session_id)
                    self.refresh_title()
                    save_tabs()
                    await self.emit(self.status(), store=False)
                elif isinstance(msg, SystemMessage) and msg.data.get("permissionMode") in PERMISSION_MODES:
                    # режим сменил сам CLI (одобрен план и т.п.) — держим переключатель в шапке в курсе
                    if msg.data["permissionMode"] != self.mode:
                        self.mode = msg.data["permissionMode"]
                        save_tabs()
                        await self.emit(self.status(), store=False)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.busy = False
            self.client = None
            self.crashed = True
            await self.emit({"type": "error", "text": f"Сессия упала: {e}"})
            push_soon(self, "crash", f"Claude упал: {e}", urgent=True)
            await self.emit(self.status(), store=False)

    # --- преобразование сообщений SDK в события интерфейса ---

    def _stream(self, msg: StreamEvent) -> list[dict]:
        """Сырые события API -> кусочки текста (delta) и состояние (activity).

        Субагентов не стримим: их текст по-прежнему приходит целыми блоками.
        """
        if msg.parent_tool_use_id:
            return []
        e = msg.event
        t = e.get("type")
        if t == "message_start":
            self.tokens_base = self.tokens
            usage = (e.get("message") or {}).get("usage")
            if usage:
                self.ctx, self.ctx_at = ctx_of(usage), time.time()
            return [self._activity("working")]
        elif t == "message_delta":
            self.tokens = self.tokens_base + ((e.get("usage") or {}).get("output_tokens") or 0)
            return [self._activity(self.activity.get("phase", "working"), self.activity.get("tool"))]
        elif t == "content_block_start":
            b = e.get("content_block") or {}
            kind = b.get("type")
            if kind in ("thinking", "redacted_thinking"):
                return [self._activity("thinking")]
            if kind == "tool_use":
                return [self._activity("tool", b.get("name"))]
            if kind == "text":
                return [self._activity("writing")]
        elif t == "content_block_delta":
            d = e.get("delta") or {}
            if d.get("type") == "text_delta" and d.get("text"):
                self.live += d["text"]
                return [{"type": "delta", "text": d["text"]}]
        return []

    def _activity(self, phase: str, tool: str | None = None) -> dict:
        self.activity = {"type": "activity", "phase": phase, "tool": tool, "tokens": self.tokens}
        return self.activity

    @staticmethod
    def _blocks(content: Any, role: str) -> list[dict]:
        if isinstance(content, str):
            return [{"type": "user" if role == "user" else "text", "text": content}] if content.strip() else []
        out = []
        for b in content or []:
            if isinstance(b, dict):  # сырые блоки из истории сессии
                t = b.get("type")
                if t == "text" and role == "user" and b.get("text", "").startswith("[Request interrupted"):
                    out.append({"type": "note", "text": "⏹ прервано"})  # служебная запись CLI, не сообщение
                elif t == "text" and b.get("text", "").strip():
                    out.append({"type": "user" if role == "user" else "text", "text": b["text"]})
                elif t == "tool_use":
                    out.append({"type": "tool_use", "id": b.get("id"), "name": b.get("name"), "input": b.get("input")})
                elif t == "tool_result":
                    out.append({"type": "tool_result", "tool_use_id": b.get("tool_use_id"),
                                "content": _text_of(b.get("content")), "is_error": bool(b.get("is_error"))})
            elif isinstance(b, TextBlock) and b.text.strip():
                out.append({"type": "text", "text": b.text})
            elif isinstance(b, ThinkingBlock):
                continue
            elif isinstance(b, ToolUseBlock):
                out.append({"type": "tool_use", "id": b.id, "name": b.name, "input": b.input})
            elif isinstance(b, ToolResultBlock):
                out.append({"type": "tool_result", "tool_use_id": b.tool_use_id,
                            "content": _text_of(b.content), "is_error": bool(b.is_error)})
        return out

    def _convert(self, msg: Any) -> list[dict]:
        if isinstance(msg, AssistantMessage):
            return self._blocks(msg.content, "assistant")
        if isinstance(msg, UserMessage):
            # от SDK приходят только результаты инструментов; свой текст мы уже показали
            return [e for e in self._blocks(msg.content, "user") if e["type"] == "tool_result"]
        if isinstance(msg, ResultMessage):
            return [{"type": "result", "is_error": msg.is_error, "cost": msg.total_cost_usd,
                     "turns": msg.num_turns, "duration_ms": msg.duration_ms}]
        return []

    def _history(self, session_id: str) -> list[dict]:
        events = []
        for m in get_session_messages(session_id, directory=self.cwd):
            body = m.message or {}
            events += self._blocks(body.get("content"), m.type)
        return events


# --- вкладки и браузеры ---

tabs: dict[str, Agent] = {}  # порядок вставки = порядок вкладок
# У каждого сокета своя очередь и задача-отправитель: зависший браузер не задерживает остальных
sockets: dict[WebSocket, asyncio.Queue] = {}
background: set[asyncio.Task] = set()  # asyncio держит задачи только по слабым ссылкам


def spawn(coro: Any) -> asyncio.Task:
    task = asyncio.create_task(coro)
    background.add(task)
    task.add_done_callback(background.discard)
    return task


def post(ws: WebSocket, event: dict) -> None:
    q = sockets.get(ws)
    if q is None:
        return
    try:
        q.put_nowait(event)
    except asyncio.QueueFull:
        drop_socket(ws)


def drop_socket(ws: WebSocket) -> None:
    """Браузер не забирает данные. Он переподключится и докачает пропущенное."""
    if sockets.pop(ws, None) is None:
        return
    presence.pop(ws, None)

    async def close() -> None:
        try:
            await asyncio.wait_for(ws.close(4408), 5)
        except Exception:
            pass
    spawn(close())


async def socket_sender(ws: WebSocket, q: asyncio.Queue) -> None:
    try:
        while True:
            await asyncio.wait_for(ws.send_json(await q.get()), SEND_TIMEOUT)
    except Exception:
        drop_socket(ws)


def _slim_value(v: Any) -> tuple[Any, bool]:
    if isinstance(v, str):
        return (v[:SLIM_CHARS] + "…", True) if len(v) > SLIM_CHARS else (v, False)
    if isinstance(v, dict):
        out, cut = {}, False
        for k, x in v.items():
            out[k], c = _slim_value(x)
            cut |= c
        return out, cut
    if isinstance(v, list):
        out, cut = [], False
        for x in v:
            y, c = _slim_value(x)
            out.append(y)
            cut |= c
        return out, cut
    return v, False


def slim(event: dict) -> dict:
    """Событие для браузера: длинные строки в результате и входе инструмента обрезаны, cut — полный размер."""
    t = event.get("type")
    if t == "tool_result":
        c = event.get("content") or ""
        if len(c) > SLIM_CHARS:
            return {**event, "content": c[:SLIM_CHARS], "cut": len(c)}
    elif t == "tool_use":
        inp, cut = _slim_value(event.get("input"))
        if cut:
            return {**event, "input": inp, "cut": len(json.dumps(event.get("input"), ensure_ascii=False))}
    return event


async def broadcast(event: dict) -> None:
    event = slim(event)
    for ws in list(sockets):
        post(ws, event)


def _rss_mb(pid: int) -> int:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) // 1024
    except (OSError, ValueError):
        pass
    return 0


def memory() -> dict:
    """Память сервера (МБ) для индикатора на странице: на 3.8 ГБ её легко исчерпать."""
    info: dict[str, int] = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, v = line.split(":", 1)
            info[k] = int(v.split()[0]) // 1024
    except (OSError, ValueError):
        return {}
    pids = [getattr(getattr(getattr(a.client, "_transport", None), "_process", None), "pid", None)
            for a in tabs.values() if a.alive()]
    pids = [p for p in pids if p]
    return {"total": info.get("MemTotal", 0), "available": info.get("MemAvailable", 0),
            "swap_total": info.get("SwapTotal", 0), "swap_free": info.get("SwapFree", 0),
            "claude_procs": len(pids), "claude_mb": sum(_rss_mb(p) for p in pids)}


# --- push-уведомления (Web Push) ---
# Шлём, когда Claude просит разрешение, задаёт вопрос, закончил или упал — но только если
# никто сейчас не смотрит на страницу (иначе страница сама вибрирует). «Смотрит» = страница
# видна и её трогали за PUSH_WATCH_SEC; это сообщает сама страница сообщением presence.

presence: dict[WebSocket, dict] = {}
push_subs: list[dict] = []
vapid = None  # py_vapid.Vapid02
vapid_public = ""


def watching() -> bool:
    now = time.time()
    return any(p["visible"] and now - p["input"] < PUSH_WATCH_SEC for p in presence.values())


def load_push() -> None:
    global vapid, vapid_public, push_subs
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
    from py_vapid import Vapid02
    if not PUSH_KEY.exists():
        v = Vapid02()
        v.generate_keys()
        PUSH_KEY.parent.mkdir(parents=True, exist_ok=True)
        old = os.umask(0o077)
        try:
            v.save_key(str(PUSH_KEY))
        finally:
            os.umask(old)
    vapid = Vapid02.from_file(str(PUSH_KEY))
    raw = vapid.public_key.public_bytes(Encoding.X962, PublicFormat.UncompressedPoint)
    import base64
    vapid_public = base64.urlsafe_b64encode(raw).decode().rstrip("=")
    try:
        push_subs = [x for x in json.loads(PUSH_SUBS.read_text()) if x.get("endpoint")]
    except (OSError, ValueError):
        push_subs = []


def save_push() -> None:
    try:
        PUSH_SUBS.parent.mkdir(parents=True, exist_ok=True)
        tmp = PUSH_SUBS.with_suffix(".tmp")
        tmp.write_text(json.dumps(push_subs, ensure_ascii=False, indent=1))
        tmp.chmod(0o600)
        tmp.replace(PUSH_SUBS)
    except OSError:
        pass


def tab_name(a: "Agent") -> str:
    return a.title or (f"Диалог {a.session_id[:8]}" if a.session_id else Path(a.cwd).name or a.cwd)


def push_soon(a: "Agent", kind: str, body: str, urgent: bool = False) -> None:
    if not push_subs or watching():
        return
    body = " ".join(body.split())
    payload = json.dumps({"title": tab_name(a), "body": body[:180] + ("…" if len(body) > 180 else ""),
                          "tag": f"{a.id}-{kind}", "tab": a.id, "url": f"/?tab={a.id}"}, ensure_ascii=False)
    for sub in list(push_subs):
        asyncio.create_task(send_push(sub, payload, urgent))


async def send_push(sub: dict, payload: str, urgent: bool = False) -> int:
    """Отправка в push-сервис браузера (у Chrome — Google FCM). Содержимое зашифровано ключами браузера."""
    from pywebpush import WebPushException, webpush
    info = {"endpoint": sub["endpoint"], "keys": sub["keys"]}
    try:
        r = await asyncio.to_thread(
            webpush, info, payload, vapid_private_key=vapid,
            vapid_claims={"sub": sub.get("origin") or "mailto:webui@localhost"},  # новый dict: webpush его дополняет
            ttl=3600, timeout=10, headers={"Urgency": "high" if urgent else "normal"})
        return getattr(r, "status_code", 201)
    except WebPushException as e:
        code = e.response.status_code if e.response is not None else 0
        if code in (404, 410):  # подписка отозвана браузером — забываем её
            if sub in push_subs:
                push_subs.remove(sub)
                save_push()
        print(f"push: {code} {e}", flush=True)
        return code or 502
    except Exception as e:
        print(f"push: {e}", flush=True)
        return 502


def tabs_event() -> dict:
    return {"type": "tabs", "tabs": list(tabs)}


def save_tabs() -> None:
    try:
        STATE.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE.with_suffix(".tmp")
        tmp.write_text(json.dumps([a.saved() for a in tabs.values()], ensure_ascii=False, indent=1))
        tmp.replace(STATE)
    except OSError:
        pass


def add_tab(cwd: str = DEFAULT_CWD, **kw: Any) -> Agent:
    a = Agent(secrets.token_hex(4), cwd, **kw)
    tabs[a.id] = a
    return a


def restore_tabs() -> None:
    try:
        saved = json.loads(STATE.read_text())
    except (OSError, ValueError):
        saved = []
    for t in saved[:MAX_TABS]:
        try:
            cwd = _resolve_dir(t.get("cwd") or DEFAULT_CWD)
        except ValueError:
            cwd = DEFAULT_CWD
        a = Agent(t.get("id") or secrets.token_hex(4), cwd, t.get("session_id"), t.get("mode", DEFAULT_MODE),
                  t.get("pending_title"), t.get("queue"), t.get("cids"), t.get("model"), t.get("effort"))
        a.load_history()
        tabs[a.id] = a
    if not tabs:
        add_tab()
    save_tabs()


async def close_tab(tab: str) -> None:
    a = tabs.pop(tab, None)
    if not a:
        return
    async with a.lock:
        await a.stop()
    t = terms.pop(tab, None)
    if t:
        t.kill()
    if not tabs:
        add_tab()  # всегда есть хотя бы одна вкладка
    save_tabs()
    await broadcast(tabs_event())


async def reap_idle() -> None:
    while True:
        await asyncio.sleep(60)
        for a in list(tabs.values()):
            if a.client and not a.busy and not a.pending and time.time() - a.last_active > IDLE_SEC:
                try:
                    await a.unload()
                except Exception:
                    pass


@asynccontextmanager
async def lifespan(_app: FastAPI):
    restore_tabs()
    try:
        load_push()
    except Exception as e:  # без push интерфейс всё равно должен работать
        print(f"push выключен: {e}", flush=True)
    reaper = asyncio.create_task(reap_idle())
    yield
    reaper.cancel()
    for t in list(terms.values()):
        t.kill()


app = FastAPI(lifespan=lifespan)


# Авторизация: веб-интерфейс один раз отправляет токен POST-запросом на /api/login
# и получает cookie. Cookie без состояния на сервере: срок действия + HMAC от WEBUI_SECRET.
# Переживает перезапуск и смену токена; разлогинить все устройства — сменить WEBUI_SECRET.
def _sign(exp: str) -> str:
    return hmac.new(SECRET.encode(), f"session:{exp}".encode(), hashlib.sha256).hexdigest()


def valid_session(value: str | None) -> bool:
    exp, _, sig = (value or "").partition(".")
    return exp.isdigit() and int(exp) > time.time() and hmac.compare_digest(sig, _sign(exp))


def require_session(webui_session: str | None = Cookie(None)) -> None:
    if not valid_session(webui_session):
        raise HTTPException(401, "not logged in")


def _is_local(host: str) -> bool:
    return urlsplit(f"//{host}").hostname in ("localhost", "127.0.0.1", "::1")


@app.post("/api/login", status_code=204)
async def login(request: Request, response: Response) -> None:
    try:
        token = str((await request.json()).get("token", ""))
    except Exception:
        token = ""
    if not hmac.compare_digest(token.encode(), TOKEN.encode()):
        await asyncio.sleep(1)  # притормозить перебор
        raise HTTPException(401, "bad token")
    exp = str(int(time.time()) + COOKIE_MAX_AGE)
    # Secure не ставим только для http://localhost (SSH-туннель)
    response.set_cookie(COOKIE, f"{exp}.{_sign(exp)}", max_age=COOKIE_MAX_AGE, httponly=True,
                        samesite="strict", secure=not _is_local(request.headers.get("host", "")))


@app.post("/api/logout", status_code=204)
async def logout(response: Response) -> None:
    response.delete_cookie(COOKIE, httponly=True, samesite="strict")


@app.get("/api/me", status_code=204, dependencies=[Depends(require_session)])
async def me() -> None:
    pass


def etag_match(request: Request, etag: str) -> bool:
    """If-None-Match совпал. nginx, сжимая ответ, делает ETag слабым (W/"…"), браузер возвращает его так же."""
    got = request.headers.get("if-none-match") or ""
    return any(t.strip().removeprefix("W/") == etag for t in got.split(","))


def wants_gzip(request: Request) -> bool:
    return "gzip" in (request.headers.get("accept-encoding") or "").lower()


# Сжимаем сами: через Tailscale Serve ответы идут без сжатия, а nginx-прокси не сжимает text/javascript.
# Ответ с Content-Encoding nginx второй раз не сжимает и ETag не трогает.
def gz_response(request: Request, body: bytes, gz: bytes, media: str, headers: dict) -> Response:
    headers = {**headers, "Vary": "Accept-Encoding"}
    if wants_gzip(request):
        return Response(gz, media_type=media, headers={**headers, "Content-Encoding": "gzip"})
    return Response(body, media_type=media, headers=headers)


_page: tuple[tuple[int, int], str, str] = ((0, 0), "", "")
_page_gz: tuple[str, bytes] = ("", b"")


def page() -> tuple[str, str]:
    """index.html и его версия. Версия вшита в страницу и приходит с сервера: не совпали — страница устарела."""
    global _page
    st = (STATIC / "index.html").stat()
    key = (st.st_mtime_ns, st.st_size)
    if _page[0] != key:
        html = (STATIC / "index.html").read_text()
        v = hashlib.sha256(html.encode()).hexdigest()[:16]
        _page = (key, html.replace("__WEBUI_VERSION__", v), v)
    return _page[1], _page[2]


@app.get("/")
async def index(request: Request) -> Response:
    global _page_gz
    html, v = page()
    headers = {"ETag": f'"{v}"', "Cache-Control": "no-cache", "Vary": "Accept-Encoding"}
    if etag_match(request, headers["ETag"]):
        return Response(status_code=304, headers=headers)
    if _page_gz[0] != v:
        _page_gz = (v, gzip.compress(html.encode(), 9))
    return gz_response(request, html.encode(), _page_gz[1], "text/html; charset=utf-8", headers)


# xterm.js для терминала — открытая библиотека, секретов нет. Адрес на странице с ?v=версия,
# поэтому файл можно не перепроверять: новая версия придёт по новому адресу.
_vendor: dict[str, tuple[tuple[int, int], bytes, bytes, str]] = {}


@app.get("/vendor/{name}")
async def vendor_file(request: Request, name: str) -> Response:
    if name not in VENDOR_FILES:
        raise HTTPException(404)
    f = STATIC / "vendor" / name
    st = f.stat()
    key = (st.st_mtime_ns, st.st_size)
    if name not in _vendor or _vendor[name][0] != key:
        body = f.read_bytes()
        _vendor[name] = (key, body, gzip.compress(body, 9), f'"{hashlib.sha256(body).hexdigest()[:16]}"')
    _, body, gz, etag = _vendor[name]
    headers = {"ETag": etag, "Cache-Control": "public, max-age=31536000, immutable", "Vary": "Accept-Encoding"}
    if etag_match(request, etag):
        return Response(status_code=304, headers=headers)
    return gz_response(request, body, gz, VENDOR_FILES[name], headers)


# service worker, манифест и иконки — без входа: браузер грузит их сам, секретов в них нет
@app.get("/{name}")
async def public_file(name: str) -> FileResponse:
    if name not in PUBLIC_FILES:
        raise HTTPException(404)
    return FileResponse(STATIC / name, media_type=PUBLIC_FILES[name], headers={"Cache-Control": "no-cache"})


@app.get("/api/push/key", dependencies=[Depends(require_session)])
async def push_key() -> dict:
    if not vapid:
        raise HTTPException(503, "push выключен на сервере (см. журнал)")
    return {"key": vapid_public, "devices": len(push_subs)}


@app.post("/api/push/subscribe", dependencies=[Depends(require_session)])
async def push_subscribe(request: Request) -> dict:
    body = await request.json()
    sub = body.get("subscription") or {}
    keys = sub.get("keys") or {}
    if not str(sub.get("endpoint", "")).startswith("https://") or not keys.get("p256dh") or not keys.get("auth"):
        raise HTTPException(400, "плохая подписка")
    push_subs[:] = [x for x in push_subs if x["endpoint"] != sub["endpoint"]]
    push_subs.append({"endpoint": sub["endpoint"], "keys": {"p256dh": keys["p256dh"], "auth": keys["auth"]},
                      "label": str(body.get("label", ""))[:100], "origin": f"https://{urlsplit('//' + request.headers.get('host', '')).hostname}",  # VAPID sub: без порта
                      "created": int(time.time())})
    save_push()
    return {"devices": len(push_subs)}


@app.post("/api/push/unsubscribe", dependencies=[Depends(require_session)])
async def push_unsubscribe(request: Request) -> dict:
    endpoint = (await request.json()).get("endpoint")
    push_subs[:] = [x for x in push_subs if x["endpoint"] != endpoint]
    save_push()
    return {"devices": len(push_subs)}


@app.post("/api/push/test", dependencies=[Depends(require_session)])
async def push_test(request: Request) -> dict:
    endpoint = (await request.json()).get("endpoint")
    sub = next((x for x in push_subs if x["endpoint"] == endpoint), None)
    if not sub:
        raise HTTPException(404, "Это устройство не подписано")
    payload = json.dumps({"title": "Claude на сервере", "body": "Проверка: push-уведомления работают",
                          "tag": "test", "url": "/"}, ensure_ascii=False)
    code = await send_push(sub, payload, urgent=True)
    if code >= 300:
        raise HTTPException(502, f"push-сервис ответил {code}")
    return {"status": code}


@app.get("/api/sessions", dependencies=[Depends(require_session)])
async def sessions(cwd: str = Query("")) -> list[dict]:
    items = list_sessions(directory=cwd or DEFAULT_CWD, limit=30)
    return [{"id": s.session_id, "title": s.custom_title or s.summary or s.first_prompt or s.session_id,
             "modified": s.last_modified, "branch": s.git_branch, "ctx": session_ctx(s.session_id)[0]}
            for s in items]


@app.get("/api/models", dependencies=[Depends(require_session)])
async def models() -> dict:
    return {"models": MODELS, "efforts": EFFORTS}


@app.get("/api/dirs", dependencies=[Depends(require_session)])
async def dirs(path: str = Query("")) -> dict:
    try:
        p = Path(_resolve_dir(path or DEFAULT_CWD))
    except ValueError as e:
        raise HTTPException(404, str(e))
    try:
        subs = sorted(c.name for c in p.iterdir() if c.is_dir() and not c.name.startswith("."))
    except PermissionError:
        subs = []
    return {"path": str(p), "parent": str(p.parent) if p != p.parent else None, "dirs": subs}


async def ws_login(ws: WebSocket) -> bool:
    # на WebSocket не действует CORS: чужая страница может открыть сокет к нам,
    # поэтому кроме cookie проверяем, что Origin совпадает с нашим хостом
    # accept до проверки: иначе браузер видит HTTP 403 и код 1006, а не наш 4401
    await ws.accept()
    origin = ws.headers.get("origin")
    if origin and urlsplit(origin).netloc != ws.headers.get("host"):
        await ws.close(code=4403)
        return False
    if not valid_session(ws.cookies.get(COOKIE)):
        await ws.close(code=4401)
        return False
    return True


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    if not await ws_login(ws):
        return
    try:
        OK_MARK.parent.mkdir(parents=True, exist_ok=True)
        OK_MARK.touch()
    except OSError:
        pass
    # Снимок и подключение сокета к рассылке — без await между ними: события, пришедшие после снимка,
    # придут следом как живые, не раньше истории и без повторов.
    # История включает и ещё не отвеченные запросы разрешений.
    q: asyncio.Queue = asyncio.Queue(SEND_QUEUE)
    sockets[ws] = q
    presence[ws] = {"visible": True, "input": time.time()}  # только что открыли — значит, смотрят
    for frame in snapshot_frames(parse_seen(ws.query_params.get("seen", ""))):
        q.put_nowait(frame)
    sender = spawn(socket_sender(ws, q))
    # Команды выполняются отдельно: подъём процесса claude занимает секунды, а пинг и
    # подтверждения за это время не должны задерживаться, иначе страница сочтёт сервер мёртвым.
    commands: asyncio.Queue = asyncio.Queue()
    spawn(command_worker(ws, commands))
    try:
        while True:
            msg = await ws.receive_json()
            t = msg.get("type")
            if t == "presence":
                p = presence.setdefault(ws, {"visible": True, "input": 0.0})
                p["visible"] = bool(msg.get("visible"))
                if msg.get("active"):
                    p["input"] = time.time()
            elif t == "ping":
                # вместе с ответом — свежее состояние всех вкладок: видно, жив ли каждый claude
                post(ws, {"type": "pong", "t": msg.get("t"), "mem": memory(), "v": page()[1], "limits": LIMITS,
                          "statuses": [a.status() for a in tabs.values()]})
            elif t == "diag":
                # журнал связи со страницы: так видно, что происходит на телефоне
                for item in (msg.get("items") or [])[:50]:
                    print("link: " + json.dumps(item, ensure_ascii=False)[:300], flush=True)
            else:
                commands.put_nowait(msg)
    except WebSocketDisconnect:
        pass
    finally:
        commands.put_nowait(None)  # уже полученное выполнится и без браузера
        sender.cancel()
        sockets.pop(ws, None)
        presence.pop(ws, None)


def parse_seen(raw: str) -> dict[str, tuple[str, int]]:
    """Что уже есть у страницы: «вкладка:поколение:событий» через запятую."""
    seen = {}
    for part in raw.split(",")[:MAX_TABS * 2]:
        bits = part.split(":")
        if len(bits) == 3 and bits[2].isdigit():
            seen[bits[0]] = (bits[1], int(bits[2]))
    return seen


def snapshot_frames(seen: dict[str, tuple[str, int]]) -> list[dict]:
    """Вкладки, новые для страницы, — целиком; остальные — только пропущенное."""
    events: list[dict] = [tabs_event(), {"type": "modes", "modes": PERMISSION_MODES}]
    for a in tabs.values():
        gen, have = seen.get(a.id, ("", -1))
        if gen == a.gen and 0 <= have <= len(a.events):
            events.append({"type": "resume", "tab": a.id})
        else:
            have = 0
            events.append({"type": "reset", "tab": a.id, "gen": a.gen})
        events += [{**slim(ev), "tab": a.id, "seq": i} for i, ev in enumerate(a.events[have:], have + 1)]
        events.append({"type": "queue", "items": a.queue, "tab": a.id})
        events.append({"type": "btw", "items": a.btw, "tab": a.id})
        events.append(a.status())
        # недописанный ответ: страница покажет его и продолжит дописывать по delta
        if a.busy:
            if a.live:
                events.append({"type": "live", "text": a.live, "tab": a.id})
            if a.activity:
                events.append({**a.activity, "tab": a.id})
    frames, part, size = [], [], 0
    for ev in events:
        n = len(json.dumps(ev))
        if part and size + n > SNAPSHOT_CHUNK:
            frames.append({"type": "batch", "events": part})
            part, size = [], 0
        part.append(ev)
        size += n
    frames.append({"type": "batch", "events": part})
    frames.append({"type": "synced", "v": page()[1]})
    return frames


async def command_worker(ws: WebSocket, commands: asyncio.Queue) -> None:
    while (msg := await commands.get()) is not None:
        t = msg.get("type")
        tab = msg.get("tab")
        cid = msg.get("cid")
        try:
            if t == "tab_new":
                await open_tab(ws, msg.get("cwd") or None, msg.get("resume") or None, msg)
                continue
            if t == "tab_close":
                await close_tab(str(tab))
                continue
            # старая страница не знает про вкладки — её команды идут в первую
            agent = tabs.get(tab) if tab else next(iter(tabs.values()))
            if not agent:
                raise ValueError("Вкладка уже закрыта")
            if t == "rename":
                await agent.rename(str(msg.get("title", "")))
            elif t == "prompt" and msg.get("text", "").strip():
                if cid:
                    await agent.prompt_once(str(cid), msg["text"])
                else:
                    await agent.prompt(msg["text"])
            elif t == "btw" and str(msg.get("text", "")).strip():
                # отдельной задачей: ответ идёт секунды, а команды этого сокета ждать не должны
                spawn(agent.ask_side(str(msg["text"]).strip()))
            elif t == "btw_clear":
                await agent.btw_clear()
            elif t == "answer":
                agent.answer(str(msg.get("id")), msg)
            elif t == "interrupt":
                await agent.interrupt()
            elif t == "queue_remove":
                await agent.queue_remove(str(msg.get("id")))
            elif t == "queue_now":
                await agent.queue_now(str(msg.get("id")))
            elif t == "new":
                resume = msg.get("resume") or None
                if not await focus_open(ws, resume):
                    if "model" in msg:  # старая страница не присылает — у вкладки остаются прежние
                        agent.model, agent.effort = clean_model(msg["model"]), clean_effort(msg.get("effort"))
                    await agent.start(cwd=msg.get("cwd") or None, resume=resume)
            elif t == "mode":
                await agent.set_mode(msg.get("mode", ""))
            elif t == "options":
                await agent.configure(msg.get("model"), msg.get("effort"))
        except Exception as e:
            if cid:
                await broadcast({"type": "nack", "cid": str(cid), "text": str(e)})
            post(ws, {"type": "error", "text": str(e), **({"tab": tab} if tab in tabs else {})})


async def focus_open(ws: WebSocket, resume: str | None) -> bool:
    """Сессия уже открыта в какой-то вкладке — переключаем туда, а не запускаем второй процесс."""
    for a in tabs.values():
        if resume and a.session_id == resume:
            post(ws, {"type": "focus", "tab": a.id})
            return True
    return False


async def open_tab(ws: WebSocket, cwd: str | None, resume: str | None, msg: dict) -> None:
    if await focus_open(ws, resume):
        return
    if len(tabs) >= MAX_TABS:
        raise ValueError(f"Открыто {len(tabs)} вкладки — это максимум (WEBUI_MAX_TABS). Закройте ненужную.")
    a = add_tab(_resolve_dir(cwd or DEFAULT_CWD), model=msg.get("model"), effort=msg.get("effort"))
    save_tabs()
    await broadcast(tabs_event())
    post(ws, {"type": "focus", "tab": a.id})
    await a.start(resume=resume)


# --- загрузка файлов ---

@app.post("/api/upload", dependencies=[Depends(require_session)])
async def upload(request: Request, name: str = Query("file")) -> dict:
    """Тело запроса — сам файл (без multipart). Сохраняется в INCOMING с меткой времени в имени."""
    INCOMING.mkdir(parents=True, exist_ok=True)
    base = re.sub(r"[^\w.\-]+", "_", Path(name).name).strip("._")[:120] or "file"
    stamp = time.strftime("%Y%m%d-%H%M%S")
    path, n = INCOMING / f"{stamp}-{base}", 1
    while path.exists():
        path, n = INCOMING / f"{stamp}-{n}-{base}", n + 1
    tmp = path.with_name(f".{path.name}.part")
    size = 0
    try:
        with open(tmp, "wb") as f:
            async for chunk in request.stream():
                size += len(chunk)
                if size > UPLOAD_MAX:
                    raise HTTPException(413, f"Файл больше {UPLOAD_MAX // 1024 // 1024} МБ")
                f.write(chunk)
        tmp.rename(path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return {"path": str(path), "size": size}


# --- полное событие истории: страница получила его обрезанным (slim) ---

@app.get("/api/event", dependencies=[Depends(require_session)])
async def full_event(tab: str, gen: str, seq: int) -> dict:
    a = tabs.get(tab)
    if not a or a.gen != gen or not 1 <= seq <= len(a.events):
        raise HTTPException(404, "История вкладки изменилась, обновите страницу")
    ev = a.events[seq - 1]
    if ev.get("type") not in ("tool_use", "tool_result"):
        raise HTTPException(404)
    return ev


# --- картинки от Claude: ![подпись](/абсолютный/путь.png) в ответе ---

@app.get("/api/image", dependencies=[Depends(require_session)])
async def image(request: Request, path: str = Query(...)) -> Response:
    """Отдаёт картинку с диска сервера. Только типы из IMAGE_TYPES, тип определяется по настоящему файлу, а не по ссылке."""
    p = Path(path)
    if not p.is_absolute():
        raise HTTPException(400, "Нужен абсолютный путь")
    p = p.resolve()
    media = IMAGE_TYPES.get(p.suffix.lower())
    if not media:
        raise HTTPException(415, "Это не картинка")
    if not p.is_file():
        raise HTTPException(404, "Файла нет")
    st = p.stat()
    etag = f'"{st.st_mtime_ns:x}-{st.st_size:x}"'
    # no-cache: файл могли перерисовать под тем же именем; 304 не даёт качать его заново
    # sandbox: SVG, открытый по прямой ссылке, не выполнит скрипты в нашем origin
    headers = {"ETag": etag, "Cache-Control": "private, no-cache", "X-Content-Type-Options": "nosniff",
               "Content-Security-Policy": "sandbox; default-src 'none'; img-src 'self' data:; style-src 'unsafe-inline'"}
    if etag_match(request, etag):
        return Response(status_code=304, headers=headers)
    return FileResponse(p, media_type=media, headers=headers)


# --- обзор изменений git (только чтение) ---

async def _git(cwd: str, *args: str, ok: tuple = (0,)) -> str:
    proc = await asyncio.create_subprocess_exec(
        "git", *args, cwd=cwd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        # не брать блокировку индекса: Claude в это время может сам работать с git
        env={**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_PAGER": "cat", "LC_ALL": "C.UTF-8"})
    try:
        out, err = await asyncio.wait_for(proc.communicate(), 15)
    except asyncio.TimeoutError:
        proc.kill()
        raise HTTPException(504, "git не ответил за 15 с")
    if proc.returncode not in ok:
        raise HTTPException(400, err.decode(errors="replace").strip() or f"git: код {proc.returncode}")
    return out.decode(errors="replace")


async def _repo(cwd: str) -> tuple[str | None, bool]:
    """Корень репозитория (или None) и есть ли в нём хоть один коммит."""
    try:
        d = _resolve_dir(cwd or DEFAULT_CWD)
    except ValueError as e:
        raise HTTPException(404, str(e))
    try:
        root = (await _git(d, "rev-parse", "--show-toplevel")).strip()
    except HTTPException:
        return None, False
    head = (await _git(root, "rev-parse", "--verify", "-q", "HEAD", ok=(0, 1))).strip()
    return root, bool(head)


def _inside(root: str, rel: str) -> str:
    p = (Path(root) / rel).resolve()
    if p != Path(root) and Path(root) not in p.parents:
        raise HTTPException(400, "Путь вне репозитория")
    return rel


def _cut(text: str) -> dict:
    return {"text": text[:GIT_MAX], "truncated": len(text) > GIT_MAX}


@app.get("/api/git/status", dependencies=[Depends(require_session)])
async def git_status(cwd: str = Query("")) -> dict:
    root, head = await _repo(cwd)
    if not root:
        return {"repo": None}
    raw = (await _git(root, "status", "--porcelain=v1", "-b", "-z")).split("\0")
    branch, ahead, behind, files = "", 0, 0, []
    i = 0
    while i < len(raw):
        e = raw[i]
        i += 1
        if not e:
            continue
        if e.startswith("## "):
            b = e[3:]
            m = re.search(r"\[(?:ahead (\d+))?(?:, )?(?:behind (\d+))?\]", b)
            if m:
                ahead, behind = int(m[1] or 0), int(m[2] or 0)
            b = re.sub(r" \[.*\]$", "", b)
            branch = b.split("...")[0].replace("No commits yet on ", "").replace("HEAD (no branch)", "(detached)")
            continue
        x, y, path = e[0], e[1], e[3:]
        orig = None
        if x in "RC":
            orig = raw[i]
            i += 1
        files.append({"path": path, "orig": orig, "x": x, "y": y, "add": None, "del": None})
    stats = await _git(root, "diff", "HEAD" if head else "--cached", "--numstat", "--no-renames") if files else ""
    num = {}
    for line in stats.splitlines():
        a, d, path = (line.split("\t", 2) + ["", ""])[:3]
        num[path] = (None if a == "-" else int(a or 0), None if d == "-" else int(d or 0))
    for f in files:
        if f["path"] in num:
            f["add"], f["del"] = num[f["path"]]
    log = ""
    if head:
        log = await _git(root, "log", "-30", "--format=%h%x1f%s%x1f%an%x1f%ct")
    commits = [dict(zip(("rev", "subject", "author", "when"), l.split("\x1f"))) for l in log.splitlines() if l]
    return {"repo": root, "branch": branch, "ahead": ahead, "behind": behind, "files": files, "commits": commits}


@app.get("/api/git/diff", dependencies=[Depends(require_session)])
async def git_diff(cwd: str = Query(""), path: str = Query(...), orig: str = Query(""),
                   untracked: bool = Query(False)) -> dict:
    root, head = await _repo(cwd)
    if not root:
        raise HTTPException(404, "Не git-репозиторий")
    _inside(root, path)
    if untracked:
        if path.endswith("/"):  # новая папка целиком: список файлов
            out = await _git(root, "ls-files", "--others", "--exclude-standard", "--", path)
            return {**_cut(out), "list": True}
        out = await _git(root, "diff", "--no-index", "--", "/dev/null", path, ok=(0, 1))
        return _cut(out)
    paths = [_inside(root, orig), path] if orig else [path]
    out = await _git(root, "diff", "-M", "HEAD" if head else "--cached", "--", *paths)
    return _cut(out)


@app.get("/api/git/show", dependencies=[Depends(require_session)])
async def git_show(cwd: str = Query(""), rev: str = Query(...)) -> dict:
    if not re.fullmatch(r"[0-9a-f]{4,40}", rev):
        raise HTTPException(400, "Плохой коммит")
    root, _ = await _repo(cwd)
    if not root:
        raise HTTPException(404, "Не git-репозиторий")
    out = await _git(root, "show", "--stat", "--patch", "--format=%H%n%an · %ad%n%n%B", "--date=format:%Y-%m-%d %H:%M", rev)
    return _cut(out)


# --- терминал ---
# У каждой вкладки может быть свой шелл пользователя в PTY, в её папке. Команды выполняются как есть,
# без карточек разрешений. Шелл не зависит от браузера: закрыли страницу — команда продолжает работать,
# а при подключении страница получает пропущенный вывод (последние TERM_KEEP байт).
# Живёт, пока из шелла не выйдут или вкладку не закроют; перезапуск сервиса его убивает.

class Term:
    def __init__(self, tab: str, cwd: str) -> None:
        self.tab, self.cwd = tab, cwd
        self.buf = bytearray()
        self.total = 0  # сколько байт вывода было всего: страница присылает, сколько уже видела
        self.clients: set[asyncio.Queue] = set()
        self.size = (24, 80)
        master, slave = os.openpty()
        shell = pwd.getpwuid(os.getuid()).pw_shell or "/bin/bash"
        env = {k: v for k, v in os.environ.items() if not k.startswith("WEBUI_")}  # токен и ключ — не в шелл
        env.update(TERM="xterm-256color", COLORTERM="truecolor", SHELL=shell)
        env.setdefault("LANG", "C.UTF-8")
        self.proc = subprocess.Popen(
            [shell, "-l"], stdin=slave, stdout=slave, stderr=slave, cwd=cwd, env=env, close_fds=True,
            start_new_session=True, preexec_fn=self._child)
        os.close(slave)
        os.set_blocking(master, False)
        self.fd = master
        asyncio.get_running_loop().add_reader(master, self._read)

    @staticmethod
    def _child() -> None:
        fcntl.ioctl(0, termios.TIOCSCTTY, 0)  # PTY — управляющий терминал шелла
        signal.signal(signal.SIGHUP, signal.SIG_DFL)  # сервис мог быть запущен с игнорированием HUP (nohup)

    def _read(self) -> None:
        try:
            data = os.read(self.fd, 65536)
        except BlockingIOError:
            return
        except OSError:  # EIO: шелл вышел, PTY закрылся
            data = b""
        if not data:
            self._done()
            return
        self.total += len(data)
        self.buf += data
        if len(self.buf) > TERM_KEEP:
            del self.buf[:len(self.buf) - TERM_KEEP]
        for q in self.clients:
            q.put_nowait(data)

    def attach(self, seen: int) -> asyncio.Queue:
        """Очередь для страницы: сначала пропущенный вывод, затем живой."""
        q: asyncio.Queue = asyncio.Queue()
        start = self.total - len(self.buf)
        reset = not 0 <= seen <= self.total or seen < start  # у страницы чужой или слишком старый вывод
        # at — с какого байта общего вывода начинается то, что придёт следом
        q.put_nowait({"t": "hello", "reset": reset, "at": start if reset else seen, "cwd": self.cwd})
        q.put_nowait(bytes(self.buf if reset else self.buf[seen - start:]))
        self.clients.add(q)
        return q

    def resize(self, rows: int, cols: int) -> None:
        rows, cols = max(2, min(rows, 500)), max(10, min(cols, 1000))
        if (rows, cols) != self.size and self.fd >= 0:
            self.size = (rows, cols)
            fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))

    def write(self, text: str) -> None:
        if self.fd >= 0:
            try:
                os.write(self.fd, text.encode())
            except OSError:
                pass

    def _done(self) -> None:
        if self.fd < 0:
            return
        asyncio.get_running_loop().remove_reader(self.fd)
        os.close(self.fd)
        self.fd = -1
        code = self.proc.poll()
        for q in self.clients:
            q.put_nowait({"t": "exit", "code": code})
        if terms.get(self.tab) is self:
            del terms[self.tab]
        asyncio.get_running_loop().run_in_executor(None, self.proc.wait)  # не оставлять зомби

    def kill(self) -> None:
        try:
            os.killpg(self.proc.pid, signal.SIGHUP)
        except OSError:
            pass
        self._done()


terms: dict[str, Term] = {}


@app.websocket("/ws/term")
async def term_ws(ws: WebSocket, tab: str = Query(...), seen: int = Query(-1),
                  rows: int = Query(24), cols: int = Query(80)) -> None:
    """Страница -> сервер: текст {"in": "..."} или {"rows": .., "cols": ..}. Сервер -> страница:
    вывод шелла бинарными кадрами и служебные {"t": "hello" | "exit" | "error"} текстом."""
    if not await ws_login(ws):
        return
    t = terms.get(tab)
    if not t:
        a = tabs.get(tab)
        if not a:
            await ws.send_json({"t": "error", "text": "Вкладка уже закрыта"})
            await ws.close()
            return
        try:
            t = terms[tab] = Term(tab, a.cwd)
        except OSError as e:
            await ws.send_json({"t": "error", "text": f"Не удалось запустить шелл: {e}"})
            await ws.close()
            return
    t.resize(rows, cols)
    q = t.attach(seen)

    async def pump() -> None:
        while True:
            item = await q.get()
            if isinstance(item, dict):
                await ws.send_json(item)
                if item["t"] == "exit":
                    await ws.close()
                    return
            elif item:
                # страница не успевает (плохая связь, а шелл льёт мегабайты) — отключаем;
                # переподключившись, она получит последний вывод из буфера
                if q.qsize() > 2000:
                    await ws.close(code=4408)
                    return
                await ws.send_bytes(item)

    sender = asyncio.create_task(pump())
    try:
        while not sender.done():
            recv = asyncio.create_task(ws.receive_json())
            await asyncio.wait({recv, sender}, return_when=asyncio.FIRST_COMPLETED)
            if not recv.done():
                recv.cancel()
                break
            msg = recv.result()
            if "in" in msg:
                t.write(str(msg["in"]))
            if "rows" in msg and "cols" in msg:
                t.resize(int(msg["rows"]), int(msg["cols"]))
    except (WebSocketDisconnect, RuntimeError, ValueError):
        pass
    finally:
        t.clients.discard(q)
        sender.cancel()
