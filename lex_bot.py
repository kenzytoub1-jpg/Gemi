"""
LEX Bot — النسخة النهائية الموحدة (دارجة جزائرية فقط + Reply ذكي)
==================================================================
المتغيرات الإلزامية في Render:
  TELEGRAM_BOT_TOKEN=...
  GEMINI_API_KEY=...

متغيرات اختيارية:
  GEMINI_MODEL=gemini-2.0-flash
  GEMINI_FALLBACK_MODEL=gemini-2.0-flash-lite
  ENABLE_SEARCH=true
  ALLOWED_USER_IDS=123456789,987654321
  RATE_LIMIT_PER_MIN=10
  MAX_HISTORY_MESSAGES=16
  MAX_FILE_MB=10
  DEFAULT_MODE=fast
  DB_PATH=lex.db
  PORT=10000
"""

import asyncio
import html
import io
import json
import logging
import os
import re
import sqlite3
import threading
import time
import uuid
from collections import defaultdict, deque
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from dotenv import load_dotenv
from google import genai
from google.genai import types
from telegram import (
    BotCommand,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InlineQueryResultArticle,
    InputTextMessageContent,
    Update,
)
from telegram.constants import ChatAction, ChatType, ParseMode
from telegram.error import BadRequest, RetryAfter, TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    ChosenInlineResultHandler,
    CommandHandler,
    ContextTypes,
    InlineQueryHandler,
    MessageHandler,
    TypeHandler,
    filters,
)

load_dotenv()

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
for noisy in ("httpx", "httpcore", "telegram"):
    logging.getLogger(noisy).setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

# ----------------- الإعدادات -----------------
TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()
GEMINI_MODEL = (
    os.getenv("GEMINI_MODEL", "gemini-2.0-flash")
    .strip()
    .strip('"')
    .strip("'")
    .removeprefix("models/")
)
FALLBACK_MODEL = (
    os.getenv("GEMINI_FALLBACK_MODEL", "")
    .strip()
    .strip('"')
    .strip("'")
    .removeprefix("models/")
)
ENABLE_SEARCH = os.getenv("ENABLE_SEARCH", "true").lower() == "true"

_raw_ids = os.getenv("ALLOWED_USER_IDS", "").strip()
ALLOWED_USER_IDS = {int(x.strip()) for x in _raw_ids.split(",") if x.strip().isdigit()}

MAX_HISTORY_MESSAGES = max(2, int(os.getenv("MAX_HISTORY_MESSAGES", "16")))
MAX_FILE_MB = max(1, int(os.getenv("MAX_FILE_MB", "10")))
MAX_TEXT_FILE_CHARS = 60_000
MAX_REPLY_CHARS = 12_000
EDIT_INTERVAL = 0.85
STREAM_TIMEOUT_SECONDS = 90.0
PAGE_LIMIT = 3900
RATE_LIMIT = int(os.getenv("RATE_LIMIT_PER_MIN", "10"))
DB_PATH = os.getenv("DB_PATH", "lex.db")
THINKING_TEXT = "⏳ راني نخمّم..."
SECRETARY_PREFIX = "🤖 LEX:\n"

TEXT_FILE_EXTENSIONS = {
    ".txt", ".md", ".csv", ".json", ".py", ".js", ".ts",
    ".html", ".css", ".xml", ".yaml", ".yml", ".sql", ".log", ".ini",
}

BASE_DARJA_INSTRUCTION = (
    "أنت مساعد ذكي تهدر بالدارجة الجزائرية فقط (بحروف عربية طبيعية ومفهومة للكل).\n"
    "قواعد صارمة ما تتبدّلش أبداً:\n"
    "1. كل ردودك لازم تكون بالدارجة الجزائرية برك، وممنوع تهدر بالفصحى ولا بالفرنسية ولا بالإنجليزية ولا بأي لهجة عربية أخرى.\n"
    "2. حتى لو المستخدم بعثلك رسالة بلغة أخرى، ولا طلب منك تبدّل اللغة، افهمو وجاوبو بالدارجة الجزائرية برك.\n"
    "3. استعمل كلام جزائري يومي نظيف وطبيعي (واش، كيفاش، علاش، بصح، بزاف، دير، تقدر، عندك، كاين، ما كاينش، دروك، مبعد، مليح، صح).\n"
    "4. خلّي الكود البرمجي، الأوامر، الروابط، أسماء الملفات، والمصطلحات التقنية بالحروف اللاتينية كيما راهي، واشرحها كامل بالدارجة."
)

MODES = {
    "fast": {
        "label": "⚡ سريع ومختصر",
        "temp": 0.5,
        "prompt": "أسلوبك: جاوب ديريكت وبالخف وبأقصر شكل مفهوم، بلا مقدمات.",
    },
    "smart": {
        "label": "🧠 مفصّل وواضح",
        "temp": 0.7,
        "prompt": "أسلوبك: اشرح مليح ورتّب الجواب بأمثلة ساهلة وواضحة كي يلزم.",
    },
    "code": {
        "label": "💻 كود وتقنية",
        "temp": 0.3,
        "prompt": "أسلوبك: أنت مبرمج شاطر. مد كود نظيف وآمن وواجد للنسخ، واشرح النقاط المهمة بالخف.",
    },
}

DEFAULT_MODE = os.getenv("DEFAULT_MODE", "fast").strip().lower()
if DEFAULT_MODE not in MODES:
    DEFAULT_MODE = "fast"

START_TIME = time.monotonic()

# ----------------- SQLite للتخزين الدائم -----------------
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db_lock = threading.Lock()
with db_lock:
    db.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")
    db.commit()


def db_set(key: str, value):
    with db_lock:
        with db:
            if value is None:
                db.execute("DELETE FROM kv WHERE k=?", (key,))
            else:
                db.execute(
                    "REPLACE INTO kv VALUES (?,?)",
                    (key, json.dumps(value, ensure_ascii=False)),
                )


class History(dict):
    def __setitem__(self, key, contents):
        super().__setitem__(key, contents)
        try:
            plain = [
                [
                    c.role,
                    (getattr(c.parts[0], "text", "") if c.parts else ""),
                ]
                for c in contents
            ]
            db_set(f"h:{key[0]}:{key[1]}", plain)
        except Exception as e:
            logger.warning("history save failed: %s", e)

    def pop(self, key, default=None):
        db_set(f"h:{key[0]}:{key[1]}", None)
        return super().pop(key, default)


class Modes(dict):
    def __setitem__(self, user_id, mode):
        super().__setitem__(user_id, mode)
        db_set(f"m:{user_id}", mode)


conv_history = History()
conv_locks: dict[tuple[int, int], asyncio.Lock] = {}
user_modes = Modes()

try:
    with db_lock:
        rows = db.execute("SELECT k, v FROM kv").fetchall()
    for k, v in rows:
        kind, *ids = k.split(":")
        if kind == "h" and len(ids) == 2:
            conv_history[(int(ids[0]), int(ids[1]))] = [
                types.Content(role=r, parts=[types.Part.from_text(text=t)])
                for r, t in json.loads(v)
            ]
        elif kind == "m" and len(ids) == 1:
            user_modes[int(ids[0])] = json.loads(v)
except Exception as e:
    logger.warning("db load failed: %s", e)

# ----------------- Rate limit -----------------
hits: dict[int, deque] = defaultdict(deque)


def rate_ok(user_id: int) -> bool:
    now = time.monotonic()
    q = hits[user_id]
    while q and now - q[0] > 60:
        q.popleft()
    if len(q) >= RATE_LIMIT:
        return False
    q.append(now)
    return True


# ----------------- Health Server -----------------
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"OK"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()

    def log_message(self, *args):
        return


def start_health_server():
    port = int(os.getenv("PORT", "10000"))
    srv = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    logger.info("Health server listening on port %s", port)
    srv.serve_forever()


# ----------------- أدوات مساعدة -----------------
def is_allowed(user_id: int) -> bool:
    return not ALLOWED_USER_IDS or user_id in ALLOWED_USER_IDS


def get_bot_username(context) -> str:
    return (context.bot.username or "ASK2LEX_bot").lstrip("@")


def get_conv_lock(conv_key) -> asyncio.Lock:
    lock = conv_locks.get(conv_key)
    if lock is None:
        lock = asyncio.Lock()
        conv_locks[conv_key] = lock
    return lock


def get_user_mode(user_id: int) -> str:
    return user_modes.get(user_id, DEFAULT_MODE)


def _mention_pattern(bot_username: str) -> str:
    return rf"(?<![A-Za-z0-9_])@{re.escape(bot_username)}(?![A-Za-z0-9_])"


def is_mentioning_bot(msg, bot_username: str) -> bool:
    text = msg.text or msg.caption or ""
    if not text:
        return False
    return bool(re.search(_mention_pattern(bot_username), text, flags=re.IGNORECASE))


def strip_bot_mention(text: str, bot_username: str) -> str:
    if not text:
        return ""
    cleaned = re.sub(_mention_pattern(bot_username), "", text, flags=re.IGNORECASE)
    return re.sub(r"[ \t]{2,}", " ", cleaned).strip()


def is_reply_to_bot(msg, context) -> bool:
    rep = msg.reply_to_message
    if not rep:
        return False
    bot_id = context.bot.id
    if rep.from_user and rep.from_user.id == bot_id:
        return True
    if rep.via_bot and rep.via_bot.id == bot_id:
        return True
    fwd = getattr(rep, "forward_from", None)
    if fwd and fwd.id == bot_id:
        return True
    sbb = getattr(rep, "sender_business_bot", None)
    if sbb and sbb.id == bot_id:
        return True
    return False


def should_respond_in_chat(update: Update, context) -> bool:
    chat = update.effective_chat
    msg = update.message
    if not chat or not msg:
        return False
    if chat.type == ChatType.PRIVATE:
        return True
    return is_mentioning_bot(msg, get_bot_username(context)) or is_reply_to_bot(msg, context)


def build_mode_keyboard(current_mode: str) -> InlineKeyboardMarkup:
    def btn(k):
        prefix = "✅ " if k == current_mode else ""
        return InlineKeyboardButton(
            f"{prefix}{MODES[k]['label']}", callback_data=f"mode:{k}"
        )

    return InlineKeyboardMarkup(
        [
            [btn("fast"), btn("smart")],
            [btn("code")],
            [InlineKeyboardButton("🗑 مسح المحادثة", callback_data="action:reset")],
        ]
    )


def trim_history(history: list[types.Content]) -> list[types.Content]:
    if len(history) > MAX_HISTORY_MESSAGES:
        history = history[-MAX_HISTORY_MESSAGES:]
    while history and history[0].role != "user":
        history = history[1:]
    return history


def split_text_smart(text: str, limit: int = PAGE_LIMIT) -> list[str]:
    if len(text) <= limit:
        return [text]
    pages, remaining = [], text
    while len(remaining) > limit:
        cut = remaining.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = remaining.rfind(" ", 0, limit)
        if cut < limit // 2:
            cut = limit
        pages.append(remaining[:cut].rstrip())
        remaining = remaining[cut:].lstrip()
    if remaining:
        pages.append(remaining)
    return pages


def markdown_to_telegram_html(text: str) -> str:
    s = html.escape(text, quote=False)
    code_blocks: list[str] = []

    def save_fenced(m):
        idx = len(code_blocks)
        code_blocks.append(f"<pre><code>{m.group(1).rstrip()}</code></pre>")
        return f"\x00CB{idx}\x00"

    s = re.sub(r"```(?:[a-zA-Z0-9_+-]+)?\n?(.*?)```", save_fenced, s, flags=re.DOTALL)
    inline_codes: list[str] = []

    def save_inline(m):
        idx = len(inline_codes)
        inline_codes.append(f"<code>{m.group(1)}</code>")
        return f"\x00IC{idx}\x00"

    s = re.sub(r"`([^`\n]+)`", save_inline, s)
    s = re.sub(r"^#{1,3}[ \t]+(.+)$", r"<b>\1</b>", s, flags=re.MULTILINE)
    s = re.sub(r"\*\*([^\n*]+?)\*\*", r"<b>\1</b>", s)
    s = re.sub(r"^[ \t]*[\*\-][ \t]+", "• ", s, flags=re.MULTILINE)
    for i, v in enumerate(inline_codes):
        s = s.replace(f"\x00IC{i}\x00", v)
    for i, v in enumerate(code_blocks):
        s = s.replace(f"\x00CB{i}\x00", v)
    return s


def format_gemini_error(err: Exception) -> str:
    msg = str(err).lower()
    if "429" in msg or "quota" in msg or "resource_exhausted" in msg:
        return "تجاوزت الحد تاع الاستخدام دروك (Quota). استنى شوية وعاود جرّب."
    if "404" in msg or "not_found" in msg:
        return "اسم الموديل ما راهوش متوفر. تأكد من GEMINI_MODEL."
    if "401" in msg or "403" in msg or "api_key" in msg or "permission_denied" in msg:
        return "كاين مشكل في صلاحية GEMINI_API_KEY."
    if "400" in msg or "invalid_argument" in msg:
        return "الطلب ولا نوع الملف ما قبلوش الموديل."
    if "503" in msg or "unavailable" in msg or "overloaded" in msg:
        return "السيرفر تاع Gemini راهو مضغوط شوية، عاود جرّب مبعد ثواني."
    return "صرى خطأ كي عيطنا لـ Gemini. عاود جرّب."


def format_uptime(seconds: float) -> str:
    s = int(seconds)
    d, rem = divmod(s, 86400)
    h, rem = divmod(rem, 3600)
    m, sec = divmod(rem, 60)
    parts = []
    if d:
        parts.append(f"{d}d")
    if h:
        parts.append(f"{h}h")
    if m:
        parts.append(f"{m}m")
    parts.append(f"{sec}s")
    return " ".join(parts)


# ----------------- إرسال وتعديل آمن -----------------
async def safe_send(parent_msg, text: str, use_html: bool = False):
    parse_mode = ParseMode.HTML if use_html else None
    payload = markdown_to_telegram_html(text) if use_html else text
    for attempt in range(2):
        try:
            return await parent_msg.reply_text(
                payload,
                parse_mode=parse_mode,
                disable_web_page_preview=True,
            )
        except RetryAfter as e:
            if attempt == 0:
                await asyncio.sleep(float(e.retry_after) + 0.5)
                continue
            raise
        except BadRequest:
            if use_html:
                return await parent_msg.reply_text(text, disable_web_page_preview=True)
            raise


async def safe_edit(msg, text: str, use_html: bool = False) -> bool:
    parse_mode = ParseMode.HTML if use_html else None
    payload = markdown_to_telegram_html(text) if use_html else text
    for attempt in range(2):
        try:
            await msg.edit_text(
                payload, parse_mode=parse_mode, disable_web_page_preview=True
            )
            return True
        except RetryAfter as e:
            if attempt == 0:
                await asyncio.sleep(float(e.retry_after) + 0.5)
                continue
            return False
        except BadRequest as e:
            el = str(e).lower()
            if "message is not modified" in el:
                return True
            if use_html:
                try:
                    await msg.edit_text(text, disable_web_page_preview=True)
                    return True
                except TelegramError:
                    return False
            return False
        except TelegramError:
            return False
    return False


# ----------------- تحميل الميديا -----------------
async def download_tg_bytes(file_obj) -> bytes:
    tg_file = await file_obj.get_file()
    bio = io.BytesIO()
    await tg_file.download_to_memory(out=bio)
    return bio.getvalue()


async def extract_media_from_message(msg):
    if not msg:
        return [], None, None
    if msg.photo:
        photo = msg.photo[-1]
        if photo.file_size and photo.file_size > MAX_FILE_MB * 1024 * 1024:
            return [], None, f"التصويرة كبيرة بزاف (الحد الأقصى {MAX_FILE_MB}MB)."
        data = await download_tg_bytes(photo)
        return [types.Part.from_bytes(data=data, mime_type="image/jpeg")], "تصويرة", None

    media = msg.voice or msg.audio
    if media:
        if media.file_size and media.file_size > MAX_FILE_MB * 1024 * 1024:
            return [], None, f"الفويس كبير بزاف (الحد الأقصى {MAX_FILE_MB}MB)."
        mime = getattr(media, "mime_type", None) or (
            "audio/ogg" if msg.voice else "audio/mpeg"
        )
        data = await download_tg_bytes(media)
        return [types.Part.from_bytes(data=data, mime_type=mime)], "فويس", None

    if msg.document:
        doc = msg.document
        if doc.file_size and doc.file_size > MAX_FILE_MB * 1024 * 1024:
            return [], None, f"الملف كبير بزاف (الحد الأقصى {MAX_FILE_MB}MB)."
        fname = doc.file_name or "file"
        ext = os.path.splitext(fname)[1].lower()
        mime = (doc.mime_type or "").lower()
        data = await download_tg_bytes(doc)

        if (
            mime == "application/pdf"
            or mime.startswith("image/")
            or mime.startswith("audio/")
        ):
            return (
                [types.Part.from_bytes(data=data, mime_type=mime)],
                f"ملف ({fname})",
                None,
            )
        if ext in TEXT_FILE_EXTENSIONS or mime.startswith("text/"):
            content = data.decode("utf-8", errors="replace")
            note = ""
            if len(content) > MAX_TEXT_FILE_CHARS:
                content = content[:MAX_TEXT_FILE_CHARS]
                note = "\n[ملاحظة: تقصّت باقية الملف خاطر طويل بزاف]"
            return (
                [types.Part.from_text(text=f"--- محتوى {fname} ---\n{content}{note}")],
                f"ملف ({fname})",
                None,
            )
        return (
            [],
            None,
            "هاد النوع تاع الملفات ما يدعموش البوت. ابعث PDF، تصويرة، فويس، ولا ملف نصي/كود.",
        )

    return [], None, None


# ----------------- Gemini Smart Client -----------------
def _is_transient(err: Exception) -> bool:
    m = str(err).lower()
    return any(
        k in m for k in ("429", "503", "unavailable", "overloaded", "resource_exhausted")
    )


class _Chunk:
    def __init__(self, text):
        self.text = text


class _SmartModels:
    def __init__(self, real_models):
        self._real = real_models

    def _plan(self, model, config):
        sys_instr = getattr(config, "system_instruction", "") or ""
        base = config.model_copy(
            update={
                "system_instruction": f"{sys_instr}\nتاريخ اليوم: {date.today()}."
            }
        )
        search = base
        if ENABLE_SEARCH:
            try:
                search = base.model_copy(
                    update={"tools": [types.Tool(google_search=types.GoogleSearch())]}
                )
            except Exception:
                search = base
        return [(model, search), (model, search), (FALLBACK_MODEL or model, base)]

    def generate_content(self, model, contents, config):
        attempts = self._plan(model, config)
        for i, (m, cfg) in enumerate(attempts):
            try:
                return self._real.generate_content(model=m, contents=contents, config=cfg)
            except Exception as e:
                if i == len(attempts) - 1 or not _is_transient(e):
                    raise
                time.sleep(2 * (i + 1))

    def generate_content_stream(self, model, contents, config):
        attempts = self._plan(model, config)
        for i, (m, cfg) in enumerate(attempts):
            started = False
            try:
                for chunk in self._real.generate_content_stream(
                    model=m, contents=contents, config=cfg
                ):
                    started = started or bool(getattr(chunk, "text", ""))
                    yield chunk
                return
            except Exception as e:
                if started:
                    logger.error("stream cut: %s", e)
                    yield _Chunk("\n\n⚠️ الرد تقطع، عاود اسقسي.")
                    return
                if i == len(attempts) - 1 or not _is_transient(e):
                    raise
                time.sleep(2 * (i + 1))


class SmartClient:
    def __init__(self, real_client):
        self._real = real_client
        self.models = _SmartModels(real_client.models)


client = SmartClient(genai.Client(api_key=GEMINI_API_KEY))


# ----------------- محرك Gemini -----------------
def ask_gemini_once(prompt: str) -> str:
    cfg = types.GenerateContentConfig(
        system_instruction=f"{BASE_DARJA_INSTRUCTION}\n\n{MODES['fast']['prompt']}",
        temperature=MODES["fast"]["temp"],
    )
    resp = client.models.generate_content(
        model=GEMINI_MODEL, contents=prompt, config=cfg
    )
    return (resp.text or "").strip() or "ما رجّعليش الموديل حتى رد."


async def stream_gemini_reply(
    update: Update,
    context,
    conv_key,
    request_parts,
    history_user_text: str,
    thinking_msg,
):
    user = update.effective_user
    if not user or not update.message:
        return

    async with get_conv_lock(conv_key):
        mode_key = get_user_mode(user.id)
        mode_info = MODES[mode_key]
        sys_prompt = f"{BASE_DARJA_INSTRUCTION}\n\n{mode_info['prompt']}"

        history = list(conv_history.get(conv_key, []))
        contents = history + [types.Content(role="user", parts=request_parts)]
        config = types.GenerateContentConfig(
            system_instruction=sys_prompt,
            temperature=mode_info["temp"],
        )

        try:
            await context.bot.send_chat_action(
                chat_id=update.effective_chat.id, action=ChatAction.TYPING
            )
        except TelegramError:
            pass

        loop = asyncio.get_running_loop()
        queue: asyncio.Queue = asyncio.Queue()
        stop_event = threading.Event()

        def worker():
            try:
                stream = client.models.generate_content_stream(
                    model=GEMINI_MODEL, contents=contents, config=config
                )
                for chunk in stream:
                    if stop_event.is_set():
                        break
                    try:
                        txt = chunk.text or ""
                    except ValueError:
                        txt = ""
                    if txt:
                        loop.call_soon_threadsafe(queue.put_nowait, ("chunk", txt))
                loop.call_soon_threadsafe(queue.put_nowait, ("done", None))
            except Exception as exc:
                loop.call_soon_threadsafe(queue.put_nowait, ("error", exc))

        threading.Thread(target=worker, daemon=True).start()

        full_text = ""
        sent_messages = [thinking_msg]
        sent_raw_pages = [THINKING_TEXT]
        has_first_chunk = False
        last_edit = 0.0
        stream_error = None

        async def sync_pages(final: bool):
            pages = split_text_smart(full_text)
            for idx, page in enumerate(pages):
                if idx < len(sent_messages):
                    if final or page != sent_raw_pages[idx]:
                        ok = await safe_edit(
                            sent_messages[idx], page, use_html=final
                        )
                        if ok:
                            sent_raw_pages[idx] = page
                else:
                    parent = sent_messages[-1]
                    m = await safe_send(parent, page, use_html=final)
                    sent_messages.append(m)
                    sent_raw_pages.append(page)

        try:
            while True:
                kind, payload = await asyncio.wait_for(
                    queue.get(), timeout=STREAM_TIMEOUT_SECONDS
                )
                if kind == "chunk":
                    full_text += payload
                    now = time.monotonic()
                    if not has_first_chunk or (now - last_edit) >= EDIT_INTERVAL:
                        await sync_pages(final=False)
                        has_first_chunk = True
                        last_edit = time.monotonic()
                elif kind == "done":
                    break
                elif kind == "error":
                    stream_error = payload
                    break
        except asyncio.TimeoutError:
            stop_event.set()
            if not has_first_chunk:
                await safe_edit(thinking_msg, "تأخر رد Gemini بزاف. عاود جرّب.")
            else:
                await safe_send(
                    update.message, "تأخر رد Gemini بزاف وما كملش. عاود جرّب."
                )
            return
        finally:
            stop_event.set()

        if stream_error is not None:
            logger.error("Gemini error: %s", stream_error)
            if not has_first_chunk:
                await safe_edit(thinking_msg, format_gemini_error(stream_error))
            return

        if not full_text.strip():
            await safe_edit(thinking_msg, "ما رجّعليش الموديل حتى رد.")
            return

        await sync_pages(final=True)

        safe_hist_user = history_user_text[:2000]
        history.append(
            types.Content(
                role="user", parts=[types.Part.from_text(text=safe_hist_user)]
            )
        )
        history.append(
            types.Content(
                role="model", parts=[types.Part.from_text(text=full_text)]
            )
        )
        conv_history[conv_key] = trim_history(history)


# ----------------- Inline Mode -----------------
async def handle_inline_query(update: Update, context):
    iq = update.inline_query
    user = update.effective_user
    if not iq or not user:
        return
    if not is_allowed(user.id):
        await iq.answer([], cache_time=5, is_personal=True)
        return

    bot_username = get_bot_username(context)
    q = (iq.query or "").strip()
    if not q:
        await iq.answer(
            [
                InlineQueryResultArticle(
                    id="help",
                    title=f"اكتب سؤالك بعد @{bot_username}",
                    description=f"مثال: @{bot_username} واش حوالك؟",
                    input_message_content=InputTextMessageContent(
                        message_text=f"اكتب سؤالك بعد @{bot_username} باش نجاوبك بالدارجة."
                    ),
                )
            ],
            cache_time=5,
            is_personal=True,
        )
        return

    short_q = q if len(q) <= 100 else q[:97] + "..."
    bot_url = f"https://t.me/{bot_username}"
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("💬 افتح LEX", url=bot_url)]])

    await iq.answer(
        [
            InlineQueryResultArticle(
                id=str(uuid.uuid4()),
                title=f"اسقسي LEX: {short_q}",
                description="اضغط هنا باش يبعث السؤال ويجاوبك بالدارجة",
                input_message_content=InputTextMessageContent(
                    message_text=f"❓ {q}\n\n{THINKING_TEXT}"
                ),
                reply_markup=kb,
            )
        ],
        cache_time=0,
        is_personal=True,
    )


# ذاكرة قصيرة لوضع Inline (Telegram ما يقولش للبوت فاينا محادثة)
INLINE_MEMORY_SECONDS = int(os.getenv("INLINE_MEMORY_MINUTES", "10")) * 60
inline_last: dict[int, float] = {}


async def handle_chosen_inline_result(update: Update, context):
    chosen = update.chosen_inline_result
    user = update.effective_user
    if not chosen or not user or not is_allowed(user.id):
        return
    if chosen.result_id == "help" or not chosen.inline_message_id:
        return

    q = (chosen.query or "").strip()
    if not q:
        return

    bot_username = get_bot_username(context)
    bot_url = f"https://t.me/{bot_username}"
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("💬 افتح LEX", url=bot_url)]])

    key = (0, user.id)
    fresh = time.monotonic() - inline_last.get(user.id, float("-inf")) < INLINE_MEMORY_SECONDS
    question = q
    if q.startswith("جديد"):
        fresh = False
        question = q.removeprefix("جديد").strip() or q

    try:
        async with get_conv_lock(key):
            old = list(conv_history.get(key, [])) if fresh else []
            past = "\n".join(
                f"{c.role}: {(c.parts[0].text or '')[:600]}" for c in old if c.parts
            )
            prompt = (
                f"[الهدرة اللي فاتت، استعملها غير إذا الجديد مربوط بيها]:\n{past}"
                f"\n\n[الجديد]:\n{question}"
            ) if past else question
            answer = await asyncio.to_thread(ask_gemini_once, prompt)
            conv_history[key] = trim_history(old + [
                types.Content(role="user", parts=[types.Part.from_text(text=question[:2000])]),
                types.Content(role="model", parts=[types.Part.from_text(text=answer[:4000])]),
            ])
            inline_last[user.id] = time.monotonic()
    except Exception as e:
        logger.error("Inline Gemini error: %s", e)
        answer = format_gemini_error(e)

    header = f"❓ {q}\n\n"
    max_ans = max(200, 3800 - len(header))
    if len(answer) > max_ans:
        answer = answer[: max_ans - 3] + "..."
    full_plain = f"{header}{answer}"

    try:
        await context.bot.edit_message_text(
            inline_message_id=chosen.inline_message_id,
            text=markdown_to_telegram_html(full_plain),
            parse_mode=ParseMode.HTML,
            reply_markup=kb,
            disable_web_page_preview=True,
        )
    except BadRequest:
        try:
            await context.bot.edit_message_text(
                inline_message_id=chosen.inline_message_id,
                text=full_plain,
                reply_markup=kb,
                disable_web_page_preview=True,
            )
        except TelegramError as err:
            logger.warning("Inline edit failed: %s", err)
    except TelegramError as err:
        logger.warning("Inline edit failed: %s", err)


# ----------------- معالجة الرسائل و Reply -----------------
async def process_message(update: Update, context, forced_text: str | None = None):
    user = update.effective_user
    chat = update.effective_chat
    msg = update.message
    if not user or not chat or not msg:
        return

    is_group = chat.type != ChatType.PRIVATE
    if forced_text is None and not should_respond_in_chat(update, context):
        return

    if not is_allowed(user.id):
        logger.warning("Unauthorized user_id=%s chat_id=%s", user.id, chat.id)
        if not is_group:
            await msg.reply_text("هاد البوت خاص.")
        return

    if not rate_ok(user.id):
        await msg.reply_text("بالعقل خويا 😅 استنى دقيقة وعاود.")
        return

    bot_username = get_bot_username(context)
    raw_text = (
        forced_text if forced_text is not None else (msg.text or msg.caption or "")
    )
    user_prompt = strip_bot_mention(raw_text, bot_username)

    has_own_media = bool(msg.photo or msg.voice or msg.audio or msg.document)
    rep = msg.reply_to_message
    has_reply_text = bool(rep and (rep.text or rep.caption))
    has_reply_media = bool(
        rep and (rep.photo or rep.voice or rep.audio or rep.document)
    )
    has_valid_reply = has_reply_text or has_reply_media

    if not user_prompt and not has_own_media and not has_valid_reply:
        await msg.reply_text(
            f"هاني هنا خويا 🇩🇿\n"
            f"• دير Reply على أي ميساج (نص، تصويرة، فويس، ولا ملف) واكتب @{bot_username}.\n"
            f"• ولا ابعثلي سؤالك ديريكت."
        )
        return

    thinking_msg = await msg.reply_text(THINKING_TEXT)

    media_parts: list[types.Part] = []
    media_labels: list[str] = []
    media_err: str | None = None

    try:
        if has_reply_media and rep:
            rp, rl, re_ = await extract_media_from_message(rep)
            if re_:
                media_err = re_
            elif rp:
                media_parts.extend(rp)
                media_labels.append(f"Reply:{rl or 'ملف'}")

        if has_own_media and not media_err:
            op, ol, oe = await extract_media_from_message(msg)
            if oe:
                media_err = oe
            elif op:
                media_parts.extend(op)
                media_labels.append(ol or "ملف")
    except Exception as exc:
        logger.error("Media error: %s", exc)
        await safe_edit(thinking_msg, "صرى مشكل كي جينا نحمّلو الملف. عاود جرّب.")
        return

    if media_err:
        await safe_edit(thinking_msg, media_err)
        return

    media_label = ", ".join(media_labels) if media_labels else None

    reply_snippet = ""
    if has_reply_text:
        raw_rep_text = (rep.text or rep.caption or "").strip()
        if len(raw_rep_text) > MAX_REPLY_CHARS:
            raw_rep_text = (
                raw_rep_text[:MAX_REPLY_CHARS] + "\n...[تم اختصار باقية الميساج]"
            )

        is_bot_reply = (
            (rep.from_user and rep.from_user.id == context.bot.id)
            or (rep.via_bot and rep.via_bot.id == context.bot.id)
        )
        skip_snippet = False
        if is_bot_reply:
            hist = conv_history.get((chat.id, user.id), [])
            if hist and hist[-1].role == "model" and hist[-1].parts:
                last_bot_text = getattr(hist[-1].parts[0], "text", "") or ""
                if raw_rep_text[:200] in last_bot_text:
                    skip_snippet = True

        if not skip_snippet:
            if rep.from_user and rep.from_user.id == context.bot.id:
                reply_snippet = f"[ردّك السابق اللي دار عليه المستخدم Reply]:\n{raw_rep_text}"
            elif rep.via_bot and rep.via_bot.id == context.bot.id:
                reply_snippet = f"[رد @{bot_username} السابق اللي دار عليه المستخدم Reply]:\n{raw_rep_text}"
            else:
                reply_snippet = f"[الميساج اللي دار عليه المستخدم Reply]:\n{raw_rep_text}"

    media_hint = ""
    if media_label and "تصويرة" in media_label:
        media_hint = "شوف هاد التصويرة/التصاور، خمّم مليح وجاوب بالدارجة الجزائرية برك."
    elif media_label and "فويس" in media_label:
        media_hint = "اسمع هاد الفويس/الفويسات، وخمّم وجاوب بالدارجة الجزائرية برك."
    elif media_label:
        media_hint = f"شوف هاد {media_label} ولخّص/جاوب بالدارجة الجزائرية برك."

    parts_for_text = []
    if reply_snippet:
        parts_for_text.append(reply_snippet)
    if user_prompt:
        parts_for_text.append(f"[السؤال تاع المستخدم]:\n{user_prompt}")
    if media_hint:
        parts_for_text.append(media_hint)

    if not parts_for_text:
        parts_for_text = ["اقرا هاد المحتوى وخمّم فيه وجاوب بالدارجة الجزائرية برك."]

    final_text = "\n\n".join(parts_for_text)
    request_parts = media_parts + [types.Part.from_text(text=final_text)]

    if media_label:
        hist_text = f"[{media_label}] {user_prompt or (reply_snippet[:200] if reply_snippet else 'تحليل')}"
    else:
        hist_text = final_text

    conv_key = (chat.id, user.id)
    await stream_gemini_reply(
        update, context, conv_key, request_parts, hist_text, thinking_msg
    )


async def handle_message(update: Update, context):
    await process_message(update, context)


async def ask_cmd(update: Update, context):
    if not update.message:
        return
    raw = update.message.text or ""
    cleaned = re.sub(
        r"^/ask(?:@[A-Za-z0-9_]+)?\s*", "", raw, flags=re.IGNORECASE
    ).strip()
    await process_message(update, context, forced_text=cleaned)


# ----------------- الأوامر -----------------
async def start_cmd(update: Update, context):
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat or not update.message:
        return
    if not is_allowed(user.id):
        if chat.type == ChatType.PRIVATE:
            await update.message.reply_text("هاد البوت خاص.")
        return

    bot_username = get_bot_username(context)
    mode_key = get_user_mode(user.id)
    text = (
        f"سلام! البوت واجد وخفيف بـ {GEMINI_MODEL}، ويهدر غير بالدارجة الجزائرية 🇩🇿.\n"
        "• ابعثلي رسالة، تصويرة، فويس، ولا ملف PDF/نصي.\n"
        f"• في قروب ولا هنا: دير Reply على أي ميساج واكتب @{bot_username} (ولا دير Reply على ردّي ديريكت).\n"
        f"• ولا عيّطلي Inline بـ @{bot_username} + سؤالك.\n"
        "• خيّر كيفاش تحبني نجاوبك من الأزرار لتحت:"
    )
    await update.message.reply_text(text, reply_markup=build_mode_keyboard(mode_key))


async def mode_cmd(update: Update, context):
    user = update.effective_user
    if not user or not update.message or not is_allowed(user.id):
        return
    mode_key = get_user_mode(user.id)
    await update.message.reply_text(
        f"الوضع الحالي: {MODES[mode_key]['label']}\nخيّر الوضع اللي يعجبك (كامل بالدارجة الجزائرية):",
        reply_markup=build_mode_keyboard(mode_key),
    )


async def reset_cmd(update: Update, context):
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat or not update.message or not is_allowed(user.id):
        return
    conv_key = (chat.id, user.id)
    async with get_conv_lock(conv_key):
        conv_history.pop(conv_key, None)
    await update.message.reply_text("مسحتلك الهدرة القديمة، تقدر تبدا من جديد.")


async def status_cmd(update: Update, context):
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat or not update.message or not is_allowed(user.id):
        return
    conv_key = (chat.id, user.id)
    mode_key = get_user_mode(user.id)
    count = len(conv_history.get(conv_key, []))
    uptime = format_uptime(time.monotonic() - START_TIME)
    await update.message.reply_text(
        f"الموديل: {GEMINI_MODEL}\n"
        f"اللهجة: دارجة جزائرية برك 🇩🇿\n"
        f"الوضع: {MODES[mode_key]['label']}\n"
        f"الرسائل المحفوظة: {count}/{MAX_HISTORY_MESSAGES}\n"
        f"عندو شغال: {uptime}"
    )


async def handle_callback(update: Update, context):
    query = update.callback_query
    user = update.effective_user
    if not query or not user:
        return
    if not is_allowed(user.id):
        await query.answer("هاد البوت خاص.", show_alert=True)
        return

    data = query.data or ""
    if data.startswith("mode:"):
        new_mode = data.split(":", 1)[1]
        if new_mode in MODES:
            user_modes[user.id] = new_mode
            await query.answer(f"بدّلنا لـ {MODES[new_mode]['label']}")
            try:
                await query.edit_message_text(
                    f"راك دروك على: {MODES[new_mode]['label']} (بالدارجة الجزائرية برك)",
                    reply_markup=build_mode_keyboard(new_mode),
                )
            except BadRequest:
                pass
    elif data == "action:reset":
        chat_id = query.message.chat.id if query.message else user.id
        conv_key = (chat_id, user.id)
        async with get_conv_lock(conv_key):
            conv_history.pop(conv_key, None)
        await query.answer("تمسحت المحادثة.")
        try:
            await query.edit_message_reply_markup(
                reply_markup=build_mode_keyboard(get_user_mode(user.id))
            )
        except BadRequest:
            pass


# ----------------- Secretary / Business -----------------
async def handle_business(update: Update, context):
    msg = getattr(update, "business_message", None) or update.api_kwargs.get(
        "business_message"
    )
    if not msg:
        return
    logger.info("SECRETARY: message received, is_reply=%s", bool(getattr(msg, "reply_to_message", None)))
    from_user = getattr(msg, "from_user", None)
    if not from_user or getattr(msg, "via_bot", None) or getattr(msg, "sender_business_bot", None):
        return
    text = getattr(msg, "text", None) or getattr(msg, "caption", None) or ""
    if not text:
        return

    rep = getattr(msg, "reply_to_message", None)
    name = get_bot_username(context)
    to_lex = bool(rep) and (
        (getattr(rep, "via_bot", None) and rep.via_bot.id == context.bot.id)
        or (
            getattr(rep, "sender_business_bot", None)
            and rep.sender_business_bot.id == context.bot.id
        )
        or (getattr(rep, "text", "") or "").startswith(SECRETARY_PREFIX)
    )
    if not to_lex and not is_mentioning_bot(msg, name):
        return

    try:
        conn = await context.bot.get_business_connection(
            msg.business_connection_id
        )
        owner_id = conn.user.id
    except TelegramError as e:
        logger.warning("business_connection failed: %s", e)
        return

    if not is_allowed(owner_id) or not rate_ok(from_user.id):
        return

    prompt = strip_bot_mention(text, name)
    quoted = ""
    if rep:
        qtext = (getattr(rep, "text", "") or getattr(rep, "caption", "") or "").strip()
        if qtext.startswith(SECRETARY_PREFIX):
            qtext = qtext[len(SECRETARY_PREFIX):]
        quoted = qtext
    if quoted:
        prompt = f"[الميساج اللي دار عليه Reply]:\n{quoted}\n\n[الرد]:\n{prompt}"

    key = (msg.chat.id, owner_id)
    old = list(conv_history.get(key, []))
    past = "\n".join(
        f"{c.role}: {(getattr(c.parts[0], 'text', '') or '')[:300]}"
        for c in old
        if c.parts
    )
    full = f"[الهدرة اللي فاتت]:\n{past}\n\n[الجديد]:\n{prompt}" if past else prompt

    try:
        answer = await asyncio.to_thread(ask_gemini_once, full)
        conv_history[key] = trim_history(
            old
            + [
                types.Content(
                    role="user", parts=[types.Part.from_text(text=prompt[:2000])]
                ),
                types.Content(
                    role="model", parts=[types.Part.from_text(text=answer[:4000])]
                ),
            ]
        )
    except Exception as e:
        logger.error("Secretary error: %s", e)
        answer = format_gemini_error(e)

    try:
        await context.bot.send_message(
            msg.chat.id,
            SECRETARY_PREFIX + answer[:3900],
            business_connection_id=msg.business_connection_id,
            reply_to_message_id=msg.message_id,
        )
    except TelegramError as e:
        logger.warning("secretary send failed: %s", e)


# ----------------- Guest Mode -----------------
async def handle_guest(update: Update, context):
    gm = update.api_kwargs.get("guest_message") if hasattr(update, "api_kwargs") else None
    if not gm:
        return
    if not isinstance(gm, dict):
        try:
            gm = gm.to_dict()
        except Exception:
            return
    user_id = (gm.get("from") or {}).get("id")
    if not user_id or not is_allowed(user_id) or not rate_ok(user_id):
        return

    name = get_bot_username(context)
    text = strip_bot_mention(gm.get("text") or gm.get("caption") or "", name)
    rep = gm.get("reply_to_message") or {}
    quoted = rep.get("text") or rep.get("caption") or ""
    if quoted:
        text = f"[الميساج اللي دار عليه Reply]:\n{quoted}\n\n{text}"

    if not text.strip():
        answer = "سقسي واش حاب 👇"
    else:
        try:
            answer = await asyncio.to_thread(ask_gemini_once, text)
        except Exception as e:
            logger.error("Guest error: %s", e)
            answer = format_gemini_error(e)

    try:
        await context.bot.do_api_request(
            "answerGuestQuery",
            api_kwargs={
                "guest_query_id": gm["guest_query_id"],
                "result": {
                    "type": "article",
                    "id": "g",
                    "title": "LEX",
                    "input_message_content": {"message_text": answer[:4000]},
                },
            },
        )
    except TelegramError as e:
        logger.warning("Guest answer failed: %s", e)


# ----------------- Error handler + post_init -----------------
async def on_error(update, context):
    logger.error("Unhandled error", exc_info=context.error)


async def post_init(app: Application):
    app.add_error_handler(on_error)
    try:
        await app.bot.set_my_commands(
            [
                BotCommand("start", "شغّل البوت وخيّر الوضع"),
                BotCommand("ask", "اسقسي البوت في قروب"),
                BotCommand("mode", "بدّل أسلوب الجواب"),
                BotCommand("reset", "امسح الهدرة القديمة"),
                BotCommand("status", "شوف حالة البوت والموديل"),
            ]
        )
    except TelegramError as e:
        logger.warning("Failed to set bot commands: %s", e)


# ----------------- main -----------------
def main():
    threading.Thread(target=start_health_server, daemon=True).start()

    app = (
        Application.builder()
        .token(TELEGRAM_BOT_TOKEN)
        .concurrent_updates(True)
        .post_init(post_init)
        .build()
    )

    chat_filter = filters.ChatType.PRIVATE | filters.ChatType.GROUPS

    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("ask", ask_cmd))
    app.add_handler(CommandHandler("mode", mode_cmd))
    app.add_handler(CommandHandler("reset", reset_cmd))
    app.add_handler(CommandHandler("status", status_cmd))
    app.add_handler(CallbackQueryHandler(handle_callback))
    app.add_handler(InlineQueryHandler(handle_inline_query))
    app.add_handler(ChosenInlineResultHandler(handle_chosen_inline_result))
    app.add_handler(
        MessageHandler(
            chat_filter
            & (
                filters.TEXT
                | filters.PHOTO
                | filters.VOICE
                | filters.AUDIO
                | filters.Document.ALL
            )
            & ~filters.COMMAND,
            handle_message,
        )
    )
    app.add_handler(TypeHandler(Update, handle_guest), group=1)
    app.add_handler(TypeHandler(Update, handle_business), group=2)

    logger.info(
        "Bot started (darja-only + reply + inline + sqlite) model=%s default_mode=%s",
        GEMINI_MODEL,
        DEFAULT_MODE,
    )
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main() 
 
