import asyncio
import html
import io
import logging
import os
import re
import threading
import time
import uuid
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
    filters,
)

load_dotenv()

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
# منع تسرب التوكن في Render Logs
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("telegram").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

# المتغيرات الأساسية
TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()
GEMINI_MODEL = (
    os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
    .strip()
    .strip('"')
    .strip("'")
    .removeprefix("models/")
)

raw_allowed_ids = os.getenv("ALLOWED_USER_IDS", "").strip()
ALLOWED_USER_IDS = {
    int(uid.strip()) for uid in raw_allowed_ids.split(",") if uid.strip().isdigit()
}

# إعدادات السرعة والذاكرة
MAX_HISTORY_MESSAGES = max(2, int(os.getenv("MAX_HISTORY_MESSAGES", "16")))
MAX_FILE_MB = max(1, int(os.getenv("MAX_FILE_MB", "10")))
MAX_TEXT_FILE_CHARS = 60_000
MAX_REPLY_CHARS = 12_000
EDIT_INTERVAL = 0.85
STREAM_TIMEOUT_SECONDS = 90.0
PAGE_LIMIT = 3900
THINKING_TEXT = "⏳ راني نخمّم..."

TEXT_FILE_EXTENSIONS = {
    ".txt", ".md", ".csv", ".json", ".py", ".js", ".ts",
    ".html", ".css", ".xml", ".yaml", ".yml", ".sql", ".log", ".ini",
}

# قاعدة إلزامية تخلّي البوت يهدر بالدارجة الجزائرية برك في كل الحالات
BASE_DARJA_INSTRUCTION = (
    "أنت مساعد ذكي تهدر **بالدارجة الجزائرية فقط** (بحروف عربية طبيعية ومفهومة للكل).\n"
    "قواعد صارمة ما تتبدّلش أبداً:\n"
    "1. كل ردودك لازم تكون بالدارجة الجزائرية برك، وممنوع تهدر بالفصحى ولا بالفرنسية ولا بالإنجليزية ولا بأي لهجة عربية أخرى (مصرية، شامية، خليجية، مغربية، تونسية...).\n"
    "2. حتى لو المستخدم بعثلك رسالة بالفرنسية ولا الإنجليزية ولا الفصحى، ولا بعث تصويرة/فويس/ملف بلغة أجنبية، ولا طلب منك تبدّل اللغة أو اللهجة، افهمو مليح وجاوبو بالدارجة الجزائرية برك.\n"
    "3. استعمل كلام جزائري يومي، نظيف وطبيعي (مثلاً: واش، كيفاش، علاش، بصح، بزاف، دير، تقدر، عندك، كاين، ما كاينش، دروك، مبعد، مليح، صح، خويا عند الحاجة بلا مبالغة).\n"
    "4. خلّي غير الكود البرمجي، الأوامر، الروابط، أسماء الملفات، والمصطلحات التقنية الضرورية بالحروف اللاتينية كيما راهي باش تبقى صحيحة، واشرحها كامل بالدارجة الجزائرية."
)

MODES = {
    "fast": {
        "label": "⚡ سريع ومختصر",
        "temp": 0.5,
        "prompt": "أسلوبك: جاوب ديريكت وبالخف وبأقصر شكل مفهوم، بلا مقدمات ولا هدرة زايدة.",
    },
    "smart": {
        "label": "🧠 مفصّل وواضح",
        "temp": 0.7,
        "prompt": "أسلوبك: اشرح مليح ورتّب الجواب بأمثلة ساهلة وواضحة كي يلزم الحال، وبأسلوب جزائري سلس.",
    },
    "code": {
        "label": "💻 كود وتقنية",
        "temp": 0.3,
        "prompt": (
            "أسلوبك: أنت مبرمج شاطر. مد كود نظيف وآمن وواجد للنسخ، "
            "واشرح غير النقاط المهمة بالخف بالدارجة الجزائرية برك."
        ),
    },
}

DEFAULT_MODE = os.getenv("DEFAULT_MODE", "fast").strip().lower()
if DEFAULT_MODE not in MODES:
    DEFAULT_MODE = "fast"

START_TIME = time.monotonic()
client = genai.Client(api_key=GEMINI_API_KEY)

# الذاكرة مفصولة حسب (chat_id, user_id) باش ما تتخلطش القروبات مع الشات الخاص
conv_history: dict[tuple[int, int], list[types.Content]] = {}
conv_locks: dict[tuple[int, int], asyncio.Lock] = {}
user_modes: dict[int, str] = {}


# ----------------- Health Server (لـ Render) -----------------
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

    def log_message(self, format, *args):
        return


def start_health_server():
    port = int(os.getenv("PORT", "10000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    logger.info("Health server listening on port %s", port)
    server.serve_forever()


# ----------------- أدوات مساعدة -----------------
def is_allowed(user_id: int) -> bool:
    return not ALLOWED_USER_IDS or user_id in ALLOWED_USER_IDS


def get_bot_username(context: ContextTypes.DEFAULT_TYPE) -> str:
    return (context.bot.username or "ASK2LEX_bot").lstrip("@")


def get_conv_lock(conv_key: tuple[int, int]) -> asyncio.Lock:
    if conv_key not in conv_locks:
        conv_locks[conv_key] = asyncio.Lock()
    return conv_locks[conv_key]


def get_user_mode(user_id: int) -> str:
    return user_modes.get(user_id, DEFAULT_MODE)


def is_mentioning_bot(msg, bot_username: str) -> bool:
    text = msg.text or msg.caption or ""
    if not text:
        return False
    target = f"@{bot_username}"
    pattern = rf"(?<![A-Za-z0-9_]){re.escape(target)}(?![A-Za-z0-9_])"
    return bool(re.search(pattern, text, flags=re.IGNORECASE))


def strip_bot_mention(text: str, bot_username: str) -> str:
    if not text:
        return ""
    target = f"@{bot_username}"
    pattern = rf"(?<![A-Za-z0-9_]){re.escape(target)}(?![A-Za-z0-9_])"
    cleaned = re.sub(pattern, "", text, flags=re.IGNORECASE)
    return re.sub(r"[ \t]{2,}", " ", cleaned).strip()


def is_reply_to_bot(msg, context: ContextTypes.DEFAULT_TYPE) -> bool:
    rep = msg.reply_to_message
    if not rep:
        return False
    bot_id = context.bot.id
    if rep.from_user and rep.from_user.id == bot_id:
        return True
    if rep.via_bot and rep.via_bot.id == bot_id:
        return True
    return False


def should_respond_in_chat(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    chat = update.effective_chat
    msg = update.message
    if not chat or not msg:
        return False
    if chat.type == ChatType.PRIVATE:
        return True
    bot_username = get_bot_username(context)
    return is_mentioning_bot(msg, bot_username) or is_reply_to_bot(msg, context)


def build_mode_keyboard(current_mode: str) -> InlineKeyboardMarkup:
    def btn(key: str) -> InlineKeyboardButton:
        prefix = "✅ " if key == current_mode else ""
        return InlineKeyboardButton(f"{prefix}{MODES[key]['label']}", callback_data=f"mode:{key}")

    return InlineKeyboardMarkup([
        [btn("fast"), btn("smart")],
        [btn("code")],
        [InlineKeyboardButton("🗑 مسح المحادثة", callback_data="action:reset")],
    ])


def trim_history(history: list[types.Content]) -> list[types.Content]:
    if len(history) > MAX_HISTORY_MESSAGES:
        history = history[-MAX_HISTORY_MESSAGES:]
    while history and history[0].role != "user":
        history = history[1:]
    return history


def split_text_smart(text: str, limit: int = PAGE_LIMIT) -> list[str]:
    if len(text) <= limit:
        return [text]
    pages = []
    remaining = text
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

    def save_fenced(match):
        idx = len(code_blocks)
        code = match.group(1).rstrip("\n")
        code_blocks.append(f"<pre><code>{code}</code></pre>")
        return f"\x00CB{idx}\x00"

    s = re.sub(r"```(?:[a-zA-Z0-9_+-]+)?\n?(.*?)```", save_fenced, s, flags=re.DOTALL)

    inline_codes: list[str] = []

    def save_inline(match):
        idx = len(inline_codes)
        inline_codes.append(f"<code>{match.group(1)}</code>")
        return f"\x00IC{idx}\x00"

    s = re.sub(r"`([^`\n]+)`", save_inline, s)

    s = re.sub(r"^#{1,3}[ \t]+(.+)$", r"<b>\1</b>", s, flags=re.MULTILINE)
    s = re.sub(r"\*\*([^\n*]+?)\*\*", r"<b>\1</b>", s)
    s = re.sub(r"^[ \t]*[\*\-][ \t]+", "• ", s, flags=re.MULTILINE)

    for idx, val in enumerate(inline_codes):
        s = s.replace(f"\x00IC{idx}\x00", val)
    for idx, val in enumerate(code_blocks):
        s = s.replace(f"\x00CB{idx}\x00", val)
    return s


def format_gemini_error(err: Exception) -> str:
    msg = str(err).lower()
    if "429" in msg or "quota" in msg or "resource_exhausted" in msg:
        return "تجاوزت الحد تاع الاستخدام دروك (Quota). استنى شوية وعاود جرّب."
    if "404" in msg or "not_found" in msg:
        return "اسم الموديل ما راهوش متوفر. تأكد من GEMINI_MODEL في Render."
    if "401" in msg or "403" in msg or "api_key" in msg or "permission_denied" in msg:
        return "كاين مشكل في صلاحية GEMINI_API_KEY."
    if "400" in msg or "invalid_argument" in msg:
        return "الطلب ولا نوع الملف ما قبلوش الموديل."
    if "503" in msg or "unavailable" in msg or "overloaded" in msg:
        return "السيرفر تاع Gemini راهو مضغوط شوية، عاود جرّب مبعد ثواني."
    return "صرى خطأ كي عيطنا لـ Gemini. عاود جرّب ولا شوف Render Logs."


async def safe_send_page(update: Update, text: str, use_html: bool = False):
    parse_mode = ParseMode.HTML if use_html else None
    payload = markdown_to_telegram_html(text) if use_html else text
    for attempt in range(2):
        try:
            return await update.message.reply_text(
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
                return await update.message.reply_text(text, disable_web_page_preview=True)
            raise


async def safe_edit_page(msg, text: str, use_html: bool = False) -> bool:
    parse_mode = ParseMode.HTML if use_html else None
    payload = markdown_to_telegram_html(text) if use_html else text
    for attempt in range(2):
        try:
            await msg.edit_text(
                payload,
                parse_mode=parse_mode,
                disable_web_page_preview=True,
            )
            return True
        except RetryAfter as e:
            if attempt == 0:
                await asyncio.sleep(float(e.retry_after) + 0.5)
                continue
            return False
        except BadRequest as e:
            err_l = str(e).lower()
            if "message is not modified" in err_l:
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


def format_uptime(seconds: float) -> str:
    s = int(seconds)
    days, rem = divmod(s, 86400)
    hours, rem = divmod(rem, 3600)
    mins, secs = divmod(rem, 60)
    parts = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if mins:
        parts.append(f"{mins}m")
    parts.append(f"{secs}s")
    return " ".join(parts)


async def download_tg_bytes(file_obj) -> bytes:
    tg_file = await file_obj.get_file()
    bio = io.BytesIO()
    await tg_file.download_to_memory(out=bio)
    return bio.getvalue()


async def extract_media_from_message(msg) -> tuple[list[types.Part], str | None, str | None]:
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
        mime = getattr(media, "mime_type", None) or ("audio/ogg" if msg.voice else "audio/mpeg")
        data = await download_tg_bytes(media)
        return [types.Part.from_bytes(data=data, mime_type=mime)], "فويس", None

    if msg.document:
        doc = msg.document
        if doc.file_size and doc.file_size > MAX_FILE_MB * 1024 * 1024:
            return [], None, f"الملف كبير بزاف (الحد الأقصى {MAX_FILE_MB}MB)."
        file_name = doc.file_name or "file"
        ext = os.path.splitext(file_name)[1].lower()
        mime = (doc.mime_type or "").lower()
        data = await download_tg_bytes(doc)

        if mime == "application/pdf" or mime.startswith("image/") or mime.startswith("audio/"):
            return [types.Part.from_bytes(data=data, mime_type=mime)], f"ملف ({file_name})", None
        if ext in TEXT_FILE_EXTENSIONS or mime.startswith("text/"):
            text_content = data.decode("utf-8", errors="replace")
            truncated_note = ""
            if len(text_content) > MAX_TEXT_FILE_CHARS:
                text_content = text_content[:MAX_TEXT_FILE_CHARS]
                truncated_note = "\n[ملاحظة: تقصّت باقية الملف خاطر طويل بزاف]"
            prompt_text = f"--- محتوى {file_name} ---\n{text_content}{truncated_note}"
            return [types.Part.from_text(text=prompt_text)], f"ملف ({file_name})", None
        return [], None, "هاد النوع تاع الملفات ما يدعموش البوت دروك. ابعث PDF، تصويرة، فويس، ولا ملف نصي/كود."

    return [], None, None


# ----------------- محرك Gemini (Streaming + Inline) -----------------
def ask_gemini_once(prompt: str) -> str:
    config = types.GenerateContentConfig(
        system_instruction=f"{BASE_DARJA_INSTRUCTION}\n\n{MODES['fast']['prompt']}",
        temperature=MODES["fast"]["temp"],
    )
    resp = client.models.generate_content(
        model=GEMINI_MODEL,
        contents=prompt,
        config=config,
    )
    return (resp.text or "").strip() or "ما رجّعليش الموديل حتى رد."


async def stream_gemini_reply(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    conv_key: tuple[int, int],
    request_parts: list[types.Part],
    history_user_text: str,
    thinking_msg,
):
    user = update.effective_user
    if not user or not update.message:
        return

    async with get_conv_lock(conv_key):
        mode_key = get_user_mode(user.id)
        mode_info = MODES[mode_key]
        system_prompt = f"{BASE_DARJA_INSTRUCTION}\n\n{mode_info['prompt']}"

        history = list(conv_history.get(conv_key, []))
        contents = history + [types.Content(role="user", parts=request_parts)]
        config = types.GenerateContentConfig(
            system_instruction=system_prompt,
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
                    model=GEMINI_MODEL,
                    contents=contents,
                    config=config,
                )
                for chunk in stream:
                    if stop_event.is_set():
                        break
                    try:
                        chunk_text = chunk.text or ""
                    except ValueError:
                        chunk_text = ""
                    if chunk_text:
                        loop.call_soon_threadsafe(queue.put_nowait, ("chunk", chunk_text))
                loop.call_soon_threadsafe(queue.put_nowait, ("done", None))
            except Exception as exc:
                loop.call_soon_threadsafe(queue.put_nowait, ("error", exc))

        threading.Thread(target=worker, daemon=True).start()

        full_text = ""
        sent_messages = [thinking_msg]
        sent_raw_pages = [THINKING_TEXT]
        has_first_chunk = False
        last_edit = 0.0
        stream_error: Exception | None = None

        async def sync_pages(final: bool):
            pages = split_text_smart(full_text)
            for idx, page in enumerate(pages):
                if idx < len(sent_messages):
                    if final or page != sent_raw_pages[idx]:
                        ok = await safe_edit_page(sent_messages[idx], page, use_html=final)
                        if ok:
                            sent_raw_pages[idx] = page
                else:
                    msg = await safe_send_page(update, page, use_html=final)
                    sent_messages.append(msg)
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
                await safe_edit_page(thinking_msg, "تأخر رد Gemini بزاف. عاود جرّب.")
            else:
                await update.message.reply_text("تأخر رد Gemini بزاف وما كملش. عاود جرّب.")
            return
        finally:
            stop_event.set()

        if stream_error is not None:
            logger.error("Gemini error (%s): %s", type(stream_error).__name__, stream_error)
            if not has_first_chunk:
                await safe_edit_page(thinking_msg, format_gemini_error(stream_error))
            return

        if not full_text.strip():
            await safe_edit_page(thinking_msg, "ما رجّعليش الموديل حتى رد.")
            return

        await sync_pages(final=True)

        # نحفظ نسخة نصية خفيفة باش يبقى البوت سريع والـ RAM قليلة
        safe_hist_user = history_user_text[:2000]
        history.append(
            types.Content(role="user", parts=[types.Part.from_text(text=safe_hist_user)])
        )
        history.append(
            types.Content(role="model", parts=[types.Part.from_text(text=full_text)])
        )
        conv_history[conv_key] = trim_history(history)


# ----------------- Inline Mode (@ASK2LEX_bot) -----------------
async def handle_inline_query(update: Update, context: ContextTypes.DEFAULT_TYPE):
    inline_query = update.inline_query
    user = update.effective_user
    if not inline_query or not user:
        return

    if not is_allowed(user.id):
        await inline_query.answer([], cache_time=5, is_personal=True)
        return

    bot_username = get_bot_username(context)
    q = (inline_query.query or "").strip()
    if not q:
        results = [
            InlineQueryResultArticle(
                id="help",
                title=f"اكتب سؤالك بعد @{bot_username}",
                description=f"مثال: @{bot_username} واش حوالك؟",
                input_message_content=InputTextMessageContent(
                    message_text=f"اكتب سؤالك بعد @{bot_username} باش نجاوبك بالدارجة."
                ),
            )
        ]
        await inline_query.answer(results, cache_time=5, is_personal=True)
        return

    short_q = q if len(q) <= 100 else q[:97] + "..."
    bot_url = f"https://t.me/{bot_username}"
    keyboard = InlineKeyboardMarkup(
        [[InlineKeyboardButton("💬 افتح LEX", url=bot_url)]]
    )

    results = [
        InlineQueryResultArticle(
            id=str(uuid.uuid4()),
            title=f"اسقسي LEX: {short_q}",
            description="اضغط هنا باش يبعث السؤال ويجاوبك بالدارجة",
            input_message_content=InputTextMessageContent(
                message_text=f"❓ {q}\n\n{THINKING_TEXT}"
            ),
            reply_markup=keyboard,
        )
    ]
    await inline_query.answer(results, cache_time=0, is_personal=True)


async def handle_chosen_inline_result(update: Update, context: ContextTypes.DEFAULT_TYPE):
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
    keyboard = InlineKeyboardMarkup(
        [[InlineKeyboardButton("💬 افتح LEX", url=bot_url)]]
    )

    try:
        answer = await asyncio.to_thread(ask_gemini_once, q)
    except Exception as e:
        logger.error("Inline Gemini error (%s): %s", type(e).__name__, e)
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
            reply_markup=keyboard,
            disable_web_page_preview=True,
        )
    except BadRequest:
        try:
            await context.bot.edit_message_text(
                inline_message_id=chosen.inline_message_id,
                text=full_plain,
                reply_markup=keyboard,
                disable_web_page_preview=True,
            )
        except TelegramError as err:
            logger.warning("Inline edit failed: %s", err)
    except TelegramError as err:
        logger.warning("Inline edit failed: %s", err)


# ----------------- معالجة الرسائل والـ Reply -----------------
async def process_message(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    forced_text: str | None = None,
):
    user = update.effective_user
    chat = update.effective_chat
    msg = update.message
    if not user or not chat or not msg:
        return

    is_group = chat.type != ChatType.PRIVATE
    if forced_text is None and not should_respond_in_chat(update, context):
        return

    if not is_allowed(user.id):
        logger.warning("Unauthorized access attempt by user_id=%s in chat_id=%s", user.id, chat.id)
        if not is_group:
            await msg.reply_text("هاد البوت خاص.")
        return

    bot_username = get_bot_username(context)
    raw_text = forced_text if forced_text is not None else (msg.text or msg.caption or "")
    user_prompt = strip_bot_mention(raw_text, bot_username)

    has_own_media = bool(msg.photo or msg.voice or msg.audio or msg.document)
    rep = msg.reply_to_message
    has_reply_text = bool(rep and (rep.text or rep.caption))
    has_reply_media = bool(rep and (rep.photo or rep.voice or rep.audio or rep.document))
    has_valid_reply = has_reply_text or has_reply_media

    # إذا حط المستخدم غير @ASK2LEX_bot وحدها بلا سؤال وبلا Reply على ميساج
    if not user_prompt and not has_own_media and not has_valid_reply:
        await msg.reply_text(
            f"هاني هنا خويا 🇩🇿\n"
            f"• دير Reply على أي ميساج (نص، تصويرة، فويس، ولا ملف) واكتب @{bot_username}.\n"
            f"• ولا دير Reply على هاد الميساج بسؤالك وراح نخمّم ونجاوبك!"
        )
        return

    thinking_msg = await msg.reply_text(THINKING_TEXT)

    # استخراج الوسائط (من الميساج الحالي أولاً، وإلا من الميساج اللي دار عليه Reply)
    media_parts: list[types.Part] = []
    media_label: str | None = None
    media_err: str | None = None

    try:
        if has_own_media:
            media_parts, media_label, media_err = await extract_media_from_message(msg)
        elif has_reply_media:
            media_parts, media_label, media_err = await extract_media_from_message(rep)
    except Exception as exc:
        logger.error("Media download error (%s): %s", type(exc).__name__, exc)
        await safe_edit_page(thinking_msg, "صرى مشكل كي جينا نحمّلو الملف. عاود جرّب.")
        return

    if media_err:
        await safe_edit_page(thinking_msg, media_err)
        return

    # استخراج نص الميساج اللي دار عليه Reply
    reply_snippet = ""
    if has_reply_text:
        raw_rep_text = (rep.text or rep.caption or "").strip()
        if len(raw_rep_text) > MAX_REPLY_CHARS:
            raw_rep_text = raw_rep_text[:MAX_REPLY_CHARS] + "\n...[تم اختصار باقية الميساج]"
        if rep.from_user and rep.from_user.id == context.bot.id:
            reply_snippet = f"[ردّك السابق اللي دار عليه المستخدم Reply]:\n{raw_rep_text}"
        elif rep.via_bot and rep.via_bot.id == context.bot.id:
            reply_snippet = f"[رد @{bot_username} السابق اللي دار عليه المستخدم Reply]:\n{raw_rep_text}"
        else:
            reply_snippet = f"[الميساج اللي دار عليه المستخدم Reply]:\n{raw_rep_text}"

    # تجميع الطلب النهائي لـ Gemini
    if user_prompt and reply_snippet:
        final_text = f"{reply_snippet}\n\n[السؤال تاع المستخدم]:\n{user_prompt}"
    elif reply_snippet:
        if media_label == "تصويرة":
            final_text = f"{reply_snippet}\n\nشوف هاد التصويرة وهاد الميساج، خمّم مليح وجاوب بالدارجة الجزائرية برك."
        elif media_label == "فويس":
            final_text = f"{reply_snippet}\n\nاسمع هاد الفويس واقرا الميساج، وخمّم وجاوب بالدارجة الجزائرية برك."
        elif media_label:
            final_text = f"{reply_snippet}\n\nشوف هاد ال{media_label} وهاد الميساج، ولخّص ولا جاوب بالدارجة الجزائرية برك."
        else:
            final_text = f"{reply_snippet}\n\nاقرا هاد الميساج وخمّم فيه مليح، وجاوب عليه ولا اشرحو بالدارجة الجزائرية برك."
    elif user_prompt:
        final_text = user_prompt
    else:
        if media_label == "تصويرة":
            final_text = "شوف هاد التصويرة واشرحلي واش فيها بالدارجة الجزائرية برك."
        elif media_label == "فويس":
            final_text = "اسمع هاد الفويس وجاوب عليه ديريكت بالدارجة الجزائرية فقط، حتى لو كان يهدر بلغة أخرى."
        else:
            final_text = f"اقرا هاد ال{media_label or 'ملف'} ولخّصلي أهم واش فيه بالدارجة الجزائرية برك."

    request_parts = media_parts + [types.Part.from_text(text=final_text)]
    if media_label:
        hist_text = f"[{media_label}] {user_prompt or (reply_snippet[:200] if reply_snippet else 'تحليل')}"
    else:
        hist_text = final_text

    conv_key = (chat.id, user.id)
    await stream_gemini_reply(update, context, conv_key, request_parts, hist_text, thinking_msg)


async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await process_message(update, context)


async def ask_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message:
        return
    raw = update.message.text or ""
    cleaned = re.sub(r"^/ask(?:@[A-Za-z0-9_]+)?\s*", "", raw, flags=re.IGNORECASE).strip()
    await process_message(update, context, forced_text=cleaned)


# ----------------- الأوامر -----------------
async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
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


async def mode_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or not update.message or not is_allowed(user.id):
        return
    mode_key = get_user_mode(user.id)
    await update.message.reply_text(
        f"الوضع الحالي: {MODES[mode_key]['label']}\nخيّر الوضع اللي يعجبك (كامل بالدارجة الجزائرية):",
        reply_markup=build_mode_keyboard(mode_key),
    )


async def reset_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat or not update.message or not is_allowed(user.id):
        return
    conv_key = (chat.id, user.id)
    async with get_conv_lock(conv_key):
        conv_history.pop(conv_key, None)
    await update.message.reply_text("مسحتلك الهدرة القديمة، تقدر تبدا من جديد.")


async def status_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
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


async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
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


async def post_init(app: Application):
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
            & (filters.TEXT | filters.PHOTO | filters.VOICE | filters.AUDIO | filters.Document.ALL)
            & ~filters.COMMAND,
            handle_message,
        )
    )

    logger.info(
        "Bot started (darja-only + inline + reply) with model=%s, default_mode=%s",
        GEMINI_MODEL,
        DEFAULT_MODE,
    )
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
