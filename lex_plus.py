"""إضافات للبوت: حطو حدا bot.py وشغّل: python lex_plus.py"""
import importlib
import json
import os
import sqlite3
import time
from collections import defaultdict, deque
from datetime import date

from google.genai import types
from telegram import Update
from telegram.ext import TypeHandler

# اسم الملف الأصلي بلا .py
b = importlib.import_module(os.getenv("BOT_MODULE", "bot"))

ENABLE_SEARCH = os.getenv("ENABLE_SEARCH", "true").lower() == "true"
FALLBACK_MODEL = os.getenv("GEMINI_FALLBACK_MODEL", "").strip()
RATE_LIMIT = int(os.getenv("RATE_LIMIT_PER_MIN", "10"))
DB_PATH = os.getenv("DB_PATH", "lex.db")


# ---------- 1) بحث Google + إعادة المحاولة + موديل احتياطي ----------
def is_transient(err: Exception) -> bool:
    msg = str(err).lower()
    return any(k in msg for k in ("429", "503", "unavailable", "overloaded", "resource_exhausted"))


class SmartModels:
    def __init__(self, real):
        self.real = real

    def plan(self, model, config):
        """ثلاث محاولات: عادية، عاود، ثم موديل احتياطي بلا بحث."""
        base = config.model_copy(update={
            "system_instruction": f"{config.system_instruction}\nتاريخ اليوم: {date.today()}."
        })
        search = base
        if ENABLE_SEARCH:
            search = base.model_copy(update={
                "tools": [types.Tool(google_search=types.GoogleSearch())]
            })
        return [(model, search), (model, search), (FALLBACK_MODEL or model, base)]

    def generate_content(self, model, contents, config):
        attempts = self.plan(model, config)
        for i, (m, cfg) in enumerate(attempts):
            try:
                return self.real.generate_content(model=m, contents=contents, config=cfg)
            except Exception as e:
                if i == len(attempts) - 1 or not is_transient(e):
                    raise
                time.sleep(2 * (i + 1))

    def generate_content_stream(self, model, contents, config):
        attempts = self.plan(model, config)
        for i, (m, cfg) in enumerate(attempts):
            started = False
            try:
                for chunk in self.real.generate_content_stream(model=m, contents=contents, config=cfg):
                    started = started or bool(chunk.text)
                    yield chunk
                return
            except Exception as e:
                if started:
                    # الكود الأصلي كان يسكت هنا ويخلي الرد مقطوع
                    b.logger.error("Stream cut: %s", e)
                    yield _Chunk("\n\n⚠️ الرد تقطع، عاود اسقسي.")
                    return
                if i == len(attempts) - 1 or not is_transient(e):
                    raise
                time.sleep(2 * (i + 1))


class _Chunk:
    def __init__(self, text):
        self.text = text


class SmartClient:
    def __init__(self, real):
        self.models = SmartModels(real.models)
        self._real = real


# ---------- 2) الذاكرة تبقى حتى بعد إعادة التشغيل ----------
db = sqlite3.connect(DB_PATH)
db.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")


def db_set(key: str, value):
    with db:
        if value is None:
            db.execute("DELETE FROM kv WHERE k=?", (key,))
        else:
            db.execute("REPLACE INTO kv VALUES (?,?)", (key, json.dumps(value, ensure_ascii=False)))


class History(dict):
    def __setitem__(self, key, contents):
        super().__setitem__(key, contents)
        db_set(f"h:{key[0]}:{key[1]}", [[c.role, c.parts[0].text] for c in contents])

    def pop(self, key, default=None):
        db_set(f"h:{key[0]}:{key[1]}", None)
        return super().pop(key, default)


class Modes(dict):
    def __setitem__(self, user_id, mode):
        super().__setitem__(user_id, mode)
        db_set(f"m:{user_id}", mode)


history, modes = History(), Modes()
for k, v in db.execute("SELECT k, v FROM kv").fetchall():
    kind, *ids = k.split(":")
    if kind == "h":
        dict.__setitem__(history, (int(ids[0]), int(ids[1])), [
            types.Content(role=role, parts=[types.Part.from_text(text=text)])
            for role, text in json.loads(v)
        ])
    else:
        dict.__setitem__(modes, int(ids[0]), json.loads(v))


# ---------- 3) حماية من السبام ----------
hits: dict[int, deque] = defaultdict(deque)
original_process = b.process_message


async def limited_process(update, context, forced_text=None):
    user, msg = update.effective_user, update.message
    wants_reply = forced_text is not None or b.should_respond_in_chat(update, context)
    if user and msg and wants_reply and b.is_allowed(user.id):
        now = time.monotonic()
        q = hits[user.id]
        while q and now - q[0] > 60:
            q.popleft()
        if len(q) >= RATE_LIMIT:
            await msg.reply_text("بالعقل خويا 😅 استنى دقيقة وعاود.")
            return
        q.append(now)
    await original_process(update, context, forced_text)


# ---------- 5) Guest Mode + رسالة Inline الفارغة ----------
original_inline = b.handle_inline_query


async def inline_query(update, context):
    q, user = update.inline_query, update.effective_user
    if q and user and not q.query.strip() and b.is_allowed(user.id):
        await q.answer([b.InlineQueryResultArticle(
            id="help", title="سقسي واش حاب",
            input_message_content=b.InputTextMessageContent("سقسي واش حاب 👇"),
        )], cache_time=0, is_personal=True)
        return
    await original_inline(update, context)


async def guest(update, context):
    gm = update.api_kwargs.get("guest_message") or getattr(update, "guest_message", None)
    if not gm:
        return
    if not isinstance(gm, dict):
        gm = gm.to_dict()
    user_id = (gm.get("from") or {}).get("id")
    if not user_id or not b.is_allowed(user_id):
        return
    now, q = time.monotonic(), hits[user_id]
    while q and now - q[0] > 60:
        q.popleft()
    if len(q) >= RATE_LIMIT:
        return
    q.append(now)

    name = b.get_bot_username(context)
    text = b.strip_bot_mention(gm.get("text") or gm.get("caption") or "", name)
    rep = gm.get("reply_to_message") or {}
    quoted = rep.get("text") or rep.get("caption") or ""
    if quoted:
        text = f"[الميساج اللي دار عليه Reply]:\n{quoted}\n\n{text}"
    if not text.strip():
        answer = "سقسي واش حاب 👇"
    else:
        try:
            answer = await b.asyncio.to_thread(b.ask_gemini_once, text)
        except Exception as e:
            b.logger.error("Guest error: %s", e)
            answer = b.format_gemini_error(e)

    await context.bot.do_api_request("answerGuestQuery", api_kwargs={
        "guest_query_id": gm["guest_query_id"],
        "result": {
            "type": "article", "id": "g", "title": "LEX",
            "input_message_content": {"message_text": answer[:4000]},
        },
    })


# ---------- 6) Secretary Mode: ‏Reply بلا اسم البوت في المحادثات الخاصة ----------
PREFIX = "🤖 LEX:\n"


async def secretary(update, context):
    msg = update.business_message
    if msg:
        b.logger.info("SECRETARY: message received, is_reply=%s", bool(msg.reply_to_message))
    if not msg or not msg.from_user or msg.via_bot or msg.sender_business_bot:
        return
    text, rep = msg.text or msg.caption or "", msg.reply_to_message
    if not text:
        return
    name = b.get_bot_username(context)
    to_lex = bool(rep) and (
        (rep.via_bot and rep.via_bot.id == context.bot.id)
        or (rep.sender_business_bot and rep.sender_business_bot.id == context.bot.id)
        or (rep.text or "").startswith(PREFIX)
    )
    if not to_lex and not b.is_mentioning_bot(msg, name):
        return  # باقي الرسائل ما تروحش لـ Gemini
    conn = await context.bot.get_business_connection(msg.business_connection_id)
    if not b.is_allowed(conn.user.id):
        return
    now, q = time.monotonic(), hits[msg.from_user.id]
    while q and now - q[0] > 60:
        q.popleft()
    if len(q) >= RATE_LIMIT:
        return
    q.append(now)

    prompt = b.strip_bot_mention(text, name)
    quoted = (rep.text or rep.caption or "") if rep else ""
    if quoted:
        prompt = f"[الميساج اللي دار عليه Reply]:\n{quoted}\n\n[الرد]:\n{prompt}"
    key = (msg.chat.id, conn.user.id)
    old = list(history.get(key, []))
    past = "\n".join(f"{c.role}: {c.parts[0].text}" for c in old)
    full = f"[الهدرة اللي فاتت]:\n{past}\n\n[الجديد]:\n{prompt}" if past else prompt
    try:
        answer = await b.asyncio.to_thread(b.ask_gemini_once, full)
        history[key] = b.trim_history(old + [
            types.Content(role=r, parts=[types.Part.from_text(text=t[:2000])])
            for r, t in (("user", prompt), ("model", answer))
        ])
    except Exception as e:
        b.logger.error("Secretary error: %s", e)
        answer = b.format_gemini_error(e)
    await context.bot.send_message(
        msg.chat.id, PREFIX + answer[:3900],
        business_connection_id=msg.business_connection_id,
        reply_to_message_id=msg.message_id,
    )


# ---------- 4) معالج أخطاء عام ----------
original_post_init = b.post_init


async def on_error(update, context):
    b.logger.error("Unhandled error", exc_info=context.error)


async def post_init(app):
    app.add_error_handler(on_error)
    app.add_handler(TypeHandler(Update, guest), group=1)
    app.add_handler(TypeHandler(Update, secretary), group=2)
    await original_post_init(app)


b.client = SmartClient(b.client)
b.conv_history = history
b.user_modes = modes
b.process_message = limited_process
b.post_init = post_init
b.handle_inline_query = inline_query

if __name__ == "__main__":
    b.main()
