import asyncio
import logging
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from dotenv import load_dotenv
from google import genai
from telegram import Update
from telegram.constants import ChatAction
from telegram.ext import Application, CommandHandler, ContextTypes, MessageHandler, filters

load_dotenv()

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
# منع ظهور رابط تلجرام (وتوكن البوت) في Render Logs
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("telegram").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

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

client = genai.Client(api_key=GEMINI_API_KEY)
user_chats = {}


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


def is_allowed(user_id: int) -> bool:
    if not ALLOWED_USER_IDS:
        return True
    return user_id in ALLOWED_USER_IDS


def get_or_create_chat(user_id: int):
    if user_id not in user_chats:
        user_chats[user_id] = client.chats.create(model=GEMINI_MODEL)
    return user_chats[user_id]


def ask_gemini(user_id: int, prompt: str) -> str:
    chat = get_or_create_chat(user_id)
    response = chat.send_message(prompt)
    return response.text or "ما رجّعليش الموديل رد نصي."


async def send_long_message(update: Update, text: str, chunk_size: int = 4000):
    for i in range(0, len(text), chunk_size):
        await update.message.reply_text(text[i : i + chunk_size])


async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or not update.message:
        return
    if not is_allowed(user.id):
        await update.message.reply_text("ما عندكش صلاحية باش تستعمل هاد البوت.")
        return

    await update.message.reply_text(
        "سلام! البوت مربوط بـ Gemini.\n"
        "ابعثلي أي سؤال، واستعمل /reset إذا حبيت تبدأ محادثة جديدة."
    )


async def reset_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or not update.message or not is_allowed(user.id):
        return

    user_chats.pop(user.id, None)
    await update.message.reply_text("تم مسح المحادثة السابقة، تقدر تبدأ من جديد.")


async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or not update.message or not update.message.text:
        return

    if not is_allowed(user.id):
        logger.warning("Unauthorized access attempt by user_id=%s", user.id)
        await update.message.reply_text("هذا البوت خاص.")
        return

    user_text = update.message.text.strip()
    await context.bot.send_chat_action(
        chat_id=update.effective_chat.id, action=ChatAction.TYPING
    )

    try:
        reply_text = await asyncio.to_thread(ask_gemini, user.id, user_text)
        await send_long_message(update, reply_text)
    except Exception as e:
        logger.exception("Gemini error: %s", e)
        await update.message.reply_text(
            "صرى خطأ أثناء الاتصال بـ Gemini. تأكد من الـ API Key واسم الموديل أو حاول مرة أخرى."
        )


def main():
    threading.Thread(target=start_health_server, daemon=True).start()

    app = Application.builder().token(TELEGRAM_BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("reset", reset_cmd))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))

    logger.info("Bot started with model: %s", GEMINI_MODEL)
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
