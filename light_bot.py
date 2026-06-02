"""
L ɪ ɢ ʜ ᴛ Bot — Multi-Token Telegram Spambot
Requirements: pip install python-telegram-bot
Set env vars: BOT_TOKEN, BOT_TOKEN_2, BOT_TOKEN_3
"""

import asyncio
import logging
import os
import sqlite3
from datetime import datetime, timedelta

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update, Bot
from telegram.constants import ParseMode
from telegram.error import RetryAfter, TimedOut, NetworkError
from telegram.ext import Application, CommandHandler, ContextTypes

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

ALL_TOKENS = [t for t in [
    os.environ.get("BOT_TOKEN", ""),
    os.environ.get("BOT_TOKEN_2", ""),
    os.environ.get("BOT_TOKEN_3", ""),
    os.environ.get("BOT_TOKEN_4", ""),
    os.environ.get("BOT_TOKEN_5", ""),
    os.environ.get("BOT_TOKEN_6", ""),
    os.environ.get("BOT_TOKEN_7", ""),
    os.environ.get("BOT_TOKEN_8", ""),
    os.environ.get("BOT_TOKEN_9", ""),
    os.environ.get("BOT_TOKEN_10", ""),
    os.environ.get("BOT_TOKEN_11", ""),
] if t]

OWNER_USERNAMES = {"light_speedy", "light_speedi"}
DB_PATH      = "light_bot.db"
GROUP_LINK   = "https://t.me/midnight_chatclub"
CHANNEL_LINK = "https://t.me/anonymous_rides"
OWNER_DM     = "https://t.me/light_speedy"

spam_tasks:    dict[int, list[asyncio.Task]] = {}
spam_counters: dict[int, int]               = {}
spam_session_count: dict[int, int]          = {}


def init_db():
    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS approved_users (
            user_id INTEGER PRIMARY KEY, username TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS premium_users (
            user_id INTEGER PRIMARY KEY, username TEXT, expiry TEXT
        )
    """)
    con.commit()
    con.close()


def is_owner(user) -> bool:
    return bool(user.username) and user.username.lower() in OWNER_USERNAMES


def is_approved(user_id: int) -> bool:
    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    cur.execute("SELECT 1 FROM approved_users WHERE user_id = ?", (user_id,))
    r = cur.fetchone()
    con.close()
    return r is not None


def is_premium(user) -> bool:
    if is_owner(user):
        return True
    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    cur.execute("SELECT expiry FROM premium_users WHERE user_id = ?", (user.id,))
    row = cur.fetchone()
    con.close()
    if not row:
        return False
    return datetime.utcnow() < datetime.fromisoformat(row[0])


def get_premium_days_left(user) -> int:
    if is_owner(user):
        return -1
    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    cur.execute("SELECT expiry FROM premium_users WHERE user_id = ?", (user.id,))
    row = cur.fetchone()
    con.close()
    if not row:
        return 0
    delta = datetime.fromisoformat(row[0]) - datetime.utcnow()
    return max(0, delta.days)


def add_approved(user_id: int, username: str):
    con = sqlite3.connect(DB_PATH)
    con.execute("INSERT OR REPLACE INTO approved_users VALUES (?,?)", (user_id, username))
    con.commit(); con.close()


def remove_approved(user_id: int):
    con = sqlite3.connect(DB_PATH)
    con.execute("DELETE FROM approved_users WHERE user_id=?", (user_id,))
    con.commit(); con.close()


def set_premium(user_id: int, username: str, days: int):
    expiry = (datetime.utcnow() + timedelta(days=days)).isoformat()
    con = sqlite3.connect(DB_PATH)
    con.execute("INSERT OR REPLACE INTO premium_users VALUES (?,?,?)", (user_id, username, expiry))
    con.commit(); con.close()


def cancel_premium(user_id: int):
    con = sqlite3.connect(DB_PATH)
    con.execute("DELETE FROM premium_users WHERE user_id=?", (user_id,))
    con.commit(); con.close()


def find_user_in_db(username: str):
    u = username.lstrip("@").lower()
    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    for tbl in ("approved_users", "premium_users"):
        cur.execute(f"SELECT user_id, username FROM {tbl} WHERE lower(username)=?", (u,))
        row = cur.fetchone()
        if row:
            con.close()
            return row
    con.close()
    return None


async def _worker(bot: Bot, chat_id: int, message: str, label: str):
    """Single infinite sender — retries on every Telegram error."""
    while True:
        try:
            await bot.send_message(chat_id=chat_id, text=message)
            spam_counters[chat_id] = spam_counters.get(chat_id, 0) + 1
        except asyncio.CancelledError:
            return
        except RetryAfter as e:
            wait = e.retry_after + 0.1
            logger.info(f"[{label}] FloodWait {wait:.1f}s")
            await asyncio.sleep(wait)
            continue
        except (TimedOut, NetworkError):
            await asyncio.sleep(1.0)
            continue
        except Exception as e:
            logger.warning(f"[{label}] {e}")
            await asyncio.sleep(0.5)
            continue
        await asyncio.sleep(0.05)


async def _status_updater(bot: Bot, chat_id: int, msg_id: int):
    """Edits the status message every 8 seconds with live count."""
    while True:
        try:
            await asyncio.sleep(8)
            count = spam_counters.get(chat_id, 0)
            bots_active = len(ALL_TOKENS)
            await bot.edit_message_text(
                chat_id=chat_id,
                message_id=msg_id,
                text=(
                    f"📨 *Spam running — {bots_active} bot(s) active*\n"
                    f"✅ Total sent: `{count}`\n"
                    f"_Auto-resumes after Telegram rate limits_\n\n"
                    f"Use /stop to end."
                ),
                parse_mode=ParseMode.MARKDOWN,
            )
        except asyncio.CancelledError:
            return
        except Exception:
            pass


async def _spam_master(chat_id: int, message: str, status_msg_id: int, session_id: int):
    """
    Launches workers for every available bot token simultaneously.
    Each bot gets 10 parallel workers = up to 30 workers total (3 tokens × 10 workers).
    Targets ~10 msg/s per session.
    """
    all_tasks: list[asyncio.Task] = []

    for idx, token in enumerate(ALL_TOKENS):
        bot = Bot(token=token)
        for w in range(10):
            label = f"S{session_id}-Bot{idx+1}-W{w}"
            all_tasks.append(asyncio.create_task(_worker(bot, chat_id, message, label)))

    primary_bot = Bot(token=ALL_TOKENS[0])
    all_tasks.append(asyncio.create_task(_status_updater(primary_bot, chat_id, status_msg_id)))

    try:
        await asyncio.gather(*all_tasks)
    except asyncio.CancelledError:
        for t in all_tasks:
            t.cancel()
        await asyncio.gather(*all_tasks, return_exceptions=True)


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    keyboard = [
        [InlineKeyboardButton("👤 Contact Owner", url=OWNER_DM)],
        [
            InlineKeyboardButton("💬 Group", url=GROUP_LINK),
            InlineKeyboardButton("📢 Channel", url=CHANNEL_LINK),
        ],
        [InlineKeyboardButton("➕ Add Me to Group",
            url=f"https://t.me/{context.bot.username}?startgroup=true")],
    ]
    await update.message.reply_text(
        "✦ Hey, this is *L ɪ ɢ ʜ ᴛ* bot ✦\n\n"
        "I'm here to make things easier for you.\n"
        "Tap below to connect with the owner or join the community.",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup(keyboard),
    )


async def cmd_premium_info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    keyboard = [[InlineKeyboardButton("👤 Contact Owner", url=OWNER_DM)]]
    await update.message.reply_text(
        "✦ *L ɪ ɢ ʜ ᴛ Premium* ✦\n\n"
        "Unlock the full power of this bot with a Premium membership.\n\n"
        "『 *Plan* 』\n"
        "› *₹10* — 1 Month Premium Access\n\n"
        "『 *What you get* 』\n"
        "› Use `/sm` to broadcast messages\n"
        "› Use `/stop` to halt broadcasts\n"
        "› Priority support from the owner\n\n"
        "_To purchase, contact the owner directly._",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup(keyboard),
    )


async def cmd_profile(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if is_owner(user):
        text = (
            f"✦ *Profile* ✦\n\n"
            f"👤 Name: {user.full_name}\n"
            f"🔖 Username: @{user.username or 'N/A'}\n\n"
            f"🌟 *Status:* Owner — Lifetime Premium"
        )
    elif is_premium(user):
        days = get_premium_days_left(user)
        text = (
            f"✦ *Profile* ✦\n\n"
            f"👤 Name: {user.full_name}\n"
            f"🔖 Username: @{user.username or 'N/A'}\n\n"
            f"💎 *Status:* Premium\n"
            f"⏳ *Expires in:* {days} day(s)"
        )
    else:
        text = (
            f"✦ *Profile* ✦\n\n"
            f"👤 Name: {user.full_name}\n"
            f"🔖 Username: @{user.username or 'N/A'}\n\n"
            f"🔓 *Status:* Free User\n"
            f"_Use /premium to upgrade._"
        )
    await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN)


async def cmd_sm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not (is_owner(user) or is_approved(user.id) or is_premium(user)):
        await update.message.reply_text(
            "⛔ You are not authorized.\nContact the owner to get access."
        )
        return

    if not context.args:
        await update.message.reply_text("Usage: /sm <message>")
        return

    message_text = " ".join(context.args)
    chat_id = update.effective_chat.id

    if chat_id not in spam_tasks:
        spam_tasks[chat_id] = []
        spam_counters[chat_id] = 0
        spam_session_count[chat_id] = 0

    spam_session_count[chat_id] += 1
    session_id = spam_session_count[chat_id]
    active = len([t for t in spam_tasks[chat_id] if not t.done()])

    status_msg = await update.message.reply_text(
        f"📨 *Session #{session_id} started — {len(ALL_TOKENS)} bot(s)*\n"
        f"💬 Message: `{message_text}`\n"
        f"🔁 Active sessions: `{active + 1}`\n"
        f"✅ Total sent so far: `{spam_counters[chat_id]}`\n\n"
        f"Use /stop to end ALL sessions.",
        parse_mode=ParseMode.MARKDOWN,
    )

    task = asyncio.create_task(
        _spam_master(chat_id, message_text, status_msg.message_id, session_id)
    )
    spam_tasks[chat_id].append(task)


async def cmd_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not (is_owner(user) or is_approved(user.id) or is_premium(user)):
        await update.message.reply_text("⛔ You are not authorized.")
        return

    chat_id = update.effective_chat.id
    tasks = spam_tasks.get(chat_id, [])
    active = [t for t in tasks if not t.done()]

    if not active:
        await update.message.reply_text("ℹ️ No active spam to stop.")
        return

    for t in active:
        t.cancel()
    await asyncio.gather(*active, return_exceptions=True)

    spam_tasks[chat_id] = []
    final = spam_counters.pop(chat_id, 0)
    spam_session_count.pop(chat_id, None)

    await update.message.reply_text(
        f"🛑 *All spam stopped!*\n"
        f"📊 Sessions cancelled: `{len(active)}`\n"
        f"✅ Total messages sent: `{final}`",
        parse_mode=ParseMode.MARKDOWN,
    )


async def cmd_aprov(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not is_owner(user):
        await update.message.reply_text("⛔ Only bot owners can use this command.")
        return
    if not context.args:
        await update.message.reply_text("Usage: /aprov @username (or reply to their message)")
        return
    target_username = context.args[0].lstrip("@")
    if update.message.reply_to_message:
        tu = update.message.reply_to_message.from_user
        add_approved(tu.id, tu.username or target_username)
        await update.message.reply_text(f"✅ @{tu.username or target_username} approved.")
    else:
        row = find_user_in_db(target_username)
        if row:
            add_approved(row[0], row[1])
            await update.message.reply_text(f"✅ @{target_username} approved.")
        else:
            await update.message.reply_text(
                f"⚠️ @{target_username} not found. Ask them to /start the bot first, then reply to their message."
            )


async def cmd_dprov(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not is_owner(user):
        await update.message.reply_text("⛔ Only bot owners can use this command.")
        return
    if not context.args:
        await update.message.reply_text("Usage: /dprov @username (or reply to their message)")
        return
    target_username = context.args[0].lstrip("@")
    if update.message.reply_to_message:
        tu = update.message.reply_to_message.from_user
        remove_approved(tu.id)
        await update.message.reply_text(f"✅ @{tu.username or target_username} removed.")
    else:
        row = find_user_in_db(target_username)
        if row:
            remove_approved(row[0])
            await update.message.reply_text(f"✅ @{target_username} removed.")
        else:
            await update.message.reply_text(f"⚠️ @{target_username} not found.")


async def cmd_givepremium(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not is_owner(user):
        await update.message.reply_text("⛔ Only bot owners can use this command.")
        return
    if len(context.args) < 2:
        await update.message.reply_text("Usage: /givepremium @username <days>")
        return
    target_username = context.args[0].lstrip("@")
    try:
        days = int(context.args[1])
        if days < 1: raise ValueError
    except ValueError:
        await update.message.reply_text("⚠️ Days must be a positive number.")
        return
    if update.message.reply_to_message:
        tu = update.message.reply_to_message.from_user
        set_premium(tu.id, tu.username or target_username, days)
        await update.message.reply_text(
            f"💎 Premium granted to @{tu.username or target_username} for *{days}* day(s).",
            parse_mode=ParseMode.MARKDOWN,
        )
    else:
        row = find_user_in_db(target_username)
        if row:
            set_premium(row[0], row[1], days)
            await update.message.reply_text(
                f"💎 Premium granted to @{target_username} for *{days}* day(s).",
                parse_mode=ParseMode.MARKDOWN,
            )
        else:
            await update.message.reply_text(
                f"⚠️ @{target_username} not found. Ask them to /start the bot first."
            )


async def cmd_cancelpremium(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not is_owner(user):
        await update.message.reply_text("⛔ Only bot owners can use this command.")
        return
    if not context.args:
        await update.message.reply_text("Usage: /cancelpremium @username (or reply to their message)")
        return
    target_username = context.args[0].lstrip("@")
    if update.message.reply_to_message:
        tu = update.message.reply_to_message.from_user
        cancel_premium(tu.id)
        await update.message.reply_text(f"✅ Premium cancelled for @{tu.username or target_username}.")
    else:
        row = find_user_in_db(target_username)
        if row:
            cancel_premium(row[0])
            await update.message.reply_text(f"✅ Premium cancelled for @{target_username}.")
        else:
            await update.message.reply_text(f"⚠️ @{target_username} not found.")


def main():
    import time, urllib.request
    if not ALL_TOKENS:
        raise RuntimeError("No BOT_TOKEN env vars set!")

    init_db()
    logger.info(f"Starting L ɪ ɢ ʜ ᴛ Bot with {len(ALL_TOKENS)} token(s).")

    # Kill any stale polling sessions on startup
    for token in ALL_TOKENS:
        for endpoint in ("close", "deleteWebhook?drop_pending_updates=true"):
            try:
                req = urllib.request.Request(
                    f"https://api.telegram.org/bot{token}/{endpoint}", method="POST"
                )
                urllib.request.urlopen(req, timeout=5)
            except Exception:
                pass

    logger.info("Waiting 15s for Telegram to release old sessions...")
    time.sleep(15)

    app = Application.builder().token(ALL_TOKENS[0]).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("premium", cmd_premium_info))
    app.add_handler(CommandHandler("profile", cmd_profile))
    app.add_handler(CommandHandler("sm", cmd_sm))
    app.add_handler(CommandHandler("stop", cmd_stop))
    app.add_handler(CommandHandler("aprov", cmd_aprov))
    app.add_handler(CommandHandler("dprov", cmd_dprov))
    app.add_handler(CommandHandler("givepremium", cmd_givepremium))
    app.add_handler(CommandHandler("cancelpremium", cmd_cancelpremium))

    logger.info("Bot polling started.")
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


if __name__ == "__main__":
    main()
