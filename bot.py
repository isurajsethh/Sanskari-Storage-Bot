import os
import re
import time
import uuid
import json
import sqlite3
import logging
import asyncio
import threading
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, List, Optional

from aiohttp import web
from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ContextTypes,
    filters,
)
from telegram.error import TelegramError, BadRequest, Forbidden

# ======================== LOGGING ========================
logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("SanskariFileStore")

# ======================== CONFIG ========================
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
OWNER_ID = int(os.getenv("OWNER_ID", "8283878643").strip())
STORAGE_CHANNEL_ID = int(os.getenv("STORAGE_CHANNEL_ID", "0").strip())
PREVIEW_CHANNEL_ID = int(os.getenv("PREVIEW_CHANNEL_ID", "0").strip())
PORT = int(os.getenv("PORT", "10000").strip())
BOT_USERNAME = os.getenv("BOT_USERNAME", "").strip().lstrip("@")
DB_PATH = os.getenv("DB_PATH", "sanskari_store.db").strip()

IST = timezone(timedelta(hours=5, minutes=30))

# In-memory session state for owner's /new and /search flows
OWNER_SESSIONS: Dict[int, Dict[str, Any]] = {}


# ======================== DATABASE ========================
def init_db() -> None:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS batches (
            unique_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            total_size INTEGER NOT NULL DEFAULT 0,
            file_count INTEGER NOT NULL DEFAULT 0,
            has_video INTEGER NOT NULL DEFAULT 0,
            video_duration INTEGER NOT NULL DEFAULT 0,
            preview_chat_id INTEGER,
            preview_message_id INTEGER,
            storage_message_ids TEXT NOT NULL,
            files_meta TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.commit()
    conn.close()


def db_save_batch(
    unique_id: str,
    name: str,
    total_size: int,
    file_count: int,
    has_video: int,
    video_duration: int,
    preview_chat_id: Optional[int],
    preview_message_id: Optional[int],
    storage_message_ids: List[int],
    files_meta: List[Dict[str, Any]],
) -> None:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    now_ist = datetime.now(IST).strftime("%d-%m-%Y %I:%M %p IST")
    cur.execute(
        """
        INSERT INTO batches (
            unique_id, name, total_size, file_count, has_video, video_duration,
            preview_chat_id, preview_message_id, storage_message_ids, files_meta, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            unique_id,
            name,
            total_size,
            file_count,
            has_video,
            video_duration,
            preview_chat_id,
            preview_message_id,
            json.dumps(storage_message_ids),
            json.dumps(files_meta, ensure_ascii=False),
            now_ist,
        ),
    )
    conn.commit()
    conn.close()


def db_get_batch(unique_id: str) -> Optional[Dict[str, Any]]:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("SELECT * FROM batches WHERE unique_id = ?", (unique_id,))
    row = cur.fetchone()
    conn.close()
    if not row:
        return None
    d = dict(row)
    d["storage_message_ids"] = json.loads(d["storage_message_ids"])
    d["files_meta"] = json.loads(d["files_meta"])
    return d


def db_delete_batch(unique_id: str) -> bool:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("DELETE FROM batches WHERE unique_id = ?", (unique_id,))
    deleted = cur.rowcount > 0
    conn.commit()
    conn.close()
    return deleted


def db_search_batches(query: str) -> List[Dict[str, Any]]:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    q = f"%{query.strip()}%"
    cur.execute(
        "SELECT * FROM batches WHERE name LIKE ? OR unique_id LIKE ? ORDER BY rowid DESC LIMIT 20",
        (q, q),
    )
    rows = cur.fetchall()
    conn.close()
    results = []
    for row in rows:
        d = dict(row)
        d["storage_message_ids"] = json.loads(d["storage_message_ids"])
        d["files_meta"] = json.loads(d["files_meta"])
        results.append(d)
    return results


def db_all_batches() -> List[Dict[str, Any]]:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("SELECT * FROM batches ORDER BY rowid DESC")
    rows = cur.fetchall()
    conn.close()
    results = []
    for row in rows:
        d = dict(row)
        d["storage_message_ids"] = json.loads(d["storage_message_ids"])
        d["files_meta"] = json.loads(d["files_meta"])
        results.append(d)
    return results


# ======================== HELPERS ========================
def format_size(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    kb = num_bytes / 1024.0
    if kb < 1024:
        return f"{kb:.2f} KB"
    mb = kb / 1024.0
    if mb < 1024:
        return f"{mb:.2f} MB"
    gb = mb / 1024.0
    return f"{gb:.2f} GB"


def format_duration(seconds: int) -> str:
    if not seconds or seconds <= 0:
        return "00:00"
    mins, secs = divmod(int(seconds), 60)
    hrs, mins = divmod(mins, 60)
    if hrs > 0:
        return f"{hrs:02d}:{mins:02d}:{secs:02d}"
    return f"{mins:02d}:{secs:02d}"


def make_unique_id() -> str:
    return "SFS-" + uuid.uuid4().hex[:8].upper()


def is_owner(user_id: Optional[int]) -> bool:
    return user_id is not None and user_id == OWNER_ID


async def safe_delete_message(bot, chat_id: int, message_id: Optional[int]) -> None:
    if not message_id:
        return
    try:
        await bot.delete_message(chat_id=chat_id, message_id=message_id)
    except Exception:
        pass


def extract_file_info(msg: Message) -> Optional[Dict[str, Any]]:
    if msg.document:
        return {
            "type": "document",
            "file_id": msg.document.file_id,
            "file_name": msg.document.file_name or "document",
            "size": msg.document.file_size or 0,
            "duration": 0,
        }
    if msg.video:
        return {
            "type": "video",
            "file_id": msg.video.file_id,
            "file_name": msg.video.file_name or "video.mp4",
            "size": msg.video.file_size or 0,
            "duration": msg.video.duration or 0,
        }
    if msg.audio:
        return {
            "type": "audio",
            "file_id": msg.audio.file_id,
            "file_name": msg.audio.file_name or msg.audio.title or "audio.mp3",
            "size": msg.audio.file_size or 0,
            "duration": msg.audio.duration or 0,
        }
    if msg.photo:
        ph = msg.photo[-1]
        return {
            "type": "photo",
            "file_id": ph.file_id,
            "file_name": "photo.jpg",
            "size": ph.file_size or 0,
            "duration": 0,
        }
    if msg.voice:
        return {
            "type": "voice",
            "file_id": msg.voice.file_id,
            "file_name": "voice.ogg",
            "size": msg.voice.file_size or 0,
            "duration": msg.voice.duration or 0,
        }
    return None


def get_bot_username(context: ContextTypes.DEFAULT_TYPE) -> str:
    if BOT_USERNAME:
        return BOT_USERNAME
    return context.bot.username or ""


def build_deeplink(context: ContextTypes.DEFAULT_TYPE, unique_id: str) -> str:
    uname = get_bot_username(context)
    return f"https://t.me/{uname}?start={unique_id}"


# ======================== KEYBOARDS ========================
def kb_new_start() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✏️ फ़ाइल का नाम डालें", callback_data="new_set_name"),
                InlineKeyboardButton("⏭️ Skip", callback_data="new_skip_name"),
            ]
        ]
    )


def kb_after_name() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🔄 फ़ाइल का नाम बदलें", callback_data="new_rename"),
                InlineKeyboardButton("➡️ आगे बढ़ें", callback_data="new_next_preview"),
            ]
        ]
    )


def kb_preview_choice() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🖼️ Preview जोड़ें", callback_data="new_add_preview"),
                InlineKeyboardButton("⏭️ Skip", callback_data="new_skip_preview"),
            ]
        ]
    )


def kb_after_file() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("➕ और फ़ाइल जोड़ें", callback_data="new_add_more"),
                InlineKeyboardButton("✅ Save करें", callback_data="new_save_batch"),
            ]
        ]
    )


# ======================== COMMAND HANDLERS ========================
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    msg = update.effective_message
    if not msg:
        return

    args = context.args
    if args:
        uid = args[0].strip()
        batch = db_get_batch(uid)
        if not batch:
            await msg.reply_text(
                "❌ <b>यह फ़ाइल या बैच उपलब्ध नहीं है या हटा दिया गया है।</b>",
                parse_mode=ParseMode.HTML,
            )
            return

        total_size_str = format_size(batch["total_size"])
        header = (
            f"╭━━━━━━━━━━━━━━━━━━━━╮\n"
            f"   ✨ <b>संस्कारी फाइल स्टोर</b> ✨\n"
            f"╰━━━━━━━━━━━━━━━━━━━━╯\n\n"
            f"📁 <b>नाम:</b> <code>{batch['name']}</code>\n"
            f"🆔 <b>ID:</b> <code>{batch['unique_id']}</code>\n"
            f"📦 <b>कुल साइज़:</b> {total_size_str}\n"
            f"🗂️ <b>फ़ाइल संख्या:</b> {batch['file_count']}\n"
        )
        if batch.get("has_video") and batch.get("video_duration", 0) > 0:
            header += f"⏱️ <b>वीडियो समय:</b> {format_duration(batch['video_duration'])}\n"
        header += f"📅 <b>अपलोड:</b> {batch['created_at']}"

        await msg.reply_text(header, parse_mode=ParseMode.HTML)

        for smid in batch["storage_message_ids"]:
            try:
                await context.bot.copy_message(
                    chat_id=update.effective_chat.id,
                    from_chat_id=STORAGE_CHANNEL_ID,
                    message_id=smid,
                )
                await asyncio.sleep(0.25)
            except Exception as e:
                logger.warning(f"Failed copying message {smid}: {e}")
        return

    # Normal /start message
    if is_owner(update.effective_user.id):
        text = (
            "╭━━━━━━━━━━━━━━━━━━━━╮\n"
            "   ✨ <b>संस्कारी फाइल स्टोर</b> ✨\n"
            "╰━━━━━━━━━━━━━━━━━━━━╯\n\n"
            "🙏 स्वागत है मालिक!\n\n"
            "• <code>/new</code> — नई फ़ाइल या बैच जोड़ें\n"
            "• <code>/search</code> — नाम से फ़ाइल खोजें\n"
            "• <code>/del &lt;ID&gt;</code> — दोनों चैनल से हटाएं\n"
            "• <code>/backup</code> — पूरा बैकअप (.txt) लें"
        )
    else:
        text = (
            "╭━━━━━━━━━━━━━━━━━━━━╮\n"
            "   ✨ <b>संस्कारी फाइल स्टोर</b> ✨\n"
            "╰━━━━━━━━━━━━━━━━━━━━╯\n\n"
            "🙏 नमस्ते! फ़ाइल देखने के लिए चैनल में दिए गए <b>View</b> बटन पर क्लिक करें।"
        )
    await msg.reply_text(text, parse_mode=ParseMode.HTML)


async def cmd_new(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_owner(update.effective_user.id):
        await update.effective_message.reply_text("⛔ यह कमांड केवल बॉट मालिक के लिए है।")
        return

    chat_id = update.effective_chat.id
    OWNER_SESSIONS[update.effective_user.id] = {
        "step": "choose_name",
        "name": None,
        "preview_file_id": None,
        "files": [],
        "last_bot_msg_id": None,
    }

    await safe_delete_message(context.bot, chat_id, update.effective_message.message_id)
    sent = await context.bot.send_message(
        chat_id=chat_id,
        text=(
            "✨ <b>नया फ़ाइल अपलोड सेटअप</b> ✨\n\n"
            "कृपया फ़ाइल के लिए नाम चुनें या सीधे आगे बढ़ने के लिए <b>Skip</b> दबाएं।"
        ),
        reply_markup=kb_new_start(),
        parse_mode=ParseMode.HTML,
    )
    OWNER_SESSIONS[update.effective_user.id]["last_bot_msg_id"] = sent.message_id


async def cmd_search(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_owner(update.effective_user.id):
        await update.effective_message.reply_text("⛔ यह कमांड केवल बॉट मालिक के लिए है।")
        return

    if context.args:
        query = " ".join(context.args).strip()
        await send_search_results(update.effective_chat.id, query, context)
        return

    OWNER_SESSIONS[update.effective_user.id] = {"step": "awaiting_search"}
    await update.effective_message.reply_text(
        "🔍 <b>खोजने के लिए फ़ाइल का नाम या ID भेजें:</b>",
        parse_mode=ParseMode.HTML,
    )


async def send_search_results(
    chat_id: int, query: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    results = db_search_batches(query)
    if not results:
        await context.bot.send_message(
            chat_id=chat_id,
            text=f"❌ <b>'{query}'</b> से जुड़ी कोई फ़ाइल नहीं मिली।",
            parse_mode=ParseMode.HTML,
        )
        return

    for item in results[:10]:
        link = build_deeplink(context, item["unique_id"])
        text = (
            f"📁 <b>{item['name']}</b>\n"
            f"🆔 <code>{item['unique_id']}</code> | 📦 {format_size(item['total_size'])}"
        )
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("👁️ View", url=link)]])
        await context.bot.send_message(
            chat_id=chat_id,
            text=text,
            reply_markup=kb,
            parse_mode=ParseMode.HTML,
        )


async def cmd_del(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_owner(update.effective_user.id):
        await update.effective_message.reply_text("⛔ यह कमांड केवल बॉट मालिक के लिए है।")
        return

    if not context.args:
        await update.effective_message.reply_text(
            "⚠️ कृपया Unique ID लिखें।\nउदाहरण: <code>/del SFS-1A2B3C4D</code>",
            parse_mode=ParseMode.HTML,
        )
        return

    uid = context.args[0].strip().upper()
    batch = db_get_batch(uid)
    if not batch:
        await update.effective_message.reply_text(
            f"❌ ID <code>{uid}</code> नहीं मिली।",
            parse_mode=ParseMode.HTML,
        )
        return

    # Delete from Preview Channel
    if batch.get("preview_chat_id") and batch.get("preview_message_id"):
        await safe_delete_message(
            context.bot,
            int(batch["preview_chat_id"]),
            int(batch["preview_message_id"]),
        )

    # Delete from Storage Channel
    for smid in batch.get("storage_message_ids", []):
        await safe_delete_message(context.bot, STORAGE_CHANNEL_ID, int(smid))

    db_delete_batch(uid)
    await update.effective_message.reply_text(
        f"🗑️ <b>सफलतापूर्वक हटाया गया!</b>\n"
        f"📁 <b>नाम:</b> <code>{batch['name']}</code>\n"
        f"🆔 <b>ID:</b> <code>{uid}</code>\n"
        f"दोनों चैनलों से पोस्ट डिलीट कर दी गई है।",
        parse_mode=ParseMode.HTML,
    )


async def cmd_backup(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_owner(update.effective_user.id):
        await update.effective_message.reply_text("⛔ यह कमांड केवल बॉट मालिक के लिए है।")
        return

    batches = db_all_batches()
    if not batches:
        await update.effective_message.reply_text("ℹ️ अभी कोई फ़ाइल सेव नहीं है।")
        return

    tmp_path = f"backup_{uuid.uuid4().hex[:8]}.txt"
    try:
        lines = [
            "========================================",
            "   संस्कारी फाइल स्टोर - पूरा बैकअप",
            f"   बनाया गया: {datetime.now(IST).strftime('%d-%m-%Y %I:%M %p IST')}",
            f"   कुल एंट्री: {len(batches)}",
            "========================================",
            "",
        ]
        for idx, b in enumerate(batches, start=1):
            dur_text = (
                f" | समय: {format_duration(b['video_duration'])}"
                if b.get("has_video") and b.get("video_duration", 0) > 0
                else ""
            )
            lines.append(
                f"{idx}. नाम: {b['name']}\n"
                f"   ID: {b['unique_id']}\n"
                f"   तारीख: {b['created_at']}\n"
                f"   साइज़: {format_size(b['total_size'])} | फ़ाइलें: {b['file_count']}{dur_text}\n"
            )

        with open(tmp_path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines))

        with open(tmp_path, "rb") as f:
            await context.bot.send_document(
                chat_id=update.effective_chat.id,
                document=f,
                filename="sanskari_file_store_backup.txt",
                caption="📄 <b>संस्कारी फाइल स्टोर — आपका बैकअप तैयार है।</b>",
                parse_mode=ParseMode.HTML,
            )
    finally:
        # Zero storage accumulation: always delete temp file immediately
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except Exception:
                pass


# ======================== CALLBACK HANDLER ========================
async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query:
        return
    await query.answer()

    if not is_owner(query.from_user.id):
        await query.answer("⛔ केवल बॉट मालिक के लिए।", show_alert=True)
        return

    chat_id = query.message.chat_id
    msg_id = query.message.message_id
    session = OWNER_SESSIONS.get(query.from_user.id)

    if not session:
        await safe_delete_message(context.bot, chat_id, msg_id)
        return

    data = query.data

    # Always auto-delete the button message once clicked
    await safe_delete_message(context.bot, chat_id, msg_id)

    if data == "new_set_name" or data == "new_rename":
        session["step"] = "awaiting_name"
        sent = await context.bot.send_message(
            chat_id=chat_id,
            text="✏️ <b>कृपया फ़ाइल का नाम लिखकर भेजें:</b>",
            parse_mode=ParseMode.HTML,
        )
        session["last_bot_msg_id"] = sent.message_id

    elif data == "new_skip_name":
        session["name"] = None
        session["step"] = "choose_preview"
        sent = await context.bot.send_message(
            chat_id=chat_id,
            text="🖼️ <b>क्या आप Preview इमेज जोड़ना चाहते हैं?</b>",
            reply_markup=kb_preview_choice(),
            parse_mode=ParseMode.HTML,
        )
        session["last_bot_msg_id"] = sent.message_id

    elif data == "new_next_preview":
        session["step"] = "choose_preview"
        sent = await context.bot.send_message(
            chat_id=chat_id,
            text="🖼️ <b>क्या आप Preview इमेज जोड़ना चाहते हैं?</b>",
            reply_markup=kb_preview_choice(),
            parse_mode=ParseMode.HTML,
        )
        session["last_bot_msg_id"] = sent.message_id

    elif data == "new_add_preview":
        session["step"] = "awaiting_preview"
        sent = await context.bot.send_message(
            chat_id=chat_id,
            text="📸 <b>कृपया Preview इमेज (फ़ोटो) भेजें:</b>",
            parse_mode=ParseMode.HTML,
        )
        session["last_bot_msg_id"] = sent.message_id

    elif data == "new_skip_preview":
        session["preview_file_id"] = None
        session["step"] = "awaiting_file"
        sent = await context.bot.send_message(
            chat_id=chat_id,
            text="📤 <b>अपनी फ़ाइल भेजें:</b>",
            parse_mode=ParseMode.HTML,
        )
        session["last_bot_msg_id"] = sent.message_id

    elif data == "new_add_more":
        session["step"] = "awaiting_file"
        sent = await context.bot.send_message(
            chat_id=chat_id,
            text="📤 <b>अगली फ़ाइल भेजें:</b>",
            parse_mode=ParseMode.HTML,
        )
        session["last_bot_msg_id"] = sent.message_id

    elif data == "new_save_batch":
        await finalize_and_save_batch(query.from_user.id, chat_id, context)


# ======================== MESSAGE HANDLER ========================
async def owner_message_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_owner(user.id):
        return

    session = OWNER_SESSIONS.get(user.id)
    if not session:
        return

    chat_id = update.effective_chat.id
    step = session.get("step")

    # /search awaiting text
    if step == "awaiting_search" and msg.text:
        q = msg.text.strip()
        OWNER_SESSIONS.pop(user.id, None)
        await send_search_results(chat_id, q, context)
        return

    # Awaiting file name
    if step == "awaiting_name" and msg.text:
        new_name = msg.text.strip()
        session["name"] = new_name
        await safe_delete_message(context.bot, chat_id, session.get("last_bot_msg_id"))
        await safe_delete_message(context.bot, chat_id, msg.message_id)
        session["step"] = "name_confirmed"
        sent = await context.bot.send_message(
            chat_id=chat_id,
            text=(
                f"✅ <b>फ़ाइल का नाम</b> <code>{new_name}</code> <b>सेट हुआ।</b>\n\n"
                f"नीचे दिए गए विकल्प चुनें:"
            ),
            reply_markup=kb_after_name(),
            parse_mode=ParseMode.HTML,
        )
        session["last_bot_msg_id"] = sent.message_id
        return

    # Awaiting preview image
    if step == "awaiting_preview":
        if msg.photo:
            session["preview_file_id"] = msg.photo[-1].file_id
            await safe_delete_message(context.bot, chat_id, session.get("last_bot_msg_id"))
            await safe_delete_message(context.bot, chat_id, msg.message_id)
            session["step"] = "awaiting_file"
            sent = await context.bot.send_message(
                chat_id=chat_id,
                text="✅ <b>Preview सेव हुआ!</b>\n\n📤 <b>अब अपनी फ़ाइल भेजें:</b>",
                parse_mode=ParseMode.HTML,
            )
            session["last_bot_msg_id"] = sent.message_id
        else:
            await msg.reply_text("⚠️ कृपया केवल एक फ़ोटो (Preview image) भेजें।")
        return

    # Awaiting actual file(s)
    if step == "awaiting_file":
        info = extract_file_info(msg)
        if not info:
            await msg.reply_text("⚠️ कृपया कोई वैध फ़ाइल (Document, Video, Audio, या Photo) भेजें।")
            return

        info["source_chat_id"] = chat_id
        info["source_message_id"] = msg.message_id
        session["files"].append(info)

        await safe_delete_message(context.bot, chat_id, session.get("last_bot_msg_id"))

        count = len(session["files"])
        total_sz = sum(f["size"] for f in session["files"])
        sent = await context.bot.send_message(
            chat_id=chat_id,
            text=(
                f"📥 <b>फ़ाइल जोड़ी गई!</b> ({count} फ़ाइल | {format_size(total_sz)})\n\n"
                f"क्या आप और फ़ाइल जोड़ना चाहते हैं या इसे सेव करें?"
            ),
            reply_markup=kb_after_file(),
            parse_mode=ParseMode.HTML,
        )
        session["last_bot_msg_id"] = sent.message_id


async def finalize_and_save_batch(
    owner_id: int, chat_id: int, context: ContextTypes.DEFAULT_TYPE
) -> None:
    session = OWNER_SESSIONS.pop(owner_id, None)
    if not session or not session.get("files"):
        await context.bot.send_message(chat_id=chat_id, text="⚠️ कोई फ़ाइल नहीं मिली।")
        return

    files = session["files"]
    batch_name = session.get("name") or files[0].get("file_name") or "Untitled File"
    unique_id = make_unique_id()
    total_size = sum(f["size"] for f in files)
    size_str = format_size(total_size)

    has_video = any(f["type"] == "video" for f in files)
    video_duration = sum(f["duration"] for f in files if f["type"] == "video")
    now_ist = datetime.now(IST).strftime("%d-%m-%Y %I:%M %p IST")

    storage_msg_ids: List[int] = []
    status_msg = await context.bot.send_message(
        chat_id=chat_id,
        text="⏳ <b>फ़ाइल सेव की जा रही है...</b>",
        parse_mode=ParseMode.HTML,
    )

    try:
        # 1. Copy all files into Storage Channel
        for idx, f in enumerate(files, start=1):
            caption = (
                f"📁 <b>{batch_name}</b>\n"
                f"🆔 <code>{unique_id}</code>\n"
                f"📦 <b>साइज़:</b> {format_size(f['size'])}\n"
                f"🗂️ <b>फ़ाइल:</b> {idx}/{len(files)}\n"
                f"📅 {now_ist}"
            )
            copied = await context.bot.copy_message(
                chat_id=STORAGE_CHANNEL_ID,
                from_chat_id=f["source_chat_id"],
                message_id=f["source_message_id"],
                caption=caption,
                parse_mode=ParseMode.HTML,
            )
            storage_msg_ids.append(copied.message_id)
            await asyncio.sleep(0.25)

        # 2. Post preview in Preview Channel with View button
        deeplink = build_deeplink(context, unique_id)
        preview_caption = (
            f"✨ <b>संस्कारी फाइल स्टोर</b> ✨\n\n"
            f"📁 <b>नाम:</b> <code>{batch_name}</code>\n"
            f"🆔 <b>ID:</b> <code>{unique_id}</code>\n"
            f"📦 <b>साइज़:</b> {size_str}\n"
            f"🗂️ <b>फ़ाइल संख्या:</b> {len(files)}\n"
        )
        if has_video and video_duration > 0:
            preview_caption += f"⏱️ <b>समय:</b> {format_duration(video_duration)}\n"

        view_kb = InlineKeyboardMarkup(
            [[InlineKeyboardButton("👁️ View", url=deeplink)]]
        )

        if session.get("preview_file_id"):
            prev_msg = await context.bot.send_photo(
                chat_id=PREVIEW_CHANNEL_ID,
                photo=session["preview_file_id"],
                caption=preview_caption,
                reply_markup=view_kb,
                parse_mode=ParseMode.HTML,
            )
        else:
            prev_msg = await context.bot.send_message(
                chat_id=PREVIEW_CHANNEL_ID,
                text=preview_caption,
                reply_markup=view_kb,
                parse_mode=ParseMode.HTML,
            )

        # 3. Save record in SQLite DB
        db_save_batch(
            unique_id=unique_id,
            name=batch_name,
            total_size=total_size,
            file_count=len(files),
            has_video=1 if has_video else 0,
            video_duration=video_duration,
            preview_chat_id=PREVIEW_CHANNEL_ID,
            preview_message_id=prev_msg.message_id,
            storage_message_ids=storage_msg_ids,
            files_meta=files,
        )

        await safe_delete_message(context.bot, chat_id, status_msg.message_id)
        await context.bot.send_message(
            chat_id=chat_id,
            text=(
                f"✅ <b>सफलतापूर्वक सेव हुआ!</b>\n\n"
                f"📁 <b>नाम:</b> <code>{batch_name}</code>\n"
                f"🆔 <b>Unique ID:</b> <code>{unique_id}</code>\n"
                f"📦 <b>कुल साइज़:</b> {size_str}\n"
                f"🔗 <b>लिंक:</b> {deeplink}\n\n"
                f"हटाने के लिए: <code>/del {unique_id}</code>"
            ),
            reply_markup=view_kb,
            parse_mode=ParseMode.HTML,
        )
    except Exception as e:
        logger.exception("Error saving batch")
        await safe_delete_message(context.bot, chat_id, status_msg.message_id)
        await context.bot.send_message(
            chat_id=chat_id,
            text=(
                f"❌ <b>सेव करते समय समस्या आई:</b>\n<code>{str(e)}</code>\n\n"
                f"कृपया जांचें कि बॉट दोनों चैनलों में Admin है और सभी Permissions चालू हैं।"
            ),
            parse_mode=ParseMode.HTML,
        )


# ======================== HEALTH SERVER (Render + UptimeRobot) ========================
async def health_handler(request: web.Request) -> web.Response:
    return web.Response(text="OK - Sanskari File Store is running!", status=200)


def start_health_server() -> None:
    async def run() -> None:
        app = web.Application()
        app.router.add_get("/", health_handler)
        app.router.add_get("/health", health_handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", PORT)
        await site.start()
        logger.info(f"Health server running on port {PORT}")
        while True:
            await asyncio.sleep(3600)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(run())


# ======================== MAIN ========================
def main() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN environment variable missing!")
    if not STORAGE_CHANNEL_ID or not PREVIEW_CHANNEL_ID:
        raise RuntimeError("STORAGE_CHANNEL_ID or PREVIEW_CHANNEL_ID environment variable missing!")

    init_db()

    # Start /health HTTP server in background thread for Render + UptimeRobot
    t = threading.Thread(target=start_health_server, daemon=True)
    t.start()

    application = Application.builder().token(BOT_TOKEN).build()

    application.add_handler(CommandHandler("start", cmd_start))
    application.add_handler(CommandHandler("new", cmd_new))
    application.add_handler(CommandHandler("search", cmd_search))
    application.add_handler(CommandHandler("del", cmd_del))
    application.add_handler(CommandHandler("backup", cmd_backup))
    application.add_handler(CallbackQueryHandler(callback_handler))
    application.add_handler(
        MessageHandler(
            (filters.TEXT & ~filters.COMMAND)
            | filters.Document.ALL
            | filters.VIDEO
            | filters.AUDIO
            | filters.PHOTO
            | filters.VOICE,
            owner_message_handler,
        )
    )

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    logger.info("संस्कारी फाइल स्टोर शुरू हो गया है...")
    application.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
