import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import asyncpg
from aiohttp import web
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.filters import StateFilter
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder

ADMIN_ID = 8883527571
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
PORT = int(os.getenv("PORT", "10000"))
INITIAL_GROUP_ID = os.getenv("GROUP_ID", "").strip()

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN is required")
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL is required")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("group-profiles-bot")

router = Router()
dp = Dispatcher(storage=MemoryStorage())
dp.include_router(router)

db_pool: Optional[asyncpg.Pool] = None
bot_instance: Optional[Bot] = None
polling_task: Optional[asyncio.Task] = None

TARGET_GROUP_ID: Optional[int] = int(INITIAL_GROUP_ID) if INITIAL_GROUP_ID else None
ADMIN_CACHE: set[int] = {ADMIN_ID}


class AdminActionState(StatesGroup):
    waiting_for_value = State()


def norm(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").strip())


def is_main_admin(user_id: int) -> bool:
    return int(user_id) == ADMIN_ID


def is_admin_user(user_id: int) -> bool:
    return is_main_admin(user_id) or int(user_id) in ADMIN_CACHE


def display_user(u: Any) -> str:
    if not u:
        return "user"
    parts = [getattr(u, "first_name", None), getattr(u, "last_name", None)]
    full = " ".join(x for x in parts if x)
    username = getattr(u, "username", None)
    if username:
        return f"{full or username} (@{username})"
    return full or str(getattr(u, "id", "user"))


def target_group_text() -> str:
    return str(TARGET_GROUP_ID) if TARGET_GROUP_ID is not None else "تنظیم نشده"


def admin_keyboard_main() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    kb.button(text="📌 تنظیم گروه", callback_data="m:set_group")
    kb.button(text="📋 نمایش گروه", callback_data="m:show_group")
    kb.button(text="🗑 حذف گروه", callback_data="m:remove_group")
    kb.button(text="➕ افزودن ادمین", callback_data="m:add_admin")
    kb.button(text="➖ حذف ادمین", callback_data="m:del_admin")
    kb.button(text="👥 لیست ادمین‌ها", callback_data="m:list_admins")
    kb.button(text="ℹ️ راهنما", callback_data="m:help")
    kb.button(text="🔄 تازه‌سازی", callback_data="m:refresh")
    kb.adjust(2, 1, 2, 1, 1, 1)
    return kb.as_markup()


def admin_keyboard_lite() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    kb.button(text="📋 نمایش گروه", callback_data="m:show_group")
    kb.button(text="ℹ️ راهنما", callback_data="m:help")
    kb.adjust(1, 1)
    return kb.as_markup()


async def init_db(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS settings (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                target_group_id BIGINT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """
        )
        await conn.execute(
            """
            INSERT INTO settings (id)
            VALUES (1)
            ON CONFLICT (id) DO NOTHING;
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS admins (
                user_id BIGINT PRIMARY KEY,
                added_by BIGINT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS profiles (
                user_id BIGINT PRIMARY KEY,
                original_text TEXT NOT NULL,
                source_message_id BIGINT,
                source_chat_id BIGINT,
                source_author_name TEXT,
                updated_by BIGINT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """
        )


async def load_group_id() -> Optional[int]:
    assert db_pool is not None
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT target_group_id FROM settings WHERE id = 1")
        if not row or row["target_group_id"] is None:
            return None
        return int(row["target_group_id"])


async def save_group_id(group_id: Optional[int]) -> None:
    assert db_pool is not None
    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE settings
            SET target_group_id = $1,
                updated_at = NOW()
            WHERE id = 1
            """,
            group_id,
        )


async def reload_admin_cache() -> None:
    global ADMIN_CACHE
    assert db_pool is not None
    async with db_pool.acquire() as conn:
        rows = await conn.fetch("SELECT user_id FROM admins ORDER BY created_at ASC")
    ADMIN_CACHE = {ADMIN_ID, *[int(r["user_id"]) for r in rows]}


async def add_admin_db(user_id: int, added_by: int) -> bool:
    assert db_pool is not None
    async with db_pool.acquire() as conn:
        result = await conn.execute(
            """
            INSERT INTO admins (user_id, added_by)
            VALUES ($1, $2)
            ON CONFLICT (user_id) DO NOTHING
            """,
            user_id,
            added_by,
        )
        return result.startswith("INSERT 0 1")


async def remove_admin_db(user_id: int) -> bool:
    if user_id == ADMIN_ID:
        return False
    assert db_pool is not None
    async with db_pool.acquire() as conn:
        result = await conn.execute("DELETE FROM admins WHERE user_id = $1", user_id)
        return result.startswith("DELETE 1")


async def list_admins_db() -> list[int]:
    assert db_pool is not None
    async with db_pool.acquire() as conn:
        rows = await conn.fetch("SELECT user_id FROM admins ORDER BY created_at ASC")
        return [int(r["user_id"]) for r in rows]


async def upsert_profile(
    user_id: int,
    original_text: str,
    source_message_id: int | None,
    source_chat_id: int | None,
    source_author_name: str | None,
    updated_by: int | None,
) -> None:
    assert db_pool is not None
    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO profiles (
                user_id, original_text, source_message_id, source_chat_id,
                source_author_name, updated_by, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, NOW())
            ON CONFLICT (user_id)
            DO UPDATE SET
                original_text = EXCLUDED.original_text,
                source_message_id = EXCLUDED.source_message_id,
                source_chat_id = EXCLUDED.source_chat_id,
                source_author_name = EXCLUDED.source_author_name,
                updated_by = EXCLUDED.updated_by,
                updated_at = NOW()
            """,
            user_id,
            original_text,
            source_message_id,
            source_chat_id,
            source_author_name,
            updated_by,
        )


async def get_profile(user_id: int) -> Optional[dict[str, Any]]:
    assert db_pool is not None
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT user_id, original_text, source_message_id, source_chat_id,
                   source_author_name, updated_by, updated_at
            FROM profiles
            WHERE user_id = $1
            """,
            user_id,
        )
        return dict(row) if row else None


def extract_replied_text(message: Message) -> tuple[Optional[int], Optional[str], Optional[int], Optional[str]]:
    replied = message.reply_to_message
    if not replied or not replied.from_user:
        return None, None, None, None
    text = replied.text or replied.caption
    return replied.from_user.id, text, replied.message_id, display_user(replied.from_user)


def build_help_text(is_main: bool) -> str:
    if is_main:
        return (
            "در گروه:\n"
            "• روی پیام کاربر reply کن و بنویس <code>ثبت اصل</code>\n"
            "• روی پیام هر کاربر reply کن و بنویس <code>اصل</code>\n\n"
            "در پیوی:\n"
            "• از دکمه‌ها برای تنظیم گروه و ادمین‌ها استفاده کن.\n"
            "• برای ثبت گروه، روی دکمه تنظیم گروه بزن و آیدی عددی را بفرست."
        )
    return (
        "در گروه:\n"
        "• روی پیام کاربر reply کن و بنویس <code>اصل</code>\n\n"
        "اگر دسترسی مدیریتی داری، فقط می‌توانی اصل‌ها را در گروه ثبت/بینی."
    )


async def send_panel(message: Message) -> None:
    if not is_admin_user(message.from_user.id):
        await message.answer("شما ادمین نیستید.")
        return
    if is_main_admin(message.from_user.id):
        await message.answer(
            "👋 <b>پنل مدیریت</b>\n\n"
            f"گروه فعال: <code>{target_group_text()}</code>\n"
            f"تعداد ادمین‌ها: <code>{len(ADMIN_CACHE)}</code>",
            reply_markup=admin_keyboard_main(),
        )
    else:
        await message.answer(
            "👋 <b>شما ادمین هستید</b>\n\n"
            f"گروه فعال: <code>{target_group_text()}</code>",
            reply_markup=admin_keyboard_lite(),
        )


async def set_waiting_state(message: Message, state: FSMContext, action: str, prompt: str) -> None:
    await state.update_data(action=action)
    await state.set_state(AdminActionState.waiting_for_value)
    await message.answer(prompt)


@router.message(F.chat.type == "private", StateFilter(None))
async def private_entry(message: Message, state: FSMContext) -> None:
    await send_panel(message)


@router.callback_query(F.data == "m:refresh")
async def cb_refresh(call: CallbackQuery) -> None:
    if not call.from_user:
        await call.answer()
        return
    if not is_admin_user(call.from_user.id):
        await call.answer("شما ادمین نیستید.", show_alert=True)
        return
    try:
        await call.message.edit_reply_markup(
            reply_markup=admin_keyboard_main() if is_main_admin(call.from_user.id) else admin_keyboard_lite()
        )
    except Exception:
        pass
    await call.answer("تازه شد")


@router.callback_query(F.data == "m:help")
async def cb_help(call: CallbackQuery) -> None:
    if not call.from_user:
        await call.answer()
        return
    if not is_admin_user(call.from_user.id):
        await call.answer("شما ادمین نیستید.", show_alert=True)
        return
    await call.message.answer(build_help_text(is_main_admin(call.from_user.id)))
    await call.answer()


@router.callback_query(F.data == "m:show_group")
async def cb_show_group(call: CallbackQuery) -> None:
    if not call.from_user:
        await call.answer()
        return
    if not is_admin_user(call.from_user.id):
        await call.answer("شما ادمین نیستید.", show_alert=True)
        return
    await call.message.answer(f"گروه فعال: <code>{target_group_text()}</code>")
    await call.answer()


@router.callback_query(F.data == "m:set_group")
async def cb_set_group(call: CallbackQuery, state: FSMContext) -> None:
    if not call.from_user or not is_main_admin(call.from_user.id):
        await call.answer("فقط ادمین اصلی", show_alert=True)
        return
    await set_waiting_state(
        call.message,
        state,
        "set_group",
        "چت آیدی گروه را بفرست:\nمثال: <code>-1001234567890</code>\nیا یک پیام فوروارد شده از همان گروه ارسال کن.",
    )
    await call.answer()


@router.callback_query(F.data == "m:remove_group")
async def cb_remove_group(call: CallbackQuery) -> None:
    if not call.from_user or not is_main_admin(call.from_user.id):
        await call.answer("فقط ادمین اصلی", show_alert=True)
        return
    global TARGET_GROUP_ID
    TARGET_GROUP_ID = None
    await save_group_id(None)
    await call.message.answer("✅ گروه حذف شد و دیگر فعال نیست.")
    await call.answer()


@router.callback_query(F.data == "m:add_admin")
async def cb_add_admin(call: CallbackQuery, state: FSMContext) -> None:
    if not call.from_user or not is_main_admin(call.from_user.id):
        await call.answer("فقط ادمین اصلی", show_alert=True)
        return
    await set_waiting_state(
        call.message,
        state,
        "add_admin",
        "آیدی عددی ادمین جدید را بفرست:\nمثال: <code>123456789</code>",
    )
    await call.answer()


@router.callback_query(F.data == "m:del_admin")
async def cb_del_admin(call: CallbackQuery, state: FSMContext) -> None:
    if not call.from_user or not is_main_admin(call.from_user.id):
        await call.answer("فقط ادمین اصلی", show_alert=True)
        return
    await set_waiting_state(
        call.message,
        state,
        "del_admin",
        "آیدی عددی ادمینی که می‌خواهی حذف شود را بفرست:\nمثال: <code>123456789</code>",
    )
    await call.answer()


@router.callback_query(F.data == "m:list_admins")
async def cb_list_admins(call: CallbackQuery) -> None:
    if not call.from_user or not is_main_admin(call.from_user.id):
        await call.answer("فقط ادمین اصلی", show_alert=True)
        return
    ids = await list_admins_db()
    lines = [f"• <code>{ADMIN_ID}</code> — ادمین اصلی"]
    for uid in ids:
        if uid != ADMIN_ID:
            lines.append(f"• <code>{uid}</code>")
    await call.message.answer("<b>لیست ادمین‌ها</b>\n\n" + "\n".join(lines))
    await call.answer()


@router.message(AdminActionState.waiting_for_value, F.chat.type == "private")
async def admin_value_input(message: Message, state: FSMContext) -> None:
    if not is_main_admin(message.from_user.id):
        await message.answer("فقط ادمین اصلی می‌تواند این بخش را انجام دهد.")
        await state.clear()
        return

    data = await state.get_data()
    action = str(data.get("action") or "")
    raw = (message.text or "").strip()
    if not raw and message.forward_from_chat:
        raw = str(message.forward_from_chat.id)

    if action == "set_group":
        try:
            group_id = int(raw)
        except ValueError:
            await message.answer("چت آیدی باید عددی باشد.")
            return
        global TARGET_GROUP_ID
        TARGET_GROUP_ID = group_id
        logger.info("Admin %s set target group to %s", message.from_user.id, group_id)
        await save_group_id(group_id)
        await state.clear()
        await message.answer(f"✅ گروه با موفقیت تنظیم شد:\n<code>{group_id}</code>")
        await send_panel(message)
        return

    if action == "add_admin":
        if not raw.lstrip("-").isdigit():
            await message.answer("آیدی ادمین باید عددی باشد.")
            return
        user_id = int(raw)
        ok = await add_admin_db(user_id, message.from_user.id)
        await reload_admin_cache()
        logger.info("Admin %s added admin %s (ok=%s)", message.from_user.id, user_id, ok)
        await state.clear()
        await message.answer("✅ ادمین اضافه شد." if ok else "این کاربر قبلاً ادمین بوده است.")
        await send_panel(message)
        return

    if action == "del_admin":
        if not raw.lstrip("-").isdigit():
            await message.answer("آیدی ادمین باید عددی باشد.")
            return
        user_id = int(raw)
        ok = await remove_admin_db(user_id)
        await reload_admin_cache()
        logger.info("Admin %s removed admin %s (ok=%s)", message.from_user.id, user_id, ok)
        await state.clear()
        await message.answer("✅ ادمین حذف شد." if ok else "این کاربر ادمین نبود یا ادمین اصلی است.")
        await send_panel(message)
        return

    await state.clear()
    logger.warning("Unknown admin action: %r from user %s", action, message.from_user.id)
    await message.answer("عملیات نامعتبر بود.")


@router.message(F.chat.type.in_({"group", "supergroup"}), F.text)
async def group_handler(message: Message) -> None:
    if TARGET_GROUP_ID is None or int(message.chat.id) != int(TARGET_GROUP_ID):
        return
    if not message.from_user:
        return

    text = norm(message.text or "")
    if text == "ثبت اصل":
        if not is_admin_user(message.from_user.id):
            return

        replied = message.reply_to_message
        if not replied or not replied.from_user:
            return
        original_text = replied.text or replied.caption
        if not original_text:
            return

        await upsert_profile(
            user_id=replied.from_user.id,
            original_text=original_text,
            source_message_id=replied.message_id,
            source_chat_id=message.chat.id,
            source_author_name=display_user(replied.from_user),
            updated_by=message.from_user.id,
        )
        try:
            sent = await message.answer("✅")
            asyncio.create_task(delete_later(sent, 2))
        except Exception:
            pass
        return

    if text == "اصل":
        replied = message.reply_to_message
        if not replied or not replied.from_user:
            return
        profile = await get_profile(replied.from_user.id)
        if not profile:
            await message.reply("اصل این کاربر هنوز ثبت نشده است.")
            return
        await message.reply(f"اصل:\n{profile['original_text']}")
        return


async def delete_later(message: Message, delay: int = 2) -> None:
    await asyncio.sleep(delay)
    try:
        await message.delete()
    except Exception:
        pass


async def startup(bot: Bot) -> None:
    global TARGET_GROUP_ID
    try:
        await bot.delete_webhook(drop_pending_updates=True)
    except Exception:
        logger.exception("Failed to delete webhook")
    if db_pool is None:
        raise RuntimeError("Database pool not initialized")
    await reload_admin_cache()
    loaded_group = await load_group_id()
    if loaded_group is not None:
        TARGET_GROUP_ID = loaded_group
    elif TARGET_GROUP_ID is not None:
        await save_group_id(TARGET_GROUP_ID)
    logger.info("Bot started. target_group_id=%s admins=%s", TARGET_GROUP_ID, sorted(ADMIN_CACHE))


async def shutdown(bot: Bot) -> None:
    try:
        await bot.delete_webhook(drop_pending_updates=False)
    except Exception:
        pass


async def polling_runner(bot: Bot) -> None:
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


async def on_web_startup(app: web.Application) -> None:
    global db_pool, bot_instance, polling_task
    try:
        logger.info("Connecting to database...")
        db_pool = await asyncpg.create_pool(
            DATABASE_URL,
            min_size=1,
            max_size=3,
            statement_cache_size=0,
            command_timeout=30,
        )
        logger.info("Database connected.")
        await init_db(db_pool)
        logger.info("Database schema ensured.")
        bot_instance = Bot(
            token=BOT_TOKEN,
            default=DefaultBotProperties(parse_mode=ParseMode.HTML),
        )
        dp.startup.register(startup)
        dp.shutdown.register(shutdown)
        polling_task = asyncio.create_task(polling_runner(bot_instance))
        logger.info("Polling task started.")
    except Exception:
        logger.exception("on_web_startup failed")
        raise


async def on_web_cleanup(app: web.Application) -> None:
    global polling_task, bot_instance, db_pool
    if polling_task and not polling_task.done():
        polling_task.cancel()
        try:
            await polling_task
        except Exception:
            pass
    polling_task = None

    if bot_instance is not None:
        try:
            await bot_instance.session.close()
        except Exception:
            pass
        bot_instance = None

    if db_pool is not None:
        try:
            await db_pool.close()
        except Exception:
            pass
        db_pool = None


async def healthz(_: web.Request) -> web.Response:
    return web.json_response(
        {
            "ok": True,
            "target_group_id": TARGET_GROUP_ID,
            "admins_count": len(ADMIN_CACHE),
            "ts": datetime.now(timezone.utc).isoformat(),
        }
    )


# ====== اضافه کردن مسیر اصلی (/) برای رفع خطای ۴۰۴ ======
async def root_handler(_: web.Request) -> web.Response:
    return web.Response(
        text="✅ ربات تلگرام در حال اجراست.",
        content_type="text/plain; charset=utf-8",
        status=200
    )


def build_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/", root_handler)        # <-- مسیر اصلی
    app.router.add_get("/healthz", healthz)
    app.on_startup.append(on_web_startup)
    app.on_cleanup.append(on_web_cleanup)
    return app


def main() -> None:
    web.run_app(build_app(), host="0.0.0.0", port=PORT)


if __name__ == "__main__":
    main()
