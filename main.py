"""PUBG Mobile deletion-proof Telegram bot.

Один файл со всем кодом. База SQLite лежит отдельно:
    data/database.sqlite3
Переопределение: переменная окружения BOT_DB_PATH.

Токен: BOT_TOKEN или файл token рядом со скриптом.
Запуск: python bot.py
"""

import asyncio
import html
import logging
import os
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

if os.name == "nt":
    import msvcrt
else:
    import fcntl

import aiosqlite
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    BotCommand,
    BotCommandScopeChat,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    Message,
    TelegramObject,
    User,
)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
TOKEN_FILE = ROOT / "token"
LOCK_FILE = ROOT / "bot.lock"
# База данных — отдельный файл, не внутри скрипта.
DB_FILE = Path(os.environ.get("BOT_DB_PATH", str(DATA_DIR / "database.sqlite3")))

ADMIN_IDS = frozenset({5139623076, 6049436334})

START_TEXT = "Отправьте видео удаления PUBG MOBILE со всех ваших устройств"
TEXT_ERROR = (
    "Пожалуйста, не пишите сюда ничего, пришлите записи экрана удаления игры с устройств."
)
ASK_MEDIA = "Пришлите видео или фото. Можно сразу несколько."
ASK_MORE = "Пришлите ещё видео или фото."
SUCCESS_TEXT = "Успешно, хотите добавить еще видео?"
DONE_TEXT = "Готово, ожидайте проверки"
NEED_MEDIA = "Сначала пришлите видео или фото."
ALREADY_SENT = "Заявка уже отправлена."
NO_ACCESS = "Нет доступа."
EMPTY_ADMIN = "Пока нет отправленных заявок."
ADMIN_TITLE = "Админ-панель. Выберите пользователя:"

ALBUM_LATENCY = 0.8
PAGE_SIZE = 8

# Москва, постоянно UTC+3.
MSK = timezone(timedelta(hours=3))
log = logging.getLogger("pubg-bot")


def load_token() -> str:
    env = os.environ.get("BOT_TOKEN", "").strip()
    if env:
        return env
    if TOKEN_FILE.is_file():
        return TOKEN_FILE.read_text(encoding="utf-8").strip()
    return ""


# ---------------------------------------------------------------------------
# Database  (SQLite file: data/database.sqlite3)
# ---------------------------------------------------------------------------

_db: aiosqlite.Connection | None = None
_lock = asyncio.Lock()

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY,
    username TEXT,
    full_name TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS requests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('draft', 'submitted')),
    created_at TEXT NOT NULL,
    submitted_at TEXT,
    FOREIGN KEY(user_id) REFERENCES users(user_id)
);

CREATE TABLE IF NOT EXISTS media (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id INTEGER NOT NULL,
    file_id TEXT NOT NULL,
    file_unique_id TEXT,
    media_type TEXT NOT NULL,
    mime_type TEXT,
    file_name TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY(request_id) REFERENCES requests(id)
);

CREATE INDEX IF NOT EXISTS idx_requests_user ON requests(user_id, status);
CREATE INDEX IF NOT EXISTS idx_media_request ON media(request_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_media_unique
    ON media(request_id, file_unique_id);
"""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass(slots=True)
class MediaIn:
    file_id: str
    file_unique_id: str
    media_type: str
    mime_type: str | None
    file_name: str | None


@dataclass(slots=True)
class MediaItem:
    file_id: str
    media_type: str
    mime_type: str | None
    file_name: str | None


@dataclass(slots=True)
class UserCard:
    user_id: int
    username: str | None
    full_name: str


@dataclass(slots=True)
class RequestBundle:
    request_id: int
    submitted_at: str
    user: UserCard
    items: list[MediaItem]


@dataclass(slots=True)
class AdminUserRow:
    user_id: int
    username: str | None
    full_name: str
    request_count: int
    file_count: int


@dataclass(slots=True)
class SubmitResult:
    status: str
    bundle: RequestBundle | None = None


def connection() -> aiosqlite.Connection:
    if _db is None:
        raise RuntimeError("database is not initialized")
    return _db


async def init_db() -> None:
    global _db
    async with _lock:
        if _db is not None:
            await _db.close()
            _db = None
        DB_FILE.parent.mkdir(parents=True, exist_ok=True)
        _db = await aiosqlite.connect(DB_FILE)
        _db.row_factory = aiosqlite.Row
        await _db.execute("PRAGMA journal_mode=WAL")
        await _db.execute("PRAGMA foreign_keys=ON")
        await _db.executescript(SCHEMA)
        await _db.commit()


async def close_db() -> None:
    global _db
    async with _lock:
        if _db is not None:
            await _db.close()
            _db = None


async def upsert_user(user_id: int, username: str | None, full_name: str) -> None:
    async with _lock:
        await connection().execute(
            """
            INSERT INTO users (user_id, username, full_name, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                username = excluded.username,
                full_name = excluded.full_name,
                updated_at = excluded.updated_at
            """,
            (user_id, username, full_name, utc_now()),
        )
        await connection().commit()


async def _draft_id(user_id: int) -> int:
    cursor = await connection().execute(
        """
        SELECT id FROM requests
        WHERE user_id = ? AND status = 'draft'
        ORDER BY id DESC LIMIT 1
        """,
        (user_id,),
    )
    row = await cursor.fetchone()
    if row is not None:
        return int(row["id"])
    created = utc_now()
    cursor = await connection().execute(
        """
        INSERT INTO requests (user_id, status, created_at)
        VALUES (?, 'draft', ?)
        """,
        (user_id, created),
    )
    await connection().commit()
    return int(cursor.lastrowid)


async def add_media(user_id: int, items: list[MediaIn]) -> int:
    if not items:
        return 0
    async with _lock:
        request_id = await _draft_id(user_id)
        created = utc_now()
        saved = 0
        for item in items:
            cursor = await connection().execute(
                """
                INSERT OR IGNORE INTO media (
                    request_id, file_id, file_unique_id, media_type,
                    mime_type, file_name, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    request_id,
                    item.file_id,
                    item.file_unique_id,
                    item.media_type,
                    item.mime_type,
                    item.file_name,
                    created,
                ),
            )
            saved += cursor.rowcount if cursor.rowcount and cursor.rowcount > 0 else 0
        await connection().commit()
        return saved


async def _items_for(request_id: int) -> list[MediaItem]:
    cursor = await connection().execute(
        """
        SELECT file_id, media_type, mime_type, file_name
        FROM media WHERE request_id = ? ORDER BY id ASC
        """,
        (request_id,),
    )
    rows = await cursor.fetchall()
    return [
        MediaItem(
            file_id=row["file_id"],
            media_type=row["media_type"],
            mime_type=row["mime_type"],
            file_name=row["file_name"],
        )
        for row in rows
    ]


async def _user_card(user_id: int) -> UserCard | None:
    cursor = await connection().execute(
        "SELECT user_id, username, full_name FROM users WHERE user_id = ?",
        (user_id,),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return UserCard(
        user_id=int(row["user_id"]),
        username=row["username"],
        full_name=row["full_name"],
    )


async def submit_request(user_id: int) -> SubmitResult:
    async with _lock:
        cursor = await connection().execute(
            """
            SELECT id FROM requests
            WHERE user_id = ? AND status = 'draft'
            ORDER BY id DESC LIMIT 1
            """,
            (user_id,),
        )
        row = await cursor.fetchone()
        if row is None:
            return SubmitResult("missing")
        request_id = int(row["id"])
        items = await _items_for(request_id)
        if not items:
            return SubmitResult("empty")
        submitted_at = utc_now()
        await connection().execute(
            """
            UPDATE requests
            SET status = 'submitted', submitted_at = ?
            WHERE id = ? AND status = 'draft'
            """,
            (submitted_at, request_id),
        )
        await connection().commit()
        user = await _user_card(user_id)
        if user is None:
            return SubmitResult("missing")
        return SubmitResult(
            "ok",
            RequestBundle(
                request_id=request_id,
                submitted_at=submitted_at,
                user=user,
                items=items,
            ),
        )


async def list_admin_users() -> list[AdminUserRow]:
    async with _lock:
        cursor = await connection().execute(
            """
            SELECT u.user_id, u.username, u.full_name,
                   COUNT(DISTINCT r.id) AS request_count,
                   COUNT(m.id) AS file_count,
                   MAX(r.submitted_at) AS last_at
            FROM users u
            JOIN requests r ON r.user_id = u.user_id AND r.status = 'submitted'
            JOIN media m ON m.request_id = r.id
            GROUP BY u.user_id
            ORDER BY last_at DESC
            """
        )
        rows = await cursor.fetchall()
        return [
            AdminUserRow(
                user_id=int(row["user_id"]),
                username=row["username"],
                full_name=row["full_name"],
                request_count=int(row["request_count"]),
                file_count=int(row["file_count"]),
            )
            for row in rows
        ]


async def list_user_bundles(user_id: int) -> list[RequestBundle]:
    async with _lock:
        user = await _user_card(user_id)
        if user is None:
            return []
        cursor = await connection().execute(
            """
            SELECT id, submitted_at FROM requests
            WHERE user_id = ? AND status = 'submitted'
            ORDER BY id DESC
            """,
            (user_id,),
        )
        rows = await cursor.fetchall()
        bundles: list[RequestBundle] = []
        for row in rows:
            items = await _items_for(int(row["id"]))
            if not items:
                continue
            bundles.append(
                RequestBundle(
                    request_id=int(row["id"]),
                    submitted_at=row["submitted_at"] or "",
                    user=user,
                    items=items,
                )
            )
        return bundles


# ---------------------------------------------------------------------------
# Keyboards
# ---------------------------------------------------------------------------


def start_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Отправить", callback_data="send_proof")]
        ]
    )


def more_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="Да", callback_data="add_more"),
                InlineKeyboardButton(text="Нет, отправить", callback_data="submit_request"),
            ]
        ]
    )


def clip_label(full_name: str, username: str | None, file_count: int) -> str:
    name = full_name.strip() or "Без имени"
    handle = f" @{username}" if username else ""
    suffix = f" · {file_count}"
    text = f"{name}{handle}{suffix}"
    if len(text) <= 64:
        return text
    room = 64 - len(suffix) - 1
    base = f"{name}{handle}"
    if room < 1:
        return text[:64]
    return base[:room] + "…" + suffix


def admin_users_keyboard(users: list[AdminUserRow], page: int) -> InlineKeyboardMarkup:
    total_pages = max(1, (len(users) + PAGE_SIZE - 1) // PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    chunk = users[page * PAGE_SIZE : (page + 1) * PAGE_SIZE]
    rows: list[list[InlineKeyboardButton]] = []
    for user in chunk:
        rows.append(
            [
                InlineKeyboardButton(
                    text=clip_label(user.full_name, user.username, user.file_count),
                    callback_data=f"ao:{user.user_id}",
                )
            ]
        )
    if total_pages > 1:
        nav: list[InlineKeyboardButton] = []
        if page > 0:
            nav.append(InlineKeyboardButton(text="Назад", callback_data=f"au:{page - 1}"))
        nav.append(InlineKeyboardButton(text=f"{page + 1}/{total_pages}", callback_data="au:stay"))
        if page < total_pages - 1:
            nav.append(InlineKeyboardButton(text="Дальше", callback_data=f"au:{page + 1}"))
        rows.append(nav)
    return InlineKeyboardMarkup(inline_keyboard=rows)


# ---------------------------------------------------------------------------
# Album middleware
# ---------------------------------------------------------------------------


class AlbumMiddleware(BaseMiddleware):
    """Collapse a Telegram album into one handler call."""

    def __init__(self, latency: float = ALBUM_LATENCY) -> None:
        self.latency = latency
        self._albums: dict[str, list[Message]] = {}

    async def __call__(
        self,
        handler: Callable[[TelegramObject, dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: dict[str, Any],
    ) -> Any:
        if not isinstance(event, Message) or not event.media_group_id:
            return await handler(event, data)

        group_id = event.media_group_id
        bucket = self._albums.get(group_id)
        if bucket is not None:
            bucket.append(event)
            return None

        bucket = [event]
        self._albums[group_id] = bucket
        try:
            await asyncio.sleep(self.latency)
            data["album"] = list(bucket)
            return await handler(event, data)
        finally:
            self._albums.pop(group_id, None)


# ---------------------------------------------------------------------------
# Media delivery
# ---------------------------------------------------------------------------


def person_name(user: User) -> str:
    parts = [user.first_name or "", user.last_name or ""]
    name = " ".join(part for part in parts if part).strip()
    return name or "Пользователь"


def extract_media(message: Message) -> MediaIn | None:
    if message.photo:
        photo = message.photo[-1]
        return MediaIn(
            file_id=photo.file_id,
            file_unique_id=photo.file_unique_id,
            media_type="photo",
            mime_type="image/jpeg",
            file_name=None,
        )
    if message.video:
        video = message.video
        return MediaIn(
            file_id=video.file_id,
            file_unique_id=video.file_unique_id,
            media_type="video",
            mime_type=video.mime_type,
            file_name=video.file_name,
        )
    document = message.document
    if document is None:
        return None
    mime = document.mime_type or ""
    if not (mime.startswith("image/") or mime.startswith("video/")):
        return None
    return MediaIn(
        file_id=document.file_id,
        file_unique_id=document.file_unique_id,
        media_type="document",
        mime_type=mime,
        file_name=document.file_name,
    )


def format_stamp(iso_ts: str) -> str:
    if not iso_ts:
        return ""
    try:
        moment = datetime.fromisoformat(iso_ts)
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        moment = moment.astimezone(MSK)
    except ValueError:
        return iso_ts
    return moment.strftime("%d.%m.%Y %H:%M")


def bundle_header(bundle: RequestBundle) -> str:
    user = bundle.user
    name = html.escape(user.full_name)
    handle = f" @{html.escape(user.username)}" if user.username else ""
    when = format_stamp(bundle.submitted_at)
    clock = f"{when} · " if when else ""
    return (
        f"<b>Заявка №{bundle.request_id}</b>\n"
        f"{name}{handle}\n"
        f"ID: <code>{user.user_id}</code>\n"
        f"{clock}файлов: {len(bundle.items)}"
    )


def _input_media(item: MediaItem) -> InputMediaPhoto | InputMediaVideo | InputMediaDocument:
    if item.media_type == "photo":
        return InputMediaPhoto(media=item.file_id)
    if item.media_type == "video":
        return InputMediaVideo(media=item.file_id)
    return InputMediaDocument(media=item.file_id)


def _same_family(left: MediaItem, right: MediaItem) -> bool:
    docs = {left.media_type == "document", right.media_type == "document"}
    return len(docs) == 1


async def _send_one(bot: Bot, chat_id: int, item: MediaItem) -> None:
    if item.media_type == "photo":
        await bot.send_photo(chat_id, item.file_id)
    elif item.media_type == "video":
        await bot.send_video(chat_id, item.file_id)
    else:
        await bot.send_document(chat_id, item.file_id)


async def send_items(bot: Bot, chat_id: int, items: list[MediaItem]) -> None:
    batch: list[MediaItem] = []

    async def flush() -> None:
        nonlocal batch
        if not batch:
            return
        current = batch
        batch = []
        if len(current) == 1:
            await _send_one(bot, chat_id, current[0])
            return
        try:
            await bot.send_media_group(chat_id, [_input_media(item) for item in current])
        except Exception:
            log.exception("media group failed, sending one by one")
            for item in current:
                try:
                    await _send_one(bot, chat_id, item)
                except Exception:
                    log.exception("failed to send file %s", item.file_id)

    for item in items:
        if batch and (not _same_family(batch[-1], item) or len(batch) == 10):
            await flush()
        batch.append(item)
    await flush()


async def deliver_bundle(bot: Bot, chat_id: int, bundle: RequestBundle) -> None:
    try:
        await bot.send_message(chat_id, bundle_header(bundle), parse_mode=ParseMode.HTML)
        await send_items(bot, chat_id, bundle.items)
    except Exception:
        log.exception("failed to deliver request %s to %s", bundle.request_id, chat_id)


async def deliver_to_admins(bot: Bot, bundle: RequestBundle, admin_ids: frozenset[int]) -> None:
    for admin_id in admin_ids:
        await deliver_bundle(bot, admin_id, bundle)


# ---------------------------------------------------------------------------
# User handlers
# ---------------------------------------------------------------------------

user_router = Router(name="user")
user_router.message.filter(F.chat.type == "private")
user_router.callback_query.filter(F.message.chat.type == "private")


def _log_delivery(task: asyncio.Task[None]) -> None:
    if task.cancelled():
        return
    exc = task.exception()
    if exc:
        log.error("delivery failed", exc_info=exc)


async def _remember(user: User | None) -> None:
    if user is None:
        return
    await upsert_user(user.id, user.username, person_name(user))


@user_router.message(CommandStart())
async def on_start(message: Message) -> None:
    await _remember(message.from_user)
    await message.answer(START_TEXT, reply_markup=start_keyboard())


@user_router.callback_query(F.data == "send_proof")
async def on_send_proof(callback: CallbackQuery) -> None:
    await callback.answer()
    await _remember(callback.from_user)
    if callback.message is None:
        return
    await callback.message.answer(ASK_MEDIA)


@user_router.callback_query(F.data == "add_more")
async def on_add_more(callback: CallbackQuery) -> None:
    await callback.answer()
    await _remember(callback.from_user)
    if callback.message is None:
        return
    await callback.message.answer(ASK_MORE)


@user_router.callback_query(F.data == "submit_request")
async def on_submit(callback: CallbackQuery, bot: Bot) -> None:
    user = callback.from_user
    if user is None:
        await callback.answer()
        return
    await _remember(user)
    result = await submit_request(user.id)
    if result.status != "ok" or result.bundle is None:
        if result.status == "empty":
            await callback.answer(NEED_MEDIA, show_alert=True)
        else:
            await callback.answer(ALREADY_SENT, show_alert=True)
        return
    await callback.answer()
    if callback.message is not None:
        try:
            await callback.message.edit_reply_markup(reply_markup=None)
        except Exception:
            log.debug("could not clear submit keyboard", exc_info=True)
        await callback.message.answer(DONE_TEXT)
    task = asyncio.create_task(deliver_to_admins(bot, result.bundle, ADMIN_IDS))
    task.add_done_callback(_log_delivery)


def _looks_like_media(message: Message) -> bool:
    return bool(message.photo or message.video or message.document or message.media_group_id)


@user_router.message(lambda message: _looks_like_media(message))
async def on_media(message: Message, album: list[Message] | None = None) -> None:
    await _remember(message.from_user)
    if message.from_user is None:
        return
    messages = album or [message]
    items = [item for item in (extract_media(part) for part in messages) if item is not None]
    if not items:
        await message.answer(TEXT_ERROR)
        return
    await add_media(message.from_user.id, items)
    log.info("user %s attached %s file(s)", message.from_user.id, len(items))
    await message.answer(SUCCESS_TEXT, reply_markup=more_keyboard())


@user_router.message()
async def on_text(message: Message) -> None:
    await message.answer(TEXT_ERROR)


# ---------------------------------------------------------------------------
# Admin handlers
# ---------------------------------------------------------------------------

admin_router = Router(name="admin")
admin_router.message.filter(F.chat.type == "private")
admin_router.callback_query.filter(F.message.chat.type == "private")


def _is_admin(user_id: int | None) -> bool:
    return user_id is not None and user_id in ADMIN_IDS


@admin_router.message(Command("admin"))
async def on_admin(message: Message) -> None:
    if not _is_admin(message.from_user.id if message.from_user else None):
        await message.answer(NO_ACCESS)
        return
    users = await list_admin_users()
    if not users:
        await message.answer(EMPTY_ADMIN)
        return
    await message.answer(ADMIN_TITLE, reply_markup=admin_users_keyboard(users, 0))


@admin_router.callback_query(F.data.startswith("au:"))
async def on_admin_page(callback: CallbackQuery) -> None:
    if not _is_admin(callback.from_user.id):
        await callback.answer(NO_ACCESS, show_alert=True)
        return
    raw = (callback.data or "").split(":", 1)[1]
    if raw == "stay":
        await callback.answer()
        return
    try:
        page = int(raw)
    except ValueError:
        await callback.answer()
        return
    users = await list_admin_users()
    if callback.message is None:
        await callback.answer()
        return
    if not users:
        await callback.answer()
        await callback.message.edit_text(EMPTY_ADMIN)
        return
    await callback.answer()
    await callback.message.edit_text(ADMIN_TITLE, reply_markup=admin_users_keyboard(users, page))


@admin_router.callback_query(F.data.startswith("ao:"))
async def on_admin_open(callback: CallbackQuery, bot: Bot) -> None:
    if not _is_admin(callback.from_user.id):
        await callback.answer(NO_ACCESS, show_alert=True)
        return
    raw = (callback.data or "").split(":", 1)[1]
    try:
        user_id = int(raw)
    except ValueError:
        await callback.answer()
        return
    bundles = await list_user_bundles(user_id)
    if not bundles:
        await callback.answer("У этого пользователя нет файлов", show_alert=True)
        return
    await callback.answer("Отправляю файлы")
    admin_id = callback.from_user.id
    for bundle in bundles:
        try:
            await deliver_bundle(bot, admin_id, bundle)
        except Exception:
            log.exception("admin open failed for user %s", user_id)


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

_lock_handle = None


def _acquire_lock() -> None:
    global _lock_handle
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    handle = open(LOCK_FILE, "a+b")
    try:
        if os.name == "nt":
            handle.seek(0)
            if not handle.read(1):
                handle.write(b"\0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (BlockingIOError, OSError):
        handle.close()
        log.error("bot is already running")
        raise SystemExit(0)
    _lock_handle = handle


async def _setup_commands(bot: Bot) -> None:
    await bot.set_my_commands([BotCommand(command="start", description="Начать")])
    admin_commands = [
        BotCommand(command="start", description="Начать"),
        BotCommand(command="admin", description="Админ-панель"),
    ]
    for admin_id in ADMIN_IDS:
        try:
            await bot.set_my_commands(admin_commands, scope=BotCommandScopeChat(chat_id=admin_id))
        except Exception:
            log.info("admin %s has not started the bot yet", admin_id)


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    token = load_token()
    if not token:
        log.error("BOT_TOKEN is empty")
        raise SystemExit(1)
    _acquire_lock()
    await init_db()
    bot = Bot(token=token)
    dp = Dispatcher()
    dp.message.middleware(AlbumMiddleware())
    dp.include_router(admin_router)
    dp.include_router(user_router)
    try:
        await _setup_commands(bot)
        await dp.start_polling(bot)
    finally:
        await bot.session.close()
        await close_db()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        sys.exit(0)
