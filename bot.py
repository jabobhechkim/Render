import asyncio
import json
import logging
import math
import os
import re
import time
from pathlib import Path

from aiohttp import web
from aiogram import Bot, Dispatcher, F, types
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import FSInputFile, InlineKeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder
from yt_dlp import YoutubeDL

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

TOKEN            = os.getenv("BOT_TOKEN", "")
CHANNEL_USERNAME = "@dls26akks"
HEALTH_PORT      = int(os.getenv("PORT", 8000))
BOT_USERNAME: str = ""

BASE_DIR     = Path(__file__).parent.absolute()
DL_DIR       = BASE_DIR / "downloads"
HIST_FILE    = BASE_DIR / "history.json"
FILEID_FILE  = BASE_DIR / "fileid_cache.json"
COOKIES_FILE = BASE_DIR / "cookies.txt"
DL_DIR.mkdir(exist_ok=True)

MAX_HISTORY      = 10
PAGE_SIZE        = 10
SEARCH_COUNT     = 10
SEARCH_CACHE_TTL = 600
TG_CHUNK_SIZE    = 45 * 1024 * 1024

URL_RE = re.compile(
    r"https?://(?:www\.)?(?:youtube\.com|youtu\.be|instagram\.com|tiktok\.com|"
    r"t\.me|facebook\.com|fb\.watch|twitter\.com|x\.com|vimeo\.com|"
    r"ok\.ru|vk\.com|dailymotion\.com|soundcloud\.com)[^\s]*",
    re.IGNORECASE,
)

_YT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

_DL_CLIENT_COMBOS = [
    {"player_client": ["tv_embedded"],          "player_skip": ["js"]},
    {"player_client": ["tv_embedded", "ios"]},
    {"player_client": ["web_creator"]},
    {"player_client": ["mweb"]},
    {"player_client": ["android"]},
    {"player_client": ["web"]},
]

def _cookies_opt() -> dict:
    if COOKIES_FILE.exists() and COOKIES_FILE.stat().st_size > 0:
        return {"cookiefile": str(COOKIES_FILE)}
    return {}

def _base_opts() -> dict:
    return dict(
        quiet=True,
        no_warnings=True,
        noplaylist=True,
        nocheckcertificate=True,
        retries=2,
        fragment_retries=2,
        concurrent_fragment_downloads=4,
        buffersize=1024 * 128,
        http_headers=_YT_HEADERS,
        **_cookies_opt(),
    )

def load_json(path, default):
    try:
        if path.exists():
            return json.loads(path.read_text())
    except Exception:
        pass
    return default

def save_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2))

def dur_str(sec):
    if not sec:
        return "?"
    h = sec // 3600
    m = (sec % 3600) // 60
    s = sec % 60
    if h:
        return f"{h}:{m:02d}:{s:02d}"
    return f"{m}:{s:02d}"

def size_str(nbytes: int) -> str:
    if nbytes < 1024 * 1024:
        return f"{nbytes / 1024:.1f} KB"
    if nbytes < 1024 * 1024 * 1024:
        return f"{nbytes / 1024 / 1024:.1f} MB"
    return f"{nbytes / 1024 / 1024 / 1024:.2f} GB"

search_cache:   dict = {}
video_info:     dict = {}
fileid_cache:   dict = load_json(FILEID_FILE, {})
prefetch_tasks: dict = {}
prefetch_ready: dict = {}
_dl_locks:      dict = {}
_active_dl:     set  = set()
link_info:      dict = {}
_url_store:     dict = {}

def _load_history():
    return load_json(HIST_FILE, {})

def _add_history(user_id, title, vid):
    h = _load_history()
    uid = str(user_id)
    entries = [e for e in h.get(uid, []) if e.get("video_id") != vid]
    entries.insert(0, {"title": title, "video_id": vid, "ts": int(time.time())})
    h[uid] = entries[:MAX_HISTORY]
    save_json(HIST_FILE, h)

async def check_sub(bot: Bot, user_id: int) -> bool:
    try:
        m = await bot.get_chat_member(CHANNEL_USERNAME, user_id)
        return m.status not in ("left", "kicked", "banned")
    except Exception:
        return True

async def extract_info(url: str) -> dict:
    for combo in _DL_CLIENT_COMBOS:
        opts = {**_base_opts(), **combo}
        try:
            with YoutubeDL(opts) as ydl:
                info = ydl.extract_info(url, download=False)
                if info and info.get("title"):
                    return info
        except Exception:
            continue
    raise Exception("Failed to extract video info")

async def download_video(url: str, video_id: str) -> Path:
    opts = {**_base_opts(), "outtmpl": str(DL_DIR / f"{video_id}.%(ext)s")}
    for combo in _DL_CLIENT_COMBOS:
        opts.update(combo)
        try:
            with YoutubeDL(opts) as ydl:
                ydl.extract_info(url, download=True)
                for f in DL_DIR.glob(f"{video_id}.*"):
                    if f.suffix in [".mp4", ".mkv", ".webm", ".mp3", ".m4a"]:
                        return f
        except Exception:
            continue
    raise Exception("Failed to download video")

async def process_url(message: types.Message, url: str):
    user_id = message.from_user.id
    
    if user_id in _active_dl:
        await message.answer("⏳ Avvalgi yuklab olish tugasin")
        return
    
    _active_dl.add(user_id)
    status_msg = await message.answer("📊 Ma'lumot olinmoqda...")
    
    try:
        info = await extract_info(url)
        title = info.get("title", "No title")
        duration = dur_str(info.get("duration"))
        views = info.get("view_count", 0)
        
        video_id = str(int(time.time() * 1000))
        video_info[video_id] = {"url": url, "title": title}
        
        keyboard = InlineKeyboardBuilder()
        keyboard.row(
            InlineKeyboardButton(text="📹 Video", callback_data=f"dl_video_{video_id}"),
            InlineKeyboardButton(text="🎵 Audio", callback_data=f"dl_audio_{video_id}")
        )
        
        await status_msg.edit_text(
            f"🎬 <b>{title[:100]}</b>\n\n"
            f"⏱ Davomiylik: {duration}\n"
            f"👁 Ko'rishlar: {views:,}\n\n"
            f"Tanlang:",
            parse_mode=ParseMode.HTML,
            reply_markup=keyboard.as_markup()
        )
        
    except Exception as e:
        await status_msg.edit_text(f"❌ Xatolik: {str(e)[:200]}")
    finally:
        _active_dl.discard(user_id)

# Health check server
async def health_handler(request):
    return web.Response(text="OK", status=200)

async def start_health_server():
    app = web.Application()
    app.router.add_get("/health", health_handler)
    app.router.add_get("/", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", HEALTH_PORT)
    await site.start()
    logger.info(f"Health check server started on port {HEALTH_PORT}")

async def main():
    # Health check serverini ishga tushirish
    await start_health_server()
    
    # Botni ishga tushirish
    bot = Bot(token=TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher()
    
    # Handlerlarni register qilish
    @dp.message(CommandStart())
    async def start_command(message: types.Message):
        await message.answer(
            "🎬 <b>Video Yuklab Bot</b>\n\n"
            "📹 YouTube, Instagram, TikTok va boshqa platformalardan video yuklab oling\n\n"
            "🔗 <b>Ishlatish:</b> Linkni yuboring\n"
            "🔍 <b>Qidiruv:</b> /search so'z\n"
            "📜 <b>Tarix:</b> /history\n"
            "💡 <b>Kanal:</b> " + CHANNEL_USERNAME,
            parse_mode=ParseMode.HTML
        )
    
    @dp.message(Command("search"))
    async def search_command(message: types.Message):
        query = message.text.replace("/search", "").strip()
        if not query:
            await message.answer("❌ Qidiruv so'zini kiriting: /search <so'z>")
            return
        
        msg = await message.answer(f"🔍 Qidirilmoqda: {query}")
        
        current_time = time.time()
        if query in search_cache and current_time - search_cache[query]["time"] < SEARCH_CACHE_TTL:
            results = search_cache[query]["results"]
        else:
            opts = {**_base_opts(), "quiet": True, "extract_flat": True}
            try:
                with YoutubeDL(opts) as ydl:
                    results = ydl.extract_info(f"ytsearch{SEARCH_COUNT}:{query}", download=False)
                    results = results.get("entries", [])[:SEARCH_COUNT]
                    search_cache[query] = {"results": results, "time": current_time}
            except Exception as e:
                await msg.edit_text(f"❌ Xatolik: {str(e)}")
                return
        
        if not results:
            await msg.edit_text("❌ Hech narsa topilmadi")
            return
        
        builder = InlineKeyboardBuilder()
        for i, item in enumerate(results[:PAGE_SIZE], 1):
            title = item.get("title", "No title")[:50]
            vid = item.get("id")
            builder.row(InlineKeyboardButton(text=f"{i}. {title}", callback_data=f"vid_{vid}"))
        
        await msg.edit_text("📋 <b>Natijalar:</b>\nTanlang:", parse_mode=ParseMode.HTML, reply_markup=builder.as_markup())
    
    @dp.callback_query(F.data.startswith("vid_"))
    async def video_callback(callback: types.CallbackQuery):
        video_id = callback.data.replace("vid_", "")
        
        for query, data in search_cache.items():
            for item in data["results"]:
                if item.get("id") == video_id:
                    url = f"https://youtube.com/watch?v={video_id}"
                    await callback.message.answer(f"📥 Yuklab olinmoqda: {item.get('title')[:50]}")
                    await process_url(callback.message, url)
                    await callback.answer()
                    return
        
        await callback.answer("❌ Video topilmadi", show_alert=True)
    
    @dp.message(Command("history"))
    async def history_command(message: types.Message):
        h = _load_history()
        uid = str(message.from_user.id)
        entries = h.get(uid, [])
        
        if not entries:
            await message.answer("📭 Tarix bo'sh")
            return
        
        builder = InlineKeyboardBuilder()
        for i, entry in enumerate(entries[:PAGE_SIZE], 1):
            title = entry.get("title", "?")[:40]
            vid = entry.get("video_id")
            builder.row(InlineKeyboardButton(text=f"{i}. {title}", callback_data=f"hist_{vid}"))
        
        await message.answer("📜 <b>So'nggi yuklamalar:</b>", parse_mode=ParseMode.HTML, reply_markup=builder.as_markup())
    
    @dp.callback_query(F.data.startswith("hist_"))
    async def history_callback(callback: types.CallbackQuery):
        video_id = callback.data.replace("hist_", "")
        
        h = _load_history()
        uid = str(callback.from_user.id)
        entries = h.get(uid, [])
        
        for entry in entries:
            if entry.get("video_id") == video_id:
                await callback.message.answer(f"📥 Qayta yuklab olinmoqda: {entry.get('title')[:50]}")
                await process_url(callback.message, f"https://youtube.com/watch?v={video_id}")
                await callback.answer()
                return
        
        await callback.answer("❌ Topilmadi", show_alert=True)
    
    @dp.message(F.text & ~F.text.startswith('/'))
    async def handle_url(message: types.Message):
        url = message.text.strip()
        
        if not URL_RE.match(url):
            await message.answer("❌ Noto'g'ri link yoki qo'llab-quvvatlanmaydigan sayt")
            return
        
        if not await check_sub(message.bot, message.from_user.id):
            await message.answer(f"❌ Kanalga obuna bo'ling: {CHANNEL_USERNAME}")
            return
        
        await process_url(message, url)
    
    @dp.callback_query(F.data.startswith("dl_"))
    async def download_callback(callback: types.CallbackQuery):
        _, media_type, video_id = callback.data.split("_")
        
        if video_id not in video_info:
            await callback.answer("❌ Video topilmadi", show_alert=True)
            return
        
        info = video_info[video_id]
        url = info["url"]
        title = info["title"]
        
        await callback.message.answer(f"📥 {media_type.upper()} yuklab olinmoqda: {title[:50]}")
        await callback.answer()
        
        status_msg = await callback.message.answer("⏳ Yuklab olinmoqda...")
        
        try:
            is_audio = media_type == "audio"
            
            opts = {**_base_opts(), "outtmpl": str(DL_DIR / f"{video_id}.%(ext)s")}
            
            if is_audio:
                opts["format"] = "bestaudio/best"
                opts["postprocessors"] = [{
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "mp3",
                    "preferredquality": "192",
                }]
            else:
                opts["format"] = "best[height<=720]/best"
            
            with YoutubeDL(opts) as ydl:
                ydl.extract_info(url, download=True)
            
            ext = "mp3" if is_audio else "mp4"
            file_path = DL_DIR / f"{video_id}.{ext}"
            
            if not file_path.exists():
                for f in DL_DIR.glob(f"{video_id}.*"):
                    if is_audio and f.suffix in [".mp3", ".m4a"]:
                        file_path = f
                        break
                    elif not is_audio and f.suffix in [".mp4", ".mkv", ".webm"]:
                        file_path = f
                        break
            
            if file_path.exists():
                _add_history(callback.from_user.id, title, video_id)
                
                file_size = file_path.stat().st_size
                caption = f"✅ <b>{title[:100]}</b>\n💾 {size_str(file_size)}"
                
                if file_size > TG_CHUNK_SIZE:
                    await status_msg.edit_text(f"⚠️ Fayl hajmi {size_str(file_size)}. Yuklab oling:")
                    await callback.message.answer_document(
                        FSInputFile(file_path),
                        caption=caption,
                        parse_mode=ParseMode.HTML
                    )
                else:
                    if is_audio:
                        await callback.message.answer_audio(
                            FSInputFile(file_path),
                            caption=caption,
                            parse_mode=ParseMode.HTML
                        )
                    else:
                        await callback.message.answer_video(
                            FSInputFile(file_path),
                            caption=caption,
                            parse_mode=ParseMode.HTML
                        )
                
                await status_msg.delete()
                
                try:
                    file_path.unlink()
                except:
                    pass
            else:
                await status_msg.edit_text("❌ Fayl topilmadi")
                
        except Exception as e:
            await status_msg.edit_text(f"❌ Xatolik: {str(e)[:200]}")
    
    # Webhookni tozalash va pollingni boshlash
    await bot.delete_webhook(drop_pending_updates=True)
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())
