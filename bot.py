import asyncio
import logging
import os
import re
from datetime import datetime, timezone

import httpx
from bson import ObjectId
from motor.motor_asyncio import AsyncIOMotorClient
from pyrogram import Client, filters
from pyrogram.errors import UserNotParticipant
from pyrogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("MovieVaultBot")

API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "").strip()
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()

DUMP_CHANNEL_ID = int(os.environ.get("DUMP_CHANNEL_ID", "0"))
ADMIN_IDS = {
    int(x.strip())
    for x in os.environ.get("ADMIN_IDS", "").split(",")
    if x.strip().lstrip("-").isdigit()
}
FORCE_SUB_CHANNEL = os.environ.get("FORCE_SUB_CHANNEL", "").strip()
TMDB_API_KEY = os.environ.get("TMDB_API_KEY", "").strip()
MONGO_URI = os.environ.get("MONGO_URI", "").strip()
AUTO_DELETE_SECONDS = int(os.environ.get("AUTO_DELETE_SECONDS", "600"))

required_env = {
    "API_ID": API_ID,
    "API_HASH": API_HASH,
    "BOT_TOKEN": BOT_TOKEN,
    "DUMP_CHANNEL_ID": DUMP_CHANNEL_ID,
    "MONGO_URI": MONGO_URI,
}
missing = [k for k, v in required_env.items() if not v]
if missing:
    raise RuntimeError(f"Missing env vars: {', '.join(missing)}")

app = Client(
    name="vault_worker",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
)

mongo = AsyncIOMotorClient(MONGO_URI)
files_col = mongo["MovieVault"]["files"]
requests_col = mongo["MovieVault"]["requests"]

SEASON_EP_RE = re.compile(r"[sS](\d{1,2})[eE](\d{1,2})")
QUALITY_RE = re.compile(r"\b(2160p|4k|1080p|720p|480p|web-?dl|bluray|hdrip)\b", re.I)


def parse_title_info(raw_name: str) -> dict:
    cleaned = re.sub(r"[._]+", " ", raw_name).strip()
    ep_match = SEASON_EP_RE.search(cleaned)
    q_match = QUALITY_RE.search(cleaned)

    season = int(ep_match.group(1)) if ep_match else None
    episode = int(ep_match.group(2)) if ep_match else None
    quality = q_match.group(1).upper() if q_match else "HD"
    series_key = cleaned[: ep_match.start()].strip(" -").lower() if ep_match else cleaned.lower()

    return {
        "title": cleaned,
        "series_key": series_key,
        "season": season,
        "episode": episode,
        "quality": quality,
    }


async def lookup_tmdb(query: str) -> dict | None:
    if not TMDB_API_KEY:
        return None
    cleaned = QUALITY_RE.split(SEASON_EP_RE.split(query)[0])[0].strip()
    if not cleaned:
        return None
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            res = await client.get(
                "https://api.themoviedb.org/3/search/multi",
                params={"api_key": TMDB_API_KEY, "query": cleaned, "include_adult": "false"},
            )
            res.raise_for_status()
            items = [
                x for x in res.json().get("results", [])
                if x.get("media_type") in ("movie", "tv")
            ]
            if not items:
                return None
            top = items[0]
            return {
                "title": top.get("title") or top.get("name") or cleaned,
                "year": (top.get("release_date") or top.get("first_air_date") or "")[:4],
                "rating": top.get("vote_average"),
                "overview": (top.get("overview") or "")[:220],
            }
    except Exception as exc:
        logger.warning("TMDB error: %s", exc)
        return None


async def check_force_sub(client: Client, user_id: int) -> bool:
    if not FORCE_SUB_CHANNEL or user_id in ADMIN_IDS:
        return True
    try:
        await client.get_chat_member(FORCE_SUB_CHANNEL, user_id)
        return True
    except UserNotParticipant:
        return False
    except Exception:
        return True


async def schedule_delete(msg: Message, seconds: int) -> None:
    await asyncio.sleep(seconds)
    try:
        await msg.delete()
    except Exception:
        pass


@app.on_message(filters.command("start") & filters.private)
async def cmd_start(_: Client, message: Message) -> None:
    await message.reply(
        "ဇာတ်ကား သို့မဟုတ် Series နာမည် ရိုက်ထည့်ပြီး ရှာနိုင်ပါတယ်။\n"
        "Commands: `/stats`, `/requests`"
    )


@app.on_message(filters.command("stats") & filters.private)
async def cmd_stats(_: Client, message: Message) -> None:
    total = await files_col.count_documents({})
    pending = await requests_col.count_documents({"status": "pending"})
    await message.reply(f"Indexed files: **{total}**\nPending requests: **{pending}**")


@app.on_message(filters.command("requests") & filters.private)
async def cmd_requests(_: Client, message: Message) -> None:
    if not message.from_user or message.from_user.id not in ADMIN_IDS:
        return
    rows = await requests_col.find({"status": "pending"}).sort("_id", -1).to_list(length=15)
    if not rows:
        await message.reply("Pending request မရှိပါ။")
        return
    text = "\n".join(f"- `{r['query']}` (user `{r['user_id']}`)" for r in rows)
    await message.reply("**Pending Requests:**\n" + text)


@app.on_message(filters.chat(DUMP_CHANNEL_ID) & (filters.video | filters.document))
async def index_channel_media(client: Client, message: Message) -> None:
    media = message.video or message.document
    raw_name = (message.caption or getattr(media, "file_name", None) or "untitled").strip()
    meta = parse_title_info(raw_name)
    size_mb = round((media.file_size or 0) / (1024 * 1024), 1)

    await files_col.update_one(
        {"file_unique_id": media.file_unique_id},
        {
            "$set": {
                "file_id": media.file_id,
                "file_unique_id": media.file_unique_id,
                "title": meta["title"],
                "series_key": meta["series_key"],
                "season": meta["season"],
                "episode": meta["episode"],
                "quality": meta["quality"],
                "size_mb": size_mb,
                "updated_at": datetime.now(timezone.utc),
            }
        },
        upsert=True,
    )
    logger.info("Indexed %s (%s MB)", meta["title"], size_mb)

    key_pattern = re.escape(meta["series_key"][:25])
    if key_pattern:
        matched = await requests_col.find(
            {"status": "pending", "query": {"$regex": key_pattern, "$options": "i"}}
        ).to_list(length=25)
        for req in matched:
            try:
                await client.send_message(
                    req["user_id"],
                    f"တောင်းဆိုထားတဲ့ **{meta['title']}** ရောက်ပါပြီ။ ပြန်ရှာပြီး Download လုပ်နိုင်ပါတယ်။",
                )
                await requests_col.update_one({"_id": req["_id"]}, {"$set": {"status": "done"}})
            except Exception:
                pass


@app.on_message(filters.text & filters.private & ~filters.command(["start", "stats", "requests"]))
async def search_media(client: Client, message: Message) -> None:
    if not message.from_user:
        return
    user_id = message.from_user.id

    if not await check_force_sub(client, user_id):
        url = (
            f"https://t.me/{FORCE_SUB_CHANNEL.lstrip('@')}"
            if FORCE_SUB_CHANNEL.startswith("@")
            else "https://t.me/"
        )
        await message.reply(
            "ဖိုင်ယူဖို့ Channel ကို အရင် Join ပေးပါ။",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("Join Channel", url=url)]]),
        )
        return

    query = message.text.strip()
    tokens = [re.escape(t) for t in query.split() if t]
    cond = {"$and": [{"title": {"$regex": t, "$options": "i"}} for t in tokens]} if tokens else {}
    matches = await files_col.find(cond).limit(12).to_list(length=12)

    if not matches:
        req_doc = await requests_col.find_one_and_update(
            {"user_id": user_id, "query": query.lower(), "status": "pending"},
            {"$setOnInsert": {"user_id": user_id, "query": query.lower(), "status": "pending"}},
            upsert=True,
            return_document=True,
        )
        await message.reply(
            f"**{query}** ကို မတွေ့သေးပါ။",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("Admin ကို တောင်းဆိုမယ်", callback_data=f"req:{req_doc['_id']}")]]
            ),
        )
        return

    tmdb = await lookup_tmdb(query)
    header = f"**{query}** အတွက် ရလဒ်များ"
    if tmdb:
        yr = f" ({tmdb['year']})" if tmdb.get("year") else ""
        rt = f" | TMDB {tmdb['rating']}" if tmdb.get("rating") else ""
        header = f"**{tmdb['title']}**{yr}{rt}\n{tmdb['overview']}\n\nရလဒ်များ:"

    buttons = []
    for item in matches:
        ep_tag = (
            f"S{item['season']:02d}E{item['episode']:02d} "
            if item.get("season") is not None and item.get("episode") is not None
            else ""
        )
        label = f"{ep_tag}[{item['quality']}] {item['title'][:28]} ({item['size_mb']} MB)"
        buttons.append([InlineKeyboardButton(label, callback_data=f"dl:{item['_id']}")])

    await message.reply(header, reply_markup=InlineKeyboardMarkup(buttons))


@app.on_callback_query(filters.regex(r"^dl:"))
async def cb_download(client: Client, callback: CallbackQuery) -> None:
    if not callback.from_user or not callback.message:
        return
    if not await check_force_sub(client, callback.from_user.id):
        await callback.answer("Channel ကို အရင် Join ပေးပါ။", show_alert=True)
        return

    oid = callback.data.split(":", 1)[1]
    if not ObjectId.is_valid(oid):
        await callback.answer("Invalid ID", show_alert=True)
        return

    doc = await files_col.find_one({"_id": ObjectId(oid)})
    if not doc:
        await callback.answer("ဖိုင်မရှိတော့ပါ။", show_alert=True)
        return

    await callback.answer("ပို့ပေးနေပါတယ်...")
    sent = await client.send_cached_media(
        chat_id=callback.message.chat.id,
        file_id=doc["file_id"],
        caption=(
            f"**{doc['title']}** [{doc['quality']}]\n"
            f"{AUTO_DELETE_SECONDS // 60} မိနစ်ကြာရင် အလိုအလျောက် ပျက်ပါမယ်။ Saved Messages ထဲ Forward ထားပါ။"
        ),
    )
    asyncio.create_task(schedule_delete(sent, AUTO_DELETE_SECONDS))


@app.on_callback_query(filters.regex(r"^req:"))
async def cb_request(client: Client, callback: CallbackQuery) -> None:
    oid = callback.data.split(":", 1)[1]
    req = await requests_col.find_one({"_id": ObjectId(oid)}) if ObjectId.is_valid(oid) else None
    if not req:
        await callback.answer("တောင်းဆိုပြီးသား ဖြစ်နေပါတယ်။", show_alert=True)
        return

    sender = callback.from_user.id if callback.from_user else 0
    for admin_id in ADMIN_IDS:
        try:
            await client.send_message(admin_id, f"Request from `{sender}`: **{req['query']}**")
        except Exception:
            pass
    await callback.answer("Admin ထံ အကြောင်းကြားပြီးပါပြီ။", show_alert=True)


if __name__ == "__main__":
    logger.info("Vault bot starting...")
    app.run()