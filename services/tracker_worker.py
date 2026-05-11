"""
Воркер отслеживания Twitter (с кнопками под твитом)
"""
import asyncio
import time
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Set
from aiogram import Bot
from database import db
from services.twitter import twitter_service, Tweet
from services.translator import translate_to_russian
from keyboards import tweet_keyboard
from locales import get_text
import logging

logger = logging.getLogger(__name__)
MSK = timezone(timedelta(hours=3))
CAPTION_LIMIT = 1024
MSG_LIMIT = 4096


class TrackerWorker:
    def __init__(self, bot: Bot):
        self.bot = bot
        self.running = False
        self._task: asyncio.Task = None
        self._last_ids: Dict[str, str] = {}
        self._trial_targets: Set[str] = set()

    def calculate_interval(self, n: int) -> float:
        a = twitter_service.get_available_accounts_count()
        if a <= 0: return 30.0
        if n <= 0: return 5.0
        return max(3.0, min(30.0, (n * 60) / (33 * a)))

    async def start(self):
        if self.running: return
        self.running = True
        self._task = asyncio.create_task(self._loop())
        logger.info("Tracker worker started")

    async def stop(self):
        self.running = False
        if self._task:
            self._task.cancel()
            try: await self._task
            except asyncio.CancelledError: pass
        logger.info("Tracker worker stopped")

    async def _load_trial_targets(self):
        try:
            async with db._connection.execute(
                """SELECT DISTINCT t.twitter_username FROM tracking t JOIN users u ON t.user_id = u.user_id
                   WHERE u.banned = 0 AND u.tier IS NOT NULL AND u.tier != 'trial'
                   AND u.subscription_until > datetime('now')""") as c:
                paid = {r["twitter_username"] for r in await c.fetchall()}
            async with db._connection.execute(
                """SELECT DISTINCT t.twitter_username FROM tracking t JOIN users u ON t.user_id = u.user_id
                   WHERE u.banned = 0 AND u.tier = 'trial'
                   AND u.subscription_until > datetime('now')""") as c:
                trial = {r["twitter_username"] for r in await c.fetchall()}
            self._trial_targets = trial - paid
        except:
            self._trial_targets = set()

    async def _loop(self):
        cycle = 0
        while self.running:
            try:
                targets = await db.get_all_tracking_targets()
                if not targets:
                    await asyncio.sleep(5)
                    continue
                cycle += 1
                if cycle % 10 == 1:
                    await self._load_trial_targets()
                interval = self.calculate_interval(len(targets))
                if cycle % 20 == 1:
                    logger.info(f"Цикл #{cycle} | Целей: {len(targets)} | Акков: {twitter_service.get_available_accounts_count()}/{len(twitter_service.accounts)} | {interval:.1f}с")
                start = time.time()
                await asyncio.gather(*[self._process(u) for u in targets])
                await asyncio.sleep(max(1.0, interval - (time.time() - start)))
            except asyncio.CancelledError: break
            except Exception as e:
                logger.error(f"Worker: {e}")
                await asyncio.sleep(5)

    async def _process(self, username: str):
        try:
            use_gql = username not in self._trial_targets
            tweets = await twitter_service.fetch_tweets(username, use_graphql=use_gql)
            if not tweets: return

            last_id = self._last_ids.get(username)
            if last_id is None:
                last_id = await db.get_tracking_last_tweet_id(username)
                if last_id:
                    self._last_ids[username] = last_id

            new = []
            for t in tweets:
                try:
                    if last_id and int(t.id) <= int(last_id): break
                    new.append(t)
                except: continue
            if not new: return

            self._last_ids[username] = new[0].id
            await db.update_last_tweet_id(username, new[0].id)

            if not last_id:
                logger.info(f"Init @{username}, id={new[0].id}")
                return

            users = await db.get_users_tracking(username)
            if not users: return

            for t in sorted(new, key=lambda x: int(x.id)):
                logger.info(f"🔔 @{username} ID:{t.id}")
                await self._notify(t, users)
                await asyncio.sleep(0.3)
        except Exception as e:
            logger.error(f"@{username}: {e}")

    async def _notify(self, tweet: Tweet, users: List[Dict]):
        tr_cache = None
        tr_done = False

        for u in users:
            try:
                if tweet.is_retweet and not u.get("filter_retweets", True): continue
                if tweet.is_reply and not u.get("filter_replies", True): continue

                tr = None
                if u.get("filter_translate"):
                    if not tr_done:
                        tr_cache = await translate_to_russian(tweet.text)
                        tr_done = True
                    tr = tr_cache

                show_link = bool(u.get("filter_link", True))
                msg = self._fmt(tweet, tr, show_link)
                kb = tweet_keyboard(tweet.author_username)

                if tweet.media_url:
                    try:
                        await self.bot.send_photo(chat_id=u["user_id"], photo=tweet.media_url,
                            caption=msg[:CAPTION_LIMIT], parse_mode="HTML", reply_markup=kb)
                    except:
                        await self.bot.send_message(chat_id=u["user_id"], text=msg[:MSG_LIMIT],
                            parse_mode="HTML", reply_markup=kb)
                else:
                    await self.bot.send_message(chat_id=u["user_id"], text=msg[:MSG_LIMIT],
                        parse_mode="HTML", reply_markup=kb)
            except Exception as e:
                logger.error(f"Send {u['user_id']}: {e}")

    def _fmt(self, t: Tweet, tr: str = None, link: bool = True) -> str:
        if t.is_retweet:
            h = get_text("alert_retweet", username=t.author_username)
            if t.retweeted_from: h += f"\n<i>Оригинал: @{t.retweeted_from}</i>"
        elif t.is_reply:
            h = get_text("alert_reply", username=t.author_username)
        else:
            h = get_text("alert_new_post", username=t.author_username)

        mx = 400 if t.media_url else 800
        txt = t.text[:mx] + ("..." if len(t.text) > mx else "")
        dt = t.created_at.astimezone(MSK).strftime("%d.%m.%Y %H:%M")
        msg = f"{h}\n\n{txt}\n\n🕐 {dt} МСК"
        if link:
            msg += f' • <a href="{t.url}">ссылка</a>'
        if tr:
            tmx = 300 if t.media_url else 600
            msg += f"\n\n🌐 <b>Перевод:</b>\n<i>{tr[:tmx]}{'...' if len(tr) > tmx else ''}</i>"
        return msg


tracker_worker: TrackerWorker = None

def init_tracker_worker(bot: Bot) -> TrackerWorker:
    global tracker_worker
    tracker_worker = TrackerWorker(bot)
    return tracker_worker

