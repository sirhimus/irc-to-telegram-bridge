"""Личный мост IRC <-> Telegram. Только стандартная библиотека Python 3.9+."""
import asyncio
import base64
import html
import json
import logging
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.request
from collections import OrderedDict, deque

try:
    import fcntl
except ImportError:                           # Windows
    fcntl = None

log = logging.getLogger("bridge")
FORMATTING = re.compile(r"\x03(?:\d{1,2}(?:,\d{1,2})?)?|\x04(?:[0-9a-fA-F]{6})?|[\x00-\x02\x05-\x1f\x7f]")
NICK_OK = re.compile(r"[A-Za-z\[\]\\`_^{|}][A-Za-z0-9\[\]\\`_^{|}-]{0,29}")
MEDIA = ("photo", "sticker", "video", "voice", "document", "animation", "audio", "video_note")
JOIN_ERRORS = {"403", "405", "471", "473", "474", "475", "476", "477", "489"}


def parse_channels(raw):
    """'#a|ключ|Имя, #b' -> список (канал, ключ, подпись)."""
    result = []
    for item in filter(None, (x.strip() for x in raw.split(","))):
        name, key, label = ([p.strip() for p in item.split("|")] + ["", ""])[:3]
        result.append((name, key, label or name))
    return result


def parse_line(line):
    if line.startswith("@"):
        line = line.partition(" ")[2]
    prefix = ""
    if line.startswith(":"):
        prefix, _, line = line[1:].partition(" ")
    head, sep, tail = line.partition(" :")
    parts = head.split()
    if sep:
        parts.append(tail)
    return prefix.split("!")[0], (parts[0].upper() if parts else ""), parts[1:]


def split_text(text, limit=380):
    """Режет текст на куски не длиннее limit байт (лимит строки IRC - 512)."""
    for line in text.splitlines():
        line = FORMATTING.sub("", line).strip()
        while line:
            chunk = line.encode()[:limit].decode(errors="ignore")
            if len(chunk) < len(line) and " " in chunk:
                chunk = chunk.rsplit(" ", 1)[0] or chunk
            yield chunk
            line = line[len(chunk):].strip()


class Bridge:
    def __init__(self, env):
        self.host = env.get("IRC_HOST", "nexus.hybridirc.com")
        self.port = int(env.get("IRC_PORT", "6697"))
        self.tls = env.get("IRC_TLS", "1") != "0"
        self.nick = self.base_nick = env.get("IRC_NICK", "SirhimusTheFourth")
        self.account = self.base_nick         # логин SASL не меняется вместе с ником
        self.wanted_nick = None
        self.password = env.get("IRC_SASL_PASSWORD", "")
        self.channels = parse_channels(env["IRC_CHANNELS"])
        if not self.channels:
            raise ValueError("IRC_CHANNELS is empty")
        self.labels = {n.lower(): label for n, _, label in self.channels}
        self.owner = int(env.get("TELEGRAM_OWNER_ID") or 0)
        self.api = "%s/bot%s/" % (env.get("TELEGRAM_API", "https://api.telegram.org"),
                                  env["TELEGRAM_TOKEN"].strip())
        self.current = self.channels[0][0]
        self.state_file = env.get("STATE_FILE") or os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "bridge_state.json")
        self.topics = {}                      # канал -> (id группы, id темы или None)
        self.dialogs = {}                     # ник строчными -> (ник, id группы, id темы)
        self.panels = {}                      # канал -> (id группы, id закреплённого сообщения)
        self.panel_every = float(env.get("PANEL_SECONDS", "15"))
        self.created = deque(maxlen=10)       # когда создавали темы для личек
        self.topic_warned = False
        self.tasks = set()
        try:
            with open(self.state_file, encoding="utf-8") as f:
                saved = json.load(f)
            self.topics = {c: tuple(d) for c, d in saved["topics"].items() if c in self.labels}
            self.dialogs = {n: tuple(d) for n, d in saved.get("dialogs", {}).items()}
            self.panels = {c: tuple(p) for c, p in saved.get("panels", {}).items() if c in self.topics}
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
            log.warning("Не прочитал %s: %s", self.state_file, e)
        self.joined = set()
        self.members = {}                     # канал -> {ник строчными: ник}, без самого бота
        self.away = {}                        # ник строчными -> причина ("" - неизвестна)
        self.away_notify = False              # сервер сам сообщает о смене away
        self.whois_queue = deque(maxlen=200)  # у кого спросить причину away
        self.whois_sent = set()
        self.writer = None
        self.outbox = deque(maxlen=2000)      # ((канал, ник) или None, готовый HTML, куда)
        self.wake = asyncio.Event()
        self.origins = OrderedDict()          # (чат, id сообщения Telegram) -> (канал, ник)
        self.irc_lock = asyncio.Lock()
        self.reported_down = False

    # ---------- Telegram ----------
    def _call(self, method, params, timeout):
        req = urllib.request.Request(self.api + method, json.dumps(params).encode(),
                                     {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            try:
                return json.load(e)
            except ValueError:
                return {"ok": False, "error_code": e.code}

    async def call(self, method, http_timeout=30, **params):
        return await asyncio.get_running_loop().run_in_executor(
            None, self._call, method, params, http_timeout)

    def to_telegram(self, source, text, dest=None):
        self.outbox.append((source, text, dest))
        self.wake.set()

    async def telegram_sender(self):
        while True:
            await self.wake.wait()
            await asyncio.sleep(1)            # собираем пачку, чтобы не упереться в лимиты
            if not self.outbox:
                self.wake.clear()
                continue
            if not self.owner:
                self.outbox.clear()
                continue
            # склеиваем только подряд идущее от одного автора, чтобы реплай знал, кого тегать
            source, text, dest = self.outbox.popleft()
            while self.outbox and (self.outbox[0][0], self.outbox[0][2]) == (source, dest) \
                    and len(text) + len(self.outbox[0][1]) < 3500:
                text += "\n" + self.outbox.popleft()[1]
            if source and source[0] not in self.labels:
                if await self.deliver_dialog(source, text):
                    continue
                text = "✉️ <i>Личное сообщение</i>\n" + text
            else:
                topic = self.topics.get(source[0]) if source else dest
                if topic and not await self.deliver(source, text, *topic):
                    continue
                if source:
                    text = "📻 <i>%s</i>\n%s" % (html.escape(self.labels[source[0]]), text)
            await self.deliver(source, text, self.owner)   # личка: по умолчанию и если тема недоступна

    async def deliver_dialog(self, source, text):
        """Кладёт личное сообщение в тему собеседника, создавая её при необходимости."""
        for _ in range(2):
            if source[0] not in self.dialogs and not await self.create_dialog(source[1]):
                return False
            error = await self.deliver(source, text, *self.dialogs[source[0]][1:])
            if not error:
                return True
            if "thread not found" not in error:
                return False
            self.dialogs.pop(source[0], None)             # тему удалили - создаём заново
        return False

    async def create_dialog(self, nick):
        groups = [d[0] for d in self.topics.values()] + [d[1] for d in self.dialogs.values()]
        if not groups:
            return False
        if len(self.created) == self.created.maxlen and time.monotonic() - self.created[0] < 3600:
            return False                      # не больше 10 новых тем в час: защита от спама
        r = await self.request("createForumTopic", chat_id=groups[0], name=nick[:128])
        if not r.get("ok"):
            if not self.topic_warned:
                self.topic_warned = True
                self.to_telegram(None, "⚠️ Не смог создать тему для лички: %s. Дайте боту в группе "
                                 "право «Управление темами»." % html.escape(str(r.get("description"))))
            return False
        self.topic_warned = False
        self.created.append(time.monotonic())
        self.dialogs[nick.lower()] = (nick, groups[0], r["result"]["message_thread_id"])
        self.save_state()
        return True

    def rename_dialog(self, old, new):
        """Собеседник сменил ник: ответы должны идти ему, а не тому, кто займёт старый ник."""
        if old.lower() not in self.dialogs or (
                new.lower() != old.lower() and new.lower() in self.dialogs):
            return
        _, chat, thread = self.dialogs.pop(old.lower())
        self.dialogs[new.lower()] = (new, chat, thread)
        self.save_state()
        task = asyncio.create_task(self.request(
            "editForumTopic", chat_id=chat, message_thread_id=thread, name=new[:128]))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def request(self, method, **params):
        """Вызов Telegram с повторами при лимитах и сбоях связи."""
        delay = 2
        while True:
            try:
                r = await self.call(method, **params)
            except (OSError, ValueError) as e:
                r = {"ok": False, "error_code": 500, "description": type(e).__name__}
            if r.get("ok"):
                return r
            code = r.get("error_code", 500)
            log.warning("Telegram: %s %s", code, r.get("description", ""))
            if code != 429 and code < 500:
                return r
            await asyncio.sleep(r.get("parameters", {}).get("retry_after", delay))
            delay = min(delay * 2, 60)

    async def deliver(self, source, text, chat, thread=None):
        """Отправляет сообщение. Возвращает текст ошибки или пустую строку."""
        extra = {"message_thread_id": thread} if thread else {}
        if source and not source[1]:
            extra["disable_notification"] = True      # входы и выходы - без звука
        r = await self.request("sendMessage", chat_id=chat, text=text, parse_mode="HTML",
                               link_preview_options={"is_disabled": True}, **extra)
        if not r.get("ok"):
            return r.get("description") or "error"
        if source:
            self.origins[chat, r["result"]["message_id"]] = source
            if len(self.origins) > 5000:
                self.origins.popitem(last=False)
        return ""

    async def telegram_reader(self):
        offset = 0
        while True:
            try:
                r = await self.call("getUpdates", http_timeout=70, offset=offset,
                                    timeout=50, allowed_updates=["message"])
            except (OSError, ValueError) as e:
                r = {"ok": False, "description": type(e).__name__}
            if not r.get("ok"):
                log.warning("getUpdates: %s", r.get("description", r.get("error_code")))
                await asyncio.sleep(5)
                continue
            for update in r["result"]:
                offset = update["update_id"] + 1
                try:
                    await self.on_telegram(update.get("message") or {})
                except Exception:
                    log.exception("Ошибка обработки сообщения Telegram")

    def active(self, channel):
        label = self.labels[channel]
        if channel not in self.joined:
            return "🔴 %s: нет связи с каналом" % label
        people = sorted(self.members.get(channel, {}).values(), key=str.lower)
        names = "\n\n".join(people)
        if len(names) > 1500:
            names = names[:1500].rsplit("\n\n", 1)[0] + "\n\n…"
        return "👥 %s, в сети %d:\n\n%s" % (label, len(people) + 1, "\n\n".join(
            filter(None, [names, self.nick + " (вы)"])))

    def bind(self, channel, dest):
        """Привязывает канал к теме; channel=None - отвязывает тему."""
        old = self.topics
        self.topics = {c: d for c, d in self.topics.items() if d != dest and c != channel}
        self.dialogs = {n: d for n, d in self.dialogs.items() if d[1:] != dest}
        if channel:
            self.topics[channel] = dest
        self.panels = {c: p for c, p in self.panels.items() if self.topics.get(c) == old.get(c)}
        return self.save_state()

    def panel_text(self, channel):
        head = "📌 <b>%s</b>\nНик: %s\n\n" % (html.escape(self.labels[channel]), html.escape(self.nick))
        if channel not in self.joined:
            return head + "🔴 Нет связи с каналом, переподключаюсь"
        people = sorted(self.members.get(channel, {}).items())
        blocks = ["👥 В сети %d" % (len(people) + 1)]
        plain = ["💬 Без статуса:", "<b>%s</b> (вы)" % html.escape(self.nick)]
        size = hidden = 0
        for low, nick in people:
            row = "<b>%s</b>" % html.escape(nick)
            if low in self.away:
                reason = self.away[low]
                row = "🎮 %s\n<i>Away%s</i>" % (row, ": " + html.escape(reason) if reason else "")
            size += len(row) + 2
            if size > 3400:                   # лимит сообщения Telegram - 4096
                hidden += 1
            else:
                (blocks if low in self.away else plain).append(row)
        blocks.append("\n".join(plain))
        if hidden:
            blocks.append("…и ещё %d" % hidden)
        return head + "\n\n".join(blocks)

    @staticmethod
    def stamp(text):
        return text + "\n\n<i>Обновлено в %s</i>" % time.strftime("%H:%M")

    async def create_panel(self, channel):
        """Присылает и закрепляет панель. Возвращает текст ошибки или пустую строку."""
        chat, thread = self.topics[channel]
        extra = {"message_thread_id": thread} if thread else {}
        r = await self.request("sendMessage", chat_id=chat, text=self.stamp(self.panel_text(channel)),
                               parse_mode="HTML", disable_notification=True, **extra)
        if not r.get("ok"):
            return "⚠️ Не смог создать панель: %s" % r.get("description")
        old = self.panels.get(channel)
        self.panels[channel] = (chat, r["result"]["message_id"])
        note = self.save_state()
        if old:
            for method in ("unpinChatMessage", "deleteMessage"):
                await self.request(method, chat_id=old[0], message_id=old[1])
        r = await self.request("pinChatMessage", chat_id=chat, disable_notification=True,
                               message_id=self.panels[channel][1])
        if not r.get("ok"):
            return ("⚠️ Панель работает, но закрепить не смог. Дайте боту право «Закрепление сообщений» "
                    "и повторите /panel или закрепите сами." + note)
        return note

    async def panel_loop(self):
        """Правит панели при изменениях и раз в 5 минут, чтобы было видно, что бот жив."""
        shown = {}
        while True:
            await asyncio.sleep(self.panel_every)
            for channel, panel in list(self.panels.items()):
                text = self.panel_text(channel)
                before = shown.get(panel)
                if before and before[0] == text and time.monotonic() - before[1] < 300:
                    continue
                r = await self.request("editMessageText", chat_id=panel[0], message_id=panel[1],
                                       text=self.stamp(text), parse_mode="HTML")
                shown[panel] = (text, time.monotonic())
                if not r.get("ok") and "to edit not found" in r.get("description", "") \
                        and self.panels.get(channel) == panel:
                    del self.panels[channel]              # панель удалили
                    self.save_state()

    def save_state(self):
        try:
            with open(self.state_file, "w", encoding="utf-8") as f:
                json.dump({"topics": self.topics, "dialogs": self.dialogs, "panels": self.panels},
                          f, ensure_ascii=False)
            return ""
        except OSError as e:
            log.warning("Не записал %s: %s", self.state_file, e)
            return " ⚠️ Не смог сохранить, после перезапуска забуду."

    async def on_telegram(self, msg):
        chat = msg.get("chat", {})
        user = msg.get("from", {}).get("id")
        private = chat.get("type") == "private"
        if not private and (not self.owner or user != self.owner):
            return
        dest = None if private else (
            chat["id"], msg.get("message_thread_id") if msg.get("is_topic_message") else None)
        bound = next((c for c, d in self.topics.items() if d == dest), None)
        partner = next((d[0] for d in self.dialogs.values() if d[1:] == dest), None)
        text = msg.get("text", "")
        if user != self.owner:
            if not self.owner and text.startswith(("/start", "/id")):
                await self.call("sendMessage", chat_id=chat["id"],
                                text="Ваш TELEGRAM_OWNER_ID: %s" % user)
            return
        say = lambda t: self.to_telegram(None, html.escape(t), dest)
        if not text.strip():
            if (private or bound or partner) and any(k in msg for k in MEDIA):
                say("⚠️ Пересылаю только текст.")
            return
        command = text.split()[0].lower().partition("@")[0] or "@"
        if command in ("/bind", "/unbind"):
            if private:
                return say("Эта команда для темы в группе.")
            if command == "/unbind":
                return say("Тема отвязана." + self.bind(None, dest))
            number = (text.split() + [""])[1]
            if number not in [str(i + 1) for i in range(len(self.channels))]:
                return say("Пример: /bind 1. Каналы: " + ", ".join(
                    "%d - %s" % (i, c[2]) for i, c in enumerate(self.channels, 1)))
            name = self.channels[int(number) - 1][0].lower()
            return say("Готово, здесь теперь: " + self.labels[name] + self.bind(name, dest))
        if command[1:].isdigit() and command[0] == "/" and 1 <= int(command[1:]) <= len(self.channels):
            self.current = self.channels[int(command[1:]) - 1][0]
            return say("Теперь пишем в: " + self.labels[self.current.lower()])
        if command == "/msg":
            return say(await self.start_dialog(text))
        if command == "/panel":
            if not bound:
                return say("Панель создаётся в теме, привязанной к каналу через /bind.")
            error = await self.create_panel(bound)
            return say(error) if error else None
        if command == "/active" and partner:
            return say("Это личная переписка с " + partner)
        if command == "/active":
            if not private and not bound:
                return say("Тема не привязана к каналу. Сначала /bind 1 или /bind 2.")
            for channel in [bound] if bound else self.labels:
                say(self.active(channel))
            return
        if command in ("/start", "/help", "/status"):
            rows = ["Ник: %s" % self.nick]
            for i, (name, _, label) in enumerate(self.channels, 1):
                rows.append("/%d %s %s%s" % (i, "🟢" if name.lower() in self.joined else "🔴", label,
                                             "  ← пишем сюда" if name == self.current else ""))
            rows.append("Ответ на сообщение уходит в его канал с @ником автора.")
            rows.append("/nick НовыйНик - сменить ник")
            rows.append("/active - кто в канале")
            rows.append("/msg Ник текст - написать в личку")
            rows.append("/panel - закрепить в теме живую панель")
            return say("\n".join(rows))
        if command == "/nick":
            new = text.split()[1:]
            if len(new) != 1 or not NICK_OK.fullmatch(new[0]):
                return say("Пример: /nick aradod. Латиница, цифры и _-[]{}|^`, до 30 знаков, "
                           "первой не может быть цифра или дефис.")
            if not self.joined:
                return say("⚠️ Нет связи с IRC, ник не сменён.")
            self.wanted_nick = new[0]
            try:
                await self.send("NICK " + new[0])
            except OSError:
                say("⚠️ Связь оборвалась, ник не сменён.")
            return
        if not private and not bound and not partner:
            return
        if text.startswith("/"):
            return say("Не знаю такой команды. Есть /status, /active, /panel, /msg, /nick, /bind, /unbind и /1, /2…")
        target, author = self.origins.get((chat["id"], msg.get("reply_to_message", {}).get("message_id")),
                                          (bound or self.current, None))
        if partner or (author and target not in self.labels):
            target = partner or author        # личка: без @ника
            if not self.joined:
                return say("⚠️ Не отправлено: нет связи с IRC.")
        elif author:
            text = "@%s %s" % (author, text.lstrip())
        if target.lower() in self.labels and target.lower() not in self.joined:
            return say("⚠️ Не отправлено: нет связи с каналом " + self.labels[target.lower()])
        if not await self.send_text(target, text):
            say("⚠️ Связь оборвалась, сообщение могло не дойти.")

    async def send_text(self, target, text):
        try:
            for chunk in split_text(text):
                await self.send("PRIVMSG %s :%s" % (target, chunk))
                await asyncio.sleep(0.7)      # защита от кика за флуд
            return True
        except OSError:
            return False

    async def start_dialog(self, text):
        """/msg ник текст. Возвращает ответ для владельца."""
        parts = text.split(None, 2)
        if len(parts) < 3 or not NICK_OK.fullmatch(parts[1]):
            return "Пример: /msg Cromch привет"
        nick, body = parts[1:]
        low = nick.lower()
        if not self.joined:
            return "⚠️ Не отправлено: нет связи с IRC."
        seen = next((p[low] for p in self.members.values() if low in p), None)
        nick = seen or nick
        if not await self.send_text(nick, body):
            return "⚠️ Связь оборвалась, сообщение могло не дойти."
        # если ника не видно в каналах, тему не создаём: возможно, в нём опечатка
        if (seen or low in self.dialogs) and await self.deliver_dialog(
                (low, nick), "<b>%s</b> (вы): %s" % (html.escape(self.nick), html.escape(body))):
            return "Отправлено, переписка в теме «%s»." % nick
        return "Отправлено: %s. Ответ придёт отдельным сообщением." % nick

    # ---------- IRC ----------
    async def send(self, line):
        async with self.irc_lock:
            if not self.writer:
                raise ConnectionError("IRC is offline")
            self.writer.write((line + "\r\n").encode())
            await self.writer.drain()

    async def irc_loop(self):
        delay = 5
        while True:
            started = time.monotonic()
            try:
                await self.irc_session()
                reason = "сервер закрыл соединение"
            except (OSError, asyncio.TimeoutError, ValueError, asyncio.LimitOverrunError) as e:
                reason = str(e) or type(e).__name__
            if self.writer:
                self.writer.close()
            self.writer = None
            self.joined.clear()
            self.members.clear()
            self.away.clear()
            self.whois_queue.clear()
            self.whois_sent.clear()
            log.warning("IRC отключён: %s", reason)
            if not self.reported_down:
                self.reported_down = True
                self.to_telegram(None, "🔴 IRC отключён: %s. Переподключаюсь." % html.escape(reason))
            if time.monotonic() - started > 300:
                delay = 5
            await asyncio.sleep(delay)
            delay = min(delay * 2, 300)

    async def irc_session(self):
        context = ssl.create_default_context() if self.tls else None
        reader, self.writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port, ssl=context), 30)
        self.nick = self.base_nick
        self.away_notify = False
        await self.send("CAP REQ :away-notify")
        await self.send("NICK " + self.nick)
        await self.send("USER %s 0 * :%s" % (self.base_nick, self.base_nick))
        pinged = False
        while True:
            try:
                raw = await asyncio.wait_for(reader.readline(), 120)
            except asyncio.TimeoutError:
                if pinged:
                    raise
                pinged = True
                await self.send("PING :bridge")
                continue
            if not raw:
                return
            pinged = False
            await self.on_irc(*parse_line(raw.decode(errors="replace").rstrip("\r\n")))

    def event(self, channel, text, reason=""):
        reason = FORMATTING.sub("", reason).strip()
        self.to_telegram((channel, None), "<i>%s</i>" % html.escape(
            text + (" (%s)" % reason[:200] if reason else "")))

    def set_away(self, nick, reason):
        """reason=None или пустой AWAY - вернулся."""
        if reason is None:
            self.away.pop(nick.lower(), None)
        else:
            self.away[nick.lower()] = " ".join(FORMATTING.sub("", reason).split())[:300]

    async def away_loop(self):
        """Узнаёт причины away, а если сервер не шлёт изменения сам - опрашивает его."""
        polled = time.monotonic()
        while True:
            await asyncio.sleep(2)            # не чаще запроса в 2 секунды, чтобы не выкинули за флуд
            try:
                if self.whois_queue:
                    nick = self.whois_queue.popleft()
                    if nick.lower() in self.away:
                        self.whois_sent.add(nick.lower())
                        await self.send("WHOIS " + nick)
                elif not self.away_notify and time.monotonic() - polled > 120:
                    polled = time.monotonic()
                    for channel in list(self.joined):
                        await self.send("WHO " + channel)
            except OSError:
                pass

    def on_presence(self, nick, cmd, args):
        """Входы, выходы, кики и смены ника других людей."""
        low = nick.lower()
        if cmd == "QUIT":
            self.away.pop(low, None)
        elif cmd == "NICK" and low in self.away:
            self.away[args[0].lower()] = self.away.pop(low)
        if cmd in ("QUIT", "NICK"):
            for channel, people in self.members.items():
                if low in people:
                    del people[low]
                    if cmd == "QUIT":
                        self.event(channel, "🔴 Выход: " + nick, args[-1] if args else "")
                    else:
                        people[args[0].lower()] = args[0]
                        self.event(channel, "✏️ %s теперь %s" % (nick, args[0]))
            return
        channel = args[0].lower()
        if channel not in self.labels:
            return
        people = self.members.setdefault(channel, {})
        if cmd == "JOIN":
            people[low] = nick
            self.event(channel, "🟢 Вход: " + nick)
        elif cmd == "PART":
            people.pop(low, None)
            self.event(channel, "🔴 Выход: " + nick, args[1] if len(args) > 1 else "")
        else:
            people.pop(args[1].lower(), None)
            self.event(channel, "🔴 Кик: " + args[1], args[2] if len(args) > 2 else "")
        gone = args[1].lower() if cmd == "KICK" else low
        if cmd != "JOIN" and not any(gone in p for p in self.members.values()):
            self.away.pop(gone, None)         # больше не видим этого человека

    async def join(self, name, key):
        await self.send(("JOIN %s %s" % (name, key)).strip())

    async def on_irc(self, nick, cmd, args):
        me = nick.lower() == self.nick.lower()
        if cmd == "PING":
            await self.send("PONG :" + (args[-1] if args else ""))
        elif cmd == "CAP" and len(args) > 2 and args[1] in ("ACK", "NAK"):
            accepted = args[1] == "ACK"
            if "away-notify" in args[2]:
                self.away_notify = accepted
                await self.send("CAP REQ :sasl" if self.password else "CAP END")
            else:
                await self.send("AUTHENTICATE PLAIN" if accepted else "CAP END")
        elif cmd == "AUTHENTICATE":
            token = "\0%s\0%s" % (self.account, self.password)
            await self.send("AUTHENTICATE " + base64.b64encode(token.encode()).decode())
        elif cmd in ("903", "904", "905", "906", "908"):
            if cmd != "903":
                self.to_telegram(None, "⚠️ IRC не принял пароль ника.")
            await self.send("CAP END")
        elif cmd == "433" and args[0] == "*":
            self.nick += "_"
            await self.send("NICK " + self.nick)
        elif cmd in ("432", "433", "437", "438", "447") and args[0] != "*":
            self.wanted_nick = None
            self.to_telegram(None, "⚠️ Ник не сменён: " + html.escape(args[-1]))
        elif cmd == "432":
            raise ValueError("сервер не принимает ник " + self.nick)
        elif cmd == "001":
            self.nick = args[0]
            for name, key, _ in self.channels:
                await self.join(name, key)
        elif cmd == "NICK" and me:
            self.nick = args[0]
            if self.wanted_nick and self.nick.lower() == self.wanted_nick.lower():
                self.base_nick = self.nick    # с ним же и переподключаемся
            self.wanted_nick = None
            self.to_telegram(None, "Теперь ник: " + html.escape(self.nick))
        elif cmd == "JOIN" and me:
            channel = args[0].lower()
            if channel in self.labels:
                self.joined.add(channel)
                self.members[channel] = {}
                await self.send("WHO " + channel)
                log.info("Вошёл в %s как %s", channel, self.nick)
                if len(self.joined) == len(self.labels):
                    self.reported_down = False
                    self.to_telegram(None, "🟢 На связи, ник: " + html.escape(self.nick))
        elif cmd in JOIN_ERRORS or cmd == "404":
            what = "Сообщение не принято" if cmd == "404" else "Не пускает в канал"
            self.to_telegram(None, "⚠️ %s: %s" % (what, html.escape(" ".join(args[1:]))))
        elif cmd == "KICK" and args[1].lower() == self.nick.lower():
            channel = args[0].lower()
            self.joined.discard(channel)
            self.members.pop(channel, None)
            self.to_telegram(None, "⚠️ Кикнули из %s: %s. Сам обратно не захожу до перезапуска."
                             % (html.escape(channel), html.escape(args[-1])))
        elif cmd == "353" and len(args) > 3 and args[2].lower() in self.members:
            for name in (n.lstrip("~&@%+!") for n in args[3].split()):
                if name.lower() != self.nick.lower():
                    self.members[args[2].lower()][name.lower()] = name
        elif cmd == "AWAY" and not me:
            self.set_away(nick, args[0] if args else None)
        elif cmd == "352" and len(args) > 6 and args[5].lower() != self.nick.lower():
            if not args[6].startswith("G"):
                self.set_away(args[5], None)
            else:
                known = args[5].lower() in self.away
                if not known:
                    self.set_away(args[5], "")
                # в away бывает меняющаяся статистика: без away-notify переспрашиваем и известных
                if (not known or not self.away_notify) and args[5] not in self.whois_queue:
                    self.whois_queue.append(args[5])
        elif cmd == "301" and len(args) > 2:
            self.set_away(args[1], args[2])
        elif cmd == "318" and len(args) > 1:
            self.whois_sent.discard(args[1].lower())
        elif cmd == "401" and len(args) > 1 and args[1].lower() in self.whois_sent:
            self.whois_sent.discard(args[1].lower())      # вышел раньше, чем мы спросили
        elif cmd in ("401", "486", "531", "716") and len(args) > 2:
            dialog = self.dialogs.get(args[1].lower())
            self.to_telegram(None, "⚠️ Не доставлено, %s: %s" % (
                html.escape(args[1]), html.escape(args[-1])), dialog[1:] if dialog else None)
        elif cmd in ("JOIN", "PART", "KICK", "QUIT", "NICK") and not me:
            if cmd == "NICK":
                self.rename_dialog(nick, args[0])
            self.on_presence(nick, cmd, args)
        elif cmd == "ERROR":
            raise ConnectionError(" ".join(args))
        elif cmd == "PRIVMSG" and len(args) > 1 and nick and not me and (
                args[0].lower() in self.labels or args[0].lower() == self.nick.lower()):
            place = args[0].lower() if args[0].lower() in self.labels else nick.lower()
            text, action = args[1], False
            if text.startswith("\x01"):
                if not text.startswith("\x01ACTION "):
                    return
                text, action = text[8:], True
            text = FORMATTING.sub("", text).strip()
            if text:
                form = "* <b>%s</b> %s" if action else "<b>%s</b>: %s"
                self.to_telegram((place, nick), form % (html.escape(nick), html.escape(text)))

    async def run(self):
        await asyncio.gather(self.telegram_sender(), self.telegram_reader(), self.irc_loop(),
                             self.panel_loop(), self.away_loop())


def single_copy(path):
    """Две копии мешали бы друг другу. Блокировка снимается сама, когда процесс завершится."""
    if not fcntl:
        return None
    try:
        lock = open(path, "w")
    except OSError:
        return None                           # каталог только для чтения
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("Бот уже запущен, вторая копия не нужна.", file=sys.stderr)
        sys.exit(3)
    except OSError:
        pass                                  # файловая система не умеет блокировки
    return lock


async def main():
    try:
        bridge = Bridge(os.environ)
    except KeyError as e:
        print("Не задана переменная окружения %s" % e, file=sys.stderr)
        sys.exit(2)
    except ValueError as e:
        print("Ошибка в настройках: %s" % e, file=sys.stderr)
        sys.exit(2)
    lock = single_copy(bridge.state_file + ".lock")
    try:
        await bridge.run()
    finally:
        if lock:
            lock.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
