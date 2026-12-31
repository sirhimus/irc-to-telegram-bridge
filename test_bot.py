import asyncio, json, os, tempfile, threading, time, unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import bot


class Test(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sent, self.updates, self.irc, self.conns = [], [], [], []
        self.cap, self.whois = "ACK", {}
        self.forum, self.no_rights, self.other = [], False, []
        t = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a): pass
            def do_POST(self):
                p = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path.endswith("getUpdates"):
                    time.sleep(.05)
                    res = [u for u in t.updates if u["update_id"] >= p["offset"]]
                else:
                    if "ForumTopic" in self.path:
                        t.forum.append((self.path.rsplit("/", 1)[1], p["name"]))
                        res = {"message_thread_id": 100 + len(t.forum)}
                    elif self.path.endswith("/sendMessage"):
                        t.sent.append(p); res = {"message_id": len(t.sent)}
                    else:
                        t.other.append((self.path.rsplit("/", 1)[1], p)); res = True
                ok = p.get("message_thread_id") != 66 and p.get("message_id") != 999 and not ("createForum" in self.path and t.no_rights)
                b = json.dumps({"ok": True, "result": res} if ok else
                               {"ok": False, "error_code": 400, "description": "message to edit not found" if p.get("message_id") else "thread not found"}).encode()
                self.send_response(200); self.send_header("Content-Length", str(len(b)))
                self.end_headers(); self.wfile.write(b)
        self.http = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()

        async def irc(r, w):
            self.conns.append(w); nick = None
            while raw := await r.readline():
                l = raw.decode().strip(); self.irc.append(l); c, *a = l.split()
                if c == "NICK":
                    if nick and a[0] == "taken": w.write(f":s 433 {nick} taken :Nickname in use\r\n".encode())
                    elif nick: w.write(f":{nick}!u@h NICK :{a[0]}\r\n".encode()); nick = a[0]
                    elif a[0] == "aradod": w.write(b":s 433 * aradod :in use\r\n")
                    else: nick = a[0]; w.write(f":s 001 {nick} :hi\r\n".encode())
                if c == "CAP" and a[0] == "REQ": w.write(f":s CAP * {self.cap} {a[1]}\r\n".encode())
                if c == "WHOIS": w.write((self.whois.get(a[0], f":s 401 {nick} {a[0]} :No such nick") + "\r\n").encode())
                if c == "JOIN":
                    w.write(f":{nick}!u@h JOIN :{a[0]}\r\n".encode())
        self.srv = await asyncio.start_server(irc, "127.0.0.1", 0)
        self.dir = tempfile.TemporaryDirectory(); self.addCleanup(self.dir.cleanup)
        self.env = {"PANEL_SECONDS": "0.2", "STATE_FILE": os.path.join(self.dir.name, "s.json"), "IRC_HOST": "127.0.0.1", "IRC_PORT": self.srv.sockets[0].getsockname()[1],
            "IRC_TLS": "0", "IRC_NICK": "aradod", "IRC_CHANNELS": "#a|K1|Ориг,#a_co-op|K2|Кооп", "TELEGRAM_TOKEN": "t",
            "TELEGRAM_OWNER_ID": "7", "TELEGRAM_API": f"http://127.0.0.1:{self.http.server_port}"}
        self.b = bot.Bridge(self.env)
        self.task = asyncio.create_task(self.b.run())
        await self.until(lambda: len(self.b.joined) == 2)

    async def asyncTearDown(self):
        self.task.cancel(); self.srv.close(); self.http.shutdown(); self.http.server_close()

    async def until(self, f, s=12):
        end = time.time() + s
        while not f():
            if self.task.done(): self.task.result()
            self.assertLess(time.time(), end, (self.sent, self.irc)); await asyncio.sleep(.02)

    def tg(self, text, user=7, **kw):
        self.updates.append({"update_id": len(self.updates) + 1, "message":
            {"chat": {"id": user, "type": "private"}, "from": {"id": user}, "text": text, **kw}})

    def got(self, s): return [i + 1 for i, m in enumerate(self.sent) if s in m["text"]]

    async def test_flow(self):
        self.assertIn("JOIN #a K1", self.irc); self.assertIn("JOIN #a_co-op K2", self.irc)
        self.conns[0].write(":Вася!u@h PRIVMSG #a :\x0304привет\x03 <b>\r\n:Петя!u@h PRIVMSG #a_co-op :\x01ACTION спит\x01\r\n".encode())
        await self.until(lambda: self.got("спит"))
        m = self.sent[self.got("привет")[0] - 1]["text"]
        self.assertIn("Ориг", m); self.assertIn("<b>Вася</b>: привет &lt;b&gt;", m)
        self.assertIn("* <b>Петя</b> спит", self.sent[self.got("спит")[0] - 1]["text"])
        self.tg("чужой", user=8)
        self.tg("ответ", reply_to_message={"message_id": self.got("спит")[0]})
        self.tg("обычное\r\nQUIT")
        self.tg("/2"); self.tg("в кооп")
        await self.until(lambda: "PRIVMSG #a_co-op :в кооп" in self.irc)
        self.assertIn("PRIVMSG #a_co-op :@Петя ответ", self.irc)
        self.assertIn("PRIVMSG #a :обычное", self.irc); self.assertNotIn("QUIT", self.irc)
        self.assertFalse([x for x in self.irc if "чужой" in x])

    async def test_reconnect(self):
        self.conns[0].close()
        await self.until(lambda: len(self.conns) == 2 and len(self.b.joined) == 2)
        await self.until(lambda: self.got("🔴") and len(self.got("🟢")) >= 1)

    async def test_one_author_per_message(self):
        self.conns[0].write(":Cromch!u@h PRIVMSG #a :раз\r\n:Cromch!u@h PRIVMSG #a :два\r\n:Оля!u@h PRIVMSG #a :три\r\n".encode())
        await self.until(lambda: self.got("три"))
        self.assertEqual(self.got("раз"), self.got("два"))
        self.assertNotEqual(self.got("два"), self.got("три"))
        self.tg("привет", reply_to_message={"message_id": self.got("раз")[0]})
        self.tg("ку", reply_to_message={"message_id": self.got("три")[0]})
        await self.until(lambda: "PRIVMSG #a :@Оля ку" in self.irc)
        self.assertIn("PRIVMSG #a :@Cromch привет", self.irc)

    def topic(self, text, thread, user=7, **kw):
        extra = {"message_thread_id": thread, "is_topic_message": True} if thread else {}
        self.updates.append({"update_id": len(self.updates) + 1, "message":
            {"chat": {"id": -5, "type": "supergroup"}, "from": {"id": user}, "text": text, **extra, **kw}})

    async def test_topics(self):
        self.topic("болтовня", 10); self.topic("/bind 1", 10, user=8)
        self.topic("/bind 1", 10); self.topic("/bind@my_bot 2", 20)
        await self.until(lambda: self.got("Готово, здесь теперь: Кооп"))
        self.assertEqual(self.b.topics, {"#a": (-5, 10), "#a_co-op": (-5, 20)})
        self.assertEqual(bot.Bridge(self.env).topics, self.b.topics)
        self.conns[0].write(":Cromch!u@h PRIVMSG #a :один\r\n:Оля!u@h PRIVMSG #a_co-op :два\r\n".encode())
        await self.until(lambda: self.got("два"))
        for text, thread in (("один", 10), ("два", 20)):
            m = self.sent[self.got(text)[0] - 1]
            self.assertEqual((m["chat_id"], m["message_thread_id"]), (-5, thread))
            self.assertNotIn("📻", m["text"])
        self.topic("чужой", 20, user=8)
        self.topic("просто", 20, reply_to_message={"message_id": 20})
        self.topic("реплай", 10, reply_to_message={"message_id": self.got("один")[0]})
        await self.until(lambda: "PRIVMSG #a :@Cromch реплай" in self.irc)
        self.assertIn("PRIVMSG #a_co-op :просто", self.irc)
        self.assertFalse([x for x in self.irc if "болтовня" in x or "чужой" in x])

    async def test_topic_deleted(self):
        self.b.bind("#a", (-5, 66))
        self.conns[0].write(":Cromch!u@h PRIVMSG #a :важное\r\n".encode())
        await self.until(lambda: [m for m in self.sent if "важное" in m["text"] and m["chat_id"] == 7])
        self.topic("/unbind", 66)
        await self.until(lambda: not self.b.topics)

    async def test_presence(self):
        lines = [":s 353 aradod_ = #a :aradod_ @Cromch +Оля", ":s 353 aradod_ = #a_co-op :aradod_ Оля",
                 ":Вася!u@h JOIN #a", ":Вася!u@h PART #a :пока", ":Оля!u@h QUIT :Ping timeout",
                 ":Cromch!u@h NICK :Crom", ":Crom!u@h KICK #a Петя :флуд", ":Crom!u@h QUIT",
                 ":Чужой!u@h QUIT :x", ":Чужой!u@h JOIN #other"]
        self.conns[0].write(("\r\n".join(lines) + "\r\n").encode())
        await self.until(lambda: self.got("Выход: Crom"))
        text = "\n".join(m["text"] for m in self.sent)
        for s in ("🟢 Вход: Вася", "Выход: Вася (пока)", "Cromch теперь Crom", "Кик: Петя (флуд)"):
            self.assertEqual(text.count(s), 1, s)
        self.assertEqual(text.count("Выход: Оля (Ping timeout)"), 2)
        self.assertNotIn("Чужой", text); self.assertNotIn("Вход: aradod_", text)
        n = self.got("Вход: Вася")[0]
        self.assertTrue(self.sent[n - 1]["disable_notification"])
        self.tg("всем привет", reply_to_message={"message_id": n})
        self.conns[0].write(":Вася!u@h PRIVMSG #a :громко\r\n".encode())
        await self.until(lambda: self.got("громко") and "PRIVMSG #a :всем привет" in self.irc)
        self.assertNotIn("disable_notification", self.sent[self.got("громко")[0] - 1])

    async def test_active(self):
        self.b.bind("#a", (-5, 10))
        lines = [":s 353 aradod_ = #a :aradod_ @Cromch +Оля Zed", ":s 353 aradod_ = #a :Bob",
                 ":s 353 aradod_ = #a_co-op :aradod_ Solo", ":Вася!u@h JOIN #a", ":Zed!u@h QUIT :x",
                 ":Оля!u@h NICK :Olga", ":Bob!u@h PART #a"]
        self.conns[0].write(("\r\n".join(lines) + "\r\n").encode())
        await self.until(lambda: "bob" not in self.b.members["#a"] and "olga" in self.b.members["#a"])
        self.topic("/active@my_bot", 10); self.topic("/active", 30); self.tg("/active")
        await self.until(lambda: self.got("Кооп, в сети 2:\n\nSolo\n\naradod_ (вы)"))
        found = [self.sent[i - 1] for i in self.got("Ориг, в сети 4:\n\nCromch\n\nOlga\n\nВася\n\naradod_ (вы)")]
        self.assertEqual([m.get("message_thread_id") for m in found], [10, None])
        self.assertTrue(self.got("не привязана"))
        self.assertFalse([x for x in self.irc if "active" in x])

    def say_irc(self, *lines):
        self.conns[0].write(("\r\n".join(lines) + "\r\n").encode())

    async def test_dialog(self):
        self.b.bind("#a", (-5, 10))
        self.say_irc(":Cromch!u@h PRIVMSG aradod_ :\x01VERSION\x01", ":Cromch!u@h PRIVMSG aradod_ :тайна",
                     ":Оля!u@h PRIVMSG aradod_ :секрет", ":Cromch!u@h PRIVMSG aradod_ :ещё")
        await self.until(lambda: self.got("ещё"))
        self.assertEqual(self.forum, [("createForumTopic", "Cromch"), ("createForumTopic", "Оля")])
        where = [(self.sent[self.got(s)[0] - 1]["chat_id"], self.sent[self.got(s)[0] - 1]["message_thread_id"])
                 for s in ("тайна", "ещё", "секрет")]
        self.assertEqual(where, [(-5, 101), (-5, 101), (-5, 102)])
        self.assertEqual(bot.Bridge(self.env).dialogs, self.b.dialogs)
        self.topic("чужой", 101, user=8)
        self.topic("ответ", 101, reply_to_message={"message_id": self.got("тайна")[0]})
        await self.until(lambda: "PRIVMSG Cromch :ответ" in self.irc)
        self.say_irc(":Cromch!u@h NICK :Crom", ":s 401 aradod_ Crom :No such nick")
        await self.until(lambda: ("editForumTopic", "Crom") in self.forum and self.got("No such nick"))
        self.assertEqual(self.sent[self.got("No such nick")[0] - 1]["message_thread_id"], 101)
        self.topic("снова", 101)
        await self.until(lambda: "PRIVMSG Crom :снова" in self.irc)
        self.assertFalse([x for x in self.irc if "чужой" in x])

    async def test_dialog_recreated(self):
        self.b.bind("#a", (-5, 10)); self.b.dialogs["cromch"] = ("Cromch", -5, 66)
        self.say_irc(":Cromch!u@h PRIVMSG aradod_ :тайна")
        await self.until(lambda: self.b.dialogs.get("cromch", (0, 0, 0))[2] == 101 and
                         [m for m in self.sent if "тайна" in m["text"] and m.get("message_thread_id") == 101])

    async def test_dialog_fallback(self):
        self.b.bind("#a", (-5, 10)); self.no_rights = True
        self.say_irc(":Cromch!u@h PRIVMSG aradod_ :тайна", ":Оля!u@h PRIVMSG aradod_ :секрет")
        await self.until(lambda: self.got("секрет") and self.got("Управление темами"))
        self.assertEqual(len(self.got("Управление темами")), 1)
        self.assertEqual(self.sent[self.got("тайна")[0] - 1]["chat_id"], 7)
        self.tg("ок", reply_to_message={"message_id": self.got("тайна")[0]})
        await self.until(lambda: "PRIVMSG Cromch :ок" in self.irc)

    def edits(self, s): return [p for m, p in self.other if m == "editMessageText" and s in p["text"]]

    async def test_panel(self):
        self.topic("/panel", 10); self.topic("/bind 1", 10); self.topic("/panel", 10)
        await self.until(lambda: "#a" in self.b.panels and [m for m, _ in self.other if m == "pinChatMessage"])
        await self.until(lambda: self.got("привязанной к каналу"))
        first = self.b.panels["#a"]; m = self.sent[first[1] - 1]
        self.assertEqual((m["chat_id"], m["message_thread_id"]), (-5, 10)); self.assertIn("📌 <b>Ориг</b>", m["text"])
        self.assertEqual(bot.Bridge(self.env).panels, self.b.panels)
        self.say_irc(":Cromch!u@h JOIN #a")
        await self.until(lambda: self.edits("В сети 2\n\n💬 Без статуса:\n<b>aradod_</b> (вы)\n<b>Cromch</b>\n"))
        self.assertEqual(self.edits("Cromch")[0]["message_id"], first[1])
        await asyncio.sleep(1)
        self.assertEqual(len(self.edits("Cromch")), 1)       # без изменений не правим
        self.topic("/panel", 10)
        await self.until(lambda: self.b.panels["#a"] != first and "deleteMessage" in [m for m, _ in self.other])
        self.conns[0].close()
        await self.until(lambda: self.edits("Нет связи"))
        self.b.panels["#a"] = (-5, 999)
        await self.until(lambda: not self.b.panels)

    async def test_away(self):
        self.assertIn("CAP END", self.irc); self.assertIn("WHO #a", self.irc); self.assertTrue(self.b.away_notify)
        self.whois["Feanor"] = ":s 301 aradod_ Feanor :ем <борщ>\r\n:s 318 aradod_ Feanor :End"
        self.b.bind("#a", (-5, 10)); self.topic("/panel", 10)
        who = ":s 352 aradod_ #a u h s %s %s :0 x"
        self.say_irc(":s 353 aradod_ = #a :aradod_ ChanServ Feanor Ghost Namsy", who % ("Feanor", "G"),
                     who % ("Ghost", "G@"), who % ("Namsy", "H"), who % ("aradod_", "G"))
        await self.until(lambda: self.edits("В сети 5\n\n🎮 <b>Feanor</b>\n<i>Away: ем &lt;борщ&gt;</i>\n\n🎮 <b>Ghost</b>\n<i>Away</i>\n\n💬 Без статуса:\n<b>aradod_</b> (вы)\n<b>ChanServ</b>\n<b>Namsy</b>\n"))
        await self.until(lambda: "WHOIS Ghost" in self.irc and not self.b.whois_sent)
        self.say_irc(":Feanor!u@h AWAY", ":Namsy!u@h AWAY :сплю", ":Namsy!u@h NICK :Nam", ":Ghost!u@h PART #a")
        await self.until(lambda: self.edits("🎮 <b>Nam</b>\n<i>Away: сплю</i>\n\n💬 Без статуса:\n<b>aradod_</b> (вы)\n<b>ChanServ</b>\n<b>Feanor</b>\n"))
        self.assertEqual(self.b.away, {"nam": "сплю"})
        await asyncio.sleep(1.2)
        self.assertFalse(self.got("Не доставлено"))          # ошибка WHOIS не показывается
        self.say_irc(":Nam!u@h QUIT :x")
        await self.until(lambda: not self.b.away)

    async def test_panel_limit(self):
        for i in range(99):
            self.b.members["#a"]["n%d" % i] = "N%d" % i; self.b.away["n%d" % i] = "я" * 100
        text = self.b.stamp(self.b.panel_text("#a"))
        self.assertLess(len(text), 4096); self.assertRegex(text, "…и ещё [0-9]+")

    async def test_away_refresh(self):
        self.b.away_notify = False
        for stat in ("убийств 1", "убийств 2 " + "я" * 150):
            self.whois["Feanor"] = ":s 301 aradod_ Feanor :%s\r\n:s 318 aradod_ Feanor :End" % stat
            self.say_irc(":s 352 aradod_ #a u h s Feanor G :0 x")
            await self.until(lambda: self.b.away.get("feanor") == stat)

    async def test_sasl(self):
        out = []

        async def send(line): out.append(line)
        self.b.send, self.b.password = send, "pw"
        for args in (["*", "NAK", "away-notify"], ["*", "ACK", "sasl"], ["*", "NAK", "sasl"], ["x", "NEW", "foo"]):
            await self.b.on_irc("s", "CAP", args)
        self.assertEqual([x for x in out if not x.startswith("WHO")], ["CAP REQ :sasl", "AUTHENTICATE PLAIN", "CAP END"])
        self.assertFalse(self.b.away_notify)

    async def test_msg(self):
        self.b.bind("#a", (-5, 10)); self.say_irc(":s 353 aradod_ = #a :aradod_ Cromch")
        await self.until(lambda: self.b.members["#a"])
        self.tg("/msg Cromch"); self.tg("/msg #a спам"); self.tg("/msg cromch привет <всем>")
        await self.until(lambda: self.got("переписка в теме «Cromch»"))
        self.assertIn("PRIVMSG Cromch :привет <всем>", self.irc); self.assertEqual(len(self.got("Пример: /msg")), 1)
        copy = self.sent[self.got("(вы): привет &lt;всем&gt;")[0] - 1]
        self.assertEqual((copy["chat_id"], copy["message_thread_id"]), (-5, 101))
        self.topic("/msg Опечатка ку", 77); self.topic("/msg Nobody ку", 77)
        await self.until(lambda: self.got("Отправлено: Nobody"))
        self.assertIn("PRIVMSG Nobody :ку", self.irc)
        self.assertEqual(self.forum, [("createForumTopic", "Cromch")])

    async def test_nick(self):
        self.tg("/nick bad nick"); self.tg("/nick 1x"); self.tg("/nick taken")
        await self.until(lambda: self.got("Ник не сменён"))
        self.assertEqual(self.b.nick, "aradod_")
        self.assertFalse([x for x in self.irc if x in ("NICK bad", "NICK 1x")])
        self.tg("/nick Stalker")
        await self.until(lambda: self.got("Теперь ник: Stalker"))
        self.conns[0].close()
        await self.until(lambda: len(self.conns) == 2 and len(self.b.joined) == 2)
        self.assertEqual(self.b.nick, "Stalker")

    def test_split(self):
        s = "слово " * 300
        c = list(bot.split_text(s))
        self.assertTrue(all(len(x.encode()) <= 380 for x in c)); self.assertEqual(" ".join(c), s.strip())


if __name__ == "__main__":
    unittest.main()
