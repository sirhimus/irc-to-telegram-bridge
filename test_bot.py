import asyncio, json, threading, time, unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import bot


class Test(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sent, self.updates, self.irc, self.conns = [], [], [], []
        t = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a): pass
            def do_POST(self):
                p = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path.endswith("getUpdates"):
                    time.sleep(.05)
                    res = [u for u in t.updates if u["update_id"] >= p["offset"]]
                else:
                    t.sent.append(p); res = {"message_id": len(t.sent)}
                b = json.dumps({"ok": True, "result": res}).encode()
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
                if c == "JOIN":
                    w.write(f":{nick}!u@h JOIN :{a[0]}\r\n".encode())
        self.srv = await asyncio.start_server(irc, "127.0.0.1", 0)
        self.b = bot.Bridge({"IRC_HOST": "127.0.0.1", "IRC_PORT": self.srv.sockets[0].getsockname()[1],
            "IRC_TLS": "0", "IRC_NICK": "aradod", "IRC_CHANNELS": "#a|K1|Ориг,#a_co-op|K2|Кооп", "TELEGRAM_TOKEN": "t",
            "TELEGRAM_OWNER_ID": "7", "TELEGRAM_API": f"http://127.0.0.1:{self.http.server_port}"})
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
