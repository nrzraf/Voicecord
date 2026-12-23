import asyncio
import json
import os
import random
import sys
import time

import websockets

GUILD_ID = os.getenv("GUILD_ID", "").strip()
CHANNEL_ID = os.getenv("CHANNEL_ID", "").strip()

STATUS = os.getenv("STATUS", "idle").strip()
if STATUS not in {"online", "idle", "dnd", "invisible"}:
    STATUS = "online"

SELF_MUTE = os.getenv("SELF_MUTE", "true").lower() == "true"
SELF_DEAF = os.getenv("SELF_DEAF", "true").lower() == "true"

# 1-5 token, dipisah koma atau newline.
TOKENS = [
    t.strip()
    for t in (os.getenv("DISCORD_TOKENS") or os.getenv("DISCORD_TOKEN", ""))
    .replace("\n", ",")
    .split(",")
    if t.strip()
][:5]

GATEWAY = os.getenv("DISCORD_GATEWAY_URL", "wss://gateway.discord.gg/?v=10&encoding=json")
JOIN_RETRY_SECONDS = float(os.getenv("VOICE_JOIN_RETRY", "10"))
UNCONFIRMED_RETRY_SECONDS = float(os.getenv("VOICE_SLOW_RETRY", "60"))
MAX_FAST_JOINS = int(os.getenv("VOICE_FAST_JOINS", "6"))

# Close code yang tidak akan sembuh dengan reconnect.
FATAL = {4004, 4010, 4011, 4012, 4013, 4014}
# Close code yang membatalkan sesi, jadi resume tidak mungkin.
NO_RESUME = {4007, 4009}


class VoiceState:
    """Keadaan voice yang bertahan lintas reconnect gateway."""

    def __init__(self):
        self.in_voice = False
        self.channel = ""
        self.last_join = 0.0


class Gateway:
    def __init__(self, token, idx):
        self.token = token
        self.idx = idx
        self.seq = None
        self.session_id = None
        self.resume_url = None
        self.me = None
        self.acked = True
        self.voice = VoiceState()

    def log(self, msg):
        print(f"[{self.idx}] {msg}", flush=True)


async def heartbeat(ws, gw: Gateway, interval):
    """Kirim op1 tiap interval; tutup koneksi bila ACK tidak datang."""
    await asyncio.sleep(interval * random.random())  # jitter wajib saat pertama
    while True:
        if not gw.acked:
            gw.log("heartbeat tidak di-ACK; reconnect")
            await ws.close(code=4000)
            return
        gw.acked = False
        try:
            await ws.send(json.dumps({"op": 1, "d": gw.seq}))
        except Exception:
            return
        await asyncio.sleep(interval)


async def join_voice(ws, gw: Gateway):
    await ws.send(
        json.dumps(
            {
                "op": 4,
                "d": {
                    "guild_id": GUILD_ID,
                    "channel_id": CHANNEL_ID,
                    "self_mute": SELF_MUTE,
                    "self_deaf": SELF_DEAF,
                    "self_video": False,
                    "self_stream": False,
                },
            }
        )
    )


async def voice_keeper(ws, gw: Gateway):
    """Join sekali, lalu ulangi hanya kalau VOICE_STATE_UPDATE belum mengonfirmasi.

    Op4 tepat setelah READY kadang diabaikan Discord, jadi pengulangan memang
    perlu. Bedanya dengan versi lama: pengulangan berhenti begitu state kami
    sendiri menunjukkan channel yang benar, dan setelah beberapa percobaan
    intervalnya diperlambat supaya tidak men-spam gateway.
    """
    if not (GUILD_ID and CHANNEL_ID):
        return
    attempts = 0
    while True:
        if not gw.voice.in_voice:
            now = time.monotonic()
            if attempts < MAX_FAST_JOINS or now - gw.voice.last_join >= UNCONFIRMED_RETRY_SECONDS:
                try:
                    await join_voice(ws, gw)
                except Exception:
                    return
                gw.voice.last_join = now
                attempts += 1
                gw.log(f"voice: minta join (percobaan {attempts})")
        await asyncio.sleep(JOIN_RETRY_SECONDS)


def on_voice_state(gw: Gateway, d):
    if d.get("user_id") != gw.me or str(d.get("guild_id")) != GUILD_ID:
        return
    channel = d.get("channel_id")
    if channel == CHANNEL_ID:
        if not gw.voice.in_voice:
            gw.log(f"voice: masuk {CHANNEL_ID}")
        gw.voice.in_voice = True
        gw.voice.channel = CHANNEL_ID
    elif channel:
        gw.voice.in_voice = False
        gw.voice.channel = channel
        gw.log(
            f"voice: dipindah ke {channel} (bukan target; kemungkinan AFK timeout); join ulang"
        )
    else:
        gw.voice.in_voice = False
        gw.voice.channel = ""
        gw.log("voice: terputus dari channel; join ulang")


async def session(gw: Gateway):
    """Satu koneksi gateway. Return (close_code, boleh_resume)."""
    url = gw.resume_url or GATEWAY
    async with websockets.connect(url, max_size=10 * 1024 * 1024) as ws:
        hello = json.loads(await ws.recv())
        interval = hello["d"]["heartbeat_interval"] / 1000
        hb = asyncio.create_task(heartbeat(ws, gw, interval))

        if gw.session_id and gw.seq is not None:
            gw.log("resume sesi gateway")
            await ws.send(
                json.dumps(
                    {"op": 6, "d": {"token": gw.token, "session_id": gw.session_id, "seq": gw.seq}}
                )
            )
        else:
            await ws.send(
                json.dumps(
                    {
                        "op": 2,
                        "d": {
                            "token": gw.token,
                            "compress": False,
                            "properties": {"$os": "Windows", "$browser": "Chrome", "$device": ""},
                            "presence": {
                                "status": STATUS,
                                "afk": False,
                                "since": 0,
                                "activities": [],
                            },
                        },
                    }
                )
            )

        keeper = None
        try:
            async for raw in ws:
                ev = json.loads(raw)
                op, t, d = ev.get("op"), ev.get("t"), ev.get("d") or {}
                if ev.get("s") is not None:
                    gw.seq = ev["s"]

                if op == 11:
                    gw.acked = True
                elif op == 1:
                    await ws.send(json.dumps({"op": 1, "d": gw.seq}))
                elif op == 7:
                    gw.log("server minta reconnect; resume sesi")
                    return 0, True
                elif op == 9:
                    resumable = bool(d)
                    gw.log(f"invalid session (resume={resumable})")
                    if not resumable:
                        gw.session_id = None
                        gw.resume_url = None
                        gw.seq = None
                    # Discord meminta jeda 1-5 detik sebelum identify/resume baru.
                    await asyncio.sleep(random.uniform(1, 5))
                    return 0, resumable
                elif t == "READY":
                    gw.me = d["user"]["id"]
                    gw.session_id = d.get("session_id")
                    gw.resume_url = d.get("resume_gateway_url")
                    gw.log(f"READY {d['user']['username']} ({gw.me})")
                    if keeper is None and GUILD_ID and CHANNEL_ID:
                        # Selalu minta sekali: kalau state voice hilang saat
                        # koneksi putus, tidak ada event yang memberi tahu kita.
                        keeper = asyncio.create_task(voice_keeper(ws, gw))
                elif t == "RESUMED":
                    gw.log("sesi gateway di-resume")
                    if keeper is None and GUILD_ID and CHANNEL_ID:
                        keeper = asyncio.create_task(voice_keeper(ws, gw))
                elif t == "VOICE_STATE_UPDATE":
                    on_voice_state(gw, d)
        finally:
            hb.cancel()
            if keeper:
                keeper.cancel()
        return ws.close_code, True


async def account(token, idx):
    await asyncio.sleep(2 * idx)  # stagger identify
    gw = Gateway(token, idx)
    delay = 5.0
    while True:
        t0 = time.monotonic()
        try:
            code, allow_resume = await session(gw)
        except websockets.exceptions.ConnectionClosed as e:
            code, allow_resume = e.code, True
        except Exception as e:
            gw.log(f"error: {e!r}")
            code, allow_resume = None, True

        if code in FATAL:
            gw.log(f"token ditolak (close {code}) — invalid/revoked/di-limit. Akun dihentikan.")
            return
        if not allow_resume or code in NO_RESUME:
            gw.session_id = None
            gw.resume_url = None
            gw.seq = None
        if time.monotonic() - t0 > 60:
            delay = 5.0
        wait = min(delay, 60) * (0.8 + random.random() * 0.4)
        gw.log(f"koneksi putus (close {code}); reconnect {wait:.1f}s")
        await asyncio.sleep(wait)
        delay = min(delay * 2, 60)


async def main():
    if not TOKENS:
        print("DISCORD_TOKENS kosong — isi 1-5 token dipisah koma.", flush=True)
        return
    print(
        f"{len(TOKENS)} akun | guild={GUILD_ID or '-'} channel={CHANNEL_ID or '-'} "
        f"status={STATUS} mute={SELF_MUTE} deaf={SELF_DEAF}",
        flush=True,
    )
    await asyncio.gather(*(account(t, i) for i, t in enumerate(TOKENS)))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
