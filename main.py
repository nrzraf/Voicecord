import asyncio
import json
import os
import time
import websockets

GUILD_ID = os.getenv("GUILD_ID", "").strip()
CHANNEL_ID = os.getenv("CHANNEL_ID", "").strip()

STATUS = os.getenv("STATUS", "idle").strip()
if STATUS not in {"online", "idle", "dnd", "invisible"}:
    STATUS = "online"

SELF_MUTE = os.getenv("SELF_MUTE", "true").lower() == "true"
SELF_DEAF = os.getenv("SELF_DEAF", "true").lower() == "true"

# DISCORD_TOKENS: 1-5 token, dipisah koma atau newline.
TOKENS = [
    t.strip()
    for t in (os.getenv("DISCORD_TOKENS") or os.getenv("DISCORD_TOKEN", ""))
    .replace("\n", ",")
    .split(",")
    if t.strip()
][:5]

URI = "wss://gateway.discord.gg/?v=10&encoding=json"
# Close code yang tidak akan sembuh dengan reconnect.
FATAL = {4004, 4010, 4011, 4012, 4013, 4014}
# Heartbeat voice (op 4) tiap 10 menit supaya tidak dianggap AFK.
VOICE_HEARTBEAT_SECONDS = int(os.getenv("VOICE_HEARTBEAT_SECONDS", "600"))


async def heartbeat(ws, interval):
    while True:
        await asyncio.sleep(interval)
        await ws.send(json.dumps({"op": 1, "d": None}))


async def session(token, idx):
    """Satu sesi gateway. Return close code (0 = server minta reconnect)."""
    async with websockets.connect(URI, max_size=10 * 1024 * 1024) as ws:
        hello = json.loads(await ws.recv())
        hb = asyncio.create_task(
            heartbeat(ws, hello["d"]["heartbeat_interval"] / 1000)
        )

        await ws.send(
            json.dumps(
                {
                    "op": 2,
                    "d": {
                        "token": token,
                        "compress": False,
                        "properties": {
                            "$os": "Windows",
                            "$browser": "Chrome",
                            "$device": "",
                        },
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

        # State voice selalu mulai False di setiap koneksi: setelah gateway
        # putus, Discord sudah melepas akun dari channel.
        in_voice = False
        joined_at = 0.0

        async def join():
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

        async def voice_keeper():
            # Saat belum masuk: kirim ulang op 4 tiap 10s sampai
            # VOICE_STATE_UPDATE mengonfirmasi (op 4 tepat setelah READY
            # diabaikan Discord). Saat sudah masuk: heartbeat op 4 tiap 10
            # menit, tanpa pernah mengirim op 4 tambahan di antaranya.
            while True:
                await asyncio.sleep(10 if not in_voice else VOICE_HEARTBEAT_SECONDS)
                if not in_voice:
                    await join()
                else:
                    await join()
                    print(
                        f"[{idx}] voice: heartbeat (di channel {CHANNEL_ID})",
                        flush=True,
                    )

        me = None
        voice = None
        try:
            async for raw in ws:
                ev = json.loads(raw)
                op, t, d = ev.get("op"), ev.get("t"), ev.get("d") or {}

                if op == 7:  # server minta reconnect
                    return 0
                if op == 9:  # invalid session
                    await asyncio.sleep(1)
                    return 0

                if t == "READY":
                    me = d["user"]["id"]
                    print(f"[{idx}] READY {d['user']['username']} ({me})", flush=True)
                    if GUILD_ID and CHANNEL_ID and voice is None:
                        voice = asyncio.create_task(voice_keeper())
                elif (
                    t == "VOICE_STATE_UPDATE"
                    and d.get("user_id") == me
                    and str(d.get("guild_id")) == GUILD_ID
                ):
                    now_in = d.get("channel_id") == CHANNEL_ID
                    if now_in != in_voice:
                        if now_in:
                            joined_at = time.monotonic()
                        print(
                            f"[{idx}] voice: "
                            + (
                                f"masuk {CHANNEL_ID}"
                                if now_in
                                else "keluar, join ulang"
                            ),
                            flush=True,
                        )
                    in_voice = now_in
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            hb.cancel()
            if voice:
                voice.cancel()
        return ws.close_code


async def account(token, idx):
    # Stagger identify: hindari spike identify saat banyak akun start bersamaan.
    await asyncio.sleep(2 * idx)
    delay = 5
    while True:
        t0 = time.monotonic()
        try:
            code = await session(token, idx)
        except Exception as e:
            print(f"[{idx}] error: {e!r}", flush=True)
            code = None

        if code in FATAL:
            print(
                f"[{idx}] token ditolak (close {code}) — invalid/revoked/di-limit. "
                "Akun ini dihentikan.",
                flush=True,
            )
            return
        if time.monotonic() - t0 > 60:
            delay = 5
        print(f"[{idx}] koneksi putus (close {code}); reconnect {delay}s", flush=True)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


async def main():
    if not TOKENS:
        print("DISCORD_TOKENS kosong — isi 1-5 token dipisah koma.", flush=True)
        return
    print(
        f"{len(TOKENS)} akun | guild={GUILD_ID or '-'} channel={CHANNEL_ID or '-'} "
        f"status={STATUS} mute={SELF_MUTE} deaf={SELF_DEAF} "
        f"voice_heartbeat={VOICE_HEARTBEAT_SECONDS}s",
        flush=True,
    )
    await asyncio.gather(*(account(t, i) for i, t in enumerate(TOKENS)))


if __name__ == "__main__":
    asyncio.run(main())
