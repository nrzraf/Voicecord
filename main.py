import asyncio
import json
import os
import time
import urllib.error
import urllib.request
import websockets

# DISCORD_TOKENS: 1-5 token, dipisah koma atau newline.
TOKENS = [
    t.strip()
    for t in (os.getenv("DISCORD_TOKENS") or os.getenv("DISCORD_TOKEN", ""))
    .replace("\n", ",")
    .split(",")
    if t.strip()
][:5]

# CHANNEL_IDS tetap didukung (1-5 channel) tapi satu akun Discord hanya bisa
# berada di SATU voice channel per waktu. Bila lebih dari satu channel diisi,
# gunakan JOINS = "<token_index>:<channel_id>,..." di bawah untuk memetakan.
# Default: semua akun -> channel pertama.
CHANNEL_IDS = [
    c.strip()
    for c in os.getenv("CHANNEL_IDS", "").replace("\n", ",").split(",")
    if c.strip()
][:5]
if not CHANNEL_IDS:
    CHANNEL_IDS = [
        c.strip()
        for c in os.getenv("CHANNEL_ID", "").replace("\n", ",").split(",")
        if c.strip()
    ][:5]

# JOINS opsional: "0:111,1:222,2:333" → akun index 0 join channel 111, dst.
# Kalau kosong: tiap akun join CHANNEL_IDS[0].
JOINS = {}
_raw_joins = os.getenv("JOINS", "").strip()
if _raw_joins:
    for part in _raw_joins.split(","):
        if ":" in part:
            k, v = part.split(":", 1)
            try:
                JOINS[int(k.strip())] = v.strip()
            except ValueError:
                pass

STATUS = os.getenv("STATUS", "idle").strip()
if STATUS not in {"online", "idle", "dnd", "invisible"}:
    STATUS = "online"

SELF_MUTE = os.getenv("SELF_MUTE", "true").lower() == "true"
SELF_DEAF = os.getenv("SELF_DEAF", "true").lower() == "true"

URI = "wss://gateway.discord.gg/?v=10&encoding=json"
# Close code yang tidak akan sembuh dengan reconnect.
FATAL = {4004, 4010, 4011, 4012, 4013, 4014}
# Heartbeat voice (op 4) tiap 10 menit supaya tidak dianggap AFK.
VOICE_HEARTBEAT_SECONDS = int(os.getenv("VOICE_HEARTBEAT_SECONDS", "600"))
JOIN_RETRY_SECONDS = int(os.getenv("JOIN_RETRY_SECONDS", "10"))


def channel_for(idx):
    """Channel yang dipakai akun index idx. None kalau belum dikonfigurasi."""
    if idx in JOINS:
        return JOINS[idx]
    return CHANNEL_IDS[0] if CHANNEL_IDS else None


def discover_guild(token, channel_id):
    """Ambil guild_id dari channel id lewat REST."""
    req = urllib.request.Request(
        f"https://discord.com/api/v10/channels/{channel_id}",
        headers={"Authorization": token, "User-Agent": "Mozilla/5.0"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            data = json.loads(r.read().decode())
        return str(data.get("guild_id") or ""), None
    except urllib.error.HTTPError as e:
        return "", f"HTTP {e.code}"
    except Exception as e:  # noqa: BLE001
        return "", repr(e)


async def heartbeat(ws, interval):
    while True:
        await asyncio.sleep(interval)
        await ws.send(json.dumps({"op": 1, "d": None}))


async def session(token, idx, channel_id):
    """Satu sesi gateway untuk 1 akun → 1 voice channel. Return close code."""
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

        guild_id = None
        in_voice = False

        async def join():
            await ws.send(
                json.dumps(
                    {
                        "op": 4,
                        "d": {
                            "guild_id": guild_id,
                            "channel_id": channel_id,
                            "self_mute": SELF_MUTE,
                            "self_deaf": SELF_DEAF,
                            "self_video": False,
                            "self_stream": False,
                        },
                    }
                )
            )

        async def voice_keeper():
            while True:
                await asyncio.sleep(
                    VOICE_HEARTBEAT_SECONDS if in_voice else JOIN_RETRY_SECONDS
                )
                if not guild_id:
                    continue
                await join()
                if in_voice:
                    print(
                        f"[{idx}] voice: heartbeat (di channel {channel_id})",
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
                    guild_id, err = discover_guild(token, channel_id)
                    if not guild_id:
                        print(
                            f"[{idx}] channel {channel_id} tidak bisa diakses: {err}",
                            flush=True,
                        )
                        return 4004
                    print(
                        f"[{idx}] READY {d['user']['username']} ({me}) "
                        f"→ channel {channel_id} (guild {guild_id})",
                        flush=True,
                    )
                    if voice is None:
                        voice = asyncio.create_task(voice_keeper())
                elif (
                    t == "VOICE_STATE_UPDATE"
                    and d.get("user_id") == me
                    and str(d.get("guild_id")) == guild_id
                ):
                    now_in = d.get("channel_id") == channel_id
                    if now_in != in_voice:
                        in_voice = now_in
                        print(
                            f"[{idx}] voice: "
                            + (
                                f"masuk {channel_id}"
                                if now_in
                                else f"keluar {channel_id}, join ulang"
                            ),
                            flush=True,
                        )
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            hb.cancel()
            if voice:
                voice.cancel()
        return ws.close_code


async def account(token, idx, channel_id):
    # Stagger identify: hindari spike identify saat banyak akun start bersamaan.
    await asyncio.sleep(2 * idx)
    delay = 5
    while True:
        t0 = time.monotonic()
        try:
            code = await session(token, idx, channel_id)
        except Exception as e:
            print(f"[{idx}] error: {e!r}", flush=True)
            code = None

        if code in FATAL:
            print(
                f"[{idx}] token/channel ditolak (close {code}) — invalid/revoked/"
                "no access. Akun ini dihentikan.",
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
    targets = []
    for i, t in enumerate(TOKENS):
        ch = channel_for(i)
        if not ch:
            print(f"[{i}] channel belum diset (CHANNEL_ID/CHANNEL_IDS), dilewati.", flush=True)
            continue
        targets.append((t, i, ch))
    print(
        f"{len(targets)} akun | status={STATUS} mute={SELF_MUTE} deaf={SELF_DEAF} "
        f"voice_heartbeat={VOICE_HEARTBEAT_SECONDS}s",
        flush=True,
    )
    for t, i, ch in targets:
        print(f"  akun[{i}] → channel {ch}", flush=True)
    await asyncio.gather(*(account(t, i, ch) for t, i, ch in targets))


if __name__ == "__main__":
    asyncio.run(main())
