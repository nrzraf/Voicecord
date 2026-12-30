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

# CHANNEL_IDS: 1-5 voice channel, dipisah koma atau newline. Guild diambil
# otomatis dari channel.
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

# JOINS opsional: "0:111,1:222,2:333" → akun index 0 ke 111, dst.
# Bila kosong: tiap akun join semua CHANNEL_IDS (multi-channel).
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

# Maksimal koneksi gateway per akun (1 akun = 1 voice per koneksi).
MAX_SESSIONS_PER_ACCOUNT = int(os.getenv("MAX_SESSIONS_PER_ACCOUNT", "4"))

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


def channels_for(idx):
    """Daftar channel untuk akun index idx."""
    if idx in JOINS:
        return [JOINS[idx]] if JOINS[idx] else []
    return list(CHANNEL_IDS)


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


async def session(token, idx, channel_id, label):
    """Satu koneksi gateway → satu voice channel. Return close code."""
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
                if in_voice:
                    await asyncio.sleep(VOICE_HEARTBEAT_SECONDS)
                    if not guild_id:
                        continue
                    await join()
                    if in_voice:
                        print(
                            f"[{label}] voice: heartbeat (di channel {channel_id})",
                            flush=True,
                        )
                else:
                    # Belum/terlepas: coba join lagi tiap JOIN_RETRY_SECONDS.
                    if guild_id:
                        await join()
                    await asyncio.sleep(JOIN_RETRY_SECONDS)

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
                            f"[{label}] channel {channel_id} tidak bisa diakses: {err}",
                            flush=True,
                        )
                        return 4004
                    print(
                        f"[{label}] READY {d['user']['username']} ({me}) "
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
                            f"[{label}] voice: "
                            + (
                                f"masuk {channel_id}"
                                if now_in
                                else f"keluar {channel_id}, join ulang"
                            ),
                            flush=True,
                        )
                        if not now_in:
                            # Bangunkan keeper dari tidur 600s supaya langsung
                            # join ulang, bukan menunggu heartbeat berikutnya.
                            if voice and not voice.done():
                                voice.cancel()
                            voice = asyncio.create_task(voice_keeper())
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            hb.cancel()
            if voice:
                voice.cancel()
        return ws.close_code


async def account_channel(token, idx, channel_id, connect_delay):
    """Keeper untuk satu (akun, channel): satu koneksi gateway sendiri."""
    await asyncio.sleep(connect_delay)
    label = f"{idx}·{channel_id[-4:]}"
    delay = 5
    while True:
        t0 = time.monotonic()
        try:
            code = await session(token, idx, channel_id, label)
        except Exception as e:
            print(f"[{label}] error: {e!r}", flush=True)
            code = None

        if code in FATAL:
            print(
                f"[{label}] token/channel ditolak (close {code}) — invalid/revoked/"
                "no access. Koneksi ini dihentikan.",
                flush=True,
            )
            return
        if time.monotonic() - t0 > 60:
            delay = 5
        print(f"[{label}] koneksi putus (close {code}); reconnect {delay}s", flush=True)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


async def main():
    if not TOKENS:
        print("DISCORD_TOKENS kosong — isi 1-5 token dipisah koma.", flush=True)
        return
    jobs = []
    connect_delay = 0
    summary = []
    for i, tok in enumerate(TOKENS):
        chans = channels_for(i)
        if not chans:
            print(f"[{i}] channel belum diset, dilewati.", flush=True)
            continue
        if len(chans) > MAX_SESSIONS_PER_ACCOUNT:
            print(
                f"[{i}] {len(chans)} channel melebihi batas "
                f"{MAX_SESSIONS_PER_ACCOUNT}, sisanya diabaikan.",
                flush=True,
            )
            chans = chans[:MAX_SESSIONS_PER_ACCOUNT]
        summary.append(f"akun[{i}] → {', '.join(chans)}")
        for ch in chans:
            jobs.append(account_channel(tok, i, ch, connect_delay))
            connect_delay += 2  # stagger antar koneksi
    print(
        f"{len(TOKENS)} akun, {len(jobs)} koneksi | status={STATUS} "
        f"mute={SELF_MUTE} deaf={SELF_DEAF} "
        f"voice_heartbeat={VOICE_HEARTBEAT_SECONDS}s",
        flush=True,
    )
    for line in summary:
        print(f"  {line}", flush=True)
    await asyncio.gather(*jobs)


if __name__ == "__main__":
    asyncio.run(main())
