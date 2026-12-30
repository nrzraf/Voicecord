import asyncio
import json
import os
import signal
import sys
import time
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
HTTP_TIMEOUT = int(os.getenv("HTTP_TIMEOUT", "15"))

_log_lock = asyncio.Lock()


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def channels_for(idx):
    """Daftar channel untuk akun index idx."""
    if idx in JOINS:
        return [JOINS[idx]] if JOINS[idx] else []
    return list(CHANNEL_IDS)


async def discover_guild(token, channel_id):
    """Ambil guild_id dari channel id lewat REST (non-blocking).

    Return (guild_id, error). channel 403/404 → token tidak punya akses.
    """
    url = f"https://discord.com/api/v10/channels/{channel_id}"
    headers = {
        "Authorization": token,
        "User-Agent": "Mozilla/5.0",
        "Accept": "*/*",
    }
    try:
        # Import dibuat lokal agar modul tetap bisa dipakai walau aiohttp
        # tidak terpasang (fallback urllib di thread terpisah).
        import aiohttp

        timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url, headers=headers) as r:
                if r.status != 200:
                    return "", f"HTTP {r.status}"
                data = await r.json()
                return str(data.get("guild_id") or ""), None
    except ImportError:
        pass
    except Exception as e:  # noqa: BLE001
        return "", repr(e)

    # Fallback: urllib di executor (tidak memblok event loop).
    import urllib.error
    import urllib.request

    def _get():
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
                data = json.loads(r.read().decode())
            return str(data.get("guild_id") or ""), None
        except urllib.error.HTTPError as e:
            return "", f"HTTP {e.code}"
        except Exception as e:  # noqa: BLE001
            return "", repr(e)

    return await asyncio.to_thread(_get)


async def heartbeat(ws, interval, seq_ref):
    """Send op 1 every interval with last sequence number."""
    while True:
        await asyncio.sleep(interval)
        await ws.send(json.dumps({"op": 1, "d": seq_ref["s"]}))


async def session(token, idx, channel_id, label, stop):
    """Satu koneksi gateway → satu voice channel. Return close code."""
    async with websockets.connect(URI, max_size=10 * 1024 * 1024) as ws:
        hello = json.loads(await ws.recv())
        interval = hello["d"]["heartbeat_interval"] / 1000
        seq_ref = {"s": None}
        hb = asyncio.create_task(heartbeat(ws, interval, seq_ref))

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
                if stop.is_set():
                    return
                if in_voice:
                    await asyncio.sleep(VOICE_HEARTBEAT_SECONDS)
                    if stop.is_set():
                        return
                    if not guild_id:
                        continue
                    await join()
                    if in_voice:
                        log(f"[{label}] voice: heartbeat (di channel {channel_id})")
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
                if ev.get("s") is not None:
                    seq_ref["s"] = ev["s"]

                if op == 7:  # server minta reconnect
                    return 0
                if op == 9:  # invalid session
                    await asyncio.sleep(1)
                    return 0

                if t == "READY":
                    me = d["user"]["id"]
                    guild_id, err = await discover_guild(token, channel_id)
                    if not guild_id:
                        log(f"[{label}] channel {channel_id} tidak bisa diakses: {err}")
                        return 4004
                    log(
                        f"[{label}] READY {d['user']['username']} ({me}) "
                        f"→ channel {channel_id} (guild {guild_id})"
                    )
                    if voice is None:
                        voice = asyncio.create_task(voice_keeper())
                elif t == "VOICE_SERVER_UPDATE" and str(d.get("guild_id")) == guild_id:
                    # Tidak ada voice WebSocket di sini: jalur voice tidak
                    # dipakai untuk memegang voice, hanya mencatat event.
                    log(
                        f"[{label}] voice: VOICE_SERVER_UPDATE endpoint={d.get('endpoint')} "
                        f"(voice WS tidak dibuka)"
                    )
                elif (
                    t == "VOICE_STATE_UPDATE"
                    and d.get("user_id") == me
                    and str(d.get("guild_id")) == guild_id
                ):
                    now_in = d.get("channel_id") == channel_id
                    if now_in != in_voice:
                        in_voice = now_in
                        log(
                            f"[{label}] voice: "
                            + (
                                f"masuk {channel_id}"
                                if now_in
                                else f"keluar {channel_id}, join ulang"
                            )
                            + f" (guild={d.get('guild_id')} "
                            f"channel={d.get('channel_id')} "
                            f"self_mute={d.get('self_mute')} self_deaf={d.get('self_deaf')} "
                            f"suppress={d.get('suppress')} "
                            f"session_id={str(d.get('session_id'))[:8]}...)"
                        )
                        if not now_in:
                            # Bangunkan keeper dari tidur 600s supaya langsung
                            # join ulang, bukan menunggu heartbeat berikutnya.
                            if voice and not voice.done():
                                voice.cancel()
                            voice = asyncio.create_task(voice_keeper())
        except websockets.exceptions.ConnectionClosed as e:
            log(
                f"[{label}] gateway close code={e.code} reason={e.reason!r} "
                f"(last_seq={seq_ref['s']})"
            )
        finally:
            hb.cancel()
            if voice:
                voice.cancel()
        return ws.close_code


async def account_channel(token, idx, channel_id, connect_delay, stop):
    """Keeper untuk satu (akun, channel): satu koneksi gateway sendiri."""
    await asyncio.sleep(connect_delay)
    label = f"{idx}·{channel_id[-4:]}"
    delay = 5
    while not stop.is_set():
        t0 = time.monotonic()
        try:
            code = await session(token, idx, channel_id, label, stop)
        except Exception as e:
            log(f"[{label}] error: {e!r}")
            code = None

        if stop.is_set():
            return
        if code in FATAL:
            log(
                f"[{label}] token/channel ditolak (close {code}) — invalid/revoked/"
                "no access. Koneksi ini dihentikan."
            )
            return
        if time.monotonic() - t0 > 60:
            delay = 5
        wait = delay
        log(f"[{label}] koneksi putus (close {code}); reconnect {wait}s")
        while not stop.is_set() and wait > 0:
            await asyncio.sleep(min(wait, 1))
            wait -= 1
        delay = min(delay * 2, 60)


async def main():
    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass

    if not TOKENS:
        log("DISCORD_TOKENS kosong — isi 1-5 token dipisah koma.")
        return
    jobs = []
    connect_delay = 0
    summary = []
    for i, tok in enumerate(TOKENS):
        chans = channels_for(i)
        if not chans:
            log(f"[{i}] channel belum diset, dilewati.")
            continue
        if len(chans) > MAX_SESSIONS_PER_ACCOUNT:
            log(
                f"[{i}] {len(chans)} channel melebihi batas "
                f"{MAX_SESSIONS_PER_ACCOUNT}, sisanya diabaikan."
            )
            chans = chans[:MAX_SESSIONS_PER_ACCOUNT]
        summary.append(f"akun[{i}] → {', '.join(chans)}")
        for ch in chans:
            jobs.append(account_channel(tok, i, ch, connect_delay, stop))
            connect_delay += 2  # stagger antar koneksi
    log(
        f"{len(TOKENS)} akun, {len(jobs)} koneksi | status={STATUS} "
        f"mute={SELF_MUTE} deaf={SELF_DEAF} "
        f"voice_heartbeat={VOICE_HEARTBEAT_SECONDS}s"
    )
    for line in summary:
        log(f"  {line}")

    tasks = [asyncio.create_task(j) for j in jobs]
    stopper = asyncio.create_task(stop.wait())
    done, pending = await asyncio.wait(
        [stopper, *tasks], return_when=asyncio.FIRST_COMPLETED
    )
    if stopper in pending:
        # Semua task selesai sendiri; batalkan, jangan sampai "exception was
        # never retrieved" dari gather yang dibatalkan.
        stopper.cancel()
        log("shutdown: semua koneksi selesai")
        return
    log("shutdown: menutup semua koneksi")
    for t in tasks:
        if not t.done():
            t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
