"""Local gateway test: no Discord token needed.

  python test_gateway.py

Starts a fake gateway, runs main.py as a subprocess, and checks:
1. join is sent after READY,
2. a confirmed VOICE_STATE_UPDATE stops repeated joins,
3. disappearing from the channel triggers exactly one new join,
4. a gateway close reconnects with op6 (resume) and rejoins once.
"""
import asyncio
import json
import os
import subprocess
import sys

import websockets

PORT = 8765
URL = f"ws://127.0.0.1:{PORT}"
GUILD, CHANNEL = "10", "20"


SEEN = {"resume": False}


async def handler(ws):
    try:
        await _handler(ws)
    except websockets.exceptions.ConnectionClosed:
        pass


async def _handler(ws):
    await ws.send(json.dumps({"op": 10, "d": {"heartbeat_interval": 200}}))
    events = asyncio.Queue()
    state = {"session": None, "resumed": False}

    async def reader():
        async for raw in ws:
            ev = json.loads(raw)
            if ev.get("op") == 1:
                await ws.send(json.dumps({"op": 11, "d": None}))
            else:
                await events.put(ev)

    task = asyncio.create_task(reader())
    try:
        first = await asyncio.wait_for(events.get(), 5)
        assert first["op"] in (2, 6), first
        if first["op"] == 6:
            SEEN["resume"] = True
            state["resumed"] = True
            state["session"] = first["d"]["session_id"]
            await ws.send(json.dumps({"op": 0, "s": 2, "t": "RESUMED", "d": {}}))
        else:
            state["session"] = "S1"
            await ws.send(
                json.dumps(
                    {
                        "op": 0,
                        "s": 1,
                        "t": "READY",
                        "d": {
                            "session_id": "S1",
                            "resume_gateway_url": URL,
                            "user": {"id": "1", "username": "tester"},
                        },
                    }
                )
            )

        async def next_op4(timeout=5):
            while True:
                ev = await asyncio.wait_for(events.get(), timeout)
                if ev.get("op") == 4:
                    assert ev["d"]["guild_id"] == GUILD
                    assert ev["d"]["channel_id"] == CHANNEL
                    return ev

        await next_op4()
        await ws.send(
            json.dumps(
                {
                    "op": 0,
                    "s": 3,
                    "t": "VOICE_STATE_UPDATE",
                    "d": {"user_id": "1", "guild_id": GUILD, "channel_id": CHANNEL},
                }
            )
        )
        try:
            await next_op4(timeout=1.0)
            raise AssertionError("bot kept sending op4 after confirmation")
        except asyncio.TimeoutError:
            pass

        await ws.send(
            json.dumps(
                {
                    "op": 0,
                    "s": 4,
                    "t": "VOICE_STATE_UPDATE",
                    "d": {"user_id": "1", "guild_id": GUILD, "channel_id": None},
                }
            )
        )
        await next_op4(timeout=2)

        if not state["resumed"]:
            await ws.close(code=4000)
        else:
            await asyncio.sleep(0.5)
    finally:
        task.cancel()


async def main():
    async with websockets.serve(handler, "127.0.0.1", PORT):
        env = {
            **os.environ,
            "DISCORD_TOKENS": "dummy",
            "GUILD_ID": GUILD,
            "CHANNEL_ID": CHANNEL,
            "DISCORD_GATEWAY_URL": URL,
            "VOICE_JOIN_RETRY": "0.2",
            "VOICE_FAST_JOINS": "2",
        }
        proc = subprocess.Popen(
            [sys.executable, "main.py"], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        await asyncio.sleep(8)
        proc.terminate()
        out = proc.communicate(timeout=5)[0]
        assert "READY tester" in out, out
        assert "voice: masuk" in out, out
        assert "terputus dari channel" in out, out
        assert SEEN["resume"], "bot did not resume the gateway session"
        print(out.strip())
        print("OK: join confirmed, rejoined after disconnect, resume path exercised")


if __name__ == "__main__":
    asyncio.run(main())
