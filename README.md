<div id="Phantom" align="center">
    <h1>Voicecord</h1>
    <p>Make Your Discord Account 24/7 On Voice Channels!</p>
    <img src="https://i.imgur.com/Pzu4u0S.png" height="100">
</div>

<br>

<p align="center">
<b>⭐ Feel free to star the repository if this helped you!</b>
</p>

## Disclaimer
By using this code, you are automating your Discord Account. This is against Discord's Terms of Service and Community Guidelines. If not used properly, your account(s) might get suspended or terminated by Discord. I, the developer, is not responsible for any consequences that may arise from the use of this code. Use this software at your own risk and responsibility. Learn more about <a href="https://discord.com/terms">Discord's Terms of Service</a> and <a href="https://discord.com/guidelines">Community Guidelines</a> here.
#### This repository is in no way affiliated with, authorized, maintained, sponsored or endorsed by Discord Inc. (discord.com) or any of its affiliates or subsidiaries.

## Warning
**DO <ins>NOT</ins> GIVE YOUR DISCORD TOKENS TO ANYONE.**
#### Giving your token to someone else will give them the ability to log into your account without the password or 2FA.

---

## ✨ Features:
- Secure [🔒]
- Supports Stage Channels
- Account will stay 24/7 online
- Supports all three status modes (Online, Idle, Do Not Disturb)
- Can be used on any platform that supports [Python](https://python.org)

---

## 🔎 Obtaining Your Token
You will need an user token inorder to use this code. You can obtain it by doing the following:
1. Logging in to your discord account
2. Pressing `Ctrl+Shift+I` to open Chrome Developer Tools
3. Go to the `Network` Tab
4. Keep it open and refresh the page
5. Type `/api` in the filter search box
6. Click the entry that has `science` as the `Name`
7. On the sub-menu, go to `Headers`
8. Scroll down till you see an entry named `Authorization`. Copy the line next to it.
9. This is your token. <ins>**DO NOT GIVE IT TO ANYONE**</ins>.

---

## 🛠️ Installation

Config lewat environment variable, bukan edit file.

| Variable | Isi |
|---|---|
| `DISCORD_TOKENS` | 1–5 user token, dipisah koma atau newline (yang pertama dipakai sebagai tag `[0]`) |
| `GUILD_ID` | ID server |
| `CHANNEL_ID` | ID voice channel |
| `STATUS` | `online` \| `idle` \| `dnd` \| `invisible` (default `idle`) |
| `SELF_MUTE` | `true`/`false` (default `true`) |
| `SELF_DEAF` | `true`/`false` (default `true`) |
| `DISCORD_GATEWAY_URL` | override gateway (dipakai test lokal) |
| `VOICE_JOIN_RETRY` | detik antar percobaan join (default `10`) |
| `VOICE_SLOW_RETRY` | interval setelah 6 percobaan gagal (default `60`) |
| `VOICE_FAST_JOINS` | jumlah percobaan cepat sebelum diperlambat (default `6`) |

Lokal:
```bash
pip install -r requirements.txt
DISCORD_TOKENS="token1,token2" GUILD_ID=123 CHANNEL_ID=456 python main.py
```

### Heroku
```bash
heroku create <app-name>
heroku config:set DISCORD_TOKENS= GUILD_ID= CHANNEL_ID= -a <app-name>   # kosong dulu, isi via dashboard
git push heroku main
heroku ps:scale worker=1 -a <app-name>     # butuh dyno berbayar, free tier sudah tidak ada
heroku logs --tail -a <app-name>
```

Satu worker menjalankan semua token sekaligus — jangan scale `worker` lebih dari 1.

Close code `4004` di log = token invalid/revoked (bukan masalah jaringan); akun itu otomatis dihentikan tanpa retry.

---

## Bot keluar-masuk voice sendiri

Log sekarang menunjukkan penyebabnya. Baca baris `voice:`:

| Log | Arti | Tindakan |
|---|---|---|
| `dipindah ke <id> (bukan target; kemungkinan AFK timeout)` | Discord memindahkan akun ke AFK channel karena tidak pernah bicara | Matikan **AFK Timeout** di Server Settings → Overview, atau pindahkan target ke channel yang tidak terkena AFK |
| `terputus dari channel` lalu `masuk` | Gateway putus/voice state hilang; bot join lagi | Normal bila jaringan putus. Versi ini memakai `op 6` resume supaya tidak identify ulang tiap reconnect |
| `minta join (percobaan N)` berulang tanpa `masuk` | Guild/channel ID salah, bot tidak punya izin Connect, atau channel dihapus | Cek `GUILD_ID`, `CHANNEL_ID`, izin role bot |
| `invalid session` berulang | Sesi gateway ditolak; token dipakai di tempat lain | Pastikan hanya **satu** instance (Heroku worker=1 atau lokal, jangan keduanya) |

Penyebab paling umum: **dua instance dengan token yang sama**. Satu di Heroku, satu di laptop, atau `worker` di-scale >1. Keduanya berebut voice state, hasilnya akun terlihat keluar-masuk. Cek `heroku ps -a <app>` dan matikan instance lain.

`moli`/IP berpindah region tidak memengaruhi voice; yang memengaruhi hanya gateway, izin channel, AFK timeout, dan instance ganda.

Test tanpa token Discord:
```bash
python test_gateway.py
```

---

<p align="center">Voicecord is licensed under <a href="https://github.com/SealedSaucer/Voicecord/blob/main/LICENSE">GNU General Public License</a> ❤️</p>
