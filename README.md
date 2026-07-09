# LAN P2P Chat

A zero-dependency, serverless group chat app for your local network. Run the same Python script on any number of machines on the same Wi-Fi/router/switch, and they'll find each other automatically and let you chat — no internet, no central server, no setup.

## Features

- 🔍 **Auto-discovery** — peers find each other automatically via UDP broadcast, no IP addresses to type in
- 🕸️ **True peer-to-peer mesh** — every pair of discovered peers opens a direct TCP connection; there's no central server or single point of failure
- 💬 **Group chat** — broadcast messages to everyone online
- 🔒 **Private 1:1 chats with consent** — starting a private chat sends a request the other person must accept before messages go through
- 🖥️ **Clean dark-themed GUI** — built with Tkinter, no extra install needed
- 📦 **Single file, stdlib only** — no `pip install` required

## Requirements

- Python 3.7+
- Tkinter (usually bundled with Python; see [Troubleshooting](#troubleshooting) if it's missing)
- All machines on the same LAN/subnet (same router, switch, or hotspot)

## Getting Started

1. Copy `lan_chat.py` to every machine you want in the chat.
2. Run it on each machine:

   ```bash
   python lan_chat.py
   ```

3. Enter a username when prompted.
4. That's it — peers on the same network will appear in the sidebar within a couple of seconds.

## Usage

- **Group chat** is selected by default — anything you type there goes to everyone connected.
- Click a peer in the sidebar to start a **private chat**. Your first message sends a chat request; the other person will see an Accept/Decline banner. Once accepted, messages flow freely (and anything you sent while waiting is delivered automatically).
- Unread messages are marked with a badge on the conversation in the sidebar.

## How It Works

**Discovery (UDP, port 55555)**
Each peer broadcasts a small `id|username` packet every 2 seconds and listens for the same from others. When two peers discover each other, a deterministic tie-breaker (comparing peer UUIDs) decides which one dials out — this guarantees exactly one connection forms per pair instead of two redundant ones.

**Mesh connections (TCP, port 55556)**
Every discovered pair opens one direct TCP socket between them and exchanges newline-delimited JSON messages. With N peers online, you end up with a full mesh of direct connections — group messages are simply sent down every open socket.

**Private chat consent**
Private chats aren't automatic: the first message to a peer triggers a `chat_request`, which shows as an in-app banner on their end. Messages are queued locally until they accept, decline, or you're both connected.

**GUI**
The Tkinter GUI runs on the main thread; networking runs on background threads and communicates with the GUI safely through a thread-safe queue polled every 150ms.

## Firewall / Network Notes

If peers aren't finding each other:
- Make sure all machines are on the *same* network/subnet (this won't work across separate Wi-Fi networks or over the internet).
- Allow Python (or specifically UDP port `55555` and TCP port `55556`) through the firewall on every machine.
- Some public/guest Wi-Fi networks block device-to-device traffic and broadcasts — try a home network or personal hotspot if discovery fails.
- Corporate/managed networks often block this kind of traffic entirely.

## Troubleshooting

**"No module named tkinter"**
Tkinter isn't always bundled by default on Linux. Install it with your package manager, e.g.:
```bash
sudo apt install python3-tk      # Debian/Ubuntu
sudo dnf install python3-tkinter # Fedora
```
On Windows and macOS, the standard python.org installer includes Tkinter already.

**Peers don't see each other**
See [Firewall / Network Notes](#firewall--network-notes) above — this is almost always a firewall or network-isolation issue, not a bug in the app.

## Limitations

- LAN-only — there's no NAT traversal or relay, so it won't work across different networks without a VPN.
- No encryption — traffic is plain JSON over TCP, intended for trusted local networks only.
- No persistence — chat history is in-memory and lost when the app closes.

## License

MIT — do whatever you like with it.
