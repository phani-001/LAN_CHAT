"""
LAN P2P Chat — Auto-Discovery, Multi-Peer Edition
--------------------------------------------------
Run this exact same script on any number of machines on the same LAN
(same Wi-Fi router, hotspot, or switch). No internet needed.

How it works:
- Each peer broadcasts a UDP "hello" packet on the LAN every 2 seconds.
- Each peer listens for those broadcasts to discover others.
- Every pair of peers that discover each other opens ONE TCP connection
  between them (a random-UUID tie-breaker decides who dials out), so the
  whole LAN forms a mesh — this is what makes group chat possible.
- You can chat 1:1 with any online user, or broadcast to the whole group.

Requirements: Python 3.7+, stdlib only (tkinter must be available).

IMPORTANT: If peers aren't found, check your firewall — allow Python
(or ports 55555/UDP and 55556/TCP) through it on all machines.
"""

import socket
import threading
import queue
import uuid
import time
import json
import tkinter as tk
from tkinter import simpledialog, font as tkfont
from datetime import datetime

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
DISCOVERY_PORT = 55555
CHAT_PORT = 55556
BROADCAST_INTERVAL = 2      # seconds between presence broadcasts
PEER_STALE_AFTER = 8        # seconds of silence before a "discovered-only" peer is dropped
BUFFER_SIZE = 4096

GROUP_KEY = "all"            # special "target" id meaning "everyone"

# --------------------------------------------------------------------------
# Shared global state
# --------------------------------------------------------------------------
my_id = str(uuid.uuid4())
my_username = "Anonymous"

peers_lock = threading.Lock()
# peer_id -> {"ip":str, "username":str, "sock":socket|None,
#             "status":"discovered"|"connecting"|"connected"|"offline", "last_seen":float}
peers = {}

gui_queue = queue.Queue()    # events consumed by the Tkinter main loop
running = True

chat_approvals_lock = threading.Lock()
# peer_id -> "pending_sent" | "pending_incoming" | "accepted" | "declined"
chat_approvals = {}
# Messages queued while waiting for the peer to accept our request
pending_messages = {}   # peer_id -> [msg_obj, ...]


# --------------------------------------------------------------------------
# Low-level networking helpers
# --------------------------------------------------------------------------

def get_local_ip():
    """Ask the OS which local interface/IP would be used for outbound traffic."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))   # nothing is actually sent
        ip = s.getsockname()[0]
    except Exception:
        ip = "127.0.0.1"
    finally:
        s.close()
    return ip


def send_line(sock, obj):
    """Send one JSON object terminated by a newline. Returns True on success."""
    try:
        sock.sendall((json.dumps(obj) + "\n").encode())
        return True
    except Exception:
        return False


# --------------------------------------------------------------------------
# Discovery (UDP)
# --------------------------------------------------------------------------

def broadcast_presence():
    """Periodically announce our id/username on the LAN so mesh peers can find us."""
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

    while running:
        message = f"P2PCHAT|{my_id}|{my_username}".encode()
        try:
            udp_sock.sendto(message, ('<broadcast>', DISCOVERY_PORT))
        except Exception:
            pass
        time.sleep(BROADCAST_INTERVAL)


def listen_for_peers(my_ip):
    """Listen for broadcasts, register new peers, and decide who dials whom."""
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.bind(('', DISCOVERY_PORT))
    udp_sock.settimeout(1)

    while running:
        try:
            data, addr = udp_sock.recvfrom(1024)
        except socket.timeout:
            continue
        except Exception:
            continue

        peer_ip = addr[0]
        if peer_ip == my_ip:
            continue

        try:
            parts = data.decode().split("|")
            if parts[0] != "P2PCHAT":
                continue
            peer_id, peer_username = parts[1], parts[2]
        except Exception:
            continue

        if peer_id == my_id:
            continue

        need_connect = False
        with peers_lock:
            entry = peers.get(peer_id)
            if entry is None:
                peers[peer_id] = {
                    "ip": peer_ip, "username": peer_username,
                    "sock": None, "status": "discovered", "last_seen": time.time(),
                }
                need_connect = my_id < peer_id
                if need_connect:
                    peers[peer_id]["status"] = "connecting"
            else:
                entry["last_seen"] = time.time()
                entry["ip"] = peer_ip
                entry["username"] = peer_username
                if entry.get("status") in ("discovered", "offline") and entry.get("sock") is None:
                    need_connect = my_id < peer_id
                    if need_connect:
                        entry["status"] = "connecting"

        gui_queue.put(("roster", None))
        if need_connect:
            threading.Thread(target=connect_to_peer, args=(peer_id, peer_ip), daemon=True).start()


def prune_stale_peers():
    """Drop peers we haven't heard from in a while and never managed to connect to."""
    while running:
        time.sleep(2)
        stale = []
        with peers_lock:
            for pid, entry in list(peers.items()):
                if entry.get("sock") is None and time.time() - entry["last_seen"] > PEER_STALE_AFTER:
                    stale.append(pid)
                    del peers[pid]
        if stale:
            gui_queue.put(("roster", None))


# --------------------------------------------------------------------------
# TCP mesh connections
# --------------------------------------------------------------------------

def connect_to_peer(peer_id, peer_ip):
    """Actively dial out to a peer we discovered (we won the tie-break)."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(3)
        s.connect((peer_ip, CHAT_PORT))
        s.settimeout(None)
        run_peer_session(s, peer_ip)
    except Exception:
        with peers_lock:
            entry = peers.get(peer_id)
            if entry and entry.get("status") == "connecting":
                entry["status"] = "discovered"
        gui_queue.put(("roster", None))


def tcp_server():
    """Accept incoming connections from peers whose id beat ours in the tie-break."""
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind(('', CHAT_PORT))
    server_sock.listen(10)
    server_sock.settimeout(1)

    while running:
        try:
            conn, addr = server_sock.accept()
        except socket.timeout:
            continue
        except Exception:
            continue
        threading.Thread(target=run_peer_session, args=(conn, addr[0]), daemon=True).start()


def run_peer_session(sock, peer_ip):
    """
    Shared logic for both dial-out and accepted connections:
    exchange a small "hello" handshake, then read chat lines until closed.
    """
    send_line(sock, {"type": "hello", "id": my_id, "name": my_username})

    peer_id = None
    buffer = ""
    try:
        while running:
            data = sock.recv(BUFFER_SIZE)
            if not data:
                break
            buffer += data.decode(errors="ignore")
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except Exception:
                    continue

                if obj.get("type") == "hello":
                    pid, name = obj.get("id"), obj.get("name", "Unknown")
                    if not pid:
                        continue
                    with peers_lock:
                        existing = peers.get(pid)
                        if existing and existing.get("sock") and existing["sock"] is not sock:
                            # Duplicate connection between the same pair — keep the
                            # existing one, drop this one.
                            try:
                                sock.close()
                            except Exception:
                                pass
                            return
                        peers[pid] = {
                            "ip": peer_ip, "username": name, "sock": sock,
                            "status": "connected", "last_seen": time.time(),
                        }
                    peer_id = pid
                    gui_queue.put(("roster", None))
                    gui_queue.put(("system", pid, f"{name} is online"))

                elif obj.get("type") == "chat_request":
                    # Peer A wants to start a private chat with us.
                    req_from = obj.get("from")
                    req_name = obj.get("name", "Unknown")
                    if req_from:
                        with chat_approvals_lock:
                            # Only show the banner if we haven't already decided.
                            current = chat_approvals.get(req_from)
                        if current not in ("accepted", "declined"):
                            chat_approvals[req_from] = "pending_incoming"
                            gui_queue.put(("chat_request", req_from, req_name))

                elif obj.get("type") == "chat_response":
                    # The peer responded to our chat_request.
                    resp_from = obj.get("from")
                    accepted  = obj.get("accepted", False)
                    resp_name = obj.get("name", "Unknown")
                    if resp_from:
                        gui_queue.put(("chat_response", resp_from, resp_name, accepted))

                elif obj.get("type") == "chat":
                    gui_queue.put((
                        "message", obj.get("target", GROUP_KEY),
                        obj.get("from"), obj.get("name", "Unknown"),
                        obj.get("text", ""), False,
                    ))
    except Exception:
        pass
    finally:
        with peers_lock:
            if peer_id and peers.get(peer_id, {}).get("sock") is sock:
                peers[peer_id]["sock"] = None
                peers[peer_id]["status"] = "offline"
                peers[peer_id]["last_seen"] = time.time()
        try:
            sock.close()
        except Exception:
            pass
        gui_queue.put(("roster", None))
        if peer_id:
            gui_queue.put(("system", peer_id, "went offline"))


def send_chat(text, target):
    """
    Send a chat message to everyone (target=GROUP_KEY) or one peer.
    For private chats the first message triggers a chat_request; subsequent
    messages are queued until the peer accepts.  Returns:
      True      - message sent
      False     - no route / peer offline
      "pending" - request sent, message queued
      "declined"- peer previously declined
    """
    obj = {"type": "chat", "from": my_id, "name": my_username, "target": target, "text": text}

    # Group chat — no approval needed.
    if target == GROUP_KEY:
        sent = False
        with peers_lock:
            socks = [e["sock"] for e in peers.values() if e.get("sock")]
        for sock in socks:
            if send_line(sock, obj):
                sent = True
        return sent

    # Private chat — check approval state.
    with chat_approvals_lock:
        state = chat_approvals.get(target)

    if state == "accepted":
        # Already approved — send directly.
        with peers_lock:
            entry = peers.get(target)
            sock  = entry["sock"] if entry else None
        if sock and send_line(sock, obj):
            return True
        return False

    if state == "declined":
        return "declined"

    if state in ("pending_sent", "pending_incoming"):
        # Still waiting — queue the message.
        with chat_approvals_lock:
            pending_messages.setdefault(target, []).append(obj)
        return "pending"

    # First time — send a chat_request and queue the message.
    with peers_lock:
        entry = peers.get(target)
        sock  = entry["sock"] if entry else None
    if sock:
        req = {"type": "chat_request", "from": my_id, "name": my_username}
        send_line(sock, req)
        with chat_approvals_lock:
            chat_approvals[target] = "pending_sent"
            pending_messages.setdefault(target, []).append(obj)
        return "pending"
    return False


def flush_pending_messages(peer_id):
    """Send all messages that were queued while waiting for approval."""
    with chat_approvals_lock:
        msgs = pending_messages.pop(peer_id, [])
    with peers_lock:
        entry = peers.get(peer_id)
        sock  = entry["sock"] if entry else None
    if sock:
        for msg in msgs:
            send_line(sock, msg)


# --------------------------------------------------------------------------
# GUI — polished dark theme, sidebar roster, group + private conversations
# --------------------------------------------------------------------------

PALETTE = {
    "bg":          "#0f1115",
    "panel":       "#161a21",
    "panel_alt":   "#1c212b",
    "accent":      "#5b8cff",
    "accent_dim":  "#2c3a5c",
    "text":        "#e6e8ee",
    "text_dim":    "#8a90a0",
    "online":      "#3ddc84",
    "offline":     "#565c6b",
    "bubble_me":   "#2a4a8f",
    "bubble_them": "#232833",
    "danger":      "#ff6b6b",
    "warn_bg":     "#2b1e0f",
    "warn_border":  "#c97b00",
    "warn_text":    "#ffb74d",
    "accept":       "#2ecc71",
    "decline":      "#e74c3c",
}


class ChatGUI:
    def __init__(self, root, username):
        self.root = root
        self.username = username
        self.active_target = GROUP_KEY          # which conversation is open
        self.conversations = {GROUP_KEY: []}     # target -> list of (kind, name, text, ts)
        self.unread = {}                         # target -> count
        self.row_widgets = {}                    # target -> row frame (for highlight)
        self.request_banners = {}                # peer_id -> banner Frame (avoid duplicates)

        root.title(f"LAN Chat — {username}")
        # Center the window on screen so it opens floating in the middle
        win_w, win_h = 880, 600
        screen_w = root.winfo_screenwidth()
        screen_h = root.winfo_screenheight()
        x = (screen_w - win_w) // 2
        y = (screen_h - win_h) // 2
        root.geometry(f"{win_w}x{win_h}+{x}+{y}")
        root.minsize(700, 500)
        root.configure(bg=PALETTE["bg"])

        self.font_ui = tkfont.Font(family="Segoe UI", size=10)
        self.font_bold = tkfont.Font(family="Segoe UI", size=10, weight="bold")
        self.font_header = tkfont.Font(family="Segoe UI", size=13, weight="bold")
        self.font_small = tkfont.Font(family="Segoe UI", size=8)

        self._build_layout()
        self._select_conversation(GROUP_KEY)
        self.poll_queue()

    # ---------------------------------------------------------------- layout
    def _build_layout(self):
        # ---- Sidebar ----
        sidebar = tk.Frame(self.root, bg=PALETTE["panel"], width=230)
        sidebar.pack(side=tk.LEFT, fill=tk.Y)
        sidebar.pack_propagate(False)

        me_frame = tk.Frame(sidebar, bg=PALETTE["panel"])
        me_frame.pack(fill=tk.X, padx=14, pady=(16, 8))
        self._avatar(me_frame, self.username, PALETTE["accent"]).pack(side=tk.LEFT)
        name_box = tk.Frame(me_frame, bg=PALETTE["panel"])
        name_box.pack(side=tk.LEFT, padx=10)
        tk.Label(name_box, text=self.username, bg=PALETTE["panel"], fg=PALETTE["text"],
                  font=self.font_bold, anchor="w").pack(anchor="w")
        tk.Label(name_box, text="You", bg=PALETTE["panel"], fg=PALETTE["text_dim"],
                  font=self.font_small, anchor="w").pack(anchor="w")

        tk.Frame(sidebar, bg=PALETTE["accent_dim"], height=1).pack(fill=tk.X, padx=14, pady=4)
        tk.Label(sidebar, text="CONVERSATIONS", bg=PALETTE["panel"], fg=PALETTE["text_dim"],
                  font=self.font_small, anchor="w").pack(fill=tk.X, padx=16, pady=(8, 2))

        # Scrollable roster area
        roster_wrap = tk.Frame(sidebar, bg=PALETTE["panel"])
        roster_wrap.pack(fill=tk.BOTH, expand=True)
        canvas = tk.Canvas(roster_wrap, bg=PALETTE["panel"], highlightthickness=0)
        vscroll = tk.Scrollbar(roster_wrap, orient="vertical", command=canvas.yview)
        self.roster_frame = tk.Frame(canvas, bg=PALETTE["panel"])
        self.roster_frame.bind("<Configure>", lambda e: canvas.configure(scrollregion=canvas.bbox("all")))
        canvas.create_window((0, 0), window=self.roster_frame, anchor="nw", width=228)
        canvas.configure(yscrollcommand=vscroll.set)
        canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        vscroll.pack(side=tk.RIGHT, fill=tk.Y)

        # ---- Main chat panel ----
        main = tk.Frame(self.root, bg=PALETTE["bg"])
        main.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        header = tk.Frame(main, bg=PALETTE["panel_alt"], height=56)
        header.pack(fill=tk.X)
        header.pack_propagate(False)
        self.header_avatar_holder = tk.Frame(header, bg=PALETTE["panel_alt"])
        self.header_avatar_holder.pack(side=tk.LEFT, padx=(16, 10), pady=8)
        title_box = tk.Frame(header, bg=PALETTE["panel_alt"])
        title_box.pack(side=tk.LEFT, pady=8)
        self.header_title = tk.Label(title_box, text="Group Chat", bg=PALETTE["panel_alt"],
                                      fg=PALETTE["text"], font=self.font_header, anchor="w")
        self.header_title.pack(anchor="w")
        self.header_subtitle = tk.Label(title_box, text="Everyone on the LAN", bg=PALETTE["panel_alt"],
                                         fg=PALETTE["text_dim"], font=self.font_small, anchor="w")
        self.header_subtitle.pack(anchor="w")

        # Banner area — sits between header and chat log, used for request notifications
        self.banner_area = tk.Frame(main, bg=PALETTE["bg"])
        self.banner_area.pack(fill=tk.X)

        # Input row — packed BEFORE the message log so it always reserves space
        input_row = tk.Frame(main, bg=PALETTE["bg"])
        input_row.pack(side=tk.BOTTOM, fill=tk.X, padx=8, pady=(0, 10))
        entry_wrap = tk.Frame(input_row, bg=PALETTE["panel_alt"])
        entry_wrap.pack(side=tk.LEFT, fill=tk.X, expand=True, ipady=4)
        self.entry = tk.Entry(entry_wrap, bg=PALETTE["panel_alt"], fg=PALETTE["text"],
                               insertbackground=PALETTE["text"], relief=tk.FLAT,
                               font=self.font_ui, bd=0)
        self.entry.pack(fill=tk.X, expand=True, padx=12, pady=6)
        self.entry.bind("<Return>", self.on_send)
        self.entry.focus()

        self.send_btn = tk.Button(
            input_row, text="Send", command=self.on_send, bg=PALETTE["accent"], fg="white",
            relief=tk.FLAT, font=self.font_bold, padx=18, pady=6, bd=0,
            activebackground="#4675e0", activeforeground="white", cursor="hand2",
        )
        self.send_btn.pack(side=tk.RIGHT, padx=(8, 0))

        # Message log — packed after input row so it fills remaining space
        log_wrap = tk.Frame(main, bg=PALETTE["bg"])
        log_wrap.pack(side=tk.BOTTOM, fill=tk.BOTH, expand=True, padx=8, pady=(8, 0))
        self.chat_area = tk.Text(
            log_wrap, state="disabled", bg=PALETTE["bg"], fg=PALETTE["text"],
            font=self.font_ui, bd=0, wrap="word", padx=12, pady=8,
            highlightthickness=0, spacing3=10,
        )
        chat_scroll = tk.Scrollbar(log_wrap, command=self.chat_area.yview)
        self.chat_area.configure(yscrollcommand=chat_scroll.set)
        self.chat_area.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        chat_scroll.pack(side=tk.RIGHT, fill=tk.Y)

        self.chat_area.tag_config("system", foreground=PALETTE["text_dim"], justify="center",
                                   font=self.font_small)
        self.chat_area.tag_config("name_me", foreground=PALETTE["accent"], font=self.font_bold)
        self.chat_area.tag_config("name_them", foreground="#dcdcaa", font=self.font_bold)
        self.chat_area.tag_config("bubble_me", background=PALETTE["bubble_me"],
                                   foreground=PALETTE["text"], lmargin1=120, lmargin2=120,
                                   rmargin=8, justify="right", spacing1=2)
        self.chat_area.tag_config("bubble_them", background=PALETTE["bubble_them"],
                                   foreground=PALETTE["text"], lmargin1=8, lmargin2=8,
                                   rmargin=120, justify="left", spacing1=2)
        self.chat_area.tag_config("ts", foreground=PALETTE["text_dim"], font=self.font_small)

        self._render_roster()

    def _avatar(self, parent, name, color, size=36):
        c = tk.Canvas(parent, width=size, height=size, bg=PALETTE["panel"], highlightthickness=0)
        c.create_oval(2, 2, size - 2, size - 2, fill=color, outline="")
        initial = (name or "?").strip()[:1].upper()
        c.create_text(size / 2, size / 2, text=initial, fill="white",
                       font=("Segoe UI", int(size / 2.6), "bold"))
        return c

    # -------------------------------------------------------------- roster
    def _render_roster(self):
        for child in self.roster_frame.winfo_children():
            child.destroy()
        self.row_widgets = {}

        with peers_lock:
            snapshot = {pid: dict(e) for pid, e in peers.items()}

        online_count = sum(1 for e in snapshot.values() if e["status"] == "connected")
        self._add_roster_row(GROUP_KEY, "Group Chat", f"{online_count} online",
                              PALETTE["accent"], True, unread=self.unread.get(GROUP_KEY, 0))

        for pid, entry in sorted(snapshot.items(), key=lambda kv: kv[1]["username"].lower()):
            is_online = entry["status"] == "connected"
            status_text = "Online" if is_online else ("Connecting…" if entry["status"] == "connecting" else "Offline")
            self._add_roster_row(pid, entry["username"], status_text,
                                  PALETTE["online"] if is_online else PALETTE["offline"],
                                  is_online, unread=self.unread.get(pid, 0))

    def _add_roster_row(self, target, name, subtitle, dot_color, is_online, unread=0):
        selected = target == self.active_target
        row_bg = PALETTE["accent_dim"] if selected else PALETTE["panel"]
        row = tk.Frame(self.roster_frame, bg=row_bg, cursor="hand2")
        row.pack(fill=tk.X, padx=6, pady=2)
        self.row_widgets[target] = row

        inner = tk.Frame(row, bg=row_bg)
        inner.pack(fill=tk.X, padx=8, pady=6)

        avatar_color = PALETTE["accent"] if target == GROUP_KEY else ("#4fc1ff" if is_online else PALETTE["offline"])
        av = self._avatar(inner, name, avatar_color, size=32)
        av.configure(bg=row_bg)
        av.pack(side=tk.LEFT)

        text_box = tk.Frame(inner, bg=row_bg)
        text_box.pack(side=tk.LEFT, padx=8, fill=tk.X, expand=True)
        tk.Label(text_box, text=name, bg=row_bg, fg=PALETTE["text"], font=self.font_bold,
                  anchor="w").pack(anchor="w")

        sub_row = tk.Frame(text_box, bg=row_bg)
        sub_row.pack(anchor="w", fill=tk.X)
        dot = tk.Canvas(sub_row, width=8, height=8, bg=row_bg, highlightthickness=0)
        dot.create_oval(0, 0, 8, 8, fill=dot_color, outline="")
        dot.pack(side=tk.LEFT, pady=2)
        tk.Label(sub_row, text=" " + subtitle, bg=row_bg, fg=PALETTE["text_dim"],
                  font=self.font_small, anchor="w").pack(side=tk.LEFT)

        if unread:
            badge = tk.Label(inner, text=str(unread), bg=PALETTE["danger"], fg="white",
                              font=self.font_small, width=2)
            badge.pack(side=tk.RIGHT)

        for w in (row, inner, text_box, sub_row) + tuple(inner.winfo_children()):
            w.bind("<Button-1>", lambda e, t=target: self._select_conversation(t))

    # --------------------------------------------------------- conversation
    def _select_conversation(self, target):
        self.active_target = target
        self.unread[target] = 0

        with peers_lock:
            if target == GROUP_KEY:
                name, subtitle = "Group Chat", "Everyone on the LAN"
            else:
                entry = peers.get(target)
                name = entry["username"] if entry else "Unknown user"
                subtitle = "Online" if entry and entry["status"] == "connected" else "Offline"

        self.header_title.configure(text=name)
        self.header_subtitle.configure(text=subtitle)
        for child in self.header_avatar_holder.winfo_children():
            child.destroy()
        av_color = PALETTE["accent"] if target == GROUP_KEY else "#4fc1ff"
        self._avatar(self.header_avatar_holder, name, av_color, size=34).pack()

        self._redraw_messages()
        self._render_roster()

    def _redraw_messages(self):
        self.chat_area.configure(state="normal")
        self.chat_area.delete("1.0", tk.END)
        for kind, name, text, ts in self.conversations.get(self.active_target, []):
            self._insert_message(kind, name, text, ts)
        self.chat_area.configure(state="disabled")
        self.chat_area.see(tk.END)

    def _insert_message(self, kind, name, text, ts):
        if kind == "system":
            self.chat_area.insert(tk.END, f"— {text} —\n", "system")
            return
        name_tag = "name_me" if kind == "me" else "name_them"
        bubble_tag = "bubble_me" if kind == "me" else "bubble_them"
        header = name if kind != "me" else "You"
        self.chat_area.insert(tk.END, f"{header}  ", name_tag)
        self.chat_area.insert(tk.END, f"{ts}\n", "ts")
        self.chat_area.insert(tk.END, f"{text}\n\n", bubble_tag)

    # ------------------------------------------------------------- sending
    def on_send(self, event=None):
        text = self.entry.get().strip()
        if not text:
            return

        target = self.active_target

        # For private chats, block send if request was declined.
        if target != GROUP_KEY:
            with chat_approvals_lock:
                state = chat_approvals.get(target)
            if state == "declined":
                ts = datetime.now().strftime("%H:%M")
                self.conversations.setdefault(target, []).append(
                    ("system", "", "Chat request was declined — you cannot send messages.", ts))
                self.chat_area.configure(state="normal")
                self._insert_message("system", "",
                    "Chat request was declined — you cannot send messages.", ts)
                self.chat_area.configure(state="disabled")
                self.chat_area.see(tk.END)
                return

        self.entry.delete(0, tk.END)
        ts = datetime.now().strftime("%H:%M")

        # Show message in the local chat immediately (optimistic display).
        self.conversations.setdefault(target, []).append(("me", self.username, text, ts))
        self.chat_area.configure(state="normal")
        self._insert_message("me", self.username, text, ts)
        self.chat_area.configure(state="disabled")
        self.chat_area.see(tk.END)

        threading.Thread(target=self._send_bg, args=(text, target), daemon=True).start()

    def _send_bg(self, text, target):
        result = send_chat(text, target)
        if result == "pending":
            gui_queue.put(("system", target,
                "Chat request sent — waiting for approval…"))
        elif result == "declined":
            gui_queue.put(("system", target,
                "Your chat request was declined."))
        elif result is False:
            gui_queue.put(("system", target,
                "Message could not be delivered (no route)"))

    # ------------------------------------------------------------- polling
    def poll_queue(self):
        need_roster_refresh = False
        try:
            while True:
                event = gui_queue.get_nowait()
                kind = event[0]

                if kind == "roster":
                    need_roster_refresh = True

                elif kind == "system":
                    _, target, text = event
                    ts = datetime.now().strftime("%H:%M")
                    self.conversations.setdefault(target, []).append(("system", "", text, ts))
                    if target == self.active_target:
                        self.chat_area.configure(state="normal")
                        self._insert_message("system", "", text, ts)
                        self.chat_area.configure(state="disabled")
                        self.chat_area.see(tk.END)

                elif kind == "message":
                    _, target, sender_id, sender_name, text, _ = event
                    ts = datetime.now().strftime("%H:%M")
                    # Route private messages by sender id (that's "the conversation"),
                    # group messages stay under GROUP_KEY.
                    convo_key = target if target == GROUP_KEY else sender_id
                    self.conversations.setdefault(convo_key, []).append(("them", sender_name, text, ts))
                    if convo_key == self.active_target:
                        self.chat_area.configure(state="normal")
                        self._insert_message("them", sender_name, text, ts)
                        self.chat_area.configure(state="disabled")
                        self.chat_area.see(tk.END)
                    else:
                        self.unread[convo_key] = self.unread.get(convo_key, 0) + 1
                        need_roster_refresh = True

                elif kind == "chat_request":
                    # Another peer wants to start a private chat.
                    _, req_from, req_name = event
                    self._show_request_banner(req_from, req_name)

                elif kind == "chat_response":
                    # Our chat_request got a response.
                    _, resp_from, resp_name, accepted = event
                    self._handle_request_response(resp_from, resp_name, accepted)

        except queue.Empty:
            pass

        if need_roster_refresh:
            self._render_roster()

        self.root.after(150, self.poll_queue)

    # -------------------------------------------------- chat request banner
    def _show_request_banner(self, peer_id, peer_name):
        """Show a non-blocking in-app banner asking to accept or decline a chat request."""
        # Avoid duplicate banners for the same peer.
        if peer_id in self.request_banners:
            return

        banner = tk.Frame(
            self.banner_area,
            bg=PALETTE["warn_bg"],
            highlightbackground=PALETTE["warn_border"],
            highlightthickness=1,
        )
        banner.pack(fill=tk.X, padx=10, pady=(4, 0))
        self.request_banners[peer_id] = banner

        icon = tk.Label(banner, text="💬", bg=PALETTE["warn_bg"],
                        font=("Segoe UI", 14))
        icon.pack(side=tk.LEFT, padx=(10, 6), pady=8)

        msg = tk.Label(
            banner,
            text=f"{peer_name} wants to chat with you",
            bg=PALETTE["warn_bg"], fg=PALETTE["warn_text"],
            font=self.font_bold, anchor="w",
        )
        msg.pack(side=tk.LEFT, fill=tk.X, expand=True, pady=8)

        def accept():
            self._respond_to_request(peer_id, peer_name, accepted=True)
            banner.destroy()
            self.request_banners.pop(peer_id, None)

        def decline():
            self._respond_to_request(peer_id, peer_name, accepted=False)
            banner.destroy()
            self.request_banners.pop(peer_id, None)

        tk.Button(
            banner, text="Accept", command=accept,
            bg=PALETTE["accept"], fg="white", relief=tk.FLAT,
            font=self.font_bold, padx=14, pady=4, bd=0,
            activebackground="#27ae60", cursor="hand2",
        ).pack(side=tk.RIGHT, padx=(4, 10), pady=8)

        tk.Button(
            banner, text="Decline", command=decline,
            bg=PALETTE["decline"], fg="white", relief=tk.FLAT,
            font=self.font_bold, padx=14, pady=4, bd=0,
            activebackground="#c0392b", cursor="hand2",
        ).pack(side=tk.RIGHT, padx=(0, 4), pady=8)

    def _respond_to_request(self, peer_id, peer_name, accepted):
        """Send chat_response back to the peer and update local state."""
        with chat_approvals_lock:
            chat_approvals[peer_id] = "accepted" if accepted else "declined"

        with peers_lock:
            entry = peers.get(peer_id)
            sock  = entry["sock"] if entry else None
        if sock:
            send_line(sock, {
                "type": "chat_response",
                "from": my_id,
                "name": my_username,
                "accepted": accepted,
            })

        ts = datetime.now().strftime("%H:%M")
        if accepted:
            msg = f"You accepted {peer_name}'s chat request."
        else:
            msg = f"You declined {peer_name}'s chat request."
        self.conversations.setdefault(peer_id, []).append(("system", "", msg, ts))
        if self.active_target == peer_id:
            self.chat_area.configure(state="normal")
            self._insert_message("system", "", msg, ts)
            self.chat_area.configure(state="disabled")
            self.chat_area.see(tk.END)

    def _handle_request_response(self, peer_id, peer_name, accepted):
        """Handle the response to our own outgoing chat_request."""
        with chat_approvals_lock:
            chat_approvals[peer_id] = "accepted" if accepted else "declined"

        ts = datetime.now().strftime("%H:%M")
        if accepted:
            msg = f"{peer_name} accepted your chat request!"
            # Flush messages that were queued while we waited.
            threading.Thread(
                target=flush_pending_messages, args=(peer_id,), daemon=True
            ).start()
        else:
            msg = f"{peer_name} declined your chat request."
            with chat_approvals_lock:
                pending_messages.pop(peer_id, None)

        self.conversations.setdefault(peer_id, []).append(("system", "", msg, ts))
        if self.active_target == peer_id:
            self.chat_area.configure(state="normal")
            self._insert_message("system", "", msg, ts)
            self.chat_area.configure(state="disabled")
            self.chat_area.see(tk.END)


# --------------------------------------------------------------------------
# Entry point
# --------------------------------------------------------------------------

def main():
    global running, my_username

    root = tk.Tk()
    root.withdraw()
    username = simpledialog.askstring("Username", "Enter your name:", parent=root)
    my_username = username.strip() if username and username.strip() else "Anonymous"
    root.deiconify()

    my_ip = get_local_ip()

    threading.Thread(target=tcp_server, daemon=True).start()
    threading.Thread(target=broadcast_presence, daemon=True).start()
    threading.Thread(target=listen_for_peers, args=(my_ip,), daemon=True).start()
    threading.Thread(target=prune_stale_peers, daemon=True).start()

    app = ChatGUI(root, my_username)
    root.mainloop()

    running = False


if __name__ == "__main__":
    main()
