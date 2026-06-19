from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
import sqlite3
import json
from datetime import datetime

app = FastAPI()

# ── Database setup ────────────────────────────────────────────────────────────
def init_db():
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS messages (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            username  TEXT NOT NULL,
            message   TEXT NOT NULL,
            timestamp TEXT NOT NULL
        )
    """)
    conn.commit()
    conn.close()

def save_message(username: str, message: str, timestamp: str):
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO messages (username, message, timestamp) VALUES (?, ?, ?)",
        (username, message, timestamp)
    )
    conn.commit()
    conn.close()

def get_recent_messages(limit: int = 20):
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute(
        "SELECT username, message, timestamp FROM messages ORDER BY id DESC LIMIT ?",
        (limit,)
    )
    rows = cursor.fetchall()
    conn.close()
    return list(reversed(rows))

# ── Connection manager ────────────────────────────────────────────────────────
class ConnectionManager:
    def __init__(self):
        # Maps websocket -> username
        self.active: dict[WebSocket, str] = {}

    async def connect(self, websocket: WebSocket, username: str):
        await websocket.accept()
        self.active[websocket] = username

    def disconnect(self, websocket: WebSocket):
        self.active.pop(websocket, None)

    async def broadcast(self, data: dict):
        message_json = json.dumps(data)
        for ws in list(self.active.keys()):
            try:
                await ws.send_text(message_json)
            except Exception:
                self.disconnect(ws)

    def user_count(self):
        return len(self.active)

    def usernames(self):
        return list(self.active.values())

manager = ConnectionManager()

# ── Routes ────────────────────────────────────────────────────────────────────
@app.on_event("startup")
async def startup():
    init_db()

@app.get("/")
async def root():
    return FileResponse("static/index.html")

@app.get("/history")
async def history():
    rows = get_recent_messages()
    return [
        {"username": r[0], "message": r[1], "timestamp": r[2]}
        for r in rows
    ]

@app.websocket("/ws/{username}")
async def websocket_endpoint(websocket: WebSocket, username: str):
    await manager.connect(websocket, username)

    # Announce join
    await manager.broadcast({
        "type": "system",
        "message": f"{username} joined the chat",
        "users": manager.usernames(),
        "count": manager.user_count()
    })

    try:
        while True:
            data = await websocket.receive_text()
            timestamp = datetime.now().strftime("%H:%M")

            # Save to database
            save_message(username, data, timestamp)

            # Broadcast to all
            await manager.broadcast({
                "type": "message",
                "username": username,
                "message": data,
                "timestamp": timestamp,
                "users": manager.usernames(),
                "count": manager.user_count()
            })

    except WebSocketDisconnect:
        manager.disconnect(websocket)
        await manager.broadcast({
            "type": "system",
            "message": f"{username} left the chat",
            "users": manager.usernames(),
            "count": manager.user_count()
        })

app.mount("/static", StaticFiles(directory="static"), name="static")