# filename: tail_watchdog.py
# pip install fastapi uvicorn watchdog

import asyncio
import os
from typing import Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

APP_PORT = 8000
LOG_PATH = "app.log"

app = FastAPI()
clients: Set[WebSocket] = set()

HTML = """<!doctype html><html><head><title>Tail Log</title><style>
body {color:white;
background:black;
padding-left:10px;
font: 20px/1.5 SFMono-regular, ui-monospace, monospace;
}
</style></head>
<body><pre id="log">connecting...</pre>
<script>
const logEl = document.getElementById('log');
const ws = new WebSocket(`ws://${location.host}/ws`);
ws.onmessage = e => {
  if (e.data.startsWith("__INIT__\\n")) {
    logEl.textContent = e.data.replace("__INIT__\\n", "");
  } else {
    logEl.textContent += e.data;
    window.scrollTo(0, document.body.scrollHeight);
  }
};
</script></body></html>
"""


@app.get("/")
async def index():
    return HTMLResponse(HTML)


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        # Send snapshot (last 10 lines) without touching tailer's file pointer
        last_10 = await asyncio.to_thread(read_last_n_lines, LOG_PATH, 10)
        await ws.send_text("__INIT__\n" + "".join(last_10))
        # keep connection open; background task will push new lines
        while True:
            # no incoming messages expected, just keep connection alive
            try:
                await asyncio.wait_for(ws.receive_text(), timeout=3600.0)
            except asyncio.TimeoutError:
                continue
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(ws)


# ---------- watch & broadcast implementation ----------


class WatchHandler(FileSystemEventHandler):
    def __init__(
        self, loop: asyncio.AbstractEventLoop, queue: asyncio.Queue, path: str
    ):
        self.loop = loop
        self.queue = queue
        self.path = os.path.abspath(path)

    def on_modified(self, event):
        if os.path.abspath(event.src_path) == self.path:
            # notify asyncio loop to handle the modification
            self.loop.call_soon_threadsafe(self.queue.put_nowait, None)

    def on_moved(self, event):
        # treat move as notification (rotation)
        if (
            os.path.abspath(
                event.dest_path if hasattr(event, "dest_path") else event.src_path
            )
            == self.path
        ):
            self.loop.call_soon_threadsafe(self.queue.put_nowait, None)

    def on_deleted(self, event):
        # notify deletion so async reader can react
        if os.path.abspath(event.src_path) == self.path:
            self.loop.call_soon_threadsafe(self.queue.put_nowait, None)


async def start_watchdog(path: str, queue: asyncio.Queue):
    loop = asyncio.get_running_loop()
    handler = WatchHandler(loop, queue, path)
    obs = Observer()
    obs.schedule(
        handler, os.path.dirname(os.path.abspath(path)) or ".", recursive=False
    )
    obs.start()
    try:
        # run until cancelled
        await asyncio.Event().wait()
    finally:
        obs.stop()
        obs.join()


async def event_tailer(path: str, queue: asyncio.Queue, batch_wait: float = 0.05):
    # ensure file exists
    open(path, "a").close()

    # open file for incremental reads
    f = open(path, "r", encoding="utf-8", errors="replace")
    f.seek(0, os.SEEK_END)

    # track inode to detect rotation/truncation (POSIX)
    try:
        st = os.stat(path)
        cur_ino = (st.st_ino, st.st_dev)
    except FileNotFoundError:
        cur_ino = None

    try:
        while True:
            # wait for first notification
            await queue.get()

            # small debounce: allow more events to be queued for a short time
            await asyncio.sleep(batch_wait)
            # drain the queue (coalesce multiple notifications)
            while not queue.empty():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    break

            # check rotation/truncation by comparing inode/size
            try:
                st = os.stat(path)
                new_ino = (st.st_ino, st.st_dev)
                size = st.st_size
            except FileNotFoundError:
                new_ino = None
                size = 0

            if cur_ino is None:
                # file appeared
                f.close()
                f = open(path, "r", encoding="utf-8", errors="replace")
                cur_ino = new_ino
                f.seek(0, os.SEEK_END)
            elif new_ino != cur_ino:
                # rotation/replaced: reopen file and start from beginning or end
                # Option A: read remaining bytes from old f first (optional)
                try:
                    # read leftover from old handle
                    while True:
                        line = f.readline()
                        if not line:
                            break
                        await broadcast_to_clients(line)
                except Exception:
                    pass
                # reopen new file
                try:
                    f.close()
                except Exception:
                    pass
                f = open(path, "r", encoding="utf-8", errors="replace")
                # choose where to start; typical: seek to end so we only get new writes
                f.seek(0, os.SEEK_END)
                cur_ino = new_ino
            else:
                # check truncation: if current file position > size, seek to end
                if f.tell() > size:
                    f.seek(0, os.SEEK_END)

            # read any newly available lines
            while True:
                line = f.readline()
                if not line:
                    break
                await broadcast_to_clients(line)

    finally:
        try:
            f.close()
        except Exception:
            pass


async def broadcast_to_clients(message: str):
    if not clients:
        return
    coros = []
    for ws in set(clients):
        coros.append(_safe_send(ws, message))
    if coros:
        await asyncio.gather(*coros, return_exceptions=True)


async def _safe_send(ws: WebSocket, message: str):
    try:
        await ws.send_text(message)
    except Exception:
        try:
            print(f"Issue with client: {ws.client}")
            ws.close()
            clients.discard(ws)
        except Exception:
            pass


def read_last_n_lines(
    path: str, n: int, chunk_size: int = 4096, max_bytes: int = 5 * 1024 * 1024
):
    if n <= 0:
        return []
    if not os.path.exists(path):
        return []

    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        file_size = f.tell()
        if file_size == 0:
            return []
        data = bytearray()
        pos = file_size
        bytes_read = 0
        while pos > 0 and bytes_read < max_bytes:
            read_size = min(chunk_size, pos)
            pos -= read_size
            f.seek(pos)
            chunk = f.read(read_size)
            data[0:0] = chunk
            bytes_read += read_size
            if data.count(b"\n") >= n:
                break
            if pos == 0:
                break
        lines = data.splitlines(True)
        last_lines = lines[-n:] if len(lines) >= n else lines
        return [ln.decode("utf-8", errors="replace") for ln in last_lines]


# ---------- startup / wiring ----------


@app.on_event("startup")
async def on_startup():
    app.state.queue: asyncio.Queue = asyncio.Queue()
    app.state.tasks = [
        asyncio.create_task(start_watchdog(LOG_PATH, app.state.queue)), # observer bg thread
        asyncio.create_task(event_tailer(LOG_PATH, app.state.queue, batch_wait=0.05)), # file tailer and broadcaster
    ]
    
@app.on_event("shutdown")
async def on_shutdown():
    tasks = getattr(app.state, "tasks", [])
    for t in tasks:
        t.cancel()
    for t in tasks:
        try:
            await t
        except asyncio.CancelledError:
            print(f"task: {t} already cancelled")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=APP_PORT, reload=False)
