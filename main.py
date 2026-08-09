import asyncio
import os
from typing import Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.responses import PlainTextResponse
from fastapi.middleware.cors import CORSMiddleware

UUID = "41e28d55-4429-4bc8-ba4a-40ea8b7adc75"
PORT = int(os.environ.get("PORT", "80"))

IDBYTES = bytes.fromhex(UUID.replace("-", ""))
app = FastAPI(title="Railway VLESS WS")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root(request: Request):
    return PlainTextResponse("OK")


def parse_vless_handshake(data: bytes) -> tuple[int, str, int, bytes]:
    if len(data) < 24:
        raise ValueError("handshake too short")

    if data[1:17] != IDBYTES:
        raise ValueError("invalid UUID")

    addons = data[17]
    cmd_offset = 18 + addons
    if cmd_offset >= len(data) or data[cmd_offset] != 1:
        raise ValueError("unsupported command")

    offset = cmd_offset + 1
    if offset + 3 > len(data):
        raise ValueError("missing port/address type")

    port = int.from_bytes(data[offset : offset + 2], "big")
    kind = data[offset + 2]
    offset += 3

    if kind == 1:
        if offset + 4 > len(data):
            raise ValueError("invalid IPv4 address")
        host = ".".join(str(b) for b in data[offset : offset + 4])
        offset += 4
    elif kind == 2:
        if offset >= len(data):
            raise ValueError("invalid domain length")
        host_len = data[offset]
        offset += 1
        if offset + host_len > len(data):
            raise ValueError("invalid domain bytes")
        host = data[offset : offset + host_len].decode("utf-8", errors="strict")
        offset += host_len
    else:
        raise ValueError("unsupported address type")

    payload = data[offset:] if offset < len(data) else b""
    return data[0], host, port, payload


async def open_remote(host: str, port: int) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    return await asyncio.open_connection(host, port)


async def close_quietly(writer: Optional[asyncio.StreamWriter], websocket: WebSocket) -> None:
    if writer is not None:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

    try:
        await websocket.close()
    except Exception:
        pass


@app.websocket("/ws/{uuid}")
async def vless_ws(websocket: WebSocket, uuid: str):
    await websocket.accept()
    if uuid != UUID:
        await websocket.close(code=1008, reason="invalid uuid")
        return

    remote_reader: Optional[asyncio.StreamReader] = None
    remote_writer: Optional[asyncio.StreamWriter] = None
    ws_to_remote_task: Optional[asyncio.Task[None]] = None
    remote_to_ws_task: Optional[asyncio.Task[None]] = None

    async def shutdown() -> None:
        if ws_to_remote_task is not None:
            ws_to_remote_task.cancel()
        if remote_to_ws_task is not None:
            remote_to_ws_task.cancel()
        await close_quietly(remote_writer, websocket)

    try:
        first_msg = await websocket.receive()
        first_message = first_msg.get("bytes") or (first_msg.get("text") or "").encode()
        version_byte, host, port, payload = parse_vless_handshake(first_message)

        remote_reader, remote_writer = await open_remote(host, port)

        if payload:
            remote_writer.write(payload)
            await remote_writer.drain()

        async def ws_to_remote() -> None:
            assert remote_writer is not None
            while True:
                msg = await websocket.receive()
                if msg["type"] == "websocket.disconnect":
                    break
                data = msg.get("bytes") or (msg.get("text") or "").encode()
                if not data:
                    continue
                remote_writer.write(data)
                await remote_writer.drain()

        async def remote_to_ws() -> None:
            assert remote_reader is not None
            first = True
            while True:
                data = await remote_reader.read(4096)
                if not data:
                    break
                payload = (b"\x00\x00" + data) if first else data
                first = False
                await websocket.send_bytes(payload)

        ws_to_remote_task = asyncio.create_task(ws_to_remote())
        remote_to_ws_task = asyncio.create_task(remote_to_ws())
        done, pending = await asyncio.wait(
            {ws_to_remote_task, remote_to_ws_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()

    except WebSocketDisconnect:
        pass
    except Exception:
        await shutdown()
    finally:
        await shutdown()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=PORT, log_level="info")
