"""Live WebSocket endpoint (PLAN 6.4 / 8 — L3).

Forwards the ``earthquakes:live`` Redis Stream to connected clients. Each
connection tails the stream from the moment it connects (``$``).
"""

from __future__ import annotations

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from src.config.logging import get_logger

logger = get_logger(__name__)

router = APIRouter()


@router.websocket("/ws/earthquakes")
async def ws_earthquakes(websocket: WebSocket) -> None:
    await websocket.accept()
    redis = websocket.app.state.redis
    stream = websocket.app.state.settings.live_stream
    last_id = "$"  # only events that arrive after connecting
    logger.info("ws_connected")
    try:
        while True:
            resp = await redis.xread({stream: last_id}, count=10, block=10000)
            if not resp:
                continue
            for _stream, messages in resp:
                for msg_id, fields in messages:
                    last_id = msg_id
                    await websocket.send_text(fields["data"])
    except WebSocketDisconnect:
        logger.info("ws_disconnected")
