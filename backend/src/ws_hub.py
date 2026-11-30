"""
ws_hub.py
=========
Interní in-memory WebSocket hub (pub/sub).

• Ingestion service publikuje whale transakce přes `hub.publish(event)`.
• API server provozuje WS endpoint, který subscribuje klienty do hubu.
• Plně asynchronní, thread-safe přes asyncio.Queue per klient.

Architektura:
    ingestion_service  ──publish()──▶  Hub  ──broadcast──▶  [Client1, Client2, …]
"""

import asyncio
import json
import logging
from typing import Any

log = logging.getLogger("whale.ws_hub")


class WebSocketHub:
    """
    Centrální pub/sub hub pro real-time přeposílání whale eventů.

    Každý připojený klient dostane vlastní asyncio.Queue, do které hub
    při publish() vloží kopii zprávy. Klientská coroutine pak čte z queue
    a posílá data přes WebSocket.
    """

    def __init__(self, maxsize: int = 256) -> None:
        self._subscribers: dict[int, asyncio.Queue] = {}
        self._counter = 0
        self._maxsize = maxsize
        self._lock = asyncio.Lock()
        log.info("WebSocket hub inicializován (max queue size=%d)", maxsize)

    @property
    def client_count(self) -> int:
        return len(self._subscribers)

    async def subscribe(self) -> tuple[int, asyncio.Queue]:
        """
        Zaregistruje nového klienta a vrátí (client_id, queue).
        Klient by měl po odpojení zavolat unsubscribe(client_id).
        """
        async with self._lock:
            self._counter += 1
            cid = self._counter
            q: asyncio.Queue = asyncio.Queue(maxsize=self._maxsize)
            self._subscribers[cid] = q
            log.info("Klient %d přihlášen (celkem %d)", cid, len(self._subscribers))
            return cid, q

    async def unsubscribe(self, client_id: int) -> None:
        """Odhlásí klienta z hubu."""
        async with self._lock:
            self._subscribers.pop(client_id, None)
            log.info("Klient %d odhlášen (zbývá %d)", client_id, len(self._subscribers))

    async def publish(self, event: dict[str, Any]) -> int:
        """
        Rozešle event všem subscriberům.
        Vrátí počet klientů, kterým byl event doručen.
        Pokud je fronta klienta plná, zpráva se zahodí (klient nestíhá).
        """
        if not self._subscribers:
            return 0

        payload = json.dumps(event, default=str)
        delivered = 0

        async with self._lock:
            for cid, q in list(self._subscribers.items()):
                try:
                    q.put_nowait(payload)
                    delivered += 1
                except asyncio.QueueFull:
                    log.warning("Klient %d – fronta plná, zpráva zahozena", cid)

        return delivered


# ──────────────────────────────────────────────────────────────────────────────
# Globální singleton
# ──────────────────────────────────────────────────────────────────────────────
hub = WebSocketHub()
