from fastapi import WebSocket
from typing import Dict, List

class ConnectionManager:
    def __init__(self):
        # Mantiene las conexiones activas agrupadas por el ID de cada sala/match
        self.active_connections: Dict[str, List[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, match_id: str):
        await websocket.accept()
        if match_id not in self.active_connections:
            self.active_connections[match_id] = []
        self.active_connections[match_id].append(websocket)

    def disconnect(self, websocket: WebSocket, match_id: str):
        if match_id in self.active_connections:
            self.active_connections[match_id].remove(websocket)
            if not self.active_connections[match_id]:
                del self.active_connections[match_id]

    async def broadcast_to_match(self, match_id: str, message_data: dict):
        """Envia el mensaje instantaneamente a todos los conectados en esa sala de chat."""
        if match_id in self.active_connections:
            for connection in self.active_connections[match_id]:
                await connection.send_json(message_data)

manager = ConnectionManager()