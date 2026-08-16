from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from app.services.websocket_manager import manager
import json

router = APIRouter(prefix="/ws", tags=["Chat WebSocket"])

@router.websocket("/chat/{match_id}")
async def websocket_chat_endpoint(websocket: WebSocket, match_id: str):
    # Conecta al usuario a la sala del match_id
    await manager.connect(websocket, match_id)
    try:
        while True:
            # Espera los mensajes entrantes desde Flutter
            data_raw = await websocket.receive_text()
            data = json.loads(data_raw)
            
            # Formatea el mensaje
            message_payload = {
                "match_id": match_id,
                "sender_id": data.get("sender_id"),
                "text": data.get("text"),
                "timestamp": data.get("timestamp")
            }
            
            # Reenvía el mensaje a todos los participantes conectados a este match
            await manager.broadcast_to_match(match_id, message_payload)
            
    except WebSocketDisconnect:
        # Remueve la conexión al desconectarse o salir del chat
        manager.disconnect(websocket, match_id)