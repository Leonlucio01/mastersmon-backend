"""Independent lobby appearance preference; map avatar is unchanged."""
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from auth import get_authenticated_user_id
from database import get_connection, get_cursor, release_connection

router_lobby_avatar = APIRouter(tags=["Lobby Avatar"])


class LobbyAvatarInput(BaseModel):
    lobby_avatar: Literal["male", "female"]


def _response(row):
    if row is None:
        raise HTTPException(status_code=401, detail="Usuario no encontrado")
    avatar = row["lobby_avatar"]
    return {"lobby_avatar": avatar, "selection_required": avatar is None}


@router_lobby_avatar.get("/usuario/me/lobby-avatar")
def get_lobby_avatar(user_id: int = Depends(get_authenticated_user_id)):
    conn = get_connection()
    cur = None
    try:
        cur = get_cursor(conn)
        cur.execute("SELECT lobby_avatar FROM usuarios WHERE id = %s", (user_id,))
        return _response(cur.fetchone())
    finally:
        try:
            if cur is not None:
                cur.close()
        finally:
            release_connection(conn)


@router_lobby_avatar.patch("/usuario/me/lobby-avatar")
def update_lobby_avatar(data: LobbyAvatarInput, user_id: int = Depends(get_authenticated_user_id)):
    conn = get_connection()
    cur = None
    try:
        cur = get_cursor(conn)
        cur.execute("""
            UPDATE usuarios SET lobby_avatar = %s
            WHERE id = %s RETURNING lobby_avatar
        """, (data.lobby_avatar, user_id))
        response = _response(cur.fetchone())
        conn.commit()
        return response
    except Exception:
        conn.rollback()
        raise
    finally:
        try:
            if cur is not None:
                cur.close()
        finally:
            release_connection(conn)
