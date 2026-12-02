"""Global recent successful Maps captures (Alola V4.1 display identity)."""
import logging
from fastapi import APIRouter, Query
from database import get_connection, get_cursor, release_connection
from regional_identity import regional_identity

log = logging.getLogger(__name__)
router_capturas_v211 = APIRouter(tags=["Lobby V2.11"])


@router_capturas_v211.get("/pokemon/capturas-recientes")
def capturas_recientes(limit: int = Query(default=5, ge=1, le=5)):
    """Only successful Maps captures; regional identity follows the encounter.

    This read-only endpoint never changes stored captures and intentionally
    keeps the source's existing global feed semantics and response structure.
    """
    conn = get_connection()
    cur = None
    try:
        cur = get_cursor(conn)
        cur.execute("""
            SELECT l.id AS registro_id,
                   e.pokemon_id, e.forma_id, p.nombre AS pokemon_nombre,
                   p.tipo, e.es_shiny,
                   COALESCE(NULLIF(TRIM(u.nombre), ''), 'Entrenador') AS entrenador_nombre
            FROM public.maps_request_log AS l
            JOIN public.mapa_encuentros AS e
              ON e.id = l.encuentro_id AND e.usuario_id = l.usuario_id
            JOIN public.pokemon AS p ON p.id = e.pokemon_id
            LEFT JOIN public.usuarios AS u ON u.id = l.usuario_id
            WHERE l.endpoint = 'intentar-captura'
              AND l.motivo = 'capturado'
              AND l.status_code = 200
              AND e.consumido_en IS NOT NULL
            ORDER BY l.id DESC
            LIMIT %s
        """, (limit,))
        captures = []
        for row in cur.fetchall() or []:
            species_id = int(row["pokemon_id"])
            form_id = int(row["forma_id"]) if row.get("forma_id") is not None else None
            regional = regional_identity(species_id, form_id)
            captures.append({
                "pokemon_id": species_id,
                "forma_id": form_id,
                "region": regional.region if regional else None,
                "variant_suffix": regional.sprite_suffix if regional else "",
                "pokemon_nombre": regional.name if regional else str(row["pokemon_nombre"]),
                "tipo": regional.type_label if regional else str(row.get("tipo") or ""),
                "es_shiny": bool(row.get("es_shiny")),
                "entrenador_nombre": str(row.get("entrenador_nombre") or "Entrenador")[:60],
            })
        return {"ok": True, "capturas": captures,
                "total_devuelto": len(captures), "criterio": "maps_global_exitosas"}
    except Exception:
        log.exception("Fallo al consultar las capturas globales")
        raise
    finally:
        if cur is not None:
            cur.close()
        release_connection(conn)
