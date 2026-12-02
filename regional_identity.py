"""MastersMon Alola V4.1 - strict pilot regional identity.

The canonical P6/P8 catalog remains the authoritative source for detailed
form metadata. This allowlist handles display identity for existing captures
without treating arbitrary non-NULL forma_id values as Alola.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class RegionalIdentity:
    pokemon_id: int
    forma_id: int
    name: str
    type_label: str
    region: str = "alola"
    sprite_suffix: str = "a"


PILOT_FORMS = {37: 10205, 38: 10206}
_IDENTITIES = {
    (37, 10205): RegionalIdentity(37, 10205, "Vulpix (Alola)", "Ice"),
    (38, 10206): RegionalIdentity(38, 10206, "Ninetales (Alola)", "Ice/Fairy"),
}


def regional_identity(pokemon_id, forma_id):
    """Return only explicitly supported regional identities, otherwise None."""
    if pokemon_id is None or forma_id is None:
        return None
    try:
        key = (int(pokemon_id), int(forma_id))
    except (TypeError, ValueError):
        return None
    return _IDENTITIES.get(key)


def collection_identity(row):
    """Return a new collection entry with the validated pilot form's visuals.

    Keep all original stats, ownership, variant and experience fields as-is.
    Image paths match existing MastersMon local asset naming conventions.
    """
    out = dict(row)
    identity = regional_identity(out.get("pokemon_id"), out.get("forma_id"))
    if identity is None:
        return out
    out.update({
        "nombre": identity.name,
        "tipo": identity.type_label,
        "region": identity.region,
        "imagen": "img/pokemon-png/sprites_{}/{}_a{}.png".format(
            "shiny" if out.get("es_shiny") else "normal",
            str(identity.pokemon_id).zfill(4),
            "_s" if out.get("es_shiny") else ""
        ),
    })
    return out
