"""Employee-only reference photos. A changed plan invalidates the location overlay."""
import base64
import hashlib
import io
import json

from PIL import Image

from domain.layout import normalize_layout_config
from domain.section_setup import MAX_SECTION_SPAN


def validate_markers(value):
    # Per-mille heights of the front edges, from top to bottom.
    if (not isinstance(value, list) or not 2 <= len(value) <= MAX_SECTION_SPAN
            or any(type(y) is not int or not 10 <= y <= 1000 for y in value)
            or any(b-a < 10 for a, b in zip(value, value[1:]))):
        raise ValueError("Vérifiez les repères des tablettes sur la photo.")
    return value


def clean_photo(value):
    prefix = "data:image/jpeg;base64,"
    if not isinstance(value, str) or len(value) > 1_200_000 or not value.startswith(prefix):
        raise ValueError("Photo absente ou trop volumineuse.")
    try:
        raw = base64.b64decode(value[len(prefix):], validate=True)
        with Image.open(io.BytesIO(raw), formats=["JPEG"]) as image:
            if max(image.size) > 1280 or min(image.size) < 100:
                raise ValueError
            # Do not retain original bytes, GPS or other camera metadata.
            output = io.BytesIO()
            image.convert("RGB").save(output, format="JPEG", quality=82)
            return output.getvalue()
    except (ValueError, OSError, Image.DecompressionBombError) as exc:
        raise ValueError("Photo illisible. Choisissez une autre photo.") from exc


def snapshot(db, row, location):
    aisle, side, number = location
    config = normalize_layout_config(row["config_json"], row["max_section"],
                                     row["max_shelf"], row["max_position"])
    sections = config["sides"][side]["sections"]
    if number > len(sections):
        raise ValueError("Section introuvable.")
    sizes = sections[number-1]["shelves"]
    products = db.execute("""SELECT id,barcode,shelf,position FROM products
        WHERE aisle=? AND side=? AND section=? ORDER BY id""", (aisle,side,str(number)))
    placements = [[p["id"],p["barcode"],p["shelf"],p["position"]] for p in products]
    key = hashlib.sha256(json.dumps([sizes, placements]).encode()).hexdigest()
    return sizes, key, placements


def save(db, location, layout_key, jpeg, markers, now):
    aisle, side, number = location
    db.execute("""INSERT INTO section_photos (aisle,side,section,jpeg,markers,layout_key,updated)
        VALUES (?,?,?,?,?,?,?) ON CONFLICT(aisle,side,section) DO UPDATE SET
        jpeg=excluded.jpeg,markers=excluded.markers,layout_key=excluded.layout_key,updated=excluded.updated""",
        (aisle, side, str(number), jpeg, json.dumps(markers), layout_key, now))


def data_url(jpeg):
    return "data:image/jpeg;base64," + base64.b64encode(jpeg).decode("ascii")
