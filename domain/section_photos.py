"""Employee-only reference photos. A changed plan invalidates the location overlay."""
import base64
import hashlib
import io
import json

from PIL import Image

from domain.layout import normalize_layout_config, MAX_LAYOUT_POSITIONS
from domain.section_setup import MAX_SECTION_SPAN


ZONE_NAMES = {"shelf": "Tablette", "hooks": "Accroches", "tray": "Plateau"}
MAX_ZONES = 60


def validate_zones(body):
    """Zones are ordered plan rows, not detections. Coordinates are per mille."""
    zones = body.get("zones")
    if (not isinstance(zones, list) or not 1 <= len(zones) <= MAX_ZONES
            or "markers" in body or "slopes" in body or body.get("reference")):
        raise ValueError("Vérifiez les zones de la section.")
    clean = []
    points = set()
    for index, zone in enumerate(zones, 1):
        error = ValueError(f"Zone {index} : vérifiez le type, les repères et les positions.")
        if not isinstance(zone, dict):
            raise error
        kind, name = zone.get("kind"), zone.get("name", "")
        if (not isinstance(kind, str) or kind not in ZONE_NAMES or not isinstance(name, str)
                or len(name) > 48 or not name.isprintable()):
            raise error
        result = {"kind": kind, "name": name.strip()}
        if kind == "hooks":
            pins = zone.get("points")
            if not isinstance(pins, list) or not 1 <= len(pins) <= MAX_LAYOUT_POSITIONS:
                raise error
            for point in pins:
                if (not isinstance(point, list) or len(point) != 2
                        or any(type(v) is not int or not 0 <= v <= 1000 for v in point)
                        or tuple(point) in points):
                    raise error
                points.add(tuple(point))
            result.update(points=pins, positions=len(pins))
        else:
            box, count = zone.get("box"), zone.get("positions")
            if (not isinstance(box, list) or len(box) != 4
                    or any(type(v) is not int or not 0 <= v <= 1000 for v in box)
                    or box[2]-box[0] < 15 or box[3]-box[1] < 15
                    or type(count) is not int or not 0 <= count <= MAX_LAYOUT_POSITIONS):
                raise error
            result.update(box=box, positions=count)
            if "slope" in zone:
                slope = zone["slope"]
                if kind != "shelf" or type(slope) not in (int, float) or not -0.21 <= slope <= 0.21:
                    raise error
                result["slope"] = slope
        clean.append(result)
    return clean


def zone_label(zone):
    name = zone["name"]
    return ZONE_NAMES[zone["kind"]] + (" · " + name if name else "")


def fit_zones(zones, sizes):
    if len(zones) != len(sizes):
        raise ValueError(f"{len(zones)} zones sur la photo, {len(sizes)} niveaux dans le plan.")
    for i, (zone, size) in enumerate(zip(zones, sizes), 1):
        # Only an unnumbered rectangle may inherit a capacity from a PDF/plan.
        if not size:
            raise ValueError(f"Zone {i} : indiquez le nombre de positions.")
        if zone["positions"] and zone["positions"] != size:
            raise ValueError(f"Zone {i} : {zone['positions']} positions sur la photo, {size} attendues.")
        zone["positions"] = size


def validate_markers(value):
    # Per-mille heights of the front edges, from top to bottom.
    if (not isinstance(value, list) or not 2 <= len(value) <= MAX_SECTION_SPAN
            or any(type(y) is not int or not 10 <= y <= 1000 for y in value)
            or any(b-a < 10 for a, b in zip(value, value[1:]))):
        raise ValueError("Vérifiez les repères des tablettes sur la photo.")
    return value


def geometry(body):
    # An empty list is reserved for an explicit reference-only photo. It
    # never participates in PDF matching or produces a position overlay.
    if body.get("reference") is True:
        if "markers" in body or "slopes" in body:
            raise ValueError("Une photo repère ne doit pas contenir de lignes.")
        return [], []
    rows = validate_markers(body.get("markers"))
    slopes = body.get("slopes", [0] * len(rows))
    if (not isinstance(slopes, list) or len(slopes) != len(rows)
            or any(type(v) not in (int, float) or not -0.21 <= v <= 0.21 for v in slopes)):
        raise ValueError("Inclinaison des tablettes invalide.")
    return rows, slopes


def saved_geometry(record):
    if not record:
        return [], [], []
    value = json.loads(record["markers"])
    if isinstance(value, list):  # Original horizontal markers.
        return value, [0] * len(value), []
    return value.get("rows", []), value.get("slopes", []), value.get("zones", [])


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
    section = sections[number-1]
    sizes = section["shelves"]
    products = db.execute("""SELECT id,barcode,shelf,position FROM products
        WHERE aisle=? AND side=? AND section=? ORDER BY id""", (aisle,side,str(number)))
    placements = [[p["id"],p["barcode"],p["shelf"],p["position"]] for p in products]
    key = hashlib.sha256(json.dumps([sizes, placements]).encode()).hexdigest()
    # A zone map describes the fixture. Filling an empty hook must not
    # invalidate it; changing the fixture must. Verify the product separately.
    fixture_key = hashlib.sha256(json.dumps(section, sort_keys=True).encode()).hexdigest()
    return sizes, key, placements, fixture_key


def save(db, location, layout_key, jpeg, markers, slopes, zones, now):
    aisle, side, number = location
    if zones:
        values = {"zones": zones}
    else:
        values = {"rows": markers, "slopes": slopes} if any(slopes) else markers
    db.execute("""INSERT INTO section_photos (aisle,side,section,jpeg,markers,layout_key,updated)
        VALUES (?,?,?,?,?,?,?) ON CONFLICT(aisle,side,section) DO UPDATE SET
        jpeg=excluded.jpeg,markers=excluded.markers,layout_key=excluded.layout_key,updated=excluded.updated""",
        (aisle, side, str(number), jpeg, json.dumps(values), layout_key, now))


def data_url(jpeg):
    return "data:image/jpeg;base64," + base64.b64encode(jpeg).decode("ascii")
