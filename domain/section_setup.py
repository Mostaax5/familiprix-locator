"""Store PDF rows independently of the physical plan. Match exact package anchors."""
from bisect import bisect_left, bisect_right
from collections import defaultdict
import hashlib
import json
import re

from domain.layout import MAX_LAYOUT_POSITIONS
from product_data import canonical_gtin

# Physical limit for one guided section, not the size of a PDF or manual plan.
MAX_SECTION_SPAN = 20


def ensure_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS planogram_library (
        digest TEXT PRIMARY KEY, metadata TEXT NOT NULL, products TEXT NOT NULL,
        product_count INTEGER NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS planogram_anchors (
        gtin TEXT NOT NULL, digest TEXT NOT NULL REFERENCES planogram_library(digest),
        shelf INTEGER NOT NULL, PRIMARY KEY(gtin,digest,shelf))""")
    db.execute("""CREATE TABLE IF NOT EXISTS section_photos (
        aisle TEXT NOT NULL REFERENCES aisle_layouts(aisle) ON DELETE CASCADE ON UPDATE CASCADE,
        side TEXT NOT NULL, section TEXT NOT NULL, jpeg BYTEA NOT NULL, markers TEXT NOT NULL,
        layout_key TEXT NOT NULL, updated TEXT NOT NULL, PRIMARY KEY(aisle,side,section))""")


def package(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{8}|[0-9]{12,14}", value):
        return ""
    return canonical_gtin(value) if value.strip("0") else ""


def placement_identity(row):
    raw = row["barcode"] or ""
    gtin = package(raw)
    if gtin:
        return gtin
    retailer = row.get("code_familiprix") or row.get("product_code") or ""
    if re.fullmatch(r"[0-9]{11}", raw) and raw.strip("0") and re.fullmatch(r"[0-9]{3,12}", retailer):
        return "store:" + raw + ":" + retailer
    return ""


def index_planogram(db, products, metadata):
    rows = sorted(products, key=lambda p: (p["tablette"], p["position"]))
    anchors = {(package(p["barcode"]), p["tablette"]) for p in rows}
    # Paired store codes support existing-layout updates, never GTIN scan anchors.
    if not any(code for code, _ in anchors) and len({placement_identity(p) for p in rows} - {""}) < 2:
        return {"success": False, "error": "Aucun code-barres valide dans ce PDF."}
    # File names, upload order and PDF rendering do not define a planogram.
    payload = json.dumps(rows, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode()).hexdigest()
    added = db.execute("""INSERT INTO planogram_library
        (digest, metadata, products, product_count) VALUES (?,?,?,?)
        ON CONFLICT(digest) DO NOTHING""",
        (digest, json.dumps(metadata), payload, len(rows))).rowcount
    if added and any(code for code, _ in anchors):
        db.executemany("INSERT INTO planogram_anchors(gtin,digest,shelf) VALUES(?,?,?)",
                       [(code, digest, shelf) for code, shelf in sorted(anchors) if code])
    return {"success": True, "duplicate": not added, "count": len(rows),
            "digest": digest, "plano": metadata}


def find_section(db, scans, shelf_count=None, *, zones=False):
    if not isinstance(scans, list) or not 2 <= len(scans) <= 10:
        raise ValueError("Scannez un produit en haut et un en bas de la section.")
    codes = [package(value) for value in scans]
    if not all(codes) or len(set(codes)) != len(codes):
        raise ValueError("Choisissez des codes-barres valides et différents.")
    marks = ",".join("?" for _ in codes)
    hits = defaultdict(lambda: defaultdict(set))
    for row in db.execute(f"""SELECT digest,gtin,shelf FROM planogram_anchors
                              WHERE gtin IN ({marks})""", codes):
        hits[row["digest"]][row["gtin"]].add(row["shelf"])

    # Never choose the first PDF, the newest version, or a shortest span on a tie.
    # A repeated anchor can make even one PDF ambiguous.
    match = None
    too_tall = False
    spans = set()
    for digest, shelves in hits.items():
        if len(shelves) != len(codes):
            continue
        bottoms = sorted(shelves[codes[1]])
        additional = [sorted(shelves[c]) for c in codes[2:]]
        for top in shelves[codes[0]]:
            # A product repeated on many shelves need not generate all pairs.
            earliest = top if zones and shelf_count == 1 else top + 1
            for values in additional:
                index = bisect_left(values, top)
                if index == len(values):
                    earliest = bottoms[-1] + 1
                    break
                earliest = max(earliest, values[index])
            start = bisect_left(bottoms, earliest)
            # Explicit zone maps can describe multiple trays side by side.
            span_limit = max(MAX_SECTION_SPAN, shelf_count) if zones else MAX_SECTION_SPAN
            end = bisect_right(bottoms, top + span_limit - 1)
            too_tall |= start < len(bottoms) and start >= end
            for bottom in bottoms[start:end]:
                span = bottom-top+1
                spans.add(span)
                if shelf_count is not None and span != shelf_count:
                    continue
                if match:
                    return {"state": "ambiguous", "message":
                            "Plusieurs correspondances. Scannez un autre produit de cette section ou changez un des deux repères."}
                match = digest, top, bottom
    if not match and spans:
        options = " ou ".join(str(n) for n in sorted(spans))
        if zones:
            return {"state": "mismatch", "message":
                    f"Photo : {shelf_count} zones. PDF : {options} niveaux. Vérifiez les zones et les codes."}
        return {"state": "mismatch", "message":
                f"Photo : {shelf_count} tablettes. PDF : {options}. Vérifiez les lignes et les produits du haut et du bas."}
    if not match and too_tall:
        raise ValueError("Plus de 20 tablettes entre ces repères. Vérifiez qu’ils sont dans la même section.")
    if not match:
        return {"state": "none", "message":
                "Aucune section commune. Vérifiez les repères du haut et du bas et les PDF chargés."}

    digest, top, bottom = match
    source = db.execute("SELECT metadata,products FROM planogram_library WHERE digest=?",
                        (digest,)).fetchone()
    rows = [p for p in json.loads(source["products"]) if top <= p["tablette"] <= bottom]
    positions = [0] * (bottom - top + 1)
    for p in rows:
        i = p["tablette"] - top
        positions[i] = max(positions[i], p["position"])
    if not all(0 < n <= MAX_LAYOUT_POSITIONS for n in positions) or len(rows) > 5000:
        raise ValueError("Tablette absente ou hors limites dans le PDF. Vérifiez le planogramme manuellement.")
    return {"state": "matched", "source": digest, "plano": json.loads(source["metadata"]),
            "first": top, "last": bottom, "positions": positions, "products": rows}
