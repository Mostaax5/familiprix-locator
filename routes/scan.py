"""Bounded exact-package lookup. A supplier result never creates store stock."""
import base64
import io
import re
import threading
import time
from collections import OrderedDict
from concurrent.futures import as_completed, TimeoutError
from urllib.parse import urlsplit

from flask import Blueprint, Response, jsonify, request
from PIL import Image

from auth import utc_now_iso
from catalogue.model import safe_url
from database import get_db
from product_data import (canonical_gtin, description_quality_issue, exact_gtin_variants,
                          upsert_reference_candidate)
from routes import ai


scan_bp = Blueprint("scan", __name__)
_cache = OrderedDict()
_lock = threading.Lock()
_slots = threading.BoundedSemaphore(2)


def _package_photo(value):
    # Keep only small re-encoded pixels, not EXIF, original bytes or a data URI
    # in the in-memory catalogue.
    if not isinstance(value, str) or not value.startswith("data:image/jpeg;base64,"):
        raise ValueError
    data = base64.b64decode(value.split(",", 1)[1], validate=True)
    with Image.open(io.BytesIO(data), formats=["JPEG"]) as image:
        if max(image.size) > 960 or min(image.size) < 1:
            raise ValueError
        image.thumbnail((720, 720))
        output = io.BytesIO()
        image.convert("RGB").save(output, "JPEG", quality=80)
        return output.getvalue()


@scan_bp.get("/api/scan/photos/<code>.jpg")
def photo(code):
    if not valid_code(code) or len(code) != 14:
        return "", 404
    db = get_db()
    row = db.execute("SELECT jpeg FROM scan_package_photos WHERE gtin=?", (code,)).fetchone()
    if not row:
        return "", 404
    return Response(bytes(row["jpeg"]), mimetype="image/jpeg",
                    headers={"Cache-Control": "public, max-age=3600"})


def valid_code(code):
    return (isinstance(code, str) and re.fullmatch(r"[0-9]{8}|[0-9]{12,14}", code)
            and code.strip("0") and canonical_gtin(code))


def _source_match(code, product, sku):
    if not isinstance(product, dict) or not valid_code(product.get("barcode")):
        return None
    if canonical_gtin(product["barcode"]) != canonical_gtin(code):
        return None
    name = str(product.get("name") or "").strip()
    if len(name) < 2:
        return None
    source = product.get("source", "")
    external_code = str(product.get("product_code") or "").strip()
    if sku and (not external_code or external_code.lstrip("0") != sku.lstrip("0")):
        return None
    description = str(product.get("description") or "").strip()
    url = safe_url(product.get("source_url"))
    official = (source == "Familiprix" and urlsplit(url).hostname == "magasiner.familiprix.com")
    if sku and not official:
        return None
    image = safe_url(product.get("image_url"))
    if official and image:
        path = urlsplit(image)
        encoded_code = re.search(r"/medias/(\d{18})-", path.path)
        if path.hostname != "magasiner.familiprix.com" or (
            encoded_code and external_code and encoded_code[1].lstrip("0") != external_code.lstrip("0")
        ):
            image = ""
    return dict(barcode=code, name=name[:250], brand=str(product.get("brand") or "")[:120],
                description="" if description_quality_issue(description) else description[:3000],
                image_url=image, source=source, source_url=url, official=official,
                product_code=external_code if official else "")


def _fetch(code, sku):
    # Use the shared, capped executor. No AI, unrestricted URLs or nested scrapes.
    jobs = [
        lambda: ai.lookup_familiprix_product(code, exact_gtin_variants(code),
                                             product_code=sku, direct_only=bool(sku)),
    ]
    if not sku:
        jobs.append(lambda: ai.lookup_upcitemdb(code))
        jobs.extend(lambda n=n, url=url: ai.lookup_open_facts_product(n, url, code)
                    for n, url in reversed(ai.PRODUCT_LOOKUP_SOURCES))
    futures = [ai._LOOKUP_SOURCE_EXECUTOR.submit(job) for job in jobs]
    matches = []
    try:
        for future in as_completed(futures, timeout=5):
            if future.exception():
                continue
            match = _source_match(code, future.result(), sku)
            if match:
                if match["official"]:
                    return [match]
                matches.append(match)
    except TimeoutError:
        pass
    finally:
        for future in futures:
            future.cancel()
    # Never combine a photo from one record with another record's description.
    return sorted(matches, key=lambda p: (-bool(p["image_url"]), -bool(p["description"]), p["source"]))


@scan_bp.get("/api/scan/sources")
def sources():
    code = request.args.get("barcode", "")
    sku = request.args.get("sku", "")
    if not valid_code(code) or not re.fullmatch(r"[0-9]{0,18}", sku):
        return jsonify(error="Code invalide."), 400
    key = (code, sku)
    with _lock:
        previous = _cache.get(key)
        if previous and previous[0] > time.monotonic():
            return jsonify(matches=previous[1])
    if not _slots.acquire(blocking=False):
        return jsonify(error="Recherche en cours. Réessayez."), 429
    try:
        matches = _fetch(code, sku)
        with _lock:
            _cache[key] = (time.monotonic() + (900 if matches else 15), matches)
            if len(_cache) > 128:
                _cache.popitem(last=False)
        return jsonify(matches=matches)
    finally:
        _slots.release()


@scan_bp.post("/api/scan/add")
def add():
    # The normal session, role, same-origin and CSRF checks apply to shared writes.
    if not request.is_json or not 0 < (request.content_length or 0) <= 1500000:
        return jsonify(error="Fiche invalide."), 400
    body = request.get_json(silent=True)
    if not isinstance(body, dict) or body.get("confirmed") is not True:
        return jsonify(error="Confirmez l’emballage."), 400
    code = body.get("barcode")
    if not valid_code(code):
        return jsonify(error="Code invalide."), 400
    fields = {"name": 250, "brand": 120, "description": 3000, "image_url": 2048, "product_code": 18}
    if any(not isinstance(body.get(k, ""), str) or len(body.get(k, "")) > n for k, n in fields.items()):
        return jsonify(error="Champs invalides."), 400
    item = {k: body.get(k, "").strip() for k in fields}
    if (len(item["name"]) < 2 or not re.fullmatch(r"[0-9]{0,18}", item["product_code"])
            or description_quality_issue(item["description"])):
        return jsonify(error="Vérifiez le nom, le code et la description."), 400
    photo_bytes = None
    if "photo" in body:
        if item["image_url"]:
            return jsonify(error="Choisissez une seule photo."), 400
        try:
            photo_bytes = _package_photo(body["photo"])
        except (ValueError, OSError, Image.DecompressionBombError):
            return jsonify(error="Photo invalide."), 400
        item["image_url"] = f"/api/scan/photos/{canonical_gtin(code)}.jpg"
    elif item["image_url"]:
        # Only a photo observed by the server on a record for this exact code.
        with _lock:
            observed = [p for (bc, _), (until, items) in _cache.items()
                        if bc == code and until > time.monotonic() for p in items]
        if not any(p["image_url"] == item["image_url"] and p["name"] == item["name"]
                   and p["brand"] == item["brand"] and p["product_code"] == item["product_code"]
                   for p in observed):
            return jsonify(error="Photo non confirmée. Recherchez la fiche de nouveau."), 409
    db = get_db()
    if db.backend == "postgres":
        db.execute("SELECT pg_advisory_xact_lock(?)", (int(canonical_gtin(code)),))
        if item["product_code"]:
            db.execute("SELECT pg_advisory_xact_lock(?)", (-1 - int(item["product_code"]),))
    else:
        db.execute("UPDATE product_reference SET barcode=barcode WHERE 0=1")
    variants = exact_gtin_variants(code)
    placeholders = ",".join("?" for _ in variants)
    for table in ("products", "product_reference"):
        if db.execute(f"SELECT 1 FROM {table} WHERE barcode IN ({placeholders}) LIMIT 1", variants).fetchone():
            return jsonify(error="Ce produit existe déjà. Scannez-le de nouveau."), 409
        if item["product_code"] and db.execute(
            f"SELECT 1 FROM {table} WHERE ltrim(product_code,'0')=ltrim(?,'0') LIMIT 1",
            (item["product_code"],)
        ).fetchone():
            return jsonify(error="Ce code Familiprix correspond déjà à un autre emballage."), 409
    item.update(barcode=code, source="Manuel", store_presence_status="scanned")
    result = upsert_reference_candidate(db, item, imported_at=utc_now_iso())
    if not result.get("stored") or result["verification_status"] != "verified":
        db.rollback()
        return jsonify(error="Vérifiez la fiche avant de l’ajouter."), 409
    if photo_bytes:
        db.execute("INSERT INTO scan_package_photos (gtin, jpeg) VALUES (?, ?)",
                   (canonical_gtin(code), photo_bytes))
    db.commit()
    return jsonify(success=True, barcode=code), 201
