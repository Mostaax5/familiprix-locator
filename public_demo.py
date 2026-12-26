"""Disposable deployment for public testing, never an unlock switch on a store DB."""
import os
from pathlib import Path
import secrets
import tempfile


def requested(env):
    # Only the existing demonstration service defaults to this profile. Never
    # decide from Host, a query parameter, a failed login or database availability.
    mode = env.get("APP_ACCESS_MODE")
    if mode is not None:
        return mode == "public-demo"
    return env.get("RENDER_EXTERNAL_URL", "").rstrip("/") == "https://familiprix-locator.onrender.com"


def configure():
    if not requested(os.environ):
        return None
    # A worker recycle keeps the master's temporary directory. A different
    # instance starts a fresh demo, even if Render has production credentials.
    directory = os.environ.get("_LOCATOR_SANDBOX_DIR") or tempfile.mkdtemp(prefix="locator-demo-")
    path = Path(directory).resolve() / "demo.sqlite"
    for key in (
        "DATABASE_URL", "APP_PASSWORD_HASH", "GITHUB_TOKEN", "GITHUB_GIST_ID",
        "CLOUDFLARE_AI_TOKEN", "CATALOGUE_OLLAMA_URL", "GEMINI_API_KEY", "OPENAI_API_KEY",
        "KIMI_API_KEY", "MOONSHOT_API_KEY", "DEEPSEEK_API_KEY", "SEMANTIC_EMBEDDING_API_KEY",
    ):
        os.environ.pop(key, None)
    os.environ.update(
        DB_PATH=str(path), STORE_ID="public-demo", STORE_NAME="Démo publique · Temporaire",
        STORE_ADDRESS="", AI_ALLOW_PAID="0", AI_LOGGING_ENABLED="0",
        SEMANTIC_SEARCH_ENABLED="0", LEGACY_CATALOGUE_MAINTENANCE="0",
    )
    return str(path)


def prepare(path):
    import database
    import employee_accounts
    from domain.section_setup import index_planogram
    from product_data import gtin_identity_key

    if database.DB_BACKEND != "sqlite" or database.DB_PATH != path or database.DATABASE_URL:
        raise RuntimeError("Public testing requires an isolated demo database")
    database.init_db()
    db = database.connect_db()
    try:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM employee_accounts WHERE login='demo'").fetchone():
            return
        employee_accounts.save_account(db, {
            "login": "demo", "display_name": "Démo", "role": "owner",
            "password": secrets.token_urlsafe(32),
        }, bootstrap=True)
        # Example packages from the reported cases, not recovered placements,
        # employee data, photo files or records from a store backup.
        examples = [
            ("070942002011", "GUM", "GUM Brosse pour dentier 201R", "385773"),
            ("010119034414", "Bausch + Lomb", "Bausch + Lomb Yeux sensibles 355 mL", "790030"),
            ("063848907665", "Biomedic", "Biomedic Gel glacé 255 g", ""),
            ("062600142320", "Tylenol", "Tylenol 500 mg 100 comprimés", "664375"),
        ]
        db.execute("""INSERT INTO aisle_layouts (aisle,sort_order,max_section,max_shelf,max_position)
                      VALUES ('Exemple',1,'1','2','2')""")
        rows = []
        for i, (barcode, brand, name, code) in enumerate(examples):
            shelf, position = i // 2 + 1, i % 2 + 1
            db.execute("""INSERT INTO products
                (name,brand,barcode,gtin_key,product_code,aisle,side,section,shelf,position,is_plano,in_stock)
                VALUES (?,?,?,?,?,'Exemple','Gauche','1',?,?,1,1)""",
                (name, brand, barcode, gtin_identity_key(barcode), code, str(shelf), str(position)))
            rows.append(dict(tablette=shelf, position=position, barcode=barcode,
                             code_familiprix=code, name=name, en_stock=True))
        index_planogram(db, rows, {"name": "Exemple · 2 tablettes"})
        db.commit()
    finally:
        db.close()


def keep_demo_open(path):
    """Keep SQLite's WAL sidecars alive across short-lived HTTP and job connections."""
    import sqlite3
    import database
    if database.DB_BACKEND != "sqlite" or database.DB_PATH != path or database.DATABASE_URL:
        raise RuntimeError("Expected isolated demo database")
    connection = sqlite3.connect(Path(path).as_uri() + "?mode=rw", uri=True)
    connection.execute("PRAGMA query_only=ON")
    connection.execute("SELECT 1 FROM products LIMIT 1").fetchall()
    return connection
