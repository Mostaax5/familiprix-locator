import io
import json

from flask import Flask
import pytest

import database
import jobs
from domain.section_setup import index_planogram
from routes import products
from routes.import_export import import_export_bp
from security import install_security


TOP, MID, LOWER, OTHER = '063848907665', '4006381333931', '062107004053', '062600142320'
URL = '/api/planograms/section'
REQUEST = dict(scans=['0' + TOP, LOWER], aisle='3', side='Gauche', section=2)


def rows(middle=MID):
    return [dict(tablette=n, position=pos, name='Produit ' + code, barcode=code,
                 code_familiprix='', facings=2, en_stock=True)
            for n, pos, code in [(6, 1, OTHER), (7, 2, TOP), (8, 5, middle), (9, 3, LOWER), (10, 1, OTHER)]]


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(database, 'DATABASE_URL', '')
    monkeypatch.setattr(database, 'DB_PATH', str(tmp_path / 'test.db'))
    database.init_db()
    app = Flask(__name__)
    app.config.update(TESTING=True, AUTH_TEST_BYPASS=True)
    install_security(app)
    app.register_blueprint(products.products_bp)
    app.register_blueprint(import_export_bp)
    app.teardown_appcontext(database.close_db)
    monkeypatch.setattr(products, 'schedule_planogram_post_import', lambda *a: False)
    monkeypatch.setattr(products, 'schedule_image_fill', lambda *a, **kw: None)
    monkeypatch.setattr('routes.gist._schedule_gist_backup', lambda *a: None)
    return app.test_client()


def seed(*plans):
    db = database.connect_db()
    try:
        for plan in plans:
            index_planogram(db, plan, {'name': 'X'})
        db.commit()
    finally:
        db.close()


def test_library_job_duplicates_and_access(client, monkeypatch):
    url = '/api/import/planogram-parse'
    monkeypatch.setattr('routes.import_export._parse_planogram_file',
                        lambda path: (rows(), {'name':'X'}, 'fixture'))
    for name, duplicate in [('unsorted.pdf', False), ('copy.pdf', True)]:
        upload = '/api/import/planogram-library'
        result = client.post(upload, data={'file': (io.BytesIO(b'%PDF-1.6'), name)})
        assert result.status_code == 200, result.json
        assert client.post(upload, data={'file': (io.BytesIO(b'%PDF-1.6'), name)}).status_code == 409
        assert jobs.run_once()
        doc = client.get(url + '/status/' + result.json['job']).json
        assert doc['duplicate'] is duplicate and 'products' not in doc
    assert client.get('/api/planograms/library').json == {'total': 1}
    client.application.config['AUTH_TEST_BYPASS'] = False
    assert client.post(URL, json=REQUEST).status_code == 401
    assert client.get('/api/planograms/library').status_code == 401


def test_blank_store_confirm_and_no_replacement(client):
    seed(rows())
    preview = client.post(URL, json=REQUEST).json
    assert preview['positions'] == [2, 5, 3]
    assert preview['first'] == 7 and preview['last'] == 9
    db = database.connect_db()
    assert not db.execute('SELECT * FROM aisle_layouts').fetchall()
    assert not db.execute('SELECT * FROM products').fetchall()
    db.close()
    commit = dict(REQUEST, preview=preview['preview'], confirm=True, products=[])
    assert client.post(URL, json=dict(commit, side='Droite')).status_code == 409
    result = client.post(URL, json=commit)
    assert result.status_code == 200, result.json
    assert result.json['imported'] == 3
    assert client.post(URL, json=commit).status_code == 409
    assert client.post(URL, json=REQUEST).status_code == 409
    db = database.connect_db()
    config = json.loads(db.execute('SELECT config_json FROM aisle_layouts').fetchone()['config_json'])
    assert config['sides']['Gauche']['sections'][1]['shelves'] == [2,5,3]
    assert config['sides']['Droite']['sections'] == []
    actual = db.execute('SELECT barcode, section, shelf, position FROM products ORDER BY shelf').fetchall()
    assert [tuple(r) for r in actual] == [(TOP,'2','1','2'),(MID,'2','2','5'),(LOWER,'2','3','3')]
    assert len(db.execute('SELECT * FROM planogram_imports').fetchall()) == 1
    db.close()


def test_ambiguous_mismatch_duplicate_and_extra_scan(client):
    seed(rows(),rows(OTHER))
    def match(*codes):
        return client.post(URL, json=dict(REQUEST, scans=list(codes)))
    assert match(TOP,LOWER).json['state'] == 'ambiguous'
    assert match(TOP,LOWER,MID).json['state'] == 'matched'
    assert match(LOWER,TOP).json['state'] == 'none'
    for bad in ['0'+TOP, '076665', '063848907666', 123, '00-063848907665']:
        assert match(TOP,bad).status_code == 400


def test_missing_shelf_cannot_shift_placements(client):
    seed([p for p in rows() if p['tablette'] != 8])
    assert client.post(URL, json=REQUEST).status_code == 400


def test_long_pdf_only_allows_one_physical_section(client):
    plan = [dict(rows()[2], tablette=n, barcode=OTHER) for n in range(1, 42)]
    plan[0]['barcode'] = plan[30]['barcode'] = TOP
    plan[25]['barcode'] = plan[33]['barcode'] = LOWER
    seed(plan)
    preview = client.post(URL, json=REQUEST).json
    assert (preview['first'], preview['last']) == (31, 34)
    assert len(preview['positions']) == 4


def test_multiple_possible_ranges_in_one_pdf_require_another_scan(client):
    plan = rows()
    plan[0]['barcode'] = TOP
    seed(plan)
    assert client.post(URL, json=REQUEST).json['state'] == 'ambiguous'


def test_existing_empty_section_and_stale_layout(client):
    seed(rows())
    preview = client.post(URL, json=REQUEST).json
    assert client.post(URL, json=dict(REQUEST, confirm=True, preview=preview['preview'])).status_code == 200
    other = dict(REQUEST, section=1)
    preview = client.post(URL, json=other).json
    db = database.connect_db()
    db.execute("UPDATE aisle_layouts SET modified_at='changed'")
    db.commit()
    db.close()
    assert client.post(URL, json=dict(other, confirm=True, preview=preview['preview'])).status_code == 409
    fresh = client.post(URL, json=other).json
    saved = client.post(URL, json=dict(other, confirm=True, preview=fresh['preview']))
    assert saved.status_code == 200 and len(saved.json['products']) == 6


def test_new_pdf_between_preview_and_confirm(client):
    seed(rows())
    preview = client.post(URL, json=REQUEST).json
    seed(rows(OTHER))
    assert client.post(URL, json=dict(REQUEST, preview=preview['preview'], confirm=True)).status_code == 409


def test_failure_rolls_back_new_aisle(client):
    seed(rows())
    preview = client.post(URL, json=REQUEST).json
    db = database.connect_db()
    db.execute("CREATE TRIGGER fail_history BEFORE INSERT ON planogram_imports BEGIN SELECT RAISE(ABORT,'fixture'); END")
    db.commit()
    db.close()
    assert client.post(URL, json=dict(REQUEST, preview=preview['preview'], confirm=True)).status_code == 500
    db = database.connect_db()
    assert not db.execute('SELECT * FROM aisle_layouts').fetchall()
    assert not db.execute('SELECT * FROM products').fetchall()
    db.close()
