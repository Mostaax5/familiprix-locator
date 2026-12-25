import base64
import io
import json

from flask import Flask
from PIL import Image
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


PHOTO = '/api/planograms/photo?aisle=3&side=Gauche&section=2'


def photo(colour='teal'):
    raw = io.BytesIO()
    Image.new('RGB', (300,400), colour).save(raw,format='JPEG',exif=b'Exif\0\0private')
    return 'data:image/jpeg;base64,' + base64.b64encode(raw.getvalue()).decode()


def test_photo_resolves_span_not_product_identity(client):
    second = rows()
    second[3]['tablette'] = 10
    second[4]['tablette'] = 9
    seed(rows(),second)
    assert client.post(URL,json=REQUEST).json['state']=='ambiguous'
    assert client.post(URL,json=dict(REQUEST,markers=[400,900])).json['state']=='mismatch'
    request = dict(REQUEST, markers=[300,600,900])
    preview = client.post(URL,json=request).json
    assert preview['last']==9
    commit = dict(request,confirm=True,preview=preview['preview'],photo=photo())
    assert client.post(URL,json=dict(commit,markers=[300,601,900])).status_code==409
    assert client.post(URL,json=dict(commit,photo='bad')).status_code==400
    assert client.get(PHOTO).status_code==404
    assert client.post(URL,json=commit).status_code==200
    response = client.get(PHOTO)
    assert 'no-store' in response.headers['Cache-Control']
    record = response.json
    assert record['markers']==request['markers'] and not record['stale']
    db = database.connect_db()
    pid = db.execute('SELECT id FROM products WHERE barcode=?', (TOP,)).fetchone()['id']
    db.close()
    target = PHOTO + f'&shelf=1&position=2&product_id={pid}&barcode={TOP}'
    assert client.get(target).json['placement_current']
    assert not client.get(target.replace(TOP, MID)).json['placement_current']
    assert not client.get(target.replace('position=2','position=1')).json['placement_current']
    assert not client.get(target.replace(f'product_id={pid}', 'product_id=old')).json['placement_current']
    decoded = base64.b64decode(record['photo'].split(',')[1])
    assert b'private' not in decoded
    assert Image.open(io.BytesIO(decoded)).size==(300,400)
    assert client.get(PHOTO.replace('Gauche','Droite')).status_code==400
    client.application.config['AUTH_TEST_BYPASS']=False
    assert client.get(PHOTO).status_code==401
    assert client.delete(PHOTO,json=record).status_code==401


def test_photo_does_not_break_ties_or_override_missing_products(client):
    seed(rows(),rows(OTHER))
    query = dict(REQUEST,markers=[100,500,800])
    assert client.post(URL,json=query).json['state']=='ambiguous'
    assert client.post(URL,json=dict(query,scans=[LOWER,TOP])).json['state']=='none'
    for markers in [[],[1],[0,900],[600,590],[10,11],[20,1001],[True,600],['10',600],list(range(10,220,10))]:
        assert client.post(URL,json=dict(REQUEST,markers=markers)).status_code==400


def test_section_photo_replacement_stale_delete(client):
    seed(rows())
    preview = client.post(URL,json=REQUEST).json
    assert client.post(URL,json=dict(REQUEST,preview=preview['preview'],confirm=True)).status_code==200
    record = client.get(PHOTO).json
    assert record['photo']==''
    body = dict(record,markers=[300,600,930],slopes=[-.1,0,.06],photo=photo())
    assert client.post(PHOTO,json=dict(body,slopes=[0,1,0])).status_code==400
    assert client.post(PHOTO,json=dict(body,slopes=[0,0])).status_code==400
    assert client.post(PHOTO,json=dict(body,markers=[300,920],slopes=[0,0])).status_code==409
    assert client.post(PHOTO,json=body).status_code==200
    assert client.post(PHOTO,json=body).status_code==409
    record = client.get(PHOTO).json
    assert record['slopes']==body['slopes'] and not record['reference']
    assert client.post(PHOTO,json=dict(record,photo=photo('red'))).status_code==200
    db = database.connect_db()
    db.execute("UPDATE products SET position='1' WHERE shelf='1'")
    db.commit()
    db.close()
    assert client.delete(PHOTO,json=record).status_code==409
    stale = client.get(PHOTO).json
    assert stale['stale'] and stale['photo'] != record['photo']
    assert client.delete(PHOTO,json=stale).status_code==200
    assert not client.get(PHOTO).json['photo']


def test_reference_photo_does_not_choose_or_override_a_pdf(client):
    other = rows(OTHER)
    other[3]['tablette'] = 10
    other[4]['tablette'] = 9
    seed(rows(), other)
    req = dict(REQUEST, reference=True)
    assert client.post(URL,json=req).json['state']=='ambiguous'
    assert client.post(URL,json=dict(req,markers=[300,600,900])).status_code==400
    req['scans'] = [TOP,LOWER,MID]
    preview = client.post(URL,json=req).json
    assert preview['state']=='matched'
    body = dict(req,confirm=True,preview=preview['preview'],photo=photo())
    assert client.post(URL,json=dict(body,reference=False)).status_code==409
    assert client.post(URL,json=body).status_code==200
    record = client.get(PHOTO).json
    assert record['reference'] and record['markers']==record['slopes']==[]
    assert record['photo'] and len(record['sizes'])==3
    new = dict(key=record['key'],version=record['version'],photo=photo(),markers=[300,600,900])
    assert client.post(PHOTO,json=new).status_code==200
    record = client.get(PHOTO).json
    assert not record['reference'] and record['slopes']==[0,0,0]
    assert client.post(PHOTO,json=dict(key=record['key'],version=record['version'],
                                       photo=photo(),reference=True)).status_code==200
    assert client.get(PHOTO).json['reference']
