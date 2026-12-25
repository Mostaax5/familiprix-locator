import base64
import io
import pytest
from PIL import Image
from flask import Flask
import database
from routes import scan
from routes.catalogue import catalogue_bp
from security import install_security


@pytest.fixture
def app(tmp_path, monkeypatch):
    monkeypatch.setattr(database, 'DATABASE_URL', '')
    monkeypatch.setattr(database, 'DB_PATH', str(tmp_path / 'test.db'))
    database.init_db()
    app = Flask(__name__)
    app.testing = True
    install_security(app)
    app.register_blueprint(scan.scan_bp)
    app.register_blueprint(catalogue_bp)
    app.teardown_appcontext(database.close_db)
    monkeypatch.setattr(scan, '_cache', scan.OrderedDict())
    return app


UPC = '063848907665'
ITEM = {'barcode': UPC, 'product_code': '146962', 'name': 'Biomedic Gel 255 g',
        'description': 'Gel 255 g', 'brand': 'Biomedic', 'confirmed': True}
SOURCE = dict(ITEM, source='Familiprix',
              source_url='https://magasiner.familiprix.com/p/146962',
              image_url='https://magasiner.familiprix.com/medias/000000000000146962-photo.jpg')


def test_exact_source_and_conflicting_evidence(app, monkeypatch):
    client = app.test_client()
    url = '/api/scan/sources?sku=146962&barcode='
    monkeypatch.setattr(scan.ai, 'lookup_familiprix_product', lambda *a, **kw: SOURCE)
    assert client.get(url + '063848907666').status_code == 400
    assert client.get(url + '000000000000').status_code == 400
    assert not client.get(url + '062600142320').json['matches']
    assert not scan._source_match(UPC, SOURCE, '146963')
    result = client.get(url + '0' + UPC).json['matches'][0]
    assert result['official'] and result['image_url'] and result['description'] == ITEM['description']
    other = dict(SOURCE, image_url=SOURCE['image_url'].replace('146962', '146963'))
    assert not scan._source_match(UPC, other, '')['image_url']


def test_shared_add_visible_on_rescan_no_duplicate_or_public_write(app, monkeypatch):
    client = app.test_client()
    url = '/api/scan/add'
    lookup = '/api/catalogue/item?key=gtin:00' + UPC
    assert client.post(url, json=ITEM).status_code == 401
    assert client.get(lookup).status_code == 404
    app.config['AUTH_TEST_BYPASS'] = True
    assert client.post(url, json=dict(ITEM, confirmed=False)).status_code == 400
    assert client.post(url, json=dict(ITEM, image_url='https://example.org/wrong.jpg')).status_code == 409
    result = client.post(url, json=ITEM)
    assert result.status_code == 201, result.json
    doc = client.get(lookup).json
    assert doc['description']['value'] == ITEM['description']
    assert doc['locations'] == [] and doc['store_codes'] == ['146962']
    assert client.post(url, json=dict(ITEM, barcode='0' + UPC)).status_code == 409
    assert client.post(url, json=dict(ITEM, barcode='062600142320')).status_code == 409
    monkeypatch.setattr('routes.catalogue.get_index', lambda db: pytest.fail('unnecessary full lookup'))
    assert client.get(lookup).json == doc


def test_employee_package_photo_visible_to_another_browser(app):
    app.config['AUTH_TEST_BYPASS'] = True
    client = app.test_client()
    bad = dict(ITEM, photo='data:image/jpeg;base64,xxxx')
    assert client.post('/api/scan/add', json=bad).status_code == 400
    buf = io.BytesIO()
    Image.new('RGB', (960, 720), 'red').save(buf, 'JPEG')
    data = 'data:image/jpeg;base64,' + base64.b64encode(buf.getvalue()).decode()
    assert client.post('/api/scan/add', json=dict(ITEM, photo=data)).status_code == 201
    app.config['AUTH_TEST_BYPASS'] = False
    public = app.test_client()
    url = public.get('/api/catalogue/item?key=gtin:00' + UPC).json['image_url']
    assert url == '/api/scan/photos/00' + UPC + '.jpg'
    response = public.get(url)
    assert response.mimetype == 'image/jpeg'
    assert Image.open(io.BytesIO(response.data)).size == (720, 540)
