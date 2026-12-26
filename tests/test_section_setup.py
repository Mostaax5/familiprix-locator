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


UPDATE = '/api/import/planogram-update'


def test_short_store_codes_need_exact_retailer_code():
    from domain.planogram_updates import identity
    pdf = dict(barcode='77159011925', code_familiprix='032344')
    assert identity(pdf)
    assert identity(pdf) == identity(dict(barcode=pdf['barcode'], product_code='032344'))
    assert identity(pdf) != identity(dict(barcode=pdf['barcode'], product_code='32344'))
    assert not identity(dict(barcode=pdf['barcode']))
    assert identity(dict(barcode=TOP)) == identity(dict(barcode='0'+TOP))


def update_fixture(client, monkeypatch, version='2', partial=False):
    stock = [(2, 1, TOP), (2, 2, MID), (1, 1, LOWER), (1, 2, OTHER)]
    db = database.connect_db()
    db.execute("INSERT INTO aisle_layouts (aisle,max_section,max_shelf,max_position) VALUES ('8','2','1','2')")
    db.executemany("""INSERT INTO products(name,aisle,side,section,shelf,position,barcode,is_plano,in_stock)
                      VALUES ('Correction','8','Droite',?,'1',?,?,1,0)""", stock)
    db.execute("""INSERT INTO planogram_imports
                  (created_at,store,employee,plano_number,plano_version,aisle,side,section,tablette_start,tablette_end,imported,skipped)
                  VALUES ('now','X','Y','31','1','8','Droite','2','1','2',4,0)""")
    db.commit()
    db.close()
    incoming = [dict(tablette=t,position=p,barcode=c,name='nouveau') for t,p,c in
                [(1,1,MID),(1,2,'0'+TOP),(2,1,LOWER),(2,2,'070942002011')]]
    if partial:
        incoming.append(dict(tablette=3,position=1,barcode=OTHER,name='Not in store range'))
    monkeypatch.setattr('routes.import_export._parse_planogram_file',
                        lambda path: (incoming, {'number':'31','version':version}, 'fixture'))
    response = client.post('/api/import/planogram-library', data={'file':(io.BytesIO(b'%PDF-1.6'),'random.pdf')})
    assert jobs.run_once()
    return dict(job=response.json['job'])


def test_update_only_uses_historical_pdf_range_for_same_format(client, monkeypatch):
    body = update_fixture(client, monkeypatch, version='1', partial=True)
    preview = client.post(UPDATE,json=body).json
    assert preview['partial'] == dict(first=1,last=2,start=1,end=3)
    result = client.post(UPDATE,json=dict(body,preview=preview['preview']))
    assert result.status_code == 200, result.json
    assert result.json['imported'] == 4
    db = database.connect_db()
    assert db.execute('SELECT COUNT(*) AS n FROM products').fetchone()['n'] == 4
    db.close()


def test_short_pairs_index_without_gtin_anchors(client):
    db = database.connect_db()
    plan = [dict(tablette=1,position=i,barcode='7715901192'+str(i),code_familiprix='03234'+str(i))
            for i in (1,2)]
    assert not index_planogram(db,plan[:1],{})['success']
    assert index_planogram(db,plan,{})['success']
    assert db.execute('SELECT COUNT(*) AS n FROM planogram_anchors').fetchone()['n'] == 0
    db.close()


def test_update_swap_and_archive(client, monkeypatch):
    body = update_fixture(client, monkeypatch)
    preview = client.post(UPDATE,json=body).json
    assert preview.get('preview'), preview
    assert preview['direction']=='descending' and preview['path']==[[2,1],[1,1]]
    assert sorted(c[0] for c in preview['changes'])==['add','move','move','remove']
    body['preview']=preview['preview']
    result=client.post(UPDATE,json=body)
    assert result.status_code==200, result.json
    assert result.json['replaced_removed']==1
    db=database.connect_db()
    p=db.execute("SELECT * FROM products WHERE id=1").fetchone()
    assert p['barcode']==TOP and p['name']=='Correction' and p['position']=='2' and p['in_stock']==0
    assert db.execute("SELECT COUNT(*) AS n FROM products").fetchone()['n']==4
    db.close()
    assert client.post(UPDATE,json=body).status_code==409


def test_update_refuses_stale_ambiguous_and_old(client, monkeypatch):
    body=update_fixture(client,monkeypatch)
    result=client.post(UPDATE,json=body).json
    db=database.connect_db()
    db.execute("UPDATE products SET name='changed' WHERE id=1")
    db.commit()
    assert client.post(UPDATE,json=dict(body,preview=result['preview'])).status_code==409
    db.execute("UPDATE planogram_imports SET plano_version='3'")
    db.commit()
    assert 'antérieure' in client.post(UPDATE,json=body).json['message']
    db.execute("""INSERT INTO products(name,aisle,side,section,shelf,position,barcode,is_plano)
                  SELECT name,aisle,'Gauche',section,shelf,position,barcode,is_plano FROM products""")
    db.commit()
    db.close()
    assert 'Plusieurs' in client.post(UPDATE,json=body).json['message']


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


def zones():
    return [
        dict(kind='hooks', points=[[200,180],[600,200]], name='Coton'),
        dict(kind='tray', box=[100,300,540,600], positions=5, name='Yeux'),
        dict(kind='shelf', box=[70,700,950,950], positions=3,slope=-0.15),
    ]


def test_mixed_setup_and_edit_saved_photo(client):
    seed(rows())
    layout = zones()
    layout[1]['positions'] = 0
    req = dict(REQUEST,zones=layout)
    preview = client.post(URL,json=req).json
    assert preview['positions']==[2,5,3] and preview['zones'][1]['positions']==5
    commit = dict(req,confirm=True,preview=preview['preview'],photo=photo())
    assert client.post(URL,json=dict(commit,zones=list(reversed(layout)))).status_code in (400,409)
    assert client.get(PHOTO).status_code==404
    layout[0]['points'].reverse()
    assert client.post(URL,json=commit).status_code==409
    layout[0]['points'].reverse()
    result = client.post(URL,json=commit)
    assert result.status_code==200, result.json
    section = result.json['layout']['config']['sides']['Gauche']['sections'][1]
    assert section==dict(shelves=[2,5,3], labels=['Accroches · Coton','Plateau · Yeux','Tablette'])
    record = client.get(PHOTO).json
    assert record['zones']==preview['zones'] and not record['stale'] and not record['reference']
    assert record['zones'][2]['slope']==-.15
    edit = dict(version=record['version'],key=record['key'],zones=zones(),reuse=True)
    edit['zones'][0]['points'][1] = [520,270]
    edit['zones'][1]['name'] = 'Mascara'
    assert client.post(PHOTO,json=dict(edit,fixture_key='old')).status_code==409
    change = client.post(PHOTO,json=edit)
    assert change.status_code==200
    assert change.json['layout']['config']['sides']['Gauche']['sections'][1]['labels'][1]=='Plateau · Mascara'
    assert client.post(PHOTO,json=edit).status_code==409
    after = client.get(PHOTO).json
    assert not after['stale'] and record['fixture_key'] != after['fixture_key']
    assert after['photo']==record['photo'] and after['zones'][0]['points'][1]==[520,270]
    assert client.post(URL,json=req).status_code==409


def test_create_empty_zones_no_pdf_then_fill_and_change_fixture(client):
    req = dict(REQUEST,scans=[],empty=True,zones=zones())
    preview = client.post(URL,json=req).json
    assert preview['products']==[] and preview['positions']==[2,5,3]
    commit = dict(req,confirm=True,preview=preview['preview'],photo=photo())
    assert client.post(URL,json=dict(commit,photo=None)).status_code==400
    assert client.get(PHOTO).status_code==404
    result = client.post(URL,json=commit)
    assert result.status_code==200, result.json
    assert result.json['imported']==0 and 'products' not in result.json
    assert client.post(URL,json=commit).status_code==409
    record = client.get(PHOTO).json
    db = database.connect_db()
    assert not db.execute('SELECT * FROM planogram_imports').fetchall()
    assert not db.execute('SELECT * FROM products').fetchall()
    db.execute("""INSERT INTO products (barcode,name,aisle,side,section,shelf,position,modified_by,modified_at)
                  VALUES (?,'Test','3','Gauche','2','1','2','qa','test')""",(TOP,))
    db.commit()
    pid = db.execute('SELECT id FROM products').fetchone()['id']
    target = PHOTO + f'&shelf=1&position=2&product_id={pid}&barcode={TOP}'
    saved = client.get(target).json
    assert not saved['stale'] and saved['placement_current'] and saved['key']!=record['key']
    assert not client.get(target.replace(TOP,MID)).json['placement_current']
    config = result.json['layout']['config']
    config['sides']['Gauche']['sections'][1]['shelves'][1] = 8
    db.execute("UPDATE aisle_layouts SET config_json=?",(json.dumps(config),))
    db.commit()
    db.close()
    assert client.get(target).json['stale']


def test_zones_reject_bad_counts_geometry_and_modes(client):
    seed(rows())
    layout = zones()
    req = dict(REQUEST,zones=layout)
    for bad in [[], 'x', [False], [layout[0]]*61,
                [dict(layout[0], points=[])], [dict(layout[0],points=[[1,1],[1,1]])],
                [dict(layout[1], box=[0,1,1100,250])], [dict(layout[1],positions=501)],
                [dict(layout[1],kind='unknown')], [dict(layout[1],positions=True)],
                [dict(layout[1],box=[1,1,1,1])], [dict(layout[1],name='a'*49)]]:
        assert client.post(URL,json=dict(req,zones=bad)).status_code==400
    for extra in [dict(empty=True),dict(reference=True),dict(markers=[200,500,800]),
                  dict(empty=True,scans=[],zones=[dict(layout[1],positions=0)])]:
        assert client.post(URL,json=dict(req,**extra)).status_code==400
    layout[0]['points'].pop()
    assert client.post(URL,json=req).status_code==400
    assert client.post(URL,json=dict(req,zones=layout[1:])).json['state']=='mismatch'
    assert client.get(PHOTO).status_code==404


def test_one_hook_group_can_match_same_pdf_row_only_when_explicit(client):
    seed([dict(rows()[1],position=1),dict(rows()[3],tablette=7,position=2)])
    assert client.post(URL,json=REQUEST).json['state']=='none'
    req = dict(REQUEST,zones=zones()[:1])
    preview = client.post(URL,json=req).json
    assert preview['first']==preview['last']==7
    result = client.post(URL,json=dict(req,confirm=True,preview=preview['preview'],photo=photo()))
    assert result.status_code==200 and result.json['imported']==2
