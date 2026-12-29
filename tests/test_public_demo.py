"""Run the deployment bootstrap in its own process, as on Render."""
import os
from pathlib import Path
import subprocess
import sys

from public_demo import requested


def test_render_routes_to_read_only_team_not_demo(tmp_path):
    host = "https://familiprix-locator.onrender.com"
    env = dict(os.environ, APP_START_SERVICES="0", APP_ACCESS_MODE="public-demo",
               RENDER_EXTERNAL_URL=host, APP_EXTERNAL_URL=host, PYTHONUTF8="1",
               _LOCATOR_SANDBOX_DIR=str(tmp_path))
    subprocess.run([sys.executable, "-c", """
import os
from app import app, _TEAM_URL
client = app.test_client()
def read(path):
    return client.get(path,base_url=os.environ['RENDER_EXTERNAL_URL'])
for path,suffix in [('/', ''),('/scan',''),('/operations?token=secret','operations')]:
    r=read(path)
    assert r.status_code==302 and r.location==_TEAM_URL+suffix
assert 'roll-review' in read('/caisse').text
assert 'data-public-demo' in read('/demo').text
assert read('/readyz').json==dict(ok=True,role='gateway',catalogue_health=_TEAM_URL+'readyz')
"""], cwd=Path(__file__).resolve().parents[1], env=env, check=True, timeout=40)


def test_demo_is_not_a_database_failure_or_request_fallback():
    host = "https://familiprix-locator.onrender.com"
    assert not requested({"DATABASE_URL": "broken", "HTTP_HOST": host})
    assert not requested({"RENDER_EXTERNAL_URL": host + ".example.org"})
    assert not requested({"RENDER_EXTERNAL_URL": host, "APP_ACCESS_MODE": "store"})
    assert requested({"RENDER_EXTERNAL_URL": host})
    assert requested({"APP_ACCESS_MODE": "public-demo"})


def test_demo_opens_all_tools_without_using_store_data(tmp_path):
    env = dict(os.environ, APP_START_SERVICES="0", APP_ACCESS_MODE="public-demo",
               _LOCATOR_SANDBOX_DIR=str(tmp_path), AUTH_COOKIE_SECURE="1",
               APP_EXTERNAL_URL="https://localhost", DB_PATH=str(tmp_path / "private.sqlite"),
               DATABASE_URL="postgres://invalid.invalid", GITHUB_TOKEN="unused",
               GITHUB_GIST_ID="unused", AI_ALLOW_PAID="1", PYTHONUTF8="1")
    subprocess.run([sys.executable, "-c", """
import os
from app import app, _DEMO_PATH
import database, public_demo
from routes import products, gist

assert database.DB_BACKEND == 'sqlite' and not database.DATABASE_URL
assert not gist.GITHUB_TOKEN and not gist.GITHUB_GIST_ID
assert os.environ['AI_ALLOW_PAID'] == '0'
assert not app.testing and not app.config.get('AUTH_TEST_BYPASS')
products.schedule_image_fill = lambda *a, **kw: None
products.schedule_planogram_post_import = lambda *a, **kw: False
client = app.test_client()
base = 'https://localhost'
def read(url):
    resp = client.get(url, base_url=base)
    assert resp.status_code == 200, (url, resp.status_code)
    return resp

html = read('/operations').text
assert 'href="/caisse"' in html
cash = read('/caisse').text
assert 'id="float"' in cash and 'capture="environment"' in cash and '<form' not in cash
assert 'javascript' in read('/static/cash/cash.mjs').mimetype
assert len(read('/static/cash/digits.bin').data) == 166376
assert client.post('/caisse', base_url=base).status_code in (403,405)
assert 'data-public-demo' in html and 'lockModal' not in html and 'type="password"' not in html
assert 'Photo réservée' not in html and 'Photo publique' in html
status = read('/api/auth/status')
assert status.json['role'] == 'owner' and status.json['authenticated'] and status.json['public_demo']
assert '__Host-familiprix_demo=' in status.headers['Set-Cookie']
assert 'no-store' in status.headers['Cache-Control']
csrf = status.json['csrf_token']
assert read('/api/auth/status').json['csrf_token'] == csrf
assert read('/api/auth/status').json['public_demo']
headers = {'Origin':base, 'X-CSRF-Token':csrf}
assert len(read('/api/admin/employees').json['employees']) == 1
assert read('/api/expiry/product/063848907665').json['product']['found']
assert read('/api/planograms/library').json['total'] == 1
assert len(read('/api/products').json) == 4
payload = dict(aisle='B', side='Gauche', section=1, scans=['070942002011','063848907665'])
def submit(data, h):
    return client.post('/api/planograms/section', json=data, headers=h, base_url=base)
assert submit(payload, {}).status_code == 403
assert submit(payload, dict(headers, Origin='https://example.com')).status_code == 403
preview = submit(payload, headers).json
assert preview['positions'] == [2, 2]
assert submit(dict(payload, confirm=True, preview=preview['preview']), headers).json['imported'] == 4
assert len(read('/api/products').json) == 8
other = app.test_client()
assert other.get('/api/auth/status', base_url=base).json['csrf_token'] != csrf
assert other.get('/api/planograms/library', base_url=base).status_code == 200
assert client.post('/api/auth/password', headers=headers, base_url=base, json={}).status_code == 403
assert client.post('/api/auth/logout', headers=headers, base_url=base).status_code == 200
assert read('/api/auth/status').json['csrf_token'] != csrf
public_demo.prepare(_DEMO_PATH)
assert len(read('/api/products').json) == 8
"""], cwd=Path(__file__).resolve().parents[1], env=env, check=True, timeout=45)
    assert not (tmp_path / "private.sqlite").exists()
