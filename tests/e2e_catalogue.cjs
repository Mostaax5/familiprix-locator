// Browser -> new search API -> normalized read model -> disposable SQLite.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const net = require('node:net');
const {spawn,execFileSync} = require('node:child_process');
const {chromium} = require('playwright');

(async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(),'locator-catalogue-'));
  const probe = net.createServer(); await new Promise(r => probe.listen(0,'127.0.0.1',r));
  const port = probe.address().port; await new Promise(r => probe.close(r));
  const origin = `http://127.0.0.1:${port}`;
  const env = {...process.env,DATABASE_URL:'',DB_PATH:path.join(dir,'test.sqlite'),APP_START_SERVICES:'0',
    STORE_ID:'catalogue-test',STORE_NAME:'Pharmacie de test',APP_EXTERNAL_URL:origin,AUTH_COOKIE_SECURE:'0',AI_ALLOW_PAID:'0',TEST_PORT:String(port)};
  const python = process.env.TEST_PYTHON || 'python';
  execFileSync(python,['-c',`
from database import init_db,connect_db
init_db(); db=connect_db()
rows=[(1,'ADVIL IBUP 200MG CO24','062107004053','1'),(2,'ADVIL IBUP 200MG CO24','062107004053','3'),(3,'Advil 400 mg 24 capsules','000123','1'),(4,'Dentifrice menthe 100ML','000124','2')]
rows += [(i, 'Shampoing doux '+str(i)+' 250ML', 'test'+str(i), '2') for i in range(5,36)]
for id,name,barcode,aisle in rows:
 db.execute("INSERT INTO products(id,name,barcode,aisle,side,section,shelf,position,description,image_url) VALUES(?,?,?,?,'Gauche','1','2',?,'Incorrect generated toothbrush description','https://example.com/wrong.jpg')",(id,name,barcode,aisle,str(id)))
db.commit();db.close()
`],{env});
  const server = spawn(python,['-c','import os; from app import app; app.run(host="127.0.0.1",port=int(os.environ["TEST_PORT"]),debug=False)'],{env,stdio:['ignore','pipe','pipe']});
  let logs=''; server.stdout.on('data',d=>logs+=d);server.stderr.on('data',d=>logs+=d);
  let browser;
  try {
    let ready=false;
    for(let n=0;n<80;n++){try{if((await fetch(origin+'/livez')).ok){ready=true;break;}}catch{}await new Promise(r=>setTimeout(r,100));}
    assert(ready,logs);
    browser=await chromium.launch({headless:true,...(process.env.CHROMIUM_PATH?{executablePath:process.env.CHROMIUM_PATH}:{}),args:['--no-sandbox']});
    const context=await browser.newContext({viewport:{width:390,height:844}});
    const page=await context.newPage();const errors=[]; const requests=[];
    page.on('pageerror',e=>errors.push(e.message));page.on('request',r=>requests.push(r.url()));
    await context.route('**/*',r=>r.request().url().startsWith(origin+'/')?r.continue():r.abort());
    await page.goto(origin);
    await page.waitForFunction(()=>document.getElementById('results').getAttribute('aria-busy')==='false');
    assert.equal(await page.locator('.product-card').count(),24);
    assert.match(await page.locator('#catalogue-count').innerText(),/34 produits.*35 emplacements/);
    assert(!requests.some(r=>r.includes('/api/products')||r.includes('wrong.jpg')||
      (r.includes('/vendor/') && new URL(r).pathname!=='/static/vendor/controls.svg')),
      'Finder should not download entire legacy catalogue, uncertain photos, or scanner libraries');
    await page.locator('#more').click();await page.waitForFunction(()=>document.querySelectorAll('.product-card').length===34);
    await page.locator('#query').fill('Advil');await page.waitForFunction(()=>document.querySelectorAll('.product-card').length===2);
    await page.locator('.compare-label input').nth(0).check();await page.locator('.compare-label input').nth(1).check();
    await page.locator('#compare-open').click();
    assert.match(await page.locator('#comparison-content').innerText(),/200 mg/);
    assert.match(await page.locator('#comparison-content').innerText(),/400 mg/);
    await page.getByRole('button',{name:'Fermer la comparaison'}).click();
    await page.locator('#query').fill('062107004053');await page.waitForFunction(()=>document.querySelectorAll('.product-card').length===1);
    await page.locator('.product-open').click();
    await page.locator('#detail-content').getByText('Où le trouver · 2 emplacements').waitFor();
    assert.equal(await page.locator('#detail-content .location-row').count(),2);
    await page.getByRole('button',{name:'Fermer la fiche'}).click();
    await page.locator('#query').fill('toothpaste');await page.waitForFunction(()=>document.querySelector('.product-title')?.textContent.includes('Dentifrice'));
    assert.equal(await page.locator('.product-card').count(),1);
    await page.locator('#query').fill('00123456789');await page.locator('#empty').waitFor({state:'visible'});
    await page.locator('#reset').click();await page.waitForFunction(()=>document.querySelectorAll('.product-card').length===24);
    await page.locator('#category').selectOption('hair_shampoo');await page.waitForFunction(()=>document.getElementById('result-count').textContent==='31 produits');
    assert.equal(new URL(page.url()).searchParams.get('category'),'hair_shampoo');
    await page.reload();await page.waitForFunction(()=>document.getElementById('result-count').textContent==='31 produits');
    assert.equal(await page.locator('#category').inputValue(),'hair_shampoo');
    assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'Mobile layout overflows horizontally');
    await page.locator('#reset').click();await page.waitForFunction(()=>document.querySelectorAll('.product-card').length===24);
    await page.screenshot({path:process.env.E2E_SCREENSHOT || path.join(dir,'mobile.png'),fullPage:true});
    await page.setViewportSize({width:1440,height:1000});
    await page.screenshot({path:process.env.E2E_DESKTOP_SCREENSHOT || path.join(dir,'desktop.png'),fullPage:true});
    // A direct DB edit, without timestamps, must invalidate the read model.
    execFileSync(python,['-c',`from database import connect_db; db=connect_db(); db.execute("UPDATE products SET name='Dentifrice fraise 100ML' WHERE id=4"); db.commit(); db.close()`],{env});
    await page.locator('#query').fill('dentifrice fraise');await page.waitForFunction(()=>document.querySelector('.product-title')?.textContent.includes('fraise'));
    // UPC-A 062107004053 fixture generated by bwip-js, at 3 px per module.
    // The native detector accepts the camera but never returns a result.
    await page.setViewportSize({width:375,height:812});
    await page.addInitScript(()=>{
      window.Worker = class extends Worker {
        constructor(...args) {
          super(...args);
          this.addEventListener('message',e=>{
            if(e.data.ready) window.decoderReady=true;
            if(e.data.codes?.length) window.workerRead=true;
          });
        }
      };
      window.BarcodeDetector=class {
        static async getSupportedFormats(){return ['upc_a'];}
        async detect(canvas){window.detectWidth=canvas.width;return [];}
      };
      navigator.mediaDevices.getUserMedia=async()=>{
        const canvas=document.createElement('canvas');
        canvas.width=1280;canvas.height=720;
        const ctx=canvas.getContext('2d');
        function draw(){
          ctx.fillStyle='white';ctx.fillRect(0,0,1280,720);
          if(window.label==='blank')return;
          ctx.save();
          const test=window.label;
          if(test){
            ctx.translate(640+Math.round(6*Math.sin(performance.now()/100)),360);
            if(test==='tilted')ctx.rotate(Math.PI/9);
            if(test==='blurred')ctx.filter='blur(1.4px)';
            if(test==='cropped')ctx.scale(2.3,1);
          }
          ctx.fillStyle='black';
          if(test==='shelf'){
            // The same UPC as the other tests, but printed as Code 128 A.
            const ids=[103,...Array.from('062107004053',d=>16+Number(d))];
            ids.push(ids.reduce((sum,id,i)=>sum+id*(i||1),0)%103,106);
            let x=-166, black=true;
            for(const id of ids) for(const modules of window.ZXing.Code128Reader.CODE_PATTERNS[id]){
              if(black)ctx.fillRect(x,-32,modules*2,64);
              x+=modules*2;
              black=!black;
            }
            ctx.restore();
            return;
          }
          for(const [width,offsets] of [[3,[0,6,27,33,57,90,111,138,144,165,186,192,228,234,255,270,276,282]],
              [6,[18,66,78,102,129]],[12,[39]],[9,[117,150,171,198,213,243]]])
            for(const x of offsets)ctx.fillRect((test?-142:window.atEdge?80:490)+x,test?-32:266,width,test?64:188);
          ctx.restore();
        }
        draw();
        window.barcodePhoto=canvas.toDataURL();
        const stream=canvas.captureStream(15);
        window.testTrack=stream.getVideoTracks()[0];
        if(window.hardware){
          let zoom=1;
          window.testTrack.getCapabilities=()=>({zoom:{min:1,max:2,step:0.5},torch:true});
          window.testTrack.applyConstraints=async({advanced})=>{
            window.constraints=Object.assign({},...advanced);
            zoom=window.ignoreZoom ? 1 : window.constraints.zoom;
          };
          window.testTrack.getSettings=()=>({zoom});
        }
        const timer=setInterval(()=>stream.active?draw():clearInterval(timer),60);
        return stream;
      };
    });
    await page.route('**/api/scan/sources?*',r=>r.fulfill({json:{matches:[]}}));
    await page.locator('#scan-open').click();
    await page.waitForFunction(()=>document.querySelectorAll('#locations p').length===2,null,{timeout:7000});
    assert.equal(await page.inputValue('#barcode'),'062107004053');
    assert.equal(await page.evaluate(()=>window.testTrack.readyState),'live');
    await page.evaluate(()=>{window.firstTrack=window.testTrack;});
    assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
    const photo=Buffer.from(await page.evaluate(()=>window.barcodePhoto.split(',')[1]),'base64');
    // A different product at the edge of a shelf is outside the zoomed view.
    await page.evaluate(()=>{window.atEdge=true;});
    await page.click('#again');
    assert(await page.evaluate(()=>window.firstTrack===window.testTrack));
    await page.click('#pause');
    assert.equal(await page.innerText('#pause'),'Reprendre');
    assert.equal(await page.evaluate(()=>window.testTrack.readyState),'live');
    await page.click('#pause');
    await page.waitForFunction(()=>window.decoderReady && window.detectWidth && window.testTrack.readyState==='live',null,{timeout:6000});
    const cropWidth=await page.locator('#video').evaluate(v=>720*v.clientWidth/v.clientHeight);
    assert.equal(await page.evaluate(()=>window.detectWidth),Math.round(cropWidth/2));
    assert.equal(await page.locator('#zoom [aria-pressed=true]').innerText(),'2×');
    assert.equal(await page.locator('#video').evaluate(v=>v.style.transform),'scale(2)');
    if(process.env.SCAN_SCREENSHOT) await page.screenshot({path:process.env.SCAN_SCREENSHOT});
    await page.click('[data-zoom="3"]');
    await page.waitForFunction(w=>window.detectWidth===w,Math.round(cropWidth/3),{timeout:3000});
    await page.click('#stop');
    await page.click('#open');
    await page.waitForFunction(()=>document.querySelector('#video').style.transform==='scale(3)');
    await page.click('[data-zoom="1"]');
    await page.locator('#locations p').first().waitFor({timeout:5000});
    assert.equal(await page.evaluate(()=>window.workerRead),true);
    // The iPad path has no native reader. Wait past the old slowdown, then
    // present a moving, inclined short label and two other difficult UPCs.
    await page.setViewportSize({width:820,height:1180});
    await page.evaluate(()=>{
      window.BarcodeDetector=undefined;
      window.atEdge=false;
      localStorage.setItem('familiprixZoom','2');
    });
    await page.click('#stop');
    for (const label of ['tilted','cropped','blurred','shelf']) {
      await page.evaluate(()=>{window.label='blank';window.workerRead=false;});
      await page.click('#again');
      await page.waitForFunction(()=>document.querySelector('#video').readyState>=2);
      if(label==='tilted')await page.waitForTimeout(1800);
      await page.evaluate(value=>{window.label=value;},label);
      await page.waitForFunction(()=>document.querySelector('#barcode').value==='062107004053',null,{timeout:3000});
      assert.equal(await page.evaluate(()=>window.testTrack.readyState),'live');
    }
    await page.setViewportSize({width:375,height:812});
    await page.evaluate(()=>{window.label='blank';});
    await page.evaluate(()=>{window.hardware=true;window.atEdge=false;localStorage.setItem('familiprixZoom','2');});
    await page.evaluate(()=>{
      // Simulate a camera with controls, but keep the image blank during setup.
      const original=navigator.mediaDevices.getUserMedia;
      navigator.mediaDevices.getUserMedia=async()=>{
        const stream=await original();
        stream.getVideoTracks()[0].enabled=false;
        return stream;
      };
    });
    await page.click('#stop');
    await page.click('#again');
    await page.waitForFunction(()=>window.constraints?.zoom===2 && document.querySelector('#video').style.transform==='scale(1)');
    await page.click('#flash');
    await page.waitForFunction(()=>window.constraints.torch && window.constraints.zoom===2);
    await page.click('[data-zoom="4"]');
    await page.waitForFunction(()=>window.constraints.zoom===2 && document.querySelector('#video').style.transform==='scale(2)');
    await page.evaluate(()=>{window.ignoreZoom=true;});
    await page.click('[data-zoom="1.5"]');
    await page.waitForFunction(()=>window.constraints.torch && window.constraints.zoom===1.5 && document.querySelector('#video').style.transform==='scale(1.5)');
    await page.click('#stop');
    assert.equal(await page.evaluate(()=>window.testTrack.readyState),'ended');
    await page.locator('#barcode').fill('063848907666');
    await page.locator('#barcode').press('Enter');
    await page.getByText(/Code incomplet/).waitFor();
    const unknown=async()=>{
      await page.locator('#barcode').fill('063848907665');
      await page.locator('#barcode').press('Enter');
      await page.locator('#details').waitFor();
    };
    await page.route('**/api/catalogue/item?*',r=>r.fulfill({status:503,json:{error:'offline'}}));
    await unknown();
    await page.getByText(/Magasin hors ligne/).waitFor();
    await page.locator('#name').fill('Produit test 250 ml');
    await page.locator('#notes').fill('Description du produit test');
    await page.locator('#package').setInputFiles({name:'test.png',mimeType:'image/png',buffer:photo});
    await page.locator('#image').waitFor();
    await page.locator('#confirm').check();
    await page.locator('#save').click();
    await page.getByText(/Enregistré sur cet appareil uniquement/).waitFor();
    await page.reload();
    await unknown();
    assert.equal(await page.inputValue('#name'),'Produit test 250 ml');
    assert.equal(await page.inputValue('#notes'),'Description du produit test');
    await page.locator('#image').waitFor();
    assert(!requests.some(r=>r.includes('/api/scan/add')));
    await page.unroute('**/api/catalogue/item?*');
    await page.locator('#photo').setInputFiles({name:'test.png',mimeType:'image/png',buffer:photo});
    await page.locator('#locations p').first().waitFor({timeout:5000});
    const rotated=await page.evaluate(async data=>{
      const canvas=document.createElement('canvas');
      canvas.width=1500;canvas.height=1200;
      const ctx=canvas.getContext('2d');
      ctx.fillStyle='white';ctx.fillRect(0,0,1500,1200);
      const image=new Image();image.src=data;await image.decode();
      ctx.translate(48,40);ctx.rotate(Math.PI/2);
      ctx.drawImage(image,465,252,335,216,0,-90,335,90);
      window.workerRead=false;
      return canvas.toDataURL().split(',')[1];
    },'data:image/png;base64,'+photo.toString('base64'));
    await page.locator('#photo').setInputFiles({name:'rotated.png',mimeType:'image/png',buffer:Buffer.from(rotated,'base64')});
    await page.waitForFunction(()=>window.workerRead && document.querySelectorAll('#locations p').length===2,null,{timeout:5000});
    assert.equal(errors.length,0,JSON.stringify(errors));
    console.log(JSON.stringify({passed:true,viewport:'375x812, 390x844 and 1440x1000',flows:['pagination','UPC','duplicate placements','bilingual search','comparison','empty state','facets','URL restoration','cross-connection invalidation','no uncertain media','no bulk catalogue download','worker decode','zoom and torch','off-centre rotated photo','device save and rescan'],pageErrors:errors}));
  } finally {if(browser)await browser.close();server.kill('SIGTERM');}
})().catch(error=>{console.error(error);process.exitCode=1;});
