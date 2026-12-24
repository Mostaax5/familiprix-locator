const assert = require('assert');
const fs = require('fs');
const vm = require('vm');

const fields = {scanInput:{value:'063848907665'}, scanResult:{}, rayonStartPos:{value:''}};
const context = {
  window:{}, document:{getElementById:id=>fields[id],querySelectorAll:()=>[]},
  allProductsCache:[], rayonCtx:{aisle:'3', side:'Gauche', section:'1', shelf:'2'},
  pendingLookupAssist:null, pendingLookupProduct:null, currentScanProduct:null,
  lastLookedUpBarcode:'', activeLookupBarcode:'', writes:0,
  async apiAddProduct() { context.writes++; return {success:true}; },
};
vm.createContext(context);
const run = code => vm.runInContext(code,context);
for (const file of ['scanner','search','scan-ui']) {
  run(fs.readFileSync('static/'+file+'.js','utf8'));
}
(async () => {
  assert(run("barcodeExactVariants('0063848907665').has('063848907665')"));
  assert(!run("barcodeExactVariants('000000012345').has('12345')"));
  for (const change of ["rayonCtx.shelf='4'", "document.getElementById('scanInput').value='063848907666'"]) {
    fields.scanInput.value = '063848907665';
    run("activeLookupBarcode='063848907665'; scanTarget=currentScanTarget()");
    run(change);
    await run("savePlacement({barcode:'063848907665',position:'1'})");
    assert.strictEqual(context.writes,0);
    assert(fields.scanResult.innerHTML.includes('changé'));
  }
  fields.scanInput.value = '063848907665';
  run("activeLookupBarcode='063848907665'; scanTarget=currentScanTarget()");
  await run("Promise.all([1,2].map(()=>savePlacement({barcode:activeLookupBarcode,position:'1'})))");
  assert.strictEqual(context.writes,1);
})().catch(error => { console.error(error); process.exitCode=1; });
