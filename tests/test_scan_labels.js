// Exercise the real Code 128 scan-line decoder when ordinary detection fails.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const ZXing = require('../static/vendor/zxing-library-0.21.3.min.js');
const worker = vm.createContext({
  ZXing,
  ZXingWASM: {prepareZXingModule: async () => {}, readBarcodes: async () => []},
  importScripts() {},
  postMessage(message) { if (message.codes) worker.codes = message.codes; },
  ImageData: class {
    constructor(data,width,height) { Object.assign(this,{data,width,height}); }
  },
});
worker.self = worker;
for (const name of ['retail-code','barcode-worker']) {
  vm.runInContext(fs.readFileSync(require.resolve('../static/catalogue/'+name+'.js'),'utf8'),worker);
}

function label(value, {badSymbol=false, singleLine=false} = {}) {
  const ids = [103,...Array.from(value,d=>16+Number(d))];
  const check = ids.reduce((sum,id,i)=>sum+id*(i||1),0)%103;
  ids.push(badSymbol ? (check+1)%103 : check,106);
  let row = Array(30).fill(220), black = true;
  for (const id of ids) for (const modules of ZXing.Code128Reader.CODE_PATTERNS[id]) {
    row.push(...Array(modules*3).fill(black ? 20 : 220));
    black = !black;
  }
  row.push(...Array(30).fill(220));
  for (let pass=0;pass<5;pass++) {
    row = row.map((v,i)=>((row[i-1]??v)+2*v+(row[i+1]??v))/4);
  }
  const width = row.length, height = 80;
  const pixels = new Uint8ClampedArray(width*height*4).fill(255);
  for (let y=0;y<height;y++) {
    if (singleLine && y!==height/2) continue;
    row.forEach((v,x)=>pixels.fill(v,4*(y*width+x),4*(y*width+x)+3));
  }
  return {pixels,width,height,photo:true};
}

async function read(value, options) {
  worker.codes = null;
  await worker.onmessage({data:label(value,options)});
  return Array.from(worker.codes,c=>c.rawValue);
}

(async()=>{
  const valid = '4006381333931';
  assert.deepEqual(await read(valid),[valid]);
  assert.deepEqual(await read(valid,{singleLine:true}),[]);
  assert.deepEqual(await read(valid,{badSymbol:true}),[]);
  assert.deepEqual(await read('4006381333932'),[]);
  assert.deepEqual(await read('123456'),[]);
})().catch(err=>{ console.error(err); process.exitCode=1; });
