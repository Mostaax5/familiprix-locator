const assert = require('node:assert/strict');
global.window = global;
require('../static/shelf-vision.js');
const {detect,changes,signatures} = ShelfVision;

function frame(tilt=0, lighting=0, moved=false) {
  const width=340, height=480, data=new Uint8ClampedArray(4*width*height);
  for(let y=0;y<height;y++) for(let x=0;x<width;x++) {
    const yy=y-Math.round(tilt*(x-width/2));
    const rail=[122,250,390].some(t=>yy>=t && yy<t+8);
    const product=yy>145 && yy<230 && x<110;
    const v=(rail?220:product && moved?140:40+(x%50))+lighting;
    data.fill(v,(y*width+x)*4,(y*width+x)*4+3);
  }
  return {width,height,data};
}
for(const tilt of [0,-.05,.075,-.16,.12]){
  const {rows,slopes,uncertain}=detect(frame(tilt));
  assert.equal(uncertain,false);
  assert.equal(rows.length,3);
  rows.forEach((y,i)=>assert.ok(Math.abs(y-[255,521,812][i])<28));
  slopes.forEach(s=>assert.ok(Math.abs(s-tilt)<.02));
}
const blank=frame();
blank.data.fill(50);
assert.deepEqual(detect(blank).rows,[]);
assert.equal(detect(blank).uncertain,true);

// Shelves visible only in the adjacent bay and short price tags on hooks
// must not be interpreted as rows of a centre display.
const hooks=frame();
for(let y=0;y<hooks.height;y++){
  for(let x=106;x<hooks.width;x++){
    const i=(y*hooks.width+x)*4;
    hooks.data.fill(x%90<27 && y%90<12 ? 220 : 60,i,i+3);
  }
}
assert.deepEqual(detect(hooks).rows,[]);
const mixed=frame();
mixed.data.fill(40,4*mixed.width*170,4*mixed.width*300);
assert.equal(detect(mixed).rows.length,2);
assert.equal(detect(mixed).uncertain,true);
const markers=detect(frame()).rows;
const baseline=signatures(frame(),markers);
assert.deepEqual(changes(baseline,signatures(frame(0,12),markers)),[]);
assert.deepEqual(changes(baseline,signatures(frame(0,0,true),markers)),[2]);
