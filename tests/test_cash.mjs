import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {amount, quantity, splitDrawer, ALL} from '../static/cash/drawer.mjs';
import {detectSheet, marks, column, transform} from '../static/cash/sheet.mjs';
import {network, readRow} from '../static/cash/reader.mjs';

test('cash, not sales: example counts and underfunded drawer', () => {
  const r = splitDrawer({2000:5,500:5,100:1,25:3},20000);
  assert.equal(r.state,'short');
  assert.equal(r.total,12675);
  assert.equal(r.difference,-7325);
  assert.ok(r.rows.every(row => row.remove === undefined));
  assert.equal(splitDrawer({10000:2},20000).rows[0].remove,0);
  assert.equal(splitDrawer({10000:2},0).rows[0].remove,2);
  assert.equal(splitDrawer({2000:11},19500).state,'exchange');
  assert.equal(splitDrawer({5000:1,2000:3},5000).rows[1].remove,3);
});

test('remove large bills first and preserve change to the cent', () => {
  const r = splitDrawer({10000:2,2000:10,500:5,100:1,25:3,10:1,5:2,1:5},20000);
  assert.equal(r.difference,22700);
  assert.deepEqual(r.rows.map(x=>x.remove),[2,1,1,1,3,1,2,5]);
  assert.equal(splitDrawer({25:2,10:3},30).state,'exact');
  assert.equal(splitDrawer({25:2,10:3},40).state,'exchange');
  assert.equal(splitDrawer({50:1,1:2},51).difference,1);
  assert.throws(()=>splitDrawer({500:-1},20000));
  assert.throws(()=>splitDrawer({500:1.2},20000));
  assert.throws(()=>splitDrawer({},1.5));
});

test('CAD parsing never rounds invalid counts or fractions',()=>{
  for (const raw of ['200,50','200.5','200.50']) assert.equal(amount(raw),20050);
  for (const raw of ['-1','','.','0.001','1e2','1.2.3','100$']) assert.equal(amount(raw),null);
  for (const raw of ['-3','+2','','2.5','1e3','10000','5,5']) assert.equal(quantity(raw),null);
  assert.equal(quantity('007'),7);
});

test('all reachable floats against exhaustive large-first selection',()=>{
  const counts = {500:2,200:2,100:2,50:1,25:3,10:3,5:2,1:1};
  const values = ALL.filter(v=>counts[v]);
  const first = new Map();
  function enumerate(sum, kept) {
    if (kept.length === values.length) {
      if (!first.has(sum)) first.set(sum, kept);
      return;
    }
    const value = values[kept.length];
    for (let n=0; n<=counts[value]; ++n) enumerate(sum+n*value,[...kept,n]);
  }
  enumerate(0,[]);
  for (let cents=0;cents<=Math.max(...first.keys());++cents) {
    const result = splitDrawer(counts,cents);
    if (first.has(cents)) {
      assert.equal(result.state,'exact');
      assert.deepEqual(result.rows.map(x=>x.keep),first.get(cents));
      assert.equal(result.rows.reduce((s,r)=>s+r.remove*r.value,0),result.difference);
    } else assert.equal(result.state,'exchange');
  }
});

function paper(width,height) {
  const data=new Uint8ClampedArray(width*height*4).fill(255);
  return {width,height,data, ink(x,y,w,h) {
    for (let i=y;i<y+h;i++) data.fill(0,4*(i*width+x),4*(i*width+x+w));
  }};
}

test('locate rotated sheet from print marks, require orientation and all four corners',()=>{
  const page=paper(980,760);
  const canvas={...page,getContext:()=>({getImageData:()=>page})};
  const rotate=([x,y])=>[980-y,x];
  for(const p of marks) {
    const [x,y]=rotate(p);
    page.ink(x-17,y-17,35,35);
  }
  assert.equal(detectSheet(canvas),null);
  page.ink(980-155-8,94-8,17,17);
  const actual=detectSheet(canvas);
  assert.deepEqual(actual.map(p=>p.map(Math.round)),column.map(rotate));
  page.data.fill(255,4*980*670);
  assert.equal(detectSheet(canvas),null);
  const tilted=[[12,20],[60,26],[83,160],[10,180]];
  const project=transform(tilted);
  assert.deepEqual([[0,0],[1,0],[1,1],[0,1]].map(p=>project(...p).map(Math.round)),tilted);
});

test('reader refuses blanks, uncertain and clipped ink, preserves digit order',()=>{
  const page=paper(220,80);
  const one=()=>({digit:1,score:1});
  assert.equal(readRow(page,one),null);
  page.ink(66,20,6,40);
  assert.equal(readRow(page,()=>({digit:1,score:.5})),null);
  page.ink(99,20,6,40);
  const weights=readFileSync(new URL('../static/cash/digits.bin',import.meta.url));
  const predict=network(new Float32Array(weights.buffer,weights.byteOffset,weights.length/4));
  assert.equal(readRow(page,predict),'11');
  page.ink(130,0,8,36);
  assert.equal(readRow(page,one),null);
});
