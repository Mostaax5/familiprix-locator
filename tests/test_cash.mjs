import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {amount, quantity, splitDrawer, ALL, rollKeys, worth, sheetOrder} from '../static/cash/drawer.mjs';

test('employee sheet and legacy bills-first photos both end with ascending rolls',()=>{
  const loose=[5,10,25,100,200,500,1000,2000,5000,10000];
  assert.deepEqual(sheetOrder(),[...loose,...rollKeys]);
  assert.deepEqual(sheetOrder(10),loose);
  assert.deepEqual(sheetOrder(15,false),[...loose.reverse(),...rollKeys]);
});
import {detectSheet, printedLayout, marks, column, transform} from '../static/cash/sheet.mjs';
import {network, readRow, readInk} from '../static/cash/reader.mjs';
import {shiftLayouts, shifts} from '../static/cash/shift.mjs';

test('Canadian rolls count as intact units, distinct from bills and loose change',()=>{
  assert.deepEqual(rollKeys.map(worth),[200,500,1000,2500,5000]);
  const rolls=Object.fromEntries(rollKeys.map(k=>[k,1]));
  const r=splitDrawer({...rolls,10000:2,25:2},20000);
  assert.equal(r.total,29250);
  assert.equal(r.difference,9250);
  assert.equal(r.rows.reduce((s,row)=>s+row.keep*row.value,0),20000);
  assert.equal(r.rows.reduce((s,row)=>s+row.remove*row.value,0),9250);
  assert.equal(splitDrawer({roll200:5},20000).rows[0].remove,1);
  assert.equal(splitDrawer({roll200:5},20100).state,'exchange');
  const same=splitDrawer({roll200:1,5000:4},20000);
  assert.deepEqual(same.rows.map(row=>[row.key,row.remove]),[[5000,1],['roll200',0]]);
  assert.throws(()=>splitDrawer({roll25:1.5},20000));
});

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
  assert.equal(printedLayout(canvas).hasRolls,false);
  page.ink(980-155-8,666-8,17,17);
  assert.equal(printedLayout(canvas).hasRolls,true);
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

test('daily count finds opening and closing quantities, excluding headers and rolls',()=>{
  const page=paper(900,540);
  for(const x of [120,510]){
    page.ink(x,90,285,2);
    for(let i=0;i<10;i++){
      if(x===120 || i>1)page.ink(x,130+i*20,100,2);
      page.ink(x+190,130+i*20,90,2);
    }
    for(let i=0;i<5;i++){
      page.ink(x,365+i*17,100,2);
      page.ink(x+190,365+i*17,90,2);
    }
  }
  const banks=shifts(page);
  const layouts=shiftLayouts(page);
  assert.equal(banks.length,2);
  for(const [i,bank] of banks.entries()){
    const rollMap=transform(layouts[i].rolls);
    assert.ok(Math.abs(rollMap(.5,.1)[1]-356)<4);
    assert.ok(Math.abs(rollMap(.5,.9)[1]-424)<4);
    assert.ok(Math.abs(rollMap(.5,.5)[0]-(170+i*390))<12);
    const map=transform(bank);
    const [x,y]=map(.5,.05);
    assert.ok(Math.abs(x-(170+i*390))<12);
    assert.ok(Math.abs(y-120)<4);
    assert.ok(Math.abs(map(.5,.95)[1]-300)<4);
  }
  assert.deepEqual(shifts(paper(500,300)),[]);
});

test('blue pen reader leaves blanks and ambiguous readings for review',()=>{
  const cell=paper(330,80);
  cell.ink(30,73,268,5);
  const predict=()=>({digit:1,score:1});
  assert.equal(readInk(cell,predict),null);
  for(let y=29;y<65;y++) for(let x=112;x<119;x++)
    cell.data.set([21,28,123,255],4*(330*y+x));
  assert.equal(readInk(cell,predict),'1');
  let i=0;
  assert.equal(readInk(cell,()=>({digit:++i%2,score:1})),null);
  assert.equal(readInk(cell,()=>({digit:1,score:.75})),null);
});
