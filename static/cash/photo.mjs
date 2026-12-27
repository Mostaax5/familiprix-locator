import {ALL, sheetOrder, label, money, quantity, rollKeys, worth, face, unitLabel} from './drawer.mjs';
import {printedLayout, transform} from './sheet.mjs';
import {loadReader, readRow, readInk} from './reader.mjs';
import {shiftLayouts} from './shift.mjs';

const $ = id => document.getElementById(id);
const canvas = $('preview');
const dialog = $('photo');
const status = $('read-status');
const frame = $('frame');
const handles = [];
let corners, capture, serial=0, mode;
let banks=[], daily=false, drafts=[], selected=0;
const reviewRows=()=>[...$('read-rows').children,...$('roll-rows').children];

function step(name) {
  mode=name;
  $('crop').hidden = $('read').hidden = mode!=='crop';
  $('adjust').hidden = $('apply').hidden = $('review').hidden = mode!=='review';
  $('shifts').hidden = mode!=='review' || banks.length!==2;
  $('next-missing').hidden=true;
  dialog.scrollTop=0;
}

function validQuad(points) {
  return points.every(([x,y],i) => {
    const [a,b]=points[(i+1)%4], [c,d]=points[(i+2)%4];
    return Math.hypot(a-x,b-y)>12 && (a-x)*(d-b)-(b-y)*(c-a)>100;
  });
}

function draw() {
  const ctx=canvas.getContext('2d');
  const {width:w,height:h}=canvas;
  frame.style.width=(52*w/h)+'vh';
  ctx.drawImage(capture,0,0);
  const project=transform(corners);
  ctx.beginPath();
  ctx.rect(0,0,w,h);
  corners.forEach(([x,y],i)=>i ? ctx.lineTo(x,y) : ctx.moveTo(x,y));
  ctx.closePath();
  ctx.fillStyle='rgba(20,26,31,.48)';
  ctx.fill('evenodd');
  ctx.beginPath();
  const lines=Number($('lines').value);
  for (let j=0;j<=lines;j++) {
    ctx.moveTo(...project(0,j/lines));
    ctx.lineTo(...project(1,j/lines));
  }
  for (const side of [0,1]) {
    ctx.moveTo(...project(side,0));
    ctx.lineTo(...project(side,1));
  }
  ctx.strokeStyle='#008b78';
  ctx.lineWidth=Math.max(2,w*.0035);
  ctx.stroke();
  corners.forEach(([x,y],i)=>{
    handles[i].style.left=x/w*100+'%';
    handles[i].style.top=y/h*100+'%';
  });
}

function adjust() {
  step('crop');
  status.textContent='Cadrez uniquement les quantités, de la première à la dernière ligne de même hauteur.';
  draw();
}

function move(i,x,y) {
  const points=corners.slice();
  points[i]=[Math.max(0,Math.min(canvas.width-1,x)),Math.max(0,Math.min(canvas.height-1,y))];
  if (validQuad(points)) { corners=points; draw(); }
}

function createHandles() {
  ['haut gauche','haut droit','bas droit','bas gauche'].forEach((name,i)=>{
    const b=document.createElement('button');
    b.className='handle';
    b.setAttribute('aria-label','Coin '+name);
    b.onpointerdown=e=>b.setPointerCapture(e.pointerId);
    b.onpointermove=e=>{
      if (!b.hasPointerCapture(e.pointerId)) return;
      const rect=canvas.getBoundingClientRect();
      move(i,(e.clientX-rect.left)*canvas.width/rect.width,(e.clientY-rect.top)*canvas.height/rect.height);
    };
    b.onkeydown=e=>{
      const delta={ArrowUp:[0,-1],ArrowDown:[0,1],ArrowLeft:[-1,0],ArrowRight:[1,0]}[e.key];
      if (!delta) return;
      e.preventDefault();
      const dist=e.shiftKey?15:2;
      move(i,corners[i][0]+dist*delta[0],corners[i][1]+dist*delta[1]);
    };
    frame.append(b);
    handles.push(b);
  });
}

async function openPhoto(file) {
  if (!file) return;
  const id=++serial;
  const url=URL.createObjectURL(file);
  step('busy');
  status.textContent='Lecture de la photo…';
  dialog.showModal();
  try {
    const img=new Image();
    img.src=url;
    await img.decode();
    if (id!==serial || !dialog.open) return;
    const factor=Math.min(1,1800/Math.max(img.naturalWidth,img.naturalHeight));
    capture=document.createElement('canvas');
    const w=canvas.width=capture.width=Math.round(img.naturalWidth*factor);
    const h=canvas.height=capture.height=Math.round(img.naturalHeight*factor);
    if (Math.min(w,h)<100) throw new Error();
    const ctx=capture.getContext('2d',{willReadFrequently:true});
    ctx.fillStyle='#fff';
    ctx.fillRect(0,0,w,h);
    ctx.drawImage(img,0,0,w,h);
    $('lines').value='10';
    banks=[];drafts=[];daily=false;
    const printed=printedLayout(capture);
    $('order').value=printed && !printed.ascending?'down':'up';
    corners=printed?.quad;
    if(printed?.hasRolls)$('lines').value='15';
    if (!corners) banks=shiftLayouts(ctx.getImageData(0,0,w,h));
    if (banks.length) await selectShift(banks.length-1);
    else if (corners && validQuad(corners)) await read();
    else {
      corners=[[.33*w,.12*h],[.67*w,.12*h],[.67*w,.88*h],[.33*w,.88*h]];
      adjust();
    }
  } catch {
    if (id===serial) status.textContent='Photo illisible. Essayez une photo plus nette ou saisissez les quantités.';
  } finally {
    URL.revokeObjectURL(url);
  }
}

async function selectShift(index) {
  if(mode==='review'){
    if(selected===index)return;
    drafts[selected]=reviewRows().map(row=>[row.querySelector('select')?.value,row.querySelector('input').value]);
  }
  daily=true;selected=index;
  corners=banks[index].quad;
  $('opening').setAttribute('aria-pressed',String(index===0));
  $('closing').setAttribute('aria-pressed',String(index===1));
  $('lines').value='10';
  $('order').value='up';
  await read();
}

function croppedRow(source,project,row,lines,width,preview=false) {
  const c=document.createElement('canvas');
  c.height=80;
  c.width=width;
  const ctx=c.getContext('2d',{willReadFrequently:true});
  const out=ctx.createImageData(width,80);
  for (let y=0;y<80;y++) for (let x=0;x<width;x++) {
    const f=(y+.5)/80;
    const fraction=preview?1.45*f-.17:daily?1.23*f-.18:f;
    const [px,py]=project((x+.5)/width,(row+fraction)/lines);
    const start=(Math.max(0,Math.min(source.height-1,Math.round(py)))*source.width+
      Math.max(0,Math.min(source.width-1,Math.round(px))))*4;
    const offset=(y*width+x)*4;
    for (let k=0;k<4;k++) out.data[offset+k]=source.data[start+k];
  }
  ctx.putImageData(out,0,0);
  return {canvas:c, pixels:out};
}

function reviewRow(photo, value, text, i) {
  const row=document.createElement('div');
  row.className='read-row';
  const roll=rollKeys.includes(value);
  const select=document.createElement(roll?'span':'select');
  if(roll) {
    row.dataset.roll=value;
    select.className='roll-label';
    select.textContent=label(face(value));
    const amount=document.createElement('small');
    amount.textContent=label(worth(value))+' / roul.';
    select.append(amount);
  } else {
    select.setAttribute('aria-label','Valeur ligne '+(i+1));
    for (const v of ALL) select.add(new Option(label(v),v));
    select.value=value;
  }
  const input=document.createElement('input');
  input.inputMode='numeric';
  input.enterKeyHint='next';
  input.onkeydown=e=>{
    if(e.key==='Enter'){e.preventDefault();nextMissing()}
  };
  input.autocomplete='off';
  input.placeholder='?';
  input.setAttribute('aria-label',roll?'Quantité · '+unitLabel(value):'Quantité ligne '+(i+1));
  input.value=text ?? '';
  input.onfocus=()=>input.select();
  const zoom=document.createElement(photo?'button':'span');
  zoom.className='zoom-row';
  zoom.setAttribute('aria-label','Agrandir la ligne '+(i+1));
  zoom.setAttribute('aria-expanded','false');
  if(photo) zoom.append(photo);
  else {
    zoom.className='';
    zoom.removeAttribute('aria-expanded');
    zoom.removeAttribute('aria-label');
    zoom.textContent='Manuel';
  }
  zoom.onclick=()=>{
    const open=row.classList.toggle('expanded');
    zoom.setAttribute('aria-expanded',String(open));
    zoom.setAttribute('aria-label',(open?'Réduire':'Agrandir')+' la ligne '+(i+1));
    row.scrollIntoView({block:'nearest'});
  };
  row.append(select,zoom,input,document.createElement('output'));
  $(roll?'roll-rows':'read-rows').append(row);
}

function validate() {
  const counts={}, rows=reviewRows();
  const selected=rows.map(row=>row.dataset.roll || row.querySelector('select').value);
  let missing=0, total=0;
  for (const row of rows) {
    const select=row.querySelector('select'), input=row.querySelector('input');
    const n=quantity(input.value), v=row.dataset.roll || select.value;
    const duplicate=selected.indexOf(v)!==selected.lastIndexOf(v);
    select?.setAttribute('aria-invalid',String(duplicate));
    input.setAttribute('aria-invalid',String(n===null));
    row.querySelector('output').textContent=n===null?'?':money(worth(v)*n);
    if (n===null || duplicate) missing++;
    else { counts[v]=n; total+=n*worth(v); }
  }
  const duplicates=new Set(selected).size!==rows.length;
  $('read-total').textContent=duplicates?'Chaque valeur doit être unique.':
    missing ? 'Lignes à compléter : '+missing+' (0 si vide)' : 'Total lu : '+money(total);
  $('verified').disabled=!!missing;
  $('next-missing').hidden=!missing;
  $('next-missing').textContent='Compléter ('+missing+')';
  $('apply').hidden=!!missing;
  $('apply').disabled=!!missing || !$('verified').checked;
  return counts;
}

function nextMissing() {
  const field=$('review').querySelector('[aria-invalid=true]') || $('verified');
  field.focus();
  field.scrollIntoView({block:'center'});
}

async function read() {
  const id=++serial;
  step('busy');
  status.textContent='Lecture des quantités…';
  const lines=Number($('lines').value);
  const values=sheetOrder(lines,$('order').value==='up');
  const project=transform(corners);
  const length=(i,j)=>Math.hypot(...corners[i].map((x,k)=>x-corners[j][k]));
  const ratio=(length(0,1)+length(2,3))/(length(0,3)+length(1,2))*lines;
  const width=Math.max(40,Math.min(720,Math.round(80*ratio/(daily?1.23:1))));
  let predict;
  try { predict=await loadReader(); } catch { /* Crops remain available for manual review. */ }
  if (id!==serial || !dialog.open) return;
  const source=capture.getContext('2d').getImageData(0,0,capture.width,capture.height);
  $('read-rows').replaceChildren();
  $('roll-rows').replaceChildren();
  $('roll-review').hidden=!daily && lines!==15;
  for (let i=0;i<lines;i++) {
    const part=croppedRow(source,project,i,lines,width);
    const saved=drafts[selected]?.[i];
    const text=saved?saved[1]:predict?(daily?readInk:readRow)(part.pixels,predict):null;
    const preview=daily?croppedRow(source,project,i,lines,Math.round(width*1.23/1.45),true):part;
    reviewRow(preview.canvas,saved?saved[0]:values[i],text,i);
  }
  if(daily) {
    const rolls=banks[selected].rolls;
    const rollMap=rolls && transform(rolls);
    for(const [i,key] of rollKeys.entries()){
      const part=rollMap && croppedRow(source,rollMap,i,5,400);
      const saved=drafts[selected]?.[lines+i];
      const text=saved?saved[1]:part && predict?readInk(part.pixels,predict):null;
      const preview=rollMap && croppedRow(source,rollMap,i,5,340,true);
      reviewRow(preview?.canvas,key,text,lines+i);
    }
  }
  $('verified').checked=false;
  status.textContent=predict?'À confirmer · Comparez chaque quantité à la photo et vérifiez l’ordre des valeurs.':
    'Lecture automatique indisponible. Saisissez les quantités visibles.';
  if(daily) status.textContent=(banks.length===1?'Une seule colonne détectée. Vérifiez le quart. ':'')+
    '5 ¢ à 100 $ · Rouleaux en bas. Vérifiez les quantités et les lignes vides (0).';
  step('review');
  validate();
}

export function setupPhoto(applyCounts) {
  // Warm the small reader while counting. A failed fetch can retry on capture.
  loadReader().catch(()=>{});
  createHandles();
  for (const [button,source] of [['take','camera'],['choose','file']]) {
    $(button).onclick=()=>$(source).click();
    $(source).onchange=()=>{
      const file=$(source).files[0];
      $(source).value='';
      void openPhoto(file);
    };
  }
  dialog.onclose=()=>{
    ++serial;
    capture=null;
    corners=null;
    canvas.width=canvas.height=1;
    $('read-rows').replaceChildren();
    $('roll-rows').replaceChildren();
    $('read-total').textContent='';
  };
  $('rotate').onclick=()=>{
    const rotated=document.createElement('canvas');
    rotated.width=canvas.width=capture.height;
    rotated.height=canvas.height=capture.width;
    const ctx=rotated.getContext('2d',{willReadFrequently:true});
    ctx.translate(rotated.width,0);
    ctx.rotate(Math.PI/2);
    ctx.drawImage(capture,0,0);
    capture=rotated;
    const w=canvas.width,h=canvas.height;
    corners=[[.33*w,.12*h],[.67*w,.12*h],[.67*w,.88*h],[.33*w,.88*h]];
    draw();
  };
  $('lines').onchange=draw;
  $('opening').onclick=()=>selectShift(0);
  $('next-missing').onclick=nextMissing;
  $('closing').onclick=()=>selectShift(1);
  $('read').onclick=()=>{drafts=[];banks=[];daily=false;read()};
  $('adjust').onclick=adjust;
  $('read-rows').oninput=$('roll-rows').oninput=()=>{ $('verified').checked=false; validate(); };
  $('no-rolls').onclick=()=>{
    const inputs=[...$('roll-rows').querySelectorAll('input')];
    if(inputs.some(i=>i.value && i.value!=='0') && !confirm('Mettre tous les rouleaux à zéro ?'))return;
    for(const input of inputs)input.value='0';
    $('verified').checked=false;
    validate();
  };
  $('verified').onchange=validate;
  $('apply').onclick=()=>{
    const counts=validate();
    if (!$('apply').disabled && applyCounts(counts)) {
      dialog.close();
      $('feedback').textContent='Quantités vérifiées · '+Object.keys(counts).length+' lignes appliquées.';
      window.scrollTo(0,0);
    }
  };
}
