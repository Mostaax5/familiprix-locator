import {sheetOrder, unitLabel} from './drawer.mjs';

// Logical print coordinates are also used for perspective correction.
export const marks = [[54,155],[706,155],[706,925],[54,925]];
export const column = [[270,190],[490,190],[490,890],[270,890]];

export function makeSheet() {
  const sheet = document.createElement('canvas');
  sheet.width = 1520;
  sheet.height = 1960;
  sheet.setAttribute('aria-label','Feuille vierge de décompte en dollars canadiens');
  const ctx = sheet.getContext('2d');
  ctx.scale(2,2);
  ctx.fillStyle = 'white';
  ctx.fillRect(0,0,760,980);
  ctx.fillStyle = '#111';
  ctx.font = 'bold 30px Arial';
  ctx.fillText('Fermeture de caisse',46,58);
  ctx.font = '17px Arial';
  ctx.fillText('Date : __________________    Caisse : __________    Initiales : ______',46,104);
  for (const [x,y] of marks) ctx.fillRect(x-17,y-17,34,34);
  // A smaller registration square identifies the first row even upside down.
  ctx.fillRect(86,147,16,16);
  // Second registration mark distinguishes the 15-row sheet from old copies.
  ctx.fillRect(658,147,16,16);
  // New sheets start with coins. Older printed copies start with bills.
  ctx.fillRect(626,147,16,16);
  ctx.textAlign = 'center';
  ctx.font = 'bold 19px Arial';
  ctx.fillText('Valeur',189,165);
  ctx.fillText('Quantité',380,165);
  ctx.fillText('Montant',585,165);
  ctx.strokeStyle = '#8a8a8a';
  const keys=sheetOrder(), height=700/keys.length;
  for (const [i,key] of keys.entries()) {
    const y = 190+i*height;
    ctx.strokeRect(104,y,552,height);
    ctx.strokeRect(270,y,220,height);
    ctx.font = i<10?'bold 23px Arial':'bold 17px Arial';
    ctx.fillText(unitLabel(key),187,y+30,155);
  }
  ctx.font = 'bold 18px Arial';
  ctx.fillText('Total : _________________ $',494,933);
  return sheet;
}

// Map a unit square into the four corners of the photographed rectangle.
export function transform([a,b,c,d]) {
  const x = a[0]-b[0]+c[0]-d[0], y = a[1]-b[1]+c[1]-d[1];
  const bx = b[0]-c[0], by = b[1]-c[1], dx = d[0]-c[0], dy = d[1]-c[1];
  const det = bx*dy-dx*by;
  if (!det) throw new Error('Cadre trop petit.');
  const g = (x*dy-dx*y)/det, h = (bx*y-x*by)/det;
  const coef = a.map((v,k)=>[(1+g)*b[k]-v,(1+h)*d[k]-v,v]);
  return (u,v) => {
    const z = g*u+h*v+1;
    return [(coef[0][0]*u+coef[0][1]*v+coef[0][2])/z,
            (coef[1][0]*u+coef[1][1]*v+coef[1][2])/z];
  };
}

export function printedLayout(canvas) {
  const w = canvas.width, h = canvas.height;
  const pixels = canvas.getContext('2d').getImageData(0,0,w,h).data;
  const mask = new Uint8Array(w*h);
  let light = 0;
  for (let i=0; i<mask.length; i+=41) light = Math.max(light,pixels[4*i+1]);
  const cutoff = light*.48;
  for (let i=0;i<mask.length;i++) mask[i] = +(pixels[i*4+1]<cutoff);
  const stack = new Int32Array(mask.length);
  const squares = [];
  const min = Math.max(5, Math.min(w,h)*.008), max = Math.max(w,h)*.085;
  for (let start=0; start<mask.length; start++) {
    if (!mask[start]) continue;
    let left=w, top=h, right=0, bottom=0, size=0, end=1;
    stack[0]=start;
    mask[start]=0;
    while (end) {
      const pos = stack[--end], x=pos%w, y=(pos/w)|0;
      size++;
      left=Math.min(left,x); right=Math.max(right,x);
      top=Math.min(top,y); bottom=Math.max(bottom,y);
      for (const j of [pos-1,pos+1,pos-w,pos+w]) {
        if (mask[j]) { mask[j]=0; stack[end++]=j; }
      }
    }
    const width=right-left+1, height=bottom-top+1;
    if (width<min || width>max || height/width<.67 || height/width>1.5 || size<width*height*.58) continue;
    squares.push({p:[(left+right)/2,(top+bottom)/2],s:Math.sqrt(size)});
  }
  const dist = (a,b) => Math.hypot(a[0]-b[0],a[1]-b[1]);
  const candidates = squares.sort((a,b)=>b.s-a.s).slice(0,32);
  for (const a of candidates) {
    for (const b of candidates) {
      const width=dist(a.p,b.p);
      if (width<14*a.s || width>25*a.s || b.s<a.s*.63 || b.s>a.s*1.6) continue;
      const key = a.p.map((v,i)=>v+(b.p[i]-v)*40/652);
      if (!squares.some(m=>m.s>.31*a.s && m.s<.68*a.s && dist(key,m.p)<.38*a.s)) continue;
      const axis = [(a.p[1]-b.p[1])*770/652,(b.p[0]-a.p[0])*770/652];
      function opposite(pt) {
        const guess=pt.p.map((v,i)=>v+axis[i]);
        return candidates.find(m=>m.s>.60*pt.s && m.s<1.6*pt.s && dist(m.p,guess)<width*.4);
      }
      const c = opposite(b), d = opposite(a);
      if (!c || !d || dist(c.p,d.p)<width*.57 || dist(c.p,d.p)>width*1.55) continue;
      const map = transform([a.p,b.p,c.p,d.p]);
      const extra=map(612/652,0);
      const hasRolls=squares.some(m=>m.s>.31*b.s && m.s<.68*b.s && dist(extra,m.p)<.38*b.s);
      const ascending=squares.some(m=>m.s>.31*b.s && m.s<.68*b.s && dist(map(580/652,0),m.p)<.38*b.s);
      return {quad:column.map(([x,y])=>map((x-54)/652,(y-155)/770)),hasRolls:hasRolls||ascending,ascending};
    }
  }
  return null;
}

export function detectSheet(canvas) {
  return printedLayout(canvas)?.quad ?? null;
}
