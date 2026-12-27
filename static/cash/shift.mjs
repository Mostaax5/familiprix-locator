// The daily store form has two banks of ten ruled quantities, each
// followed by a narrower amount column and five more closely spaced roll lines.
function rules({data,width:w,height:h}) {
  const scale=Math.max(w,h), min=Math.max(24,Math.round(scale*.032));
  const mask=new Uint8Array(w*h);
  const r=Math.max(4,Math.round(scale*.005));
  for(let i=w*r;i<w*(h-r);i++) {
    const j=i*4+1, v=data[j];
    if(v<155 && v+42<Math.min(data[j-w*r*4],data[j+w*r*4]))
      mask[i]=mask[i-w]=mask[i+w]=1;
  }
  const found=[];
  // Sample sheared scanlines. Retain the longest run at each location.
  for(let s=-12;s<=12;s++) {
    const slope=s/40;
    const offset=Int32Array.from({length:w},(_,x)=>w*Math.round(slope*x));
    const startY=Math.max(0,Math.floor(-slope*w)), endY=Math.min(h,h-Math.ceil(slope*w));
    for(let y=startY;y<endY;y++) {
      let left=0, last=-5, ink=0;
      for(let x=0;x<w;x++) {
        if(mask[y*w+offset[x]+x]) {
          if(x-last>4) {left=x;ink=0}
          last=x;ink++;
        }else if(x-last===4 && ink>min && ink>.80*(last-left) && last-left<scale*.36) {
          const cx=(left+last)/2;
          found.push({x:cx,y:y+slope*cx,slope,width:last-left,ink});
        }
      }
    }
  }
  const lines=[];
  for(const l of found.sort((a,b)=>b.ink-a.ink)) {
    if(!lines.some(a=>Math.abs(l.x-a.x)<a.width*.52 &&
        Math.abs(l.y-a.y-(l.x-a.x)*a.slope)<Math.max(4,a.width*.055))) lines.push(l);
    if(lines.length>=250) break;
  }
  return lines;
}

// Look below the selected shift, never in the adjacent amount column.
function rollColumn({x,y,width,step},lines,image) {
  const nearby=lines.filter(l=>Math.abs(l.x-x)<width*.52 && Math.abs(l.width-width)<width*.25 &&
    l.y-y>step*1.7 && l.y-y<step*7.5);
  for(const first of nearby) for(const last of nearby) {
    const dy=(last.y-first.y)/4, dx=(last.x-first.x)/4;
    if(first.y-y>step*3.3 || dy<step*.63 || dy>step*1.04 || Math.abs(dx)>dy*.55) continue;
    if(![1,2,3].every(i=>nearby.some(l=>Math.abs(l.y-first.y-dy*i)<dy*.25 &&
      Math.abs(l.x-first.x-dx*i)<width*.16))) continue;
    const corner=(i,side)=>{
      const offset=side*first.width;
      return [first.x+dx*i+offset,first.y+dy*i+first.slope*offset];
    };
    const quad=[corner(-1,-.6),corner(-1,.52),corner(4,.52),corner(4,-.6)];
    if(quad.every(([x,y])=>x>=0 && y>=0 && x<image.width && y<image.height))return quad;
  }
  return null;
}

export function shiftLayouts(image) {
  const lines=rules(image), groups=[];
  // Anchor on the last two quantity lines. The amount rules help when ink
  // or correction tape breaks the first few underlines.
  for(const b of lines) for(const a of lines) {
    const step=b.y-a.y;
    if(step<7 || step<b.width*.14 || step>b.width*.30 ||
       Math.abs(b.x-a.x)>step*.45 || Math.abs(a.width-b.width)>b.width*.17) continue;
    for(const start of lines) {
      const gap=start.x-b.x;
      if(gap<b.width*.85 || gap>b.width*2.8 || start.width<b.width*.65 ||
         start.width>b.width*1.11) continue;
      const end=lines.find(l=>l.x-b.x>b.width*1.6 && l.x-b.x<b.width*2.25 &&
         Math.abs(l.y-b.y-b.slope*(l.x-b.x))<step*.53 && Math.abs(l.width-start.width)<b.width*.28);
      if(!end) continue;
      const dy=(end.y-start.y)/9, dx=(end.x-start.x)/9;
      if(Math.abs(dy-step)>step*.25 || Math.abs(dx)>dy*.5) continue;
      const lastSlope=(b.y-end.y)/(b.x-end.x);
      const firstSlope=Math.abs(lastSlope)<.01 && Math.abs(start.slope)<=.025 ? lastSlope : start.slope;
      const gapX=end.x-b.x;
      const offsetY=(start.y-firstSlope*gapX);
      const height=(b.y-offsetY)/9;
      if(Math.abs(height-step)>step*.25) continue;
      let amount=0, qty=0, paired=0;
      for(let i=0;i<10;i++) {
        const y=offsetY+i*height, x=b.x+(i-9)*dx;
        const amountRule=lines.some(l=>Math.abs(l.y-start.y-dy*i)<dy*.28 &&
          Math.abs(l.x-start.x-dx*i)<b.width*.22 && Math.abs(l.width-end.width)<b.width*.38);
        const qtyRule=lines.some(l=>Math.abs(l.y-y)<height*.31 && Math.abs(l.x-x)<b.width*.22 &&
          Math.abs(l.width-b.width)<b.width*.36);
        if(amountRule) amount++;
        if(qtyRule) qty++;
        if(amountRule||qtyRule) paired++;
      }
      if(paired<9 || amount<5 || qty<5) continue;
      const corner=(i,side)=>{
        const off=side*b.width;
        const slope=firstSlope+(lastSlope-firstSlope)*i/9;
        return [b.x+(i-9)*dx+off,offsetY+i*height+slope*off];
      };
      const quad=[corner(-1,-.69),corner(-1,.54),corner(9,.54),corner(9,-.69)];
      if(quad.some(([x,y])=>x<0||x>=image.width||y<0||y>=image.height)) continue;
      groups.push({quad,x:b.x,y:b.y,step,width:b.width,score:qty+amount+paired*3});
    }
  }
  const best=groups.sort((a,b)=>b.score-a.score)[0];
  if(!best) return [];
  const second=groups.find(g=>Math.abs(g.x-best.x)>best.width*2.6 &&
    Math.abs(g.y-best.y)<best.step*6 && Math.abs(g.step-best.step)<best.step*.35);
  return (second?[best,second]:[best]).sort((a,b)=>a.x-b.x)
    .map(g=>({quad:g.quad,rolls:rollColumn(g,lines,image)}));
}

export function shifts(image) {
  return shiftLayouts(image).map(bank=>bank.quad);
}
