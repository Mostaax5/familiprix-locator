// Small digit-only network built by tools/train_cash_digits.py. No image upload.
let model;
export function loadReader() {
  if (model) return model;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 6000);
  model = fetch('/static/cash/digits.bin', {signal:controller.signal}).then(async response => {
    const data = await response.arrayBuffer();
    if (!response.ok || data.byteLength!==166376) throw new Error('Lecture indisponible.');
    return network(new Float32Array(data));
  }).catch(err => { model = null; throw err; }).finally(()=>clearTimeout(timer));
  return model;
}

export function network(weights) {
  let start = 0;
  function take(n) { start+=n; return weights.subarray(start-n,start); }
  function conv(size, inputs, outputs) {
    const kernel=take(25*inputs*outputs), bias=take(outputs);
    const stride=size+4, pad=new Float32Array(stride*stride*inputs);
    const result=new Float32Array(size*size*outputs/4);
    return image => {
      for (let i=0; i<inputs; ++i) {
        for (let y=0;y<size;y++) {
          const row=(i*size+y)*size;
          pad.set(image.subarray(row,row+size),(i*stride+y+2)*stride+2);
        }
      }
      result.fill(0);
      for (let o=0;o<outputs;o++) {
        for (let y=0;y<size;y++) for (let x=0;x<size;x++) {
          let sum=bias[o], k=o*inputs*25;
          for (let i=0;i<inputs;i++) {
            let p=(i*stride+y)*stride+x;
            for (let j=0;j<5;j++,p+=stride) {
              sum+=pad[p]*kernel[k++]+pad[p+1]*kernel[k++]+pad[p+2]*kernel[k++]+
                pad[p+3]*kernel[k++]+pad[p+4]*kernel[k++];
            }
          }
          const r=(o*size/2+(y>>1))*size/2+(x>>1);
          if (sum>result[r]) result[r]=sum;
        }
      }
      return result;
    };
  }
  function dense(n,m,relu) {
    const w=take(n*m), bias=take(m), result=new Float32Array(m);
    return image => {
      let k=0;
      for (let i=0;i<m;i++) {
        let sum=bias[i];
        for (let j=0;j<n;j++) sum+=w[k++]*image[j];
        result[i]=relu ? Math.max(0,sum) : sum;
      }
      return result;
    };
  }
  const layers=[conv(28,1,8),conv(14,8,16),dense(784,48,true),dense(48,10,false)];
  return image => {
    const logits=layers.reduce((a,layer)=>layer(a),image);
    const best=Math.max(...logits);
    return {digit:logits.indexOf(best), score:1/logits.reduce((s,v)=>s+Math.exp(v-best),0)};
  };
}

// Centre a separated digit by ink mass in the same 28x28 format as training.
function normalize(mask,w,x0,x1,y0,y1) {
  const scale=Math.min(20/(x1-x0+1),20/(y1-y0+1));
  let mass=0,sx=0,sy=0;
  for (let y=y0;y<=y1;y++) for (let x=x0;x<=x1;x++) {
    if (mask[y*w+x]) { mass++; sx+=x; sy+=y; }
  }
  const output=new Float32Array(784);
  const cx=sx/mass, cy=sy/mass;
  for (let j=0;j<28;j++) for (let i=0;i<28;i++) {
    let coverage=0;
    for (const dy of [-.33,0,.33]) for (const dx of [-.33,0,.33]) {
      const x=Math.round(cx+(i+dx-13.5)/scale), y=Math.round(cy+(j+dy-13.5)/scale);
      if (x>=x0 && x<=x1 && y>=y0 && y<=y1 && mask[y*w+x]) coverage++;
    }
    output[j*28+i]=coverage/9;
  }
  return output;
}

// Blue ink on the daily form often crosses the printed underline.
// Suppress the preceding row and re-run with different contrast cutoffs.
function inkTrial({data,width:w,height:h}, predict,threshold,cut) {
  const mask=new Uint8Array(w*h), cols=new Uint16Array(w);
  const top=Math.round(h*cut);
  for(let i=top*w;i<mask.length;i++) {
    const j=i*4;
    const blue=data[j+2]-data[j+1];
    if(blue>=8 && data[j+2]-data[j]>0 && data[j+1]<threshold) {
      mask[i]=1;
      cols[i%w]++;
    }
  }
  const runs=[];
  for(let x=0;x<w;x++){
    if(cols[x]<3) continue;
    const start=x;
    while(x<w && cols[x]>=3)x++;
    if(x-start<4)continue;
    const collect=(a,b)=>{
      let y0=h,y1=-1,count=0;
      for(let i=a;i<=b;i++) for(let y=top;y<h;y++) if(mask[y*w+i]){
        y0=Math.min(y0,y);y1=Math.max(y1,y);count++;
      }
      if(y1-y0<19 || count<85)return;
      if(b-a>1.42*(y1-y0)){
        let split=0,min=Infinity;
        for(let i=Math.ceil(a+(b-a)*.26);i<b-(b-a)*.26;i++){
          const cost=cols[i]+cols[i-1]+cols[i+1]+Math.abs((b+a)/2-i)*.7;
          if(cost<min) {split=i;min=cost}
        }
        if(min<(y1-y0)*1.3){
          collect(a,split-1);collect(split,b);return;
        }
      }
      runs.push([a,b,y0,y1]);
    };
    collect(start,x-1);
  }
  if(!runs.length || runs.length>4)return null;
  let text='',score=1;
  for(const [x0,x1,y0,y1] of runs){
    const result=predict(normalize(mask,w,x0,x1,y0,y1));
    score=Math.min(score,result.score);
    text+=result.digit;
  }
  return {text,score};
}

export function readInk(image,predict) {
  const votes=new Map();
  for(const threshold of [88,98,108]) for(const cut of [.24,.30]){
    const guess=inkTrial(image,predict,threshold,cut);
    if(!guess || guess.score<.96 || /^0\d/.test(guess.text))continue;
    votes.set(guess.text,(votes.get(guess.text)||0)+1);
  }
  if(votes.size!==1)return null;
  const [[text,n]]=votes;
  return n>=4?text:null;
}

export function readRow({data,width:w,height:h}, predict) {
  const gray=new Uint8Array(w*h);
  // Smooth local paper brightness to tolerate a shadow on one side of a row.
  const paper=new Uint8Array(w);
  for (let i=0;i<gray.length;i++) {
    gray[i]=(data[4*i]+2*data[4*i+1]+data[4*i+2])/4;
    paper[i%w]=Math.max(paper[i%w],gray[i]);
  }
  const mask=new Uint8Array(w*h);
  const columns=new Uint16Array(w);
  for (let y=3;y<h-3;y++) {
    let n=0;
    for (let x=3;x<w-3;x++) {
      if (gray[y*w+x]<paper[x]*.73) { mask[y*w+x]=1; n++; }
    }
    if (n>w*.68) mask.fill(0,y*w,y*w+w);
  }
  for (let x=0;x<w;x++) {
    for (let y=0;y<h;y++) columns[x]+=mask[y*w+x];
    if (columns[x]>h*.82 && (x<w*.10 || x>w*.90)) columns[x]=0;
  }
  const runs=[];
  for (let x=0;x<w;++x) {
    if (!columns[x]) continue;
    const start=x;
    while (x<w && columns[x]) x++;
    const end=x-1;
    let top=h,bottom=-1,pixels=0;
    for (let i=start;i<=end;i++) for (let y=0;y<h;y++) {
      if (mask[y*w+i]) { pixels++; top=Math.min(top,y); bottom=Math.max(bottom,y); }
    }
    if (pixels<5) continue;
    if (bottom-top<h*.14 || end-start>1.23*(bottom-top+1) || pixels<18 ||
        top<=3 || bottom>=h-4 || start<=3 || end>=w-4) return null;
    runs.push([start,end,top,bottom]);
  }
  if (!runs.length || runs.length>4) return null;
  let text='';
  for (const run of runs) {
    const digit=predict(normalize(mask,w,...run));
    if (digit.score<.90) return null;
    text+=digit.digit;
  }
  return text;
}
