// A shelf front usually forms a long light-to-shadow edge. Sample three
// parts of the bay so a neighbouring display cannot supply the whole line.
(() => {
  function detect({width:w, height:h, data}) {
    const gray = new Uint8Array(w*h);
    for (let i=0;i<gray.length;i++) {
      gray[i] = (data[i*4]+2*data[i*4+1]+data[i*4+2])>>2;
    }
    const margin = Math.floor(w*0.12);
    const stride = w>=240 ? 2 : 1;
    const samples = Math.ceil((w-2*margin)/stride);
    const reach = Math.max(1, Math.round(h/240));
    const step = reach*w;
    const offsets = new Int32Array(w);
    const scores = new Float32Array(h);
    const slopes = new Float32Array(h);
    // Each rail may have its own tilt because of perspective.
    for (let tilt=-16;tilt<=16;tilt++) {
      for (let x=margin;x<w-margin;x+=stride) offsets[x] = x+Math.round((x-w/2)*tilt/80)*w;
      for (let y=Math.ceil(h*0.05);y<h-reach;y++) {
        let contrast=0, left=0, middle=0, right=0;
        for (let x=margin;x<w-margin;x+=stride) {
          const i = y*w+offsets[x];
          if (i<step || i>=gray.length-step) continue;
          const diff = gray[i-step]-gray[i+step];
          if (diff<=25) continue;
          contrast+=Math.min(115,diff);
          if (x<w*0.37) left++;
          else if (x<w*0.63) middle++;
          else right++;
        }
        const support = left+middle+right;
        if (support<samples*0.57 || middle<samples*0.18 ||
            Math.min(left,right)<samples*0.06) continue;
        const score = contrast*support/(samples*samples);
        if (score>scores[y]) {
          scores[y] = score;
          slopes[y] = tilt/80;
        }
      }
    }
    const peaks = [];
    for (let y=1;y<h-1;y++) {
      if (scores[y]>=26 && scores[y]>=scores[y-1] && scores[y]>scores[y+1]) peaks.push(y);
    }
    peaks.sort((a,b)=>scores[b]-scores[a]);
    const kept = [];
    for (const y of peaks) {
      if (scores[y]<scores[peaks[0]]*0.37 || kept.length===20) break;
      if (kept.every(other=>Math.abs(y-other)>h*0.05)) kept.push(y);
    }
    kept.sort((a,b)=>a-b);
    // Missing levels, short rails and mixed fixtures need an explicit choice.
    const uncertain = kept.length<2 || kept[0]>h*0.4 || kept.at(-1)<h*0.8 ||
      kept.some((y,i)=>scores[y]<45 || (i>0 && y-kept[i-1]>h*0.35));
    return {rows:kept.map(y=>Math.round(1000*y/h)), slopes:kept.map(y=>slopes[y]), uncertain};
  }

  // Compare image regions relative to each shelf, not raw pixel coordinates.
  // A difference is a reason to check a shelf, never a stock assertion.
  function signatures({width:w,height:h,data}, markers) {
    return markers.map((bottom,n)=>{
      const top = markers[n-1] || 0, result = [];
      for (let part=0;part<8;part++) {
        let count=0, r=0, g=0, b=0;
        for (let y=Math.floor((top+(bottom-top)*0.12)*h/1000);y<(bottom-(bottom-top)*0.1)*h/1000;y++) {
          for (let x=Math.floor(part*w/8);x<Math.floor((part+1)*w/8);x++) {
            const i = 4*(y*w+x);
            r+=data[i]; g+=data[i+1]; b+=data[i+2]; count++;
          }
        }
        result.push(...[r,g,b].map(v=>v/Math.max(1,count)));
      }
      return result;
    });
  }

  function changes(before,after) {
    const changed = [];
    if (before.length!==after.length) return null;
    before.forEach((row,n)=>{
      const deltas = row.map((value,i)=>Math.abs(value-after[n][i]));
      if (deltas.filter(d=>d>36).length>=4 || Math.max(...deltas)>90) changed.push(n+1);
    });
    return changed;
  }
  window.ShelfVision = {detect, signatures, changes};
})();
