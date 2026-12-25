// Front rails produce long, almost horizontal edges. Score contrast with
// coverage across the frame, not the short edges of individual packages.
(() => {
  function rails({width:w, height:h, data}) {
    const gray = new Uint8Array(w*h);
    for (let i=0;i<gray.length;i++) {
      gray[i] = (data[i*4]+2*data[i*4+1]+data[i*4+2])>>2;
    }
    const scores = new Float32Array(h);
    const margin = Math.floor(w*0.06);
    const step = Math.max(1, Math.round(h/280));
    for (let tilt=-8;tilt<=8;tilt++) {
      const offsets = new Int32Array(w);
      for (let x=0;x<w;x++) offsets[x] = Math.round((x-w/2)*tilt/80)*w + x;
      for (let y=Math.floor(h*0.055);y<h-step;y++) {
        let light=0, dark=0, up=0, down=0;
        for (let x=margin;x<w-margin;x++) {
          const i = y*w+offsets[x];
          if (i<step*w || i>=gray.length-step*w) continue;
          const diff = gray[i+step*w]-gray[i-step*w];
          if (diff>16) { light+=Math.min(100,diff); up++; }
          if (diff< -16) { dark+=Math.min(100,-diff); down++; }
        }
        const score = Math.max(light*up,dark*down)/((w-2*margin)**2);
        scores[y] = Math.max(scores[y],score);
      }
    }
    const peaks = [];
    for (let y=1;y<h-1;y++) {
      if (scores[y]>=11 && scores[y]>=scores[y-1] && scores[y]>scores[y+1]) peaks.push(y);
    }
    peaks.sort((a,b)=>scores[b]-scores[a]);
    const kept = [];
    for (const y of peaks) {
      if (scores[y]<scores[peaks[0]]*0.21) break;
      if (kept.every(other=>Math.abs(y-other)>h*0.052)) kept.push(y);
    }
    return kept.sort((a,b)=>a-b).map(y=>Math.round(1000*y/h));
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
  window.ShelfVision = {rails, signatures, changes};
})();
