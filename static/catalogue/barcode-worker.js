// Use local assets only. The caller transfers one pixel buffer at a time.
importScripts("/static/vendor/zxing-wasm-reader-3.1.9.js");
importScripts("./retail-code.js");
ZXingWASM.prepareZXingModule({
  overrides: {locateFile: () => "/static/vendor/zxing-wasm-reader-3.1.9.wasm"},
  fireImmediately: true,
}).then(() => postMessage({ready:true})).catch(() => postMessage({failed:true}));

async function read(image, thorough) {
  return ZXingWASM.readBarcodes(image, {
      formats:["UPCA", "UPCE", "EAN13", "EAN8", "Code128"],
      tryHarder:thorough, tryRotate:true, tryInvert:thorough,
      minLineCount:2, maxNumberOfSymbols:3,
  });
}

// The strongest gradients perpendicular to the bars give the direction in
// which to sample a scan line. Sparse sampling keeps this off the hot path.
function stripeAngle({data,width:w,height:h}) {
  let xx = 0, yy = 0, xy = 0;
  for (let y = Math.floor(h * .22); y < h * .78; y += 4) {
    for (let x = Math.floor(w * .09); x < w * .91; x += 3) {
      const i = (y*w + x)*4 + 1;
      const dx = data[i+4] - data[i-4], dy = data[i+w*4] - data[i-w*4];
      xx += dx*dx;
      yy += dy*dy;
      xy += dx*dy;
    }
  }
  if (xx + yy < w*h*2) return null;
  return Math.atan2(2*xy, xx-yy)/2;
}

// Re-sample only the central band. A mild high-pass filter restores edge
// contrast on soft labels without changing the digits or the checksum rules.
function stripe(image, angle, amount) {
  const {width:w, height:h, data} = image;
  const cos = Math.cos(angle), sin = Math.sin(angle);
  const width = Math.ceil(Math.abs(cos)*w + Math.abs(sin)*h);
  const height = Math.min(96, h);
  const band = new ImageData(width,height);
  const row = new Uint8ClampedArray(width);
  for (let y=0; y<height; y++) {
    let sx = w/2 - width/2*cos - (y-height/2)*sin;
    let sy = h/2 - width/2*sin + (y-height/2)*cos;
    for (let x=0; x<width; x++, sx+=cos, sy+=sin) {
      const px = Math.floor(sx), py = Math.floor(sy);
      const i = 4*(py*w + px);
      row[x] = px<0 || py<0 || px>=w || py>=h ? 255 :
        (data[i] + data[i+1]*2 + data[i+2]) >> 2;
    }
    for (let x=0; x<width; x++) {
      const i = (y*width+x)*4, v = row[x];
      const edge = x>0 && x+1<width ? 2*v-row[x-1]-row[x+1] : 0;
      band.data[i] = band.data[i+1] = band.data[i+2] = v + amount*edge;
      band.data[i+3] = 255;
    }
  }
  return band;
}

// Dense Code 128 shelf labels can have gaps narrower than a camera pixel.
// Try a few edge gains on scan lines with repeated light/dark transitions.
// ZXing still decodes the bars, including the Code 128 symbol checksum.
let labelReader;
function shelfLabels({width:w, height:h, data}, photo) {
  if (!labelReader) {
    if (!self.ZXing) importScripts("/static/vendor/zxing-library-0.21.3.min.js");
    labelReader = new ZXing.Code128Reader();
  }
  const seen = new Map(), confirmed = new Set();
  const row = new Uint8Array(w);
  let attempts = 0;
  const stride = photo ? Math.max(4, Math.floor(h/200)) : 8;
  const bits = new ZXing.BitArray(w*3);
  for (let k=0; k*stride<h && attempts<(photo ? 48 : 18); k++) {
    const y = Math.floor(h/2) + (k%2 ? 1 : -1)*Math.ceil(k/2)*stride;
    if (y<0 || y>=h) continue;
    let direction = 0, transitions = 0;
    for (let x=0, i=4*y*w; x<w; x++, i+=4) {
      row[x] = (77*data[i]+150*data[i+1]+29*data[i+2]+128)>>8;
      const diff = row[x]-row[x-1];
      if (Math.abs(diff)>10 && Math.sign(diff)!==direction) {
        direction = Math.sign(diff);
        transitions++;
      }
    }
    if (transitions<48) continue;
    attempts++;
    for (const [gain,threshold] of [[0.5,105],[2,95],[1,100],[3,100],[0.5,115],[1.5,125],[0.5,100],[1,110]]) {
      bits.clear();
      let last = 255;
      // Interpolate edges before thresholding so a thin bar need not round
      // to a whole camera pixel. Never repair a digit by guessing its value.
      for (let x=1; x<w-1; x++) {
        const v = row[x]+gain*(2*row[x]-row[x-1]-row[x+1]);
        if (2*last+v < 3*threshold) bits.set(3*x-2);
        if (last+2*v < 3*threshold) bits.set(3*x-1);
        if (v < threshold) bits.set(3*x);
        last = v;
      }
      let raw;
      try { raw = labelReader.decodeRow(y,bits).getText(); } catch { continue; }
      const code = RetailCode.parse(raw,"code_128");
      if (!code) continue;
      if (seen.has(code) && seen.get(code)!==y) confirmed.add(code);
      seen.set(code,y);
      break;
    }
    if (confirmed.size && !photo) break;
  }
  return Array.from(confirmed,rawValue => ({rawValue,format:"code_128"}));
}

function centered(position, width, visible) {
  const xs = Object.values(position).map(point => point.x);
  const left = Math.min(...xs), right = Math.max(...xs);
  return left < width/2 && right > width/2 && right-left >= visible*.62 &&
    Math.abs(left+right-width) <= visible*.5;
}

self.onmessage = async ({data}) => {
  try {
    const {pixels,width,height,visible,enhance} = data;
    const image = new ImageData(pixels, width, height);
    let results = await read(image, data.thorough);
    if (visible) {
      // A narrow zoom crop may truncate the guard bars. Never accept a
      // product that only appeared in the extra margin around the target.
      results = results.filter(r => centered(r.position,image.width,visible));
    } else if (!results.length && enhance) {
      const angle = stripeAngle(image);
      if (angle !== null) {
        results = await read(stripe(image, angle, enhance===1 ? 0 : 1.5),true);
      }
    }
    const codes = results.filter(r => r.isValid).map(r => {
      // ZXing-C++ reports UPC-E expanded as 13 digits with the compressed
      // number in extra. Avoid treating those eight digits as an EAN-8.
      const format = {EAN13:"ean_13", EAN8:"ean_8", UPCA:"upc_a", UPCE:"upc_e",Code128:"code_128"}[r.format];
      return r.format === "UPCE" && r.text.length === 13
        ? {rawValue:r.text, format:"ean_13"} : {rawValue:r.text, format};
    }).filter(code => code.format && RetailCode.parse(code.rawValue,code.format));
    if (!codes.length && !visible && (data.photo || enhance)) {
      codes.push(...shelfLabels(image,data.photo));
    }
    postMessage({codes});
  } catch { postMessage({failed:true}); }
};
