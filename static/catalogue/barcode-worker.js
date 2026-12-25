// Use local assets only. The caller transfers one pixel buffer at a time.
importScripts("/static/vendor/zxing-wasm-reader-3.1.9.js");
ZXingWASM.prepareZXingModule({
  overrides: {locateFile: () => "/static/vendor/zxing-wasm-reader-3.1.9.wasm"},
  fireImmediately: true,
}).then(() => postMessage({ready:true})).catch(() => postMessage({failed:true}));

async function read(image, thorough) {
  return ZXingWASM.readBarcodes(image, {
      formats:["UPCA", "UPCE", "EAN13", "EAN8"],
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
      const format = {EAN13:"ean_13", EAN8:"ean_8", UPCA:"upc_a", UPCE:"upc_e"}[r.format];
      return r.format === "UPCE" && r.text.length === 13
        ? {rawValue:r.text, format:"ean_13"} : {rawValue:r.text, format};
    });
    postMessage({codes});
  } catch { postMessage({failed:true}); }
};
