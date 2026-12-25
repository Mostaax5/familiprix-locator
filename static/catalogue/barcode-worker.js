// Use local assets only. The caller transfers one pixel buffer at a time.
importScripts("/static/vendor/zxing-wasm-reader-3.1.9.js");
ZXingWASM.prepareZXingModule({
  overrides: {locateFile: () => "/static/vendor/zxing-wasm-reader-3.1.9.wasm"},
  fireImmediately: true,
}).then(() => postMessage({ready:true})).catch(() => postMessage({failed:true}));

self.onmessage = async ({data}) => {
  try {
    const results = await ZXingWASM.readBarcodes(data.image, {
      formats:["UPCA", "UPCE", "EAN13", "EAN8"],
      tryHarder:data.thorough, tryRotate:true, tryInvert:data.thorough,
      minLineCount:2, maxNumberOfSymbols:3,
    });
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
