import "./retail-code.js";

let library;
function localReader() {
  if (!library) library = new Promise((resolve, reject) => {
    if (window.ZXing) return resolve(window.ZXing);
    const script = document.createElement("script");
    script.src = "/static/vendor/zxing-library-0.21.3.min.js";
    script.onload = () => resolve(window.ZXing);
    script.onerror = () => { library = null; reject(new Error("decoder")); };
    document.head.append(script);
  });
  return library.then(z => {
    const reader = new z.MultiFormatReader();
    const hints = new Map();
    hints.set(z.DecodeHintType.POSSIBLE_FORMATS, ["EAN_13","EAN_8","UPC_A","UPC_E"].map(k => z.BarcodeFormat[k]));
    reader.setHints(hints);
    return reader;
  });
}

async function nativeReader() {
  try {
    if (!window.BarcodeDetector) return null;
    const supported = await BarcodeDetector.getSupportedFormats();
    const formats = ["ean_13","ean_8","upc_a","upc_e"].filter(f => supported.includes(f));
    return formats.length ? new BarcodeDetector({formats}) : null;
  } catch { return null; }
}

async function camera() {
  const facingMode = {ideal: "environment"};
  try {
    return await navigator.mediaDevices.getUserMedia({audio:false, video:{
      facingMode, width:{ideal:1920}, height:{ideal:1080}, advanced:[{focusMode:"continuous"}],
    }});
  } catch (error) {
    if (!["OverconstrainedError","NotFoundError","TypeError"].includes(error.name)) throw error;
    return navigator.mediaDevices.getUserMedia({audio:false,video:{facingMode}});
  }
}

// Read a narrow band at native resolution. Alternate orientations without
// allocating a full-resolution bitmap or opening a second stream.
function decoder() {
  const canvas = document.createElement("canvas");
  const ctx = canvas.getContext("2d", {willReadFrequently:true});
  return (reader, image, step) => {
    const w = image.videoWidth || image.naturalWidth, h = image.videoHeight || image.naturalHeight;
    const rotate = step % 4 === 3;
    const width = rotate ? h : w, height = rotate ? w : h;
    const scale = Math.min(1, 1440 / width);
    const target = Math.round(width * scale);
    if (canvas.width !== target) canvas.width = target;
    if (canvas.height !== 144) canvas.height = 144;
    const center = [0.5,0.40,0.60,0.5][step % 4];
    ctx.save();
    ctx.fillStyle = "white";
    ctx.fillRect(0,0,target,144);
    ctx.translate(target/2,72);
    if (rotate) ctx.rotate(Math.PI/2);
    ctx.scale(scale,scale);
    ctx.drawImage(image, -w/2, -height*center + (rotate ? (height-h)/2 : 0));
    ctx.restore();
    const z = window.ZXing;
    const src = new z.HTMLCanvasElementLuminanceSource(canvas);
    try {
      return window.RetailCode.zxing(reader.decodeWithState(new z.BinaryBitmap(new z.HybridBinarizer(src))));
    } catch { return ""; }
    finally { reader.reset(); }
  };
}

function readNative(results) {
  return [...new Set(results.map(r => window.RetailCode.parse(r.rawValue, r.format)).filter(Boolean))];
}

export async function scanPhoto(file) {
  const image = new Image();
  const url = URL.createObjectURL(file);
  try {
    image.src = url;
    await image.decode();
    const valuesFound = await Promise.race([
      nativeReader().then(async native => native ? readNative(await native.detect(image)) : []).catch(() => []),
      new Promise(resolve => setTimeout(() => resolve([]), 500)),
    ]);
    if (valuesFound.length > 1) throw new Error("multiple");
    if (valuesFound.length) return valuesFound[0];
    const reader = await localReader(), read = decoder();
    const values = new Set([0,1,2,3].map(step => read(reader,image,step)).filter(Boolean));
    if (values.size > 1) throw new Error("multiple");
    return [...values][0] || "";
  } finally { URL.revokeObjectURL(url); }
}

export function startScanner(video, onCode, onStatus, onTrack = () => {}) {
  let stopped = false, stream, timer, idle, native, reader, step = 0;
  let detecting = false, lastLocal = -Infinity, multipleUntil = 0;
  const read = decoder();
  function stop() {
    stopped = true;
    clearTimeout(timer);
    clearTimeout(idle);
    document.removeEventListener("visibilitychange", visibility);
    if (stream) {
      stream.getTracks().forEach(t => t.stop());
      if (video.srcObject === stream) video.srcObject = null;
    }
  }
  function fail(message) {
    if (stopped) return;
    stop();
    onStatus(message, true);
  }
  function visibility() {
    if (document.hidden) fail("Caméra arrêtée.");
  }
  function accept(code) {
    if (!code || stopped || performance.now() < multipleUntil) return;
    stop();
    onCode(code);
  }
  function frame() {
    if (stopped) return;
    const now = performance.now();
    if (video.readyState >= 2 && video.videoWidth) {
      if (native && !detecting) {
        detecting = true;
        native.detect(video).then(results => {
          if (stopped) return;
          const values = readNative(results);
          if (values.length > 1) {
            multipleUntil = performance.now() + 550;
            onStatus("Plusieurs codes visibles. Isolez un seul produit.");
          } else accept(values[0]);
        }).catch(() => { native = null; }).finally(() => { detecting = false; });
      }
      if (reader && now >= multipleUntil && now - lastLocal >= (native ? 145 : 85)) {
        lastLocal = now;
        try { accept(read(reader, video, step++)); } catch { /* Frame not ready. */ }
      }
    }
    if (!stopped) timer = setTimeout(frame, native ? 65 : 45);
  }
  document.addEventListener("visibilitychange", visibility);
  idle = setTimeout(() => fail("Caméra en veille."), 45000);
  if (!navigator.mediaDevices?.getUserMedia) {
    fail("Caméra indisponible. Utilisez une photo ou le numéro imprimé.");
    return stop;
  }
  void nativeReader().then(value => { native = value; });
  void localReader().then(value => { reader = value; }).catch(() => {
    if (!native) fail("Lecteur indisponible. Réessayez.");
  });
  void camera().then(async media => {
    stream = media;
    if (stopped || document.hidden) return stop();
    video.muted = true;
    video.playsInline = true;
    video.srcObject = media;
    const track = media.getVideoTracks()[0];
    track.addEventListener?.("ended", () => fail("Caméra déconnectée."));
    onTrack(track);
    await video.play();
    if (stopped) return;
    onStatus("Cadrez un seul code-barres.");
    frame();
  }).catch(error => fail(error.name === "NotAllowedError"
    ? "Accès à la caméra refusé. Utilisez une photo ou le numéro imprimé."
    : "Caméra indisponible. Utilisez une photo ou le numéro imprimé."));
  return stop;
}
