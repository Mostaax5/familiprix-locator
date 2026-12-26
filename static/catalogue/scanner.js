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
    hints.set(z.DecodeHintType.POSSIBLE_FORMATS, ["EAN_13","EAN_8","UPC_A","UPC_E","CODE_128"].map(k => z.BarcodeFormat[k]));
    reader.setHints(hints);
    return reader;
  });
}

async function nativeReader() {
  try {
    if (!window.BarcodeDetector) return null;
    const supported = await BarcodeDetector.getSupportedFormats();
    const formats = ["ean_13","ean_8","upc_a","upc_e","code_128"].filter(f => supported.includes(f));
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

// One worker, at most one frame in flight, reused between consecutive scans.
let worker, pending, idleTimer, ready = false;
function releaseWorker() {
  clearTimeout(idleTimer);
  worker?.terminate();
  worker = null;
  ready = false;
  pending?.(null);
  pending = null;
}

function warmReader() {
  if (!window.Worker || !window.WebAssembly || worker) return;
  try {
    worker = new Worker(new URL("./barcode-worker.js", import.meta.url));
    worker.onerror = releaseWorker;
    worker.onmessage = ({data}) => {
      if (data.failed) return releaseWorker();
      if (data.ready) ready = true;
      else {
        pending?.(readNative(data.codes));
        pending = null;
      }
      clearTimeout(idleTimer);
      idleTimer = setTimeout(releaseWorker, 30000);
    };
    idleTimer = setTimeout(releaseWorker, 12000);
  } catch { releaseWorker(); }
}

// Start loading the high-accuracy reader while the user reaches for the
// camera button.
warmReader();

function decodePixels(ctx, thorough, enhance = 0, visible = 0, photo = false) {
  if (!ready || pending) return Promise.resolve(null);
  const image = ctx.getImageData(0,0,ctx.canvas.width,ctx.canvas.height);
  return new Promise(resolve => {
    pending = resolve;
    clearTimeout(idleTimer);
    idleTimer = setTimeout(releaseWorker, thorough ? 3000 : 1200);
    const {width,height,data} = image;
    try { worker.postMessage({width,height,pixels:data,thorough,enhance,visible,photo}, [data.buffer]); }
    catch { releaseWorker(); }
  });
}

window.addEventListener("pagehide", releaseWorker);

// Use the visible rectangle as the target, including portrait video on a wide screen.
function pixels(video, zoom) {
  const width = video.videoWidth, height = video.videoHeight;
  const aspect = video.clientWidth / video.clientHeight || width / height;
  const w = Math.min(width, height * aspect) / zoom;
  const h = Math.min(height, width / aspect) / zoom;
  return {x:(width-w)/2, y:(height-h)/2, w, h};
}

// Work on a full-resolution scan line most of the time. Keep full-height
// passes for vertical and off-centre labels, and use one wider *worker only*
// pass for an otherwise centred barcode clipped at the edges by digital zoom.
function scanBand(video, rect, step, zoom) {
  if (step === 1 || step === 4) return rect;
  const h = Math.min(rect.h, Math.max(168,Math.min(300,rect.h*.5)));
  const w = step === 3 && zoom > 1 ? Math.min(video.videoWidth, rect.w*1.55) : rect.w;
  return {x:(video.videoWidth-w)/2,y:(video.videoHeight-h)/2,w,h};
}

function draw(ctx, image, rect, limit) {
  const {x,y,w,h} = rect;
  const scale = Math.min(1, limit / Math.max(w,h));
  const width = Math.max(1,Math.round(w * scale)), height = Math.max(1,Math.round(h * scale));
  if (ctx.canvas.width !== width) ctx.canvas.width = width;
  if (ctx.canvas.height !== height) ctx.canvas.height = height;
  ctx.fillStyle = "white";
  ctx.fillRect(0,0,width,height);
  // Avoid blending neighbouring bars when the zoom crop starts between pixels.
  ctx.drawImage(image,Math.round(x),Math.round(y),Math.round(w),Math.round(h),0,0,width,height);
  return ctx.canvas;
}

function cameraControls(video, track, change, stopped) {
  let caps = {};
  try { caps = track.getCapabilities?.() || {}; } catch {}
  let requested = 1, applied = 1, torch = false, updating = false, retry = false;
  const range = caps.zoom;
  function show() {
    const digital = Math.max(1,requested/applied);
    video.style.transform = "scale(" + digital + ")";
    change(digital);
  }
  async function apply() {
    // A browser can silently ignore an advanced constraint. Use only the
    // reported zoom for the lens, with a crop for any remaining magnification.
    show();
    if ((!range && !caps.torch && !caps.focusMode?.includes("continuous")) || !track.applyConstraints) return;
    if (updating) { retry = true; return; }
    updating = true;
    do {
      retry = false;
      const advanced = [];
      if (range) {
        const min = range.min ?? 1, max = range.max ?? requested;
        const target = Math.max(min, Math.min(max, requested));
        const step = range.step || 0;
        const zoom = step ? min + Math.floor((target-min)/step + 1e-6)*step : target;
        advanced.push({zoom});
      }
      if (caps.focusMode?.includes("continuous")) advanced.push({focusMode:"continuous"});
      if (caps.torch) advanced.push({torch});
      try { await track.applyConstraints({advanced}); }
      catch {
        // Some cameras reject combining torch, focus and zoom in one call.
        if (range && advanced.length > 1 && !stopped()) {
          try { await track.applyConstraints({advanced:[advanced[0]]}); } catch {}
        }
      }
      if (stopped()) return;
      try { applied = Number(track.getSettings?.().zoom) || 1; } catch { applied = 1; }
      show();
    } while (retry);
    updating = false;
  }
  return {
    hasTorch:Boolean(caps.torch),
    zoom(value) { requested = value; void apply(); },
    torch(value) { torch = value; void apply(); },
  };
}

// Fast first pass while the worker loads, or fallback on older browsers.
function decoder() {
  const canvas = document.createElement("canvas");
  const ctx = canvas.getContext("2d", {willReadFrequently:true});
  return (reader, image, step, photo = false) => {
    const w = image.videoWidth || image.naturalWidth || image.width;
    const h = image.videoHeight || image.naturalHeight || image.height;
    const rotate = photo ? step % 2 === 1 : step % 4 === 3;
    const width = rotate ? h : w, height = rotate ? w : h;
    const scale = Math.min(2, Math.max(1, 760/width), 1600/width);
    const target = Math.round(width * scale);
    if (canvas.width !== target) canvas.width = target;
    if (canvas.height !== 144) canvas.height = 144;
    const center = photo ? [0.5,0.25,0.75,0.125,0.875,0.375,0.625][step>>1] :
      [0.5,0.36,0.64,0.5][step % 4];
    ctx.save();
    ctx.fillStyle = "white";
    ctx.fillRect(0,0,target,144);
    ctx.translate(target/2,72);
    ctx.scale(scale,scale);
    if (rotate) ctx.rotate(Math.PI/2);
    ctx.drawImage(image, rotate ? -w*center : -w/2, rotate ? -h/2 : -h*center);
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
  warmReader();
  try {
    image.src = url;
    await image.decode();
    const native = nativeReader().then(async detector =>
      detector ? readNative(await detector.detect(image)) : []).catch(() => []);
    const reader = await localReader().catch(() => null), read = decoder();
    const values = new Set();
    const add = codes => {
      for (const code of codes || []) if (code) values.add(code);
      if (values.size > 1) throw new Error("multiple");
    };
    if (reader) add([0,1,2,3].map(step => read(reader,image,step,true)));
    add(await Promise.race([native,new Promise(resolve => setTimeout(resolve,250))]));
    // For difficult photos scan the entire frame at high resolution, including
    // rotated labels and corners. Bound the decoded pixel buffer on phones.
    const deadline = performance.now() + (values.size ? 100 : 2200);
    while (worker && (!ready || pending) && performance.now() < deadline)
      await new Promise(resolve => setTimeout(resolve,30));
    if (ready && !pending) {
      const ctx = document.createElement("canvas").getContext("2d",{willReadFrequently:true});
      const w = image.naturalWidth, h = image.naturalHeight;
      draw(ctx, image, {x:0,y:0,w,h}, Math.min(2800, Math.sqrt(3600000/(w*h))*Math.max(w,h)));
      add(await decodePixels(ctx,true,0,0,true));
    }
    if (!values.size && reader) {
      for (let i=4;i<14;i++) add([read(reader,image,i,true)]);
    }
    return [...values][0] || "";
  } finally { URL.revokeObjectURL(url); }
}

export function startScanner(video, onCode, onStatus, onControls) {
  let stopped = false, stream, timer, native, reader, step = 0, frameId;
  let playing = false, paused = false, previous = "", blocked = "";
  let detecting = false, multipleUntil = 0, zoom = 1, revision = 0, tick = 0;
  let lastFrame = -Infinity;
  // Keep separate buffers per crop. Resizing a canvas every frame churns
  // camera backing stores, particularly in WebKit.
  const buffers = new Map();
  const read = decoder();
  function pause() {
    paused = true;
    revision++;
    clearTimeout(timer);
    if (frameId != null) video.cancelVideoFrameCallback?.(frameId);
    frameId = null;
  }
  // Invalidate all outstanding native/worker reads before changing products.
  stop.pause = pause;
  stop.resume = (skipPrevious = false) => {
    if (stopped || !paused) return;
    blocked = skipPrevious ? previous : "";
    paused = false;
    multipleUntil = tick = 0;
    revision++;
    warmReader();
    if (playing) frame();
  };
  function stop() {
    stopped = true;
    pause();
    document.removeEventListener("visibilitychange", visibility);
    for (const ctx of buffers.values()) ctx.canvas.width = 0;
    buffers.clear();
    if (stream) {
      stream.getTracks().forEach(t => t.stop());
      if (video.srcObject === stream) {
        video.srcObject = null;
        video.style.transform = "";
      }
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
  function accept(codes, from) {
    if (stopped || paused || from !== revision || !codes?.length) return;
    if (codes.length > 1) {
      multipleUntil = performance.now() + 500;
      onStatus("Plusieurs codes visibles. Isolez un seul produit.");
      return;
    }
    if (!codes[0] || codes[0] === blocked || performance.now() < multipleUntil) return;
    previous = codes[0];
    pause();
    onCode(codes[0]);
  }
  function schedule() {
    // Use fresh camera frames, not a fixed 65–105 ms poll. A watchdog also
    // covers browsers which stop delivering video callbacks after rotation.
    if (video.requestVideoFrameCallback) {
      const id = frameId = video.requestVideoFrameCallback(() => {
        if (frameId !== id) return;
        clearTimeout(timer);
        frameId = null;
        frame();
      });
      timer = setTimeout(() => {
        video.cancelVideoFrameCallback?.(frameId);
        frameId = null;
        frame();
      }, 140);
    } else {
      timer = setTimeout(frame, 42);
    }
  }
  function frame() {
    if (stopped || paused) return;
    const from = revision;
    schedule();
    if (video.readyState < 2 || !video.videoWidth || !video.videoHeight || performance.now() < multipleUntil) return;
    const now = performance.now();
    if (now-lastFrame < 30) return;
    if (pending && (!native || detecting)) return;
    lastFrame = now;
    if (multipleUntil) {
      multipleUntil = 0;
      onStatus("Cadrez un seul code-barres.");
    }
    try {
      const rect = pixels(video,zoom);
      const pass = tick % 6;
      const band = ready ? scanBand(video,rect,pass,zoom) : rect;
      const wider = band.w > rect.w;
      const kind = wider ? "wide" : band === rect ? "full" : "strip";
      if (!buffers.has(kind)) {
        buffers.set(kind, document.createElement("canvas").getContext("2d",{willReadFrequently:true}));
      }
      const ctx = buffers.get(kind);
      const image = draw(ctx,video,band,band === rect ? 1440 : 1920);
      if (native && !detecting && !wider) {
        detecting = true;
        Promise.resolve().then(() => native.detect(image))
          .then(results => accept(readNative(results),from))
          .catch(() => { native = null; }).finally(() => { detecting = false; });
      }
      // Keep an occasional independent line scan for hard labels. Do not
      // stack two costly CPU reads on a frame or queue work behind a slow one.
      if (reader && (!ready || (!pending && tick % 12 === 10))) {
        const code = read(reader,image,step++);
        if (code) accept([code],from);
      } else if (ready && !pending) {
        const enhance = pass === 2 ? 1 : pass === 5 ? 2 : 0;
        const visible = wider ? image.width*rect.w/band.w : 0;
        void decodePixels(ctx, pass === 1 || wider, enhance, visible).then(values => accept(values,from));
      }
      tick++;
    } catch { /* A frame can be unavailable during rotation. */ }
  }
  document.addEventListener("visibilitychange", visibility);
  if (!navigator.mediaDevices?.getUserMedia) {
    fail("Caméra indisponible. Utilisez une photo ou le numéro imprimé.");
    return stop;
  }
  void nativeReader().then(value => { native = value; });
  warmReader();
  void localReader().then(value => { reader = value; }).catch(() => {
    if (!native && !worker) fail("Lecteur indisponible. Réessayez.");
  });
  void camera().then(async media => {
    stream = media;
    if (stopped || document.hidden) return stop();
    video.muted = true;
    video.playsInline = true;
    video.srcObject = media;
    const track = media.getVideoTracks()[0];
    track.addEventListener?.("ended", () => fail("Caméra déconnectée."));
    onControls(cameraControls(video, track, value => {
      zoom = value;
      revision++;
      tick = 0;
      multipleUntil = 0;
    }, () => stopped));
    await video.play();
    if (stopped) return;
    playing = true;
    if (paused) return;
    onStatus("Cadrez un seul code-barres.");
    frame();
  }).catch(error => fail(error.name === "NotAllowedError"
    ? "Accès à la caméra refusé. Utilisez une photo ou le numéro imprimé."
    : "Caméra indisponible. Utilisez une photo ou le numéro imprimé."));
  return stop;
}
