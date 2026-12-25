// Keep UPC-E distinct from EAN-8: only a decoder knows the symbology.
(function (root) {
  function expandUpce(code) {
    if (!/^[01]\d{7}$/.test(code)) return '';
    const [system, a, b, c, d, e, tail, check] = code;
    let body;
    if (tail <= '2') body = a + b + tail + '0000' + c + d + e;
    else if (tail === '3') body = a + b + c + '00000' + d + e;
    else if (tail === '4') body = a + b + c + d + '00000' + e;
    else body = a + b + c + d + e + '0000' + tail;
    return system + body + check;
  }

  function parse(value, format = '') {
    let code = String(value || '').trim();
    const kind = String(format).toLowerCase();
    const lengths = {upc_a: 12, upc_e: 8, ean_8: 8, ean_13: 13, itf: 14};
    // Store shelf labels can encode a full GTIN as Code 128. Only accept a
    // plain number, never an identifier extracted from a longer label.
    if (kind === 'code_128') {
      if (code !== value || code.length < 12) return '';
    } else if (kind && lengths[kind] !== code.length) return '';
    if (kind === 'upc_e') code = expandUpce(code);
    if (!/^(?:\d{8}|\d{12,14})$/.test(code) || /^0+$/.test(code)) return '';
    let sum = 0;
    for (let i = 0; i < code.length; i++) {
      sum += Number(code[code.length - i - 1]) * (i % 2 ? 3 : 1);
    }
    if (sum % 10) return '';
    return code.length === 13 && code.startsWith('0') ? code.slice(1) : code;
  }

  function zxing(result) {
    const kind = root.ZXing.BarcodeFormat[result?.getBarcodeFormat?.()];
    return parse(result?.getText?.(), kind);
  }
  root.RetailCode = {parse, zxing};
})(typeof window === 'undefined' ? self : window);
