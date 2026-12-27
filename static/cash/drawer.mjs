// Values and amounts are always integer Canadian cents.
export const VALUES = [10000, 5000, 2000, 1000, 500, 200, 100, 25, 10, 5];
export const ALL = [...VALUES, 50, 1].sort((a, b) => b - a);
export const ROLLS = {roll5:40, roll10:50, roll25:40, roll100:25, roll200:25};
export const rollKeys = Object.keys(ROLLS);
export function sheetOrder(lines=15, ascending=true) {
  const values=(lines===11 || lines===12 ? ALL : VALUES).slice();
  if (ascending) values.reverse();
  return lines===15 ? values.concat(rollKeys) : values.slice(0,lines);
}
// Keep each roll intact. Prefer withdrawing bills, then rolls, then loose change.
const units = [...ALL.slice(0,5), ...rollKeys.slice().reverse(), ...ALL.slice(5)];
export const face = key => key in ROLLS ? Number(key.slice(4)) : Number(key);
export const worth = key => face(key) * (ROLLS[key] ?? 1);
export const MAX_FLOAT = 1000000;
export const MAX_COUNT = 9999;
export const label = cents => cents >= 100 ? (cents / 100) + ' $' : cents + ' ¢';
export const unitLabel = key => (key in ROLLS ? 'Rouleau de ' : '') + label(face(key));
const cad = new Intl.NumberFormat('fr-CA', {style:'currency', currency:'CAD'});
export const money = cents => cad.format(cents / 100);

export function amount(raw) {
  const match = /^(\d{1,7})(?:[.,](\d{1,2}))?$/.exec(raw.trim());
  return match ? Number(match[1]) * 100 + Number((match[2] || '').padEnd(2,'0')) : null;
}

export function quantity(raw) {
  return /^\d{1,4}$/.test(raw) ? Number(raw) : null;
}

export function splitDrawer(counts, target) {
  if (!Number.isInteger(target) || target < 0 || target > MAX_FLOAT) throw new RangeError('float');
  const rows = units.map(key => {
    const count = counts[key] ?? 0;
    const value = worth(key);
    if (!Number.isInteger(count) || count < 0 || count > MAX_COUNT) throw new RangeError('quantity');
    return {key, value, count, subtotal:count * value};
  }).filter(row => row.count);
  const total = rows.reduce((sum, row) => sum + row.subtotal, 0);
  const result = {total, target, rows, difference:total - target};
  if (total < target) return {...result, state:'short'};
  if (!target || total === target) {
    for (const row of rows) {
      row.keep = target ? row.count : 0;
      row.remove = row.count - row.keep;
    }
    return {...result, state:'exact'};
  }

  // Find the smallest number of each large denomination needed in the float.
  // A simple greedy withdrawal fails e.g. $50 + 3 x $20, $50 to keep.
  function gcd(a,b) { return b ? gcd(b, a % b) : a; }
  const unit = rows.reduce((g, row) => gcd(g, row.value), 0);
  if (target % unit) return {...result, state:'exchange'};
  let left = target / unit;
  const reachable = new Uint8Array(left + 1);
  reachable[0] = 1;
  const choices = [];
  for (let i = rows.length - 1; i >= 0; --i) {
    const step = rows[i].value / unit;
    const used = choices[i] = new Uint16Array(left + 1);
    for (let sum = step; sum <= left; ++sum) {
      if (!reachable[sum] && reachable[sum-step] && used[sum-step] < rows[i].count) {
        used[sum] = used[sum-step] + 1;
        reachable[sum] = 1;
      }
    }
  }
  if (!reachable[left]) return {...result, state:'exchange'};
  rows.forEach((row, i) => {
    row.keep = choices[i][left];
    row.remove = row.count - row.keep;
    left -= row.keep * row.value / unit;
  });
  return {...result, state:'exact'};
}
