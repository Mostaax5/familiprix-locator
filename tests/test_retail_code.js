const assert = require('node:assert/strict');
global.window = global;
require('../static/catalogue/retail-code.js');
const {parse} = window.RetailCode;
assert.equal(parse('0063848907665','ean_13'),'063848907665');
assert.equal(parse('063848907665','upc_a'),'063848907665');
assert.equal(parse('063848907666','upc_a'),'');
assert.equal(parse('000000000000'),'');
assert.equal(parse('1234'),'');
assert.equal(parse('063848907665','qr_code'),'');
assert.equal(parse('04252614','upc_e'),'042100005264');
assert.equal(parse('01234565','upc_e'),'012345000065');
assert.equal(parse('01234565','ean_8'),'01234565');
assert.equal(parse('4006381333931','code_128'),'4006381333931');
assert.equal(parse('0063848907665','CODE_128'),'063848907665');
assert.equal(parse('063848907665','code_128'),'063848907665');
assert.equal(parse('10012345678902','code_128'),'10012345678902');
for (const invalid of ['4006381333932','01234565','123456',' 4006381333931','SKU4006381333931','000000000000']) {
  assert.equal(parse(invalid,'code_128'),'');
}
