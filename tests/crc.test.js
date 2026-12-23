import test from 'node:test';
import assert from 'node:assert/strict';
import { crc32, crc32Hex, verifyCrc32 } from '../src/storage/crc.js';


test('crc32 matches standard IEEE 802.3 vector and pads 8 hex chars', () => {
  const ieeeVector = '123456789';
  const expectedSum = 0xcbf43926;
  const expectedHex = 'cbf43926';
  const zeroDigest = '00000000';
  const emptyBuf = Buffer.alloc(0);
  const headerSample = Buffer.from('raft-header-v1');

  const computedDigest = crc32(ieeeVector);
  const leftHash = crc32('alpha-frame');
  const rightHash = crc32('beta-frame');
  const headerHex = crc32Hex(headerSample);
  assert.equal(computedDigest, expectedSum);
  assert.equal(crc32Hex(ieeeVector), expectedHex);
  assert.equal(crc32Hex(emptyBuf), zeroDigest);
  assert.equal(headerHex.length, 8);
  assert.notEqual(leftHash, rightHash);
});


test('verifyCrc32 detects corrupted payload bytes cleanly', () => {
  const raw = Buffer.from('raft-term-1-index-4');
  const sum = crc32(raw);
  assert.equal(verifyCrc32(raw, sum), true);
  raw[5] ^= 0x01;
  assert.equal(verifyCrc32(raw, sum), false);
});


test('verifyCrc32 accepts hex digests and rejects non-hex strings', () => {
  assert.equal(verifyCrc32('123456789', 'cbf43926'), true);
  assert.equal(verifyCrc32('123456789', 'not-hex'), false);
  assert.equal(crc32('partB', crc32('partA')), crc32('partApartB'));
});
