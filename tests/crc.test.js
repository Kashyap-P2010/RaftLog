import test from 'node:test';
import assert from 'node:assert/strict';
import { crc32, crc32Hex } from '../src/storage/crc.js';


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
