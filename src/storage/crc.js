// Pure JS IEEE 802.3 CRC-32 checksum calculation (zero native addons)
const IEEE_POLY = 0xedb88320;
const INITIAL_XOR = 0xffffffff;
const LOOKUP = new Uint32Array(256);

for (let slot = 0; slot < 256; slot++) {
  let rem = slot;
  for (let bit = 0; bit < 8; bit++) {
    rem = (rem & 1) ? (IEEE_POLY ^ (rem >>> 1)) : (rem >>> 1);
  }
  LOOKUP[slot] = rem >>> 0;
}

export function crc32(input) {
  const bytes = typeof input === 'string' ? Buffer.from(input, 'utf8') : input;
  let state = INITIAL_XOR;
  for (let pos = 0; pos < bytes.length; pos++) {
    state = LOOKUP[(state ^ bytes[pos]) & 0xff] ^ (state >>> 8);
  }
  return (state ^ INITIAL_XOR) >>> 0;
}

export function crc32Hex(input) {
  return crc32(input).toString(16).padStart(8, '0');
}


export function verifyCrc32(payload, expected) {
  return crc32(payload) === (expected >>> 0);
}
