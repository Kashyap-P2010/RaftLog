// Pure JS IEEE 802.3 CRC-32 checksums and frame payload verification
const POLY = 0xedb88320;
const TABLE = new Uint32Array(256);

for (let i = 0; i < 256; i++) {
  let rem = i;
  for (let bit = 0; bit < 8; bit++) {
    rem = (rem & 1) ? (POLY ^ (rem >>> 1)) : (rem >>> 1);
  }
  TABLE[i] = rem >>> 0;
}


export function crc32(input, seed = 0) {
  const bytes = typeof input === 'string' ? Buffer.from(input, 'utf8') : input;
  let state = (seed ^ 0xffffffff) >>> 0;
  for (let i = 0; i < bytes.length; i++) {
    state = TABLE[(state ^ bytes[i]) & 0xff] ^ (state >>> 8);
  }
  return (state ^ 0xffffffff) >>> 0;
}

export function crc32Hex(input) {
  return crc32(input).toString(16).padStart(8, '0');
}

export function verifyCrc32(payload, expected) {
  if (typeof expected === 'string') {
    const parsed = Number.parseInt(expected, 16);
    if (Number.isNaN(parsed)) return false;
    return crc32(payload) === (parsed >>> 0);
  }
  return crc32(payload) === (expected >>> 0);
}
