const ALPHABET = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
const PATTERN = /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/;

let lastTime = -1;
let lastRandom = [];

/**
 * Makes a new ULID. The ULIDs of one isolate are in ascending order:
 * in the same millisecond, the random part increases by one.
 */
export function ulid() {
    const time = Date.now();

    if (time === lastTime) {
        increment(lastRandom);
    } else {
        lastTime = time;
        // 256 is a multiple of 32, thus each digit has the same probability.
        lastRandom = Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) => byte % 32);
    }

    return encodeTime(time) + lastRandom.map((digit) => ALPHABET[digit]).join('');
}

/**
 * Accepts only the canonical form: 26 capital Crockford base32 characters.
 */
export function isUlid(value) {
    return typeof value === 'string' && PATTERN.test(value);
}

function encodeTime(time) {
    let text = '';

    for (let i = 0; i < 10; i++) {
        text = ALPHABET[time % 32] + text;
        time = Math.floor(time / 32);
    }

    return text;
}

function increment(digits) {
    for (let i = digits.length - 1; i >= 0; i--) {
        if (digits[i] < 31) {
            digits[i]++;
            return;
        }

        digits[i] = 0;
    }

    throw new Error('durable-events: too many ULIDs in one millisecond.');
}
