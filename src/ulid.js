const ALPHABET = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
const PATTERN = /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/;

/**
 * Makes a new ULID: 10 characters of time, then 16 random characters.
 */
export function ulid() {
    let time = Date.now();
    let text = '';

    for (let i = 0; i < 10; i++) {
        text = ALPHABET[time % 32] + text;
        time = Math.floor(time / 32);
    }

    // 256 is a multiple of 32, thus each character has the same probability.
    for (const byte of crypto.getRandomValues(new Uint8Array(16))) {
        text += ALPHABET[byte % 32];
    }

    return text;
}

/**
 * Accepts only the canonical form: 26 capital Crockford base32 characters.
 */
export function isUlid(value) {
    return typeof value === 'string' && PATTERN.test(value);
}
