import { describe, expect, it } from 'vitest';
import { isUlid, ulid } from '../src/index.js';

const ALPHABET = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';

describe('ulid()', () => {
    it('makes valid, unique ULIDs', () => {
        const ulids = Array.from({ length: 10_000 }, () => ulid());

        expect(ulids.every((value) => isUlid(value))).toBe(true);
        expect(new Set(ulids).size).toBe(ulids.length);
    });

    it('starts with the current time', () => {
        const before = Date.now();
        const time = [...ulid().slice(0, 10)].reduce((total, character) => total * 32 + ALPHABET.indexOf(character), 0);

        expect(time).toBeGreaterThanOrEqual(before);
        expect(time).toBeLessThanOrEqual(Date.now());
    });
});

describe('isUlid()', () => {
    it('accepts only the canonical form', () => {
        expect(isUlid('01M6DPH31JQ5FH3FPGSX0YKF5X')).toBe(true);
        expect(isUlid('01m6dph31jq5fh3fpgsx0ykf5x')).toBe(false); // small letters
        expect(isUlid('81M6DPH31JQ5FH3FPGSX0YKF5X')).toBe(false); // first character after 7
        expect(isUlid('01M6DPH31JQ5FH3FPGSX0YKF5')).toBe(false); // 25 characters
        expect(isUlid('01M6DPH31JQ5FH3FPGSX0YKF5I')).toBe(false); // I is not in the alphabet
        expect(isUlid(42)).toBe(false);
    });
});
