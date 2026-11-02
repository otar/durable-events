import { describe, expect, it } from 'vitest';
import { ulid } from '../src/index.js';

const ALPHABET = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';

describe('ulid()', () => {
    it('makes valid ULIDs in ascending order', () => {
        const ulids = Array.from({ length: 10_000 }, () => ulid());

        expect(ulids.every((value) => /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/.test(value))).toBe(true);
        expect(new Set(ulids).size).toBe(ulids.length);
        expect([...ulids].sort()).toEqual(ulids);
    });

    it('starts with the current time', () => {
        const before = Date.now();
        const time = [...ulid().slice(0, 10)].reduce((total, character) => total * 32 + ALPHABET.indexOf(character), 0);

        expect(time).toBeGreaterThanOrEqual(before);
        expect(time).toBeLessThanOrEqual(Date.now());
    });
});
