/**
 * Pure TypeScript ISO/IEC 18004 QR Code matrix generator (Versions 1-8, Byte mode, ECC Level M).
 * Zero external dependencies so Vite bundle stays small and works completely offline.
 */
const VERSION_SPECS_M = [
    { version: 1, size: 21, totalCodewords: 26, ecPerBlock: 10, blocksG1: 1, dataG1: 16, blocksG2: 0, dataG2: 0, align: [] },
    { version: 2, size: 25, totalCodewords: 44, ecPerBlock: 16, blocksG1: 1, dataG1: 28, blocksG2: 0, dataG2: 0, align: [6, 18] },
    { version: 3, size: 29, totalCodewords: 70, ecPerBlock: 26, blocksG1: 1, dataG1: 44, blocksG2: 0, dataG2: 0, align: [6, 22] },
    { version: 4, size: 33, totalCodewords: 100, ecPerBlock: 18, blocksG1: 2, dataG1: 32, blocksG2: 0, dataG2: 0, align: [6, 26] },
    { version: 5, size: 37, totalCodewords: 134, ecPerBlock: 24, blocksG1: 2, dataG1: 43, blocksG2: 0, dataG2: 0, align: [6, 30] },
    { version: 6, size: 41, totalCodewords: 172, ecPerBlock: 16, blocksG1: 4, dataG1: 27, blocksG2: 0, dataG2: 0, align: [6, 34] },
    { version: 7, size: 45, totalCodewords: 196, ecPerBlock: 18, blocksG1: 4, dataG1: 31, blocksG2: 0, dataG2: 0, align: [6, 22, 38] },
    { version: 8, size: 49, totalCodewords: 242, ecPerBlock: 22, blocksG1: 2, dataG1: 38, blocksG2: 2, dataG2: 39, align: [6, 24, 42] },
];
const GF_EXP = new Uint8Array(512);
const GF_LOG = new Uint8Array(256);
(() => {
    let x = 1;
    for (let i = 0; i < 255; i += 1) {
        GF_EXP[i] = x;
        GF_LOG[x] = i;
        x <<= 1;
        if (x & 0x100)
            x ^= 0x11d;
    }
    for (let i = 255; i < 512; i += 1) {
        GF_EXP[i] = GF_EXP[i - 255];
    }
})();
function gfMul(a, b) {
    if (a === 0 || b === 0)
        return 0;
    return GF_EXP[GF_LOG[a] + GF_LOG[b]];
}
function rsGeneratorPoly(degree) {
    let poly = [1];
    for (let i = 0; i < degree; i += 1) {
        const next = new Array(poly.length + 1).fill(0);
        const factor = GF_EXP[i];
        for (let j = 0; j < poly.length; j += 1) {
            next[j] ^= poly[j];
            next[j + 1] ^= gfMul(poly[j], factor);
        }
        poly = next;
    }
    return poly;
}
function rsRemainder(data, ecLen) {
    const gen = rsGeneratorPoly(ecLen);
    const buf = [...data, ...new Array(ecLen).fill(0)];
    for (let i = 0; i < data.length; i += 1) {
        const coef = buf[i];
        if (coef !== 0) {
            for (let j = 0; j < gen.length; j += 1) {
                buf[i + j] ^= gfMul(gen[j], coef);
            }
        }
    }
    return buf.slice(data.length);
}
function bchRemainder(val, poly, polyDeg) {
    let rem = val;
    for (let bit = 31; bit >= polyDeg; bit -= 1) {
        if ((rem >>> bit) & 1) {
            rem ^= poly << (bit - polyDeg);
        }
    }
    return rem;
}
function formatBits(maskPattern) {
    // ECC Level M = 0b00
    const data = maskPattern & 0x7;
    const rem = bchRemainder(data << 10, 0x537, 10);
    return ((data << 10) | rem) ^ 0x5412;
}
export function versionBits(version) {
    const rem = bchRemainder(version << 12, 0x1f25, 12);
    return (version << 12) | rem;
}
function utf8Bytes(text) {
    if (typeof TextEncoder !== 'undefined') {
        return Array.from(new TextEncoder().encode(text));
    }
    const out = [];
    for (let i = 0; i < text.length; i += 1) {
        out.push(text.charCodeAt(i) & 0xff);
    }
    return out;
}
function encodeDataCodewords(bytes, spec) {
    const dataCap = spec.blocksG1 * spec.dataG1 + spec.blocksG2 * spec.dataG2;
    const bits = [];
    const pushBits = (val, len) => {
        for (let i = len - 1; i >= 0; i -= 1) {
            bits.push((val >>> i) & 1);
        }
    };
    pushBits(0b0100, 4); // Byte mode
    pushBits(bytes.length, 8); // Char count (versions 1-8)
    for (const b of bytes)
        pushBits(b, 8);
    const maxBits = dataCap * 8;
    const termLen = Math.min(4, maxBits - bits.length);
    pushBits(0, termLen);
    while (bits.length % 8 !== 0)
        bits.push(0);
    const codewords = [];
    for (let i = 0; i < bits.length; i += 8) {
        let cw = 0;
        for (let j = 0; j < 8; j += 1)
            cw = (cw << 1) | bits[i + j];
        codewords.push(cw);
    }
    let padIdx = 0;
    while (codewords.length < dataCap) {
        codewords.push(padIdx % 2 === 0 ? 0xec : 0x11);
        padIdx += 1;
    }
    return codewords;
}
function interleaveBlocks(dataCodewords, spec) {
    const dataBlocks = [];
    const ecBlocks = [];
    let offset = 0;
    for (let i = 0; i < spec.blocksG1; i += 1) {
        const blk = dataCodewords.slice(offset, offset + spec.dataG1);
        offset += spec.dataG1;
        dataBlocks.push(blk);
        ecBlocks.push(rsRemainder(blk, spec.ecPerBlock));
    }
    for (let i = 0; i < spec.blocksG2; i += 1) {
        const blk = dataCodewords.slice(offset, offset + spec.dataG2);
        offset += spec.dataG2;
        dataBlocks.push(blk);
        ecBlocks.push(rsRemainder(blk, spec.ecPerBlock));
    }
    const out = [];
    const maxDataLen = Math.max(spec.dataG1, spec.dataG2);
    for (let i = 0; i < maxDataLen; i += 1) {
        for (const blk of dataBlocks) {
            if (i < blk.length)
                out.push(blk[i]);
        }
    }
    for (let i = 0; i < spec.ecPerBlock; i += 1) {
        for (const ec of ecBlocks) {
            if (i < ec.length)
                out.push(ec[i]);
        }
    }
    return out;
}
function buildMatrixBase(spec) {
    const n = spec.size;
    const modules = Array.from({ length: n }, () => new Array(n).fill(false));
    const reserved = Array.from({ length: n }, () => new Array(n).fill(false));
    const setFn = (r, c, dark) => {
        if (r >= 0 && r < n && c >= 0 && c < n) {
            modules[r][c] = dark;
            reserved[r][c] = true;
        }
    };
    const placeFinder = (top, left) => {
        for (let r = -1; r <= 7; r += 1) {
            for (let c = -1; c <= 7; c += 1) {
                const rr = top + r;
                const cc = left + c;
                if (rr < 0 || rr >= n || cc < 0 || cc >= n)
                    continue;
                const inOuter = r === 0 || r === 6 || c === 0 || c === 6;
                const inCore = r >= 2 && r <= 4 && c >= 2 && c <= 4;
                const onBox = r >= 0 && r <= 6 && c >= 0 && c <= 6;
                setFn(rr, cc, onBox && (inOuter || inCore));
            }
        }
    };
    placeFinder(0, 0);
    placeFinder(0, n - 7);
    placeFinder(n - 7, 0);
    // Timing patterns
    for (let i = 8; i < n - 8; i += 1) {
        const dark = i % 2 === 0;
        if (!reserved[6][i])
            setFn(6, i, dark);
        if (!reserved[i][6])
            setFn(i, 6, dark);
    }
    // Alignment patterns
    for (const r of spec.align) {
        for (const c of spec.align) {
            if (reserved[r][c])
                continue;
            for (let dr = -2; dr <= 2; dr += 1) {
                for (let dc = -2; dc <= 2; dc += 1) {
                    const dark = Math.abs(dr) === 2 || Math.abs(dc) === 2 || (dr === 0 && dc === 0);
                    setFn(r + dr, c + dc, dark);
                }
            }
        }
    }
    // Dark module & format reserve
    setFn(4 * spec.version + 9, 8, true);
    for (let i = 0; i < 9; i += 1) {
        if (!reserved[8][i])
            reserved[8][i] = true;
        if (!reserved[i][8])
            reserved[i][8] = true;
    }
    for (let i = 0; i < 8; i += 1) {
        reserved[8][n - 1 - i] = true;
        if (i < 7)
            reserved[n - 1 - i][8] = true;
    }
    // Version info (>= 7)
    if (spec.version >= 7) {
        const vb = versionBits(spec.version);
        for (let i = 0; i < 18; i += 1) {
            const bit = ((vb >>> i) & 1) === 1;
            const a = Math.floor(i / 3);
            const b = n - 11 + (i % 3);
            setFn(a, b, bit);
            setFn(b, a, bit);
        }
    }
    return { modules, reserved };
}
function maskCond(mask, r, c) {
    switch (mask) {
        case 0: return (r + c) % 2 === 0;
        case 1: return r % 2 === 0;
        case 2: return c % 3 === 0;
        case 3: return (r + c) % 3 === 0;
        case 4: return (Math.floor(r / 2) + Math.floor(c / 3)) % 2 === 0;
        case 5: return ((r * c) % 2) + ((r * c) % 3) === 0;
        case 6: return (((r * c) % 2) + ((r * c) % 3)) % 2 === 0;
        default: return (((r + c) % 2) + ((r * c) % 3)) % 2 === 0;
    }
}
function placeDataAndMask(base, codewords, mask) {
    const n = base.modules.length;
    const grid = base.modules.map((row) => [...row]);
    let bitIdx = 0;
    const totalBits = codewords.length * 8;
    let upward = true;
    for (let col = n - 1; col >= 1; col -= 2) {
        if (col === 6)
            col = 5;
        for (let step = 0; step < n; step += 1) {
            const r = upward ? n - 1 - step : step;
            for (const c of [col, col - 1]) {
                if (base.reserved[r][c])
                    continue;
                let bit = false;
                if (bitIdx < totalBits) {
                    bit = ((codewords[bitIdx >>> 3] >>> (7 - (bitIdx & 7))) & 1) === 1;
                    bitIdx += 1;
                }
                grid[r][c] = bit !== maskCond(mask, r, c);
            }
        }
        upward = !upward;
    }
    const fmt = formatBits(mask);
    for (let i = 0; i < 15; i += 1) {
        const dark = ((fmt >>> i) & 1) === 1;
        if (i < 6)
            grid[i][8] = dark;
        else if (i < 8)
            grid[i + 1][8] = dark;
        else
            grid[n - 15 + i][8] = dark;
        if (i < 8)
            grid[8][n - 1 - i] = dark;
        else if (i < 9)
            grid[8][15 - i] = dark;
        else
            grid[8][14 - i] = dark;
    }
    return grid;
}
function penaltyScore(grid) {
    const n = grid.length;
    let score = 0;
    // Rule 1: consecutive runs >= 5
    for (let r = 0; r < n; r += 1) {
        let runR = 1;
        let runC = 1;
        for (let c = 1; c < n; c += 1) {
            if (grid[r][c] === grid[r][c - 1])
                runR += 1;
            else {
                if (runR >= 5)
                    score += runR - 2;
                runR = 1;
            }
            if (grid[c][r] === grid[c - 1][r])
                runC += 1;
            else {
                if (runC >= 5)
                    score += runC - 2;
                runC = 1;
            }
        }
        if (runR >= 5)
            score += runR - 2;
        if (runC >= 5)
            score += runC - 2;
    }
    // Rule 2: 2x2 blocks
    for (let r = 0; r < n - 1; r += 1) {
        for (let c = 0; c < n - 1; c += 1) {
            const v = grid[r][c];
            if (grid[r][c + 1] === v && grid[r + 1][c] === v && grid[r + 1][c + 1] === v) {
                score += 3;
            }
        }
    }
    // Rule 4: dark ratio
    let dark = 0;
    for (let r = 0; r < n; r += 1) {
        for (let c = 0; c < n; c += 1) {
            if (grid[r][c])
                dark += 1;
        }
    }
    const pct = (dark * 100) / (n * n);
    score += Math.floor(Math.abs(pct - 50) / 5) * 10;
    return score;
}
export function generateQrMatrix(text) {
    const bytes = utf8Bytes(text);
    const spec = VERSION_SPECS_M.find((s) => {
        const cap = s.blocksG1 * s.dataG1 + s.blocksG2 * s.dataG2;
        return bytes.length + 2 <= cap;
    }) ?? VERSION_SPECS_M[VERSION_SPECS_M.length - 1];
    const maxBytes = spec.blocksG1 * spec.dataG1 + spec.blocksG2 * spec.dataG2 - 2;
    const trimmed = bytes.slice(0, Math.max(0, maxBytes));
    const data = encodeDataCodewords(trimmed, spec);
    const codewords = interleaveBlocks(data, spec);
    const base = buildMatrixBase(spec);
    let bestGrid = placeDataAndMask(base, codewords, 0);
    let bestScore = penaltyScore(bestGrid);
    for (let mask = 1; mask < 8; mask += 1) {
        const candidate = placeDataAndMask(base, codewords, mask);
        const s = penaltyScore(candidate);
        if (s < bestScore) {
            bestScore = s;
            bestGrid = candidate;
        }
    }
    return bestGrid;
}
