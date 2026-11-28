// Exact 25 code points defined by Go's unicode.IsSpace / strings.TrimSpace:
// U+0009..U+000D, U+0020, U+0085, U+00A0, U+1680, U+2000..U+200A,
// U+2028, U+2029, U+202F, U+205F, U+3000.
// Unlike JS String.prototype.trim(), this preserves U+FEFF (BOM, fail-closed)
// and trims U+0085 (NEL) identically to Go, Java, C#, and Python.
function isGoSpaceCodeUnit(c: number): boolean {
  if (c <= 0x20) {
    return c === 0x20 || (c >= 0x09 && c <= 0x0d);
  }
  if (c < 0x85) {
    return false;
  }
  if (c === 0x85 || c === 0xa0 || c === 0x1680) {
    return true;
  }
  if (c >= 0x2000 && c <= 0x200a) {
    return true;
  }
  return c === 0x2028 || c === 0x2029 || c === 0x202f || c === 0x205f || c === 0x3000;
}

/**
 * Trim leading and trailing characters matching Go's unicode.IsSpace (O(N), no regex backtracking).
 */
export function trimGoSpace(value: string): string {
  let start = 0;
  let end = value.length;
  while (start < end && isGoSpaceCodeUnit(value.charCodeAt(start))) {
    start++;
  }
  while (end > start && isGoSpaceCodeUnit(value.charCodeAt(end - 1))) {
    end--;
  }
  return start === 0 && end === value.length ? value : value.slice(start, end);
}
