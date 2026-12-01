"""Internal Go unicode.IsSpace-compatible whitespace trimming helper."""

from __future__ import annotations

# Exact 25 code points defined by Go's unicode.IsSpace / strings.TrimSpace:
# U+0009..U+000D, U+0020, U+0085, U+00A0, U+1680, U+2000..U+200A,
# U+2028, U+2029, U+202F, U+205F, U+3000.
# Unlike Python's bare str.strip(), this excludes ASCII C0 control characters
# U+001C..U+001F (FS, GS, RS, US) so parsers fail closed identically to Go.
_GO_SPACE_CHARS = (
    "\t\n\x0b\x0c\r \x85\xa0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000"
)


def trim_go_space(value: str) -> str:
    """Trim leading and trailing characters matching Go's unicode.IsSpace."""
    return value.strip(_GO_SPACE_CHARS)
