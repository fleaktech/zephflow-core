# eval / grok-path-many-segments

**What it guards:** the `grok()` function uses the same bounded `%{UNIXPATH}` and `%{WINPATH}` as the parser. A 16 KB run of path separators that fails to match `%{PATH}` returns no result instead of a timeout error.

**Source of input:** same records as `parser/grok-path-many-segments`.

**Expected reviewed by:** pending
