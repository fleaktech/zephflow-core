# eval / grok-path-long-record

**What it guards:** the `grok()` function uses the same `%{WINPATH}` override as the parser. A 16 KB run of letters that fails to match `%{PATH}` returns no result instead of a timeout error, so this fixture fails if the function goes back to the library definition.

**Source of input:** same records as `parser/grok-path-long-record`.

**Expected reviewed by:** pending
