# parser / grok-path-long-record

**What it guards:** `%{PATH}` captures Unix and Windows paths as before, and a 16 KB run of letters that fails to match reports a plain no-match error instead of a timeout. With the library's `WINPATH`, whose `[A-Za-z]+:` prefix rescans the letter run from every start position, these records reach the 1 second match limit, so this fixture fails if the `WINPATH` override is lost.

**Source of input:** hand-written paths and generated letter runs.

**Expected reviewed by:** pending
