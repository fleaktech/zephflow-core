# parser / grok-path-many-segments

**What it guards:** `%{PATH}` on 16 KB records made of path separators that fail to match (`/a/a/…`, `//…`, `\\…`) reports a plain no-match error instead of a timeout, and later records still parse. With an unbounded segment loop a failed search rescans the rest of the path from every separator, and these records reach the 1 second match limit.

**Source of input:** hand-written paths and generated separator runs.

**Expected reviewed by:** pending
