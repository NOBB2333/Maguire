# ADR-0018: Independent Node.js JS Sandbox Adapter (`Maguire.JsSandbox.Node`)

- **Status**: Accepted
- **Date**: 2027-01-01
- **Context**: Certain authorized scraping targets require executing JavaScript signing algorithms or lightweight object/DOM environment shims that cannot be expressed cleanly in C# alone, while full Chromium (`Maguire.Transport.Playwright`) is too heavy for per-request signing. Prior discussions rejected `isolated-vm` (maintenance mode, shared process native crash/OOM blast radius, V8 ABI churn), rejected QuickJS/Deno (unnecessary multi-engine complexity), and rejected custom binary IPC (`MJS1`/`MTS1`).
- **Decision**:
  1. Add **project #31**: `adapters/Maguire.JsSandbox.Node`, implementing `Maguire.Abstractions.Ports.IJsSandbox` using standard **Node.js 24 LTS+** child processes (`Maguire.Framework.slnx` moves from 30 to 31 projects per `06-PLUGIN-RUNTIME.md` §1).
  2. Communicate exclusively over anonymous pipes (`stdin`/`stdout`) with **4-byte big-endian length-prefixed UTF-8 JSON** frames (max 256 KiB; bounded `stderr` logging). No HTTP sidecar, no `isolated-vm`.
  3. Default to **single-call Node process isolation** (fresh process per invocation or recycled immediately after evaluation, bounded pool capacity, idle reclamation, OS process-tree termination on timeout/cancellation/crash).
  4. Enable Node `--permission` (read-only allowlist scoped strictly to the runner directory and the active bundle directory) while documenting that OS/container network isolation is still required because Node's permission model does not restrict outbound sockets.
  5. Upgrade `.spider` packages declaring `requiredCapabilities` / `jsBundles` to **`manifestVersion: 2`**, so older Hosts automatically reject V2 packages rather than silently ignoring JS requirements.
  6. Never pass HTTP `Cookie` headers (especially `HttpOnly` cookies) into JS, and never hold a global HTTP quota permit while waiting for an idle JS process.
  7. Support both zero-build raw JS (`js/<bundle>/sign.js` + `env.js`) and locally bundled npm artifacts (`js-src/` built to `js/<bundle>/bundle.cjs`). Reject `node_modules/` inside `.spider` packages; never run `npm install` on servers.
- **Consequences & V1 Deployment Boundaries**:
  - Hosts without Node keep `JsSandbox:Enabled = false` and continue running standard C# and Playwright spiders unaffected, never advertising V2 JS packages as executable.
  - **Homogeneous cluster requirement (V1)**: Because HRW partition routing does not yet filter partition owners by runtime capabilities, every sharded Worker Host participating in a JS Run in V1 **must** have Node.js 24+ installed with `JsSandbox:Enabled = true` (`js.node.v1`). Heterogeneous capability-aware shard routing is planned for V2.
  - **Security isolation boundary (untrusted JS)**: Node `--permission` is defense-in-depth only and does **not** restrict outbound network sockets or non-V8 native/Buffer allocations. Running untrusted JS requires container/OS-level network namespace isolation (no egress), cgroup v2 / JobObject memory caps, an unprivileged OS user, and parent-death child cleanup. V1 is approved only for trusted, reviewed scripts under controlled deployment.
  - **Planned V2 follow-ups**: `SendSignedAsync` (dual-admission late signing for short-TTL nonces/retries), wiring `NodeJsSandbox` and `js/` hot reload into `SpiderDevHost` (`maguire dev`/`test`), and distinguishing `Loaded` vs `LoadedUnavailable` capability status in `AuthoritativePluginRegistry`.
  - `Maguire.JsSandbox.Node` can be packaged and versioned independently on NuGet without pulling Node runner code into `Maguire.Hosting`.
