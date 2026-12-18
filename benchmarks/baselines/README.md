# Maguire.Framework — Benchmark Baselines & Isolation Policy

Per `TECHNICAL-SPEC.md` §2.1, §14, and §17, competitor baselines are **never** added to `Maguire.Framework.slnx` and **never** copied into `src/` or `adapters/`.

## Pinned Competitor Baseline

| Baseline | Upstream Repository | Pinned Commit SHA | Purpose |
|---|---|---|---|
| DotnetSpider (reference & minimal fixed baseline) | `https://github.com/dotnetcore/DotnetSpider` | `414facf28e0823c49ddb273348c91cdec4c0975b` | Reference architecture audit & equal-semantics E2E comparison (WP10 / D10) |

## Isolation Rules

1. External competitor repositories (DotnetSpider original, minimal-fix DotnetSpider, Scrapy, Crawlee) MUST be cloned and built in an **isolated directory outside `Maguire.Framework`** (for example, `../maguire-baselines-work/`) so they never pollute the 30-project `Maguire.Framework.slnx` graph or `Directory.Packages.props` lockfiles.
2. Benchmark outputs (`benchmarks/results/`) are gitignored except `.gitkeep` and are recorded by `<commit>/<machine>/<scenario>` with raw JSON/CSV artifacts, CPU/RSS process-tree metrics, and exact reproduction commands.
3. No benchmark claims may be published prior to executing WP10 against `Maguire.Benchmarks.WorkloadServer` under the fixed hardware/workload protocol (`TECHNICAL-SPEC.md` §15).
