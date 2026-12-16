# OpenBot Chromium Benchmark Harness (Depot vs. Luxor)

Replays exact `CopilotKit/OpenBot` PR commits (same 8 parallel Chromium shards, pinned Playwright Docker digest, and optional Shard 1 `WebKit smoke`) on **Luxor Runners** (`.github/workflows/bench-chromium.yml`) and **Luxor CI** (`.luxor/workflows/bench-chromium.yml`), and compares against Depot's historical runs on `CopilotKit/OpenBot`.

## Quick Start

1. **Discover / refresh Depot baseline commits** (all 8 Chromium shards passing on `CopilotKit/OpenBot`):

   ```bash
   python3 scripts/luxor-bench/bench.py discover --limit 6 --webkit-smoke true
   ```

2. **Run a cold baseline, then warm runs on Luxor Runners (Lane A):**

   ```bash
   # Cold run (clears Playwright image & Bun cache before running; warms Docker cache for next runs)
   python3 scripts/luxor-bench/bench.py dispatch --lane runners --cache-mode cold --count 1 --runner luxor-ubuntu-large-8c-16g --label cold-8c-16g --wait

   # Warm runs across 5 baseline commits (computes median + P90)
   python3 scripts/luxor-bench/bench.py dispatch --lane runners --cache-mode warm --count 5 --runner luxor-ubuntu-large-8c-16g --label warm-8c-16g --wait
   ```

   To test a custom `8c-32g` offering (exact RAM parity with `depot-ubuntu-24.04-8`):

   ```bash
   python3 scripts/luxor-bench/bench.py dispatch --lane runners --cache-mode warm --count 3 --runner luxor-ubuntu-8c-32g --label warm-8c-32g --wait
   ```

3. **Run on Luxor CI (Lane B — after `luxor login` and `luxor ci enable --repo eddiewang/OpenBot`):**

   ```bash
   python3 scripts/luxor-bench/bench.py dispatch --lane ci --cache-mode warm --count 3 --label ci-warm
   ```

4. **Generate the Depot vs. Luxor Markdown report:**

   ```bash
   python3 scripts/luxor-bench/bench.py report --out scripts/luxor-bench/latest-report.md
   ```
