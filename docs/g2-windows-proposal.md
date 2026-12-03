# Proposed Windows scope for the Alpha acceptance gate

The current gate requires p50 and p95 passthrough overhead under 10 ms on Linux and Windows. The latest candidate still misses it. This proposal requires approval before it can change acceptance or unlock the next milestone.

Require the full parity matrix on Windows, including pipe output and exit status, ConPTY behavior, Ctrl+C within one second, process-tree cleanup, and all ten diagnosis classes. Recommend `tinycorgi run` for managed Windows build and test commands. Keep PATH shims opt-in with a published p50 and p95 report for each of the four registered commands. Keep the existing Linux acceptance threshold.

The Windows report should include shim-minus-direct, launcher-minus-direct, and shim-minus-launcher distributions from matched triples. Record first-pair timing separately and require repeatable measurements on a dedicated Windows host and an independent native Windows runner. Track any change in absolute startup overhead as an explicit release decision.

| Runner | Native Windows shim p95 | Independent Windows shim p95 | Independent launcher p95 |
| --- | ---: | ---: | ---: |
| Cargo | 32.95 ms | 13.16 ms | 6.68 ms |
| npm | 63.63 ms | 18.22 ms | 13.01 ms |
| uv | 19.60 ms | 11.24 ms | 6.63 ms |
| Make | 15.78 ms | 10.45 ms | 4.91 ms |

Each value above is a p95 computed across 100 matched triples. The independent launcher stayed below 10 ms on three commands. The next optimization should be driven by an elevated Windows Performance Recorder trace of process creation, image load and file I/O. The native ConPTY suite matched output and exit on 21 cases, including four repositories. The separate Pytest Ctrl+C fixture preserved all three console handles and exit 2 through the shim in 281 ms.

[Matched Windows report](https://github.com/BrianNguyen29/tiny-corgi/actions/runs/47077496099) · [CI for the measured product candidate](https://github.com/BrianNguyen29/tiny-corgi/actions/runs/47077487382)
