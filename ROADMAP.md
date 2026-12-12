# Go migration roadmap

Follow `../C-tp-so-1c2022` and its KISS specs. Use the existing typed configs and delays. Each server has one HTTP port and one goroutine handling events from a channel. Log state transitions by PID. Add tests and run `mise run test` after each step.

1. **Shared API.** Add a JSON HTTP client and types for instructions, submissions, PCBs, and dispatch results in `internal/api`. Extend as needed.
2. **CPU execution.** Implement `/dispatch` for `NO_OP` and `EXIT`. Advance the program counter per instruction and return the updated PCB and stop reason.
3. **First end-to-end run.** Consola parses a file, expands `NO_OP n`, submits the parsed program and size, and waits for exit. Kernel assigns PIDs, enforces the admission limit, and dispatches FIFO without blocking its event loop. Verify `NO_OP n` then `EXIT` with concurrent Consolas.
4. **I/O and preemption.** Yield on `I/O`; service one FIFO device and return completed processes to READY. For SRT, track remaining burst estimates and send `/interrupt` on READY arrivals. CPU checks for interrupts targeting the active dispatch between instructions. Requeue preempted processes, select the shortest remaining estimate, and update estimates with `alpha` after each full burst.
5. **Memory access.** On admission, Kernel requests two-level page tables and a swap file from Memoria; release both and free frames on exit. Serialize swap access and page in on demand. CPU fetches paging parameters and uses its MMU for `READ`, `WRITE`, and `COPY`.
6. **Replacement and TLB.** At the per-process frame limit, use local CLOCK/CLOCK-M and write back dirty victims. Add CPU’s FIFO/LRU TLB; invalidate stale mappings on frame reuse and flush on process switches.
7. **Suspension.** Start the timeout on entry to BLOCKED. On expiry, Memoria saves dirty pages and frees frames before Kernel releases the slot. Keep the process in FIFO I/O. Once suspension and I/O both finish, readmit SUSPENDED-READY before NEW as slots allow, and reload pages on demand.
8. **Verify parity.** Compare logs with expected results in `KISS - Pruebas.pdf` (including concurrent Consolas) and run `mise exec -- go test -race ./...`.
