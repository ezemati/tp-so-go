# AGENTS.md

Go port of the C operating-systems simulator in `../C-tp-so-1c2022` (the specs are the PDFs there). It is four separate programs that talk over REST APIs with JSON payloads:

- **Consola**: sends a program to Kernel; many instances can run at once.
- **Kernel**: process scheduling (long/medium/short term).
- **CPU**: executes instructions, with MMU and TLB.
- **Memoria**: paging, page replacement and swap.

CPU, Kernel, and Memoria each expose a REST API on a single port. Each module’s HTTP handlers send events over a channel to one goroutine that processes them and runs that module’s logic.

The C code is the reference for behavior. Port it into idiomatic Go; don't translate it line by line.

## Layout

- `cmd/<module>/main.go`: one entry point per module.
- `internal/`: the code, by module, plus shared packages (`api` for JSON types and the HTTP client, `config`).

## Commands

Use `mise` (see `mise.toml`): `mise run build`, `mise run run`, `mise run run:consola`.
