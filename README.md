# tinycorgi

`tinycorgi` coordinates local build and test commands. An optional daemon grants leases over local IPC. The CLI starts the command in the caller's working directory and reports its exit status.

## Build and run

Build from source with Rust 1.95 or later.

```sh
cargo install --path crates/tinycorgi --locked
tinycorgi doctor
tinycorgi preset
tinycorgi run -- cargo test -j 2
```

`doctor` reports host resources and available containment. `preset` suggests worker and command-slot limits for your runner or launcher. The `run` command requests a lease and keeps explicit runner worker flags. Run `tinycorgi --help` for available commands.

Kernel containment depends on the host. Linux uses a delegated systemd user scope when available. Windows uses Job Objects. Use `tinycorgi doctor --json` to inspect capabilities on your machine.

For vulnerability reporting, see the [security policy](SECURITY.md).

## License

Available under either the [MIT license](LICENSE-MIT) or the [Apache License 2.0](LICENSE-APACHE).
