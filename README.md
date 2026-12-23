# super_threadpool

Work-stealing thread pool на Rust (только std).

## Запуск

```bash
make check           # cargo fmt --check, clippy -D warnings, тесты
cargo run --release  # демо: 1_000_000 задач + параллельный merge sort
```
