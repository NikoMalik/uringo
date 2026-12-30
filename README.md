# uringo

io_uring ring of one thread: a task pool,a tag on every operation,multishot accept and recv with provided buffers,file reads,writes,open and statx

needs Linux 6.1 or newer

```toml
uringo = "0.1"
```

```rust,no_run
use std::time::Duration;
use uringo::{Ring, Tag};

fn main() -> std::io::Result<()> {
    let mut ring = Ring::new(64)?;
    ring.nop(Tag::new(1, 42));
    ring.wait(Duration::from_secs(1))?;
    while let Some(done) = ring.next_completion() {
        println!("{} {}", done.tag.id(), done.result);
    }
    Ok(())
}
```

`result` is what the kernel returned: a value,or an errno with a minus

`read`,`write`,`send`,`open_at` and `statx` are unsafe: the buffer or the path must live and stay in place until the completion comes back

## License

Apache-2.0
