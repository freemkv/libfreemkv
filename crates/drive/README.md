# freemkv-drive

Talks to an optical drive on Linux, macOS, Windows and FreeBSD: lists the drives, opens one, tells
what is in it, reads its sectors and ejects the disc. The library name is `drive`.

```rust,no_run
use drive::{Drive, Halt, Result, Unlock};

fn first_sector() -> Result<Vec<u8>> {
    // Every wait and command ends soon after `halt.cancel()` from another thread.
    let halt = Halt::new();
    let mut drive: Drive = drive::autodetect(Some(&halt))?;
    drive.wait_ready()?;
    // This crate does not change a drive's firmware. If yours has to be opened for a UHD disc,
    // do it in here.
    drive.init(&mut |_| Unlock::none())?;
    println!("{} sectors", drive.read_capacity()?);

    let mut sector = vec![0; 2048];
    drive.read_sectors(0, 1, &mut sector, false)?;
    Ok(sector)
}
```

| Module | What is in it |
|---|---|
| the root | `Drive`, its identity and its errors |
| `scsi` | The list of drives, and the commands as each system sends them: `ScsiTransport` |
| `halt` | The stop flag, and waits that end with it |
| `test_util` | With the feature `test-util`: a drive that exists only in a test |

A disc with copy protection wants a login before the drive gives its sectors. `aacs::login` takes a
`Drive` as it is, and with the feature `css` so does `css::login`.

What the drive returns is as it is on the disc, encrypted or not. Only the bus encryption, which a
UHD drive puts on top, is taken off by `read_sectors` once the key for it is set.
