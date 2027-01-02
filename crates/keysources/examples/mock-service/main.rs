//! A mock key service on this machine, to see what a client sends. See [`USAGE`].

mod service;

use serde_json::Value;
use service::{Service, Setup, serve};
use std::net::{Ipv4Addr, TcpListener};
use std::sync::Arc;

const USAGE: &str = "\
A mock key service that follows PROTOCOL.md. It reports each request, says which rule one
breaks, and gives the name, the size and the SHA-256 of each BD+ file it gets.

cargo run -p freemkv-keysources --example mock-service -- [options]

  --port N        listen on 127.0.0.1:N (default 8787; 0 takes a free port)
  --token TOKEN   accept only this token (default: every one)
  --need NAMES    what it needs for a disc besides samples
                  (default key_file,mkb,volume_id)
  --later NAMES   what it would like afterwards (default bdplus)
  --missing NAMES what it names only in a 409 (default: nothing)
  --keys FILE     the keys it gives (default: none, so every disc gets a 404):
                  {\"discs\": {\"<disc_hash>\": {\"unit\": [{\"key\": \"…\"}]}},
                   \"host_cert\": {\"certificate\": \"…\", \"private_key\": \"…\"}}

NAMES are separated by commas; \"\" is none. --help prints this.

The service speaks HTTP, not HTTPS: freemkv refuses it, except in a build with the test
feature http-on-loopback.";

fn options(mut args: impl Iterator<Item = String>) -> Result<(u16, Setup), String> {
    let mut port = 8787;
    let mut setup = Setup {
        need: names("key_file,mkb,volume_id")?,
        later: names("bdplus")?,
        ..Setup::default()
    };
    while let Some(option) = args.next() {
        let value = args.next().ok_or(format!("{option} has no value"))?;
        match option.as_str() {
            "--port" => port = value.parse().map_err(|_| "--port is not a port")?,
            "--token" => setup.token = Some(value),
            "--need" => setup.need = names(&value)?,
            "--later" => setup.later = names(&value)?,
            "--missing" => setup.missing = names(&value)?,
            "--keys" => setup.known = keys(&value)?,
            _ => return Err(format!("{option} is no option")),
        }
    }
    Ok((port, setup))
}

fn names(list: &str) -> Result<Vec<String>, String> {
    let is_safe = |c: char| c.is_ascii_alphanumeric() || "_-.".contains(c);
    let names = list.split(',').filter(|n| !n.is_empty());
    names
        .map(|name| match name.len() <= 64 && name.chars().all(is_safe) {
            true => Ok(name.to_string()),
            false => Err(format!("{name:?} cannot be a name")),
        })
        .collect()
}

fn keys(file: &str) -> Result<Value, String> {
    let text = std::fs::read(file).map_err(|e| format!("{file}: {e}"))?;
    serde_json::from_slice(&text).map_err(|e| format!("{file} is not JSON: {e}"))
}

fn main() -> Result<(), std::io::Error> {
    if std::env::args().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return Ok(());
    }
    let (port, setup) = options(std::env::args().skip(1)).unwrap_or_else(|why| {
        eprintln!("{why}\n\n{USAGE}");
        std::process::exit(2)
    });
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    println!("listening on http://{}", listener.local_addr()?);
    let service = Service::new(setup, |event| println!("{event}"));
    serve(&listener, &Arc::new(service));
    Ok(())
}
