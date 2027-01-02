use std::{hint::black_box, time::Instant};
fn main() {
    for size in [1_500usize, 4_000, 20_000, 150_000, 1_000_000] {
        for by in [1usize, 4, 7, 32, 64, 65, 200] {
            let src = vec![0x5au8; size + by];
            let n = (400_000_000 / size).min(40_000);
            let mut best = [f64::MAX; 3];
            for _ in 0..5 {
                for way in 0..3 {
                    let mut ns = 0u128;
                    for _ in 0..n / 5 {
                        let mut v = black_box(src.clone());
                        let t = Instant::now();
                        let out = match way {
                            0 => { v.drain(..by); v }
                            1 => v[by..].to_vec(),
                            _ => v,
                        };
                        ns += t.elapsed().as_nanos();
                        black_box(&out);
                    }
                    best[way] = best[way].min(ns as f64 / (n / 5) as f64);
                }
            }
            println!("SHIFT {} size {size} by {by}: drain {:.0} ns, copy {:.0} ns, nothing {:.0} ns", std::env::args().nth(1).unwrap(), best[0], best[1], best[2]);
        }
    }
}
