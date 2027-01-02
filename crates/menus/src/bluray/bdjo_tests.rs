use super::*;

fn app(control_code: u8, base: &str, classpath: &str, class: &str) -> BdjoApp {
    BdjoApp {
        control_code,
        base_directory: base.into(),
        classpath_extension: classpath.into(),
        initial_class: class.into(),
    }
}

// How much is in the parts of the file that are only passed over.
#[derive(Default)]
struct Extras {
    cache_items: usize,
    playlists: usize,
    profiles: usize,
    name_bytes: usize,
    param_bytes: usize,
}

// A length byte and as many bytes, of even length together.
fn push_string(buf: &mut Vec<u8>, s: &[u8]) {
    buf.push(s.len() as u8);
    buf.extend_from_slice(s);
    if s.len().is_multiple_of(2) {
        buf.push(0);
    }
}

fn build(apps: &[BdjoApp], x: &Extras) -> Vec<u8> {
    let mut b = b"BDJO0200".to_vec();
    b.extend_from_slice(&[0u8; 40]); // where the sections are
    b.extend_from_slice(&[0u8; 14]); // TerminalInfo

    // AppCacheInfo: a length, the number of items, then 12 bytes each.
    b.extend_from_slice(&[0, 0, 0, 0, x.cache_items as u8, 0]);
    b.extend_from_slice(&b"\x0100007eng\0\0\0".repeat(x.cache_items));

    // AccessiblePlaylists: a length, 11 bits of count and flags, then 6 bytes each.
    b.extend_from_slice(&[0u8; 4]);
    b.extend_from_slice(&(((x.playlists as u32) << 21) | (1 << 20)).to_be_bytes());
    b.extend_from_slice(&b"00800\0".repeat(x.playlists));

    // ApplicationManagementTable
    b.extend_from_slice(&[0, 0, 0, 0, apps.len() as u8, 0]);
    for a in apps {
        b.push(a.control_code);
        b.extend_from_slice(&[0u8; 17]); // type, organization, application, descriptor
        b.extend_from_slice(&[(x.profiles as u8) << 4, 0]);
        b.extend_from_slice(&[0, 1, 1, 0, 0, 0].repeat(x.profiles));
        b.extend_from_slice(&[0, 0]); // priority, binding, visibility
        b.extend_from_slice(&(x.name_bytes as u16).to_be_bytes());
        b.extend(vec![b'n'; x.name_bytes.next_multiple_of(2)]);
        push_string(&mut b, b""); // the icon's place
        b.extend_from_slice(&[0, 0]); // and flags
        for s in [&a.base_directory, &a.classpath_extension, &a.initial_class] {
            push_string(&mut b, s.as_bytes());
        }
        push_string(&mut b, &vec![b'p'; x.param_bytes]);
    }
    b
}

// Each part that is passed over has something in it, of odd and of even length: a wrong width
// would move the strings behind it.
#[test]
fn parses_apps_behind_all_that_it_skips() {
    for (name_bytes, param_bytes) in [(5, 3), (6, 4)] {
        let extras = Extras {
            cache_items: 2,
            playlists: 3,
            profiles: 2,
            name_bytes,
            param_bytes,
        };
        let apps = [
            app(2, "00009", "", "com.studio.Helper"),
            app(1, "00000", "/00001", "com.studio.MainXlet"),
        ];
        let got = parse(&build(&apps, &extras)).expect("parses");
        assert_eq!(got, apps);
        let autostart: Vec<bool> = got.iter().map(BdjoApp::is_autostart).collect();
        assert_eq!(autostart, [false, true]);
    }
}

#[test]
fn rejects_bad_magic_and_truncation() {
    let extras = Extras {
        param_bytes: 4,
        ..Default::default()
    };
    let mut d = build(&[app(1, "00002", "", "Main")], &extras);
    assert!(parse(&d).is_some());
    for cut in 0..d.len() {
        assert!(parse(&d[..cut]).is_none(), "{cut}");
    }
    d[0] = b'X';
    assert!(parse(&d).is_none());
}

#[test]
fn app_strings_drop_trailing_nul_padding() {
    let d = build(&[app(1, "0000\0", "", "a.B\0\0")], &Extras::default());
    assert_eq!(parse(&d), Some(vec![app(1, "0000", "", "a.B")]));
}

#[test]
fn jar_ids_follow_the_classpath_rules() {
    for (base, classpath, want) in [
        ("00000", "", &["00000"][..]),
        ("00000", "/00001;/00002", &["00000", "00001", "00002"][..]),
        // Each jar once, and no empty entries.
        ("00000", "/00000;;/00003; ", &["00000", "00003"][..]),
        // A directory in another jar, and one in the base jar.
        (
            "00001/app",
            "/00002;/00003/lib;dir",
            &["00001", "00002", "00003"][..],
        ),
        // Too short to name a jar.
        ("0000", "", &[][..]),
    ] {
        let got = app(1, base, classpath, "X").jar_ids();
        assert_eq!(got, want, "{base} {classpath}");
    }
}
