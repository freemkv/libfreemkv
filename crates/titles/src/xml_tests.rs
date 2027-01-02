use super::*;

#[test]
fn attr_reads_the_named_attribute_of_the_first_tag() {
    for (element, name, want) in [
        (
            r#"<p name="Feature" id="00222" />"#,
            "name",
            Some("Feature"),
        ),
        (r#"<p name="Feature" id="00222" />"#, "id", Some("00222")),
        (r#"<p name='Feature' />"#, "name", Some("Feature")),
        (r#"<p name="" id="1" />"#, "name", Some("")),
        // Names match in any case.
        (r#"<p Name="Feature" />"#, "name", Some("Feature")),
        (r#"<p NAME="Feature" />"#, "Name", Some("Feature")),
        (r#"<p lAnG="fra" />"#, "LANG", Some("fra")),
        // White space around the `=`.
        (r#"<p name = "Feature" />"#, "name", Some("Feature")),
        ("<p name\n=\n\"Feature\" />", "name", Some("Feature")),
        // Absent.
        (r#"<p name="X" />"#, "id", None),
        ("", "name", None),
        (r#"<a><b id="1"/></a>"#, "id", None),
        // The whole name only: `-`, `_` and `.` are name characters too (XML 1.0 §2.3).
        (r#"<x lang_id="fra" language="eng" />"#, "lang", None),
        (r#"<x lang-id="eng" lang="fra" />"#, "lang-id", Some("eng")),
        (r#"<x lang-id="eng" lang="fra" />"#, "lang", Some("fra")),
        (r#"<x aud_com1_idx="2" aud="eng" />"#, "aud", Some("eng")),
        (r#"<x pid="1" hid="2" id="3" />"#, "id", Some("3")),
        (r#"<x q-a="decoy" a="real" />"#, "a", Some("real")),
        (r#"<x q_a="decoy" a="real" />"#, "a", Some("real")),
        (r#"<x q.a="decoy" a="real" />"#, "a", Some("real")),
        // A name inside another value is no attribute, after a space or not.
        (r#"<x y="name='inner'"/>"#, "name", None),
        (r#"<x y="name='inner'" name="real"/>"#, "name", Some("real")),
        (r#"<x y=" name='decoy'" />"#, "name", None),
        (
            r#"<x y=" name='decoy'" name="real" />"#,
            "name",
            Some("real"),
        ),
        // A value without quotes is not read, nor taken for a name.
        (r#"<x a=b name="c"/>"#, "a", None),
        (r#"<x a=b name="c"/>"#, "name", Some("c")),
        // Input that ends too early.
        (r#"<x y="oops"#, "name", None),
        ("<x y='oops", "name", None),
        (r#"<x y="oops"#, "y", None),
        ("<x name   ", "name", None),
        ("<x name=  ", "name", None),
    ] {
        assert_eq!(attr(element, name).as_deref(), want, "{name} of {element}");
    }
}

#[test]
fn text_is_the_trimmed_body_of_the_first_element() {
    for (xml, tag, want) in [
        ("<x>hello</x>", "x", Some("hello")),
        ("<x>  hello world  </x>", "x", Some("hello world")),
        ("<x>\n  Aurora Drift\n</x>", "x", Some("Aurora Drift")),
        ("<x>first</x><x>second</x>", "x", Some("first")),
        ("<x><y>nested</y></x>", "x", Some("<y>nested</y>")),
        ("<X>foo</X>", "x", Some("foo")),
        ("<Foo>bar</foo>", "foo", Some("bar")),
        ("<ns:tag>value</ns:tag>", "tag", Some("value")),
        ("<foo:Bar>v</foo:Bar>", "bar", Some("v")),
        ("<x/>", "x", Some("")),
        ("<x />", "x", Some("")),
        (r#"<x  attr="y" />"#, "x", Some("")),
        (r#"<x id="1" name="y">hello</x>"#, "x", Some("hello")),
        // A `>` in a quoted value and a `/` in an unquoted one do not end the open tag.
        (r#"<x a="b>c">hello</x>"#, "x", Some("hello")),
        ("<x a=b/c>hello</x>", "x", Some("hello")),
        // A `/` in the body closes nothing without its `<`.
        ("<x>a/x> </x>", "x", Some("a/x>")),
        // Characters of several bytes at the edges of the tags.
        ("<x>é</x>", "x", Some("é")),
        ("<x>日本語</x>", "x", Some("日本語")),
        (r#"<x a="é"/>"#, "x", Some("")),
        (r#"<x attr="日本"/>  "#, "x", Some("")),
        ("<x a=é>body</x>", "x", Some("body")),
        ("<x>a</x\n>", "x", Some("a")),
        // Never closed, or closed by half a tag.
        ("<x>hello", "x", None),
        ("<x>body</x", "x", None),
        ("<x>body</x ", "x", None),
    ] {
        assert_eq!(text(xml, tag).as_deref(), want, "{tag} of {xml}");
    }
}

#[test]
fn elements_are_whole_and_in_order() {
    for (xml, tag, want) in [
        (
            "<p>a</p><p>b</p><p>c</p>",
            "p",
            &["<p>a</p>", "<p>b</p>", "<p>c</p>"][..],
        ),
        (
            r#"<x />  <y attr="1">body</y>"#,
            "y",
            &[r#"<y attr="1">body</y>"#],
        ),
        ("<x /><x/>", "x", &["<x />", "<x/>"]),
        (
            r#"<root><ns:item id="1" /></root>"#,
            "item",
            &[r#"<ns:item id="1" />"#],
        ),
        (
            "<root><di:name>Title</di:name></root>",
            "name",
            &["<di:name>Title</di:name>"],
        ),
        // `>` and `/>` in a quoted value, and a `/` in an unquoted one, end nothing.
        (
            r#"<x attr="foo>bar">body</x>"#,
            "x",
            &[r#"<x attr="foo>bar">body</x>"#],
        ),
        (r#"<x a="/>"/>"#, "x", &[r#"<x a="/>"/>"#]),
        ("<a href=x/y>body</a>", "a", &["<a href=x/y>body</a>"]),
        ("<x>a</x ><x>b</x>", "x", &["<x>a</x >", "<x>b</x>"]),
        // Open tags that never end.
        ("<x attr=", "x", &[]),
        ("<a /", "a", &[]),
        (r#"<x a="oops"#, "x", &[]),
    ] {
        let found: Vec<&str> = elements(xml, tag).collect();
        assert_eq!(found, want, "{tag} of {xml}");
    }
}
