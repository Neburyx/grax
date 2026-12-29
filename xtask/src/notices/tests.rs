use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use super::native::{Borrowed, Build, Native, Part, Take, Unnamed};
use super::*;

const MIT_TEXT: &str = "Copyright (c) 2020 Someone\n\nPermission is hereby granted, free of\n\
                        charge, to any person, or other dealings in the\nSoftware.";
const BARE_MIT: &str =
    "Permission is hereby granted, free of charge, to any person; DEALINGS IN THE SOFTWARE.";
const OWN: &str = "THE LICENCE OF THE PROGRAM\n\
                   TERMS AND CONDITIONS FOR USE, REPRODUCTION, AND DISTRIBUTION\n\
                   END OF TERMS AND CONDITIONS";

/// A workspace `ws` with one program, `app`, and the crates it uses beside the workspace.
struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl Fixture {
    /// `app` uses `dep` (MIT) and, for its build and its tests only, `tool` and `probe`, and the
    /// procedural macro `makes`, which itself uses `inner`. None but `dep` has a licence.
    fn new() -> Self {
        static MADE: AtomicUsize = AtomicUsize::new(0);
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let name = format!(
            "xtask-notices-{}-{}-{}",
            std::process::id(),
            MADE.fetch_add(1, Ordering::Relaxed),
            now.as_nanos()
        );
        let root = std::env::temp_dir().join(name);
        fs::create_dir(&root).expect("a new folder");
        let fixture = Self(root);
        fixture.write(
            "ws/Cargo.toml",
            "[workspace]\nresolver = \"2\"\nmembers = [\"app\"]\n",
        );
        fixture.write("ws/LICENSE", OWN);
        fixture.krate(
            "ws/app",
            "app",
            "[dependencies]\ndep = { path = \"../../dep\" }\n\
             makes = { path = \"../../makes\" }\n\
             [build-dependencies]\ntool = { path = \"../../tool\" }\n\
             [dev-dependencies]\nprobe = { path = \"../../probe\" }\n",
        );
        fixture.write("ws/app/build.rs", "fn main() {}");
        fixture.krate("dep", "dep", "");
        fixture.licence("dep", "MIT", MIT_TEXT);
        for name in ["tool", "probe", "inner"] {
            fixture.krate(name, name, "");
        }
        fixture.krate(
            "makes",
            "makes",
            "[lib]\nproc-macro = true\n[dependencies]\ninner = { path = \"../inner\" }\n",
        );
        fixture
    }

    fn write(&self, file: &str, text: &str) {
        let path = self.0.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    fn krate(&self, folder: &str, name: &str, rest: &str) {
        let manifest = format!("[package]\nname = \"{name}\"\nversion = \"1.0.0\"\n{rest}");
        self.write(&format!("{folder}/Cargo.toml"), &manifest);
        self.write(&format!("{folder}/src/lib.rs"), "");
    }

    /// Gives the crate `name` this expression and, unless `text` is empty, a licence file.
    fn licence(&self, name: &str, expression: &str, text: &str) {
        let manifest = format!("{name}/Cargo.toml");
        let old = fs::read_to_string(self.0.join(&manifest)).unwrap();
        let line = format!("version = \"1.0.0\"\nlicense = \"{expression}\"\n");
        self.write(&manifest, &old.replacen("version = \"1.0.0\"\n", &line, 1));
        if !text.is_empty() {
            self.write(&format!("{name}/LICENSE"), text);
        }
    }

    fn notices(&self, tables: &Tables) -> Result<String, Vec<String>> {
        let root = self.0.join("ws");
        let locked = crate::gate::cargo()
            .current_dir(&root)
            .args(["generate-lockfile", "--offline"])
            .output()
            .unwrap();
        assert!(locked.status.success(), "{locked:?}");
        let request = Request {
            programs: &["app"],
            target: TARGET,
            features: None,
        };
        generate(&root, &request, tables)
    }

    fn refused(&self, tables: &Tables) -> String {
        self.notices(tables).expect_err("refused").join("\n")
    }
}

const EMPTY: Tables = Tables {
    borrowed: &[],
    unnamed: &[],
    natives: &[],
    sources: "",
};

#[test]
fn only_what_is_linked_is_named_after_the_programs_own_licence() {
    let text = Fixture::new().notices(&EMPTY).expect("notices");
    assert!(text.starts_with("Grax 1.0.0\n"), "{text}");
    let own = text.find("THE LICENCE OF THE PROGRAM").expect("our own");
    let dep = text
        .find("dep 1.0.0\n  licence: MIT; taken: MIT")
        .expect("dep");
    assert!(own < dep, "{text}");
    assert!(text.contains("Copyright (c) 2020 Someone"), "{text}");
    for left_out in ["tool 1.0.0", "probe 1.0.0", "makes 1.0.0", "inner 1.0.0"] {
        assert!(!text.contains(left_out), "{left_out}: {text}");
    }
}

#[test]
fn a_licence_off_the_list_and_a_missing_text_are_refused() {
    let off = Fixture::new();
    off.krate("dep", "dep", "");
    off.licence("dep", "GPL-3.0-only", MIT_TEXT);
    let said = off.refused(&EMPTY);
    assert!(
        said.contains("dep 1.0.0: the licence `GPL-3.0-only`"),
        "{said}"
    );

    let silent = Fixture::new();
    silent.write("dep/LICENSE", "See the web site.");
    let said = silent.refused(&EMPTY);
    assert!(said.contains("no file holds the text of MIT"), "{said}");

    // Both of an `AND` are needed, and each needs its text.
    let both = Fixture::new();
    both.krate("dep", "dep", "");
    both.licence("dep", "MIT AND BSD-3-Clause", MIT_TEXT);
    let said = both.refused(&EMPTY);
    assert!(said.contains("the text of BSD-3-Clause"), "{said}");
}

#[test]
fn a_bare_text_takes_the_authors_and_without_them_is_refused() {
    let fixture = Fixture::new();
    fixture.write("dep/LICENSE", BARE_MIT);
    let said = fixture.refused(&EMPTY);
    assert!(
        said.contains("nothing names the copyright holder"),
        "{said}"
    );
    let manifest = fs::read_to_string(fixture.0.join("dep/Cargo.toml")).unwrap();
    let empty = manifest.replace("[package]\n", "[package]\nauthors = [\" \"]\n");
    fixture.write("dep/Cargo.toml", &empty);
    assert!(fixture.refused(&EMPTY).contains("nothing names"));
    fixture.write("dep/Cargo.toml", &manifest);
    let known = Tables {
        unnamed: &[Unnamed {
            name: "dep",
            version: "1.0.0",
        }],
        ..EMPTY
    };
    assert!(fixture.notices(&known).is_ok());
    let manifest = fs::read_to_string(fixture.0.join("dep/Cargo.toml")).unwrap();
    let manifest = manifest.replace("[package]\n", "[package]\nauthors = [\"A. Writer\"]\n");
    fixture.write("dep/Cargo.toml", &manifest);
    fixture.write("dep/NOTICE", "WHAT THE NOTICE SAYS");
    let text = fixture.notices(&EMPTY).expect("notices");
    assert!(
        text.contains("from the crate's manifest: A. Writer"),
        "{text}"
    );
    assert!(text.contains("WHAT THE NOTICE SAYS"), "{text}");
}

#[test]
fn a_borrowed_text_holds_for_the_exact_version_only() {
    let fixture = Fixture::new();
    fs::remove_file(fixture.0.join("dep/LICENSE")).unwrap();
    fixture.krate("other", "other", "");
    fixture.licence("other", "MIT", MIT_TEXT);
    let app = fs::read_to_string(fixture.0.join("ws/app/Cargo.toml")).unwrap();
    let app = app.replace(
        "[dependencies]\n",
        "[dependencies]\nother = { path = \"../../other\" }\n",
    );
    fixture.write("ws/app/Cargo.toml", &app);
    let tables = Tables {
        borrowed: &[Borrowed {
            name: "dep",
            version: "1.0.0",
            from: "other",
            from_version: "1.0.0",
            file: "LICENSE",
        }],
        ..EMPTY
    };
    let text = fixture.notices(&tables).expect("notices");
    assert!(text.contains("LICENSE of other 1.0.0: text"), "{text}");

    let manifest = fs::read_to_string(fixture.0.join("dep/Cargo.toml")).unwrap();
    fixture.write("dep/Cargo.toml", &manifest.replace("1.0.0", "1.0.1"));
    let said = fixture.refused(&tables);
    assert!(said.contains("dep 1.0.1: no file holds the text"), "{said}");
    assert!(said.contains("the table has dep 1.0.0, which"), "{said}");
}

const NATIVE: Tables = Tables {
    natives: &[Native {
        name: "dep",
        version: "1.0.0",
        features: "",
        build: Build::Named,
        parts: &[Part {
            file: "c/one.c",
            take: Take::Comment("Holder"),
        }],
    }],
    sources: "dep c/one.c\n",
    ..EMPTY
};

#[test]
fn compiled_c_must_be_the_files_the_table_was_read_for() {
    let fixture = Fixture::new();
    fixture.write("dep/c/one.c", "/* Copyright (c) 2001 Holder */\nint one;\n");
    fixture.write(
        "dep/build.rs",
        "fn main() {\n    // b.file(\"c/gone.c\")\n    b.file(\"c/one.c\");\n}\n",
    );
    let said = fixture.refused(&EMPTY);
    assert!(
        said.contains("holds C or assembly and is not in the table"),
        "{said}"
    );
    let text = fixture.notices(&NATIVE).expect("notices");
    assert!(text.contains("Compiled from dep 1.0.0"), "{text}");
    assert!(text.contains("    Copyright (c) 2001 Holder"), "{text}");

    fixture.write(
        "dep/build.rs",
        "fn main() {\n    b.file(\"c/one.c\").file(\"c/two.c\");\n}\n",
    );
    fixture.write("dep/c/two.c", "int two;\n");
    let said = fixture.refused(&NATIVE);
    assert!(said.contains("new: [\"c/two.c\"], gone: []"), "{said}");

    let manifest = fs::read_to_string(fixture.0.join("dep/Cargo.toml")).unwrap();
    fixture.write("dep/Cargo.toml", &manifest.replace("1.0.0", "1.1.0"));
    let said = fixture.refused(&NATIVE);
    assert!(said.contains("dep 1.1.0: holds C or assembly"), "{said}");
    assert!(said.contains("the table has dep 1.0.0, which"), "{said}");
}

#[test]
fn an_included_file_gives_its_holder_and_one_under_range_tree_is_refused() {
    let fixture = Fixture::new();
    fixture.write(
        "dep/c/one.c",
        "/* Copyright (c) 2001 Holder */\n#ifdef NEVER\n  #  include \"sub/two.h\"\n#endif\n",
    );
    fixture.write("dep/build.rs", "fn main() {\n    b.file(\"c/one.c\");\n}\n");
    fixture.write("dep/c/sub/two.h", "#include \"../three.h\"\n");
    fixture.write("dep/c/three.h", "// Copyright (c) 2002 Third\n");
    fixture.write("dep/c/apart.h", "// Copyright (c) 2003 Apart\n");
    let text = fixture.notices(&NATIVE).expect("notices");
    assert!(text.contains("    Copyright (c) 2002 Third"), "{text}");
    assert!(!text.contains("Apart"), "{text}");

    fixture.write("dep/c/three.h", "#include \"range_tree/four.h\"\n");
    fixture.write("dep/c/range_tree/four.h", "int four;\n");
    let said = fixture.refused(&NATIVE);
    assert!(
        said.contains("c/range_tree/four.h is compiled or included"),
        "{said}"
    );
}

#[test]
fn a_feature_the_table_was_not_read_for_is_refused() {
    let fixture = Fixture::new();
    let manifest = fs::read_to_string(fixture.0.join("dep/Cargo.toml")).unwrap();
    fixture.write(
        "dep/Cargo.toml",
        &format!("{manifest}[features]\ndefault = [\"more\"]\nmore = []\n"),
    );
    fixture.write("dep/c/one.c", "int one;\n");
    let said = fixture.refused(&NATIVE);
    assert!(
        said.contains("built with features `default,more`"),
        "{said}"
    );
    let unbuilt = Tables {
        natives: &[Native {
            name: "dep",
            version: "1.0.0",
            features: "",
            build: Build::NotCompiled(Some("more")),
            parts: &[],
        }],
        ..EMPTY
    };
    let said = fixture.refused(&unbuilt);
    assert!(
        said.contains("`more` compiles C that the table omits"),
        "{said}"
    );
}

#[test]
fn the_compiled_files_are_read_from_the_list_and_the_folders() {
    let fixture = Fixture::new();
    let entry = |build, features| Native {
        name: "x",
        version: "1",
        features,
        build,
        parts: &[],
    };
    fixture.write(
        "r/rocksdb_lib_sources.txt",
        "db/a.cc\n\nutil/build_version.cc\n",
    );
    let found = native::compiled(&entry(Build::Rocksdb, ""), &fixture.0.join("r")).unwrap();
    assert_eq!(
        Vec::from_iter(found),
        ["build_version.cc", "rocksdb/db/a.cc"]
    );
    for folder in ["common", "compress", "decompress", "dictBuilder", "legacy"] {
        fixture.write(&format!("z/zstd/lib/{folder}/{folder}.c"), "");
        fixture.write(&format!("z/zstd/lib/{folder}/xxhash.c"), "");
        fixture.write(&format!("z/zstd/lib/{folder}/{folder}.h"), "");
    }
    let read = |features| native::compiled(&entry(Build::Zstd, features), &fixture.0.join("z"));
    assert_eq!(read("").unwrap().len(), 4);
    let all = read("legacy,zdict_builder").unwrap();
    assert_eq!(all.len(), 6);
    assert!(all.contains("zstd/lib/legacy/legacy.c"));
}

#[test]
fn the_offered_licence_is_chosen_by_the_order_of_the_list() {
    let chosen = |text| licence::choose(text).map(Vec::from_iter);
    for (expression, taken) in [
        ("MIT OR Apache-2.0", vec!["Apache-2.0"]),
        ("Apache-2.0 / MIT", vec!["Apache-2.0"]),
        ("Unlicense OR MIT", vec!["MIT"]),
        ("GPL-2.0-only OR Zlib", vec!["Zlib"]),
        ("MIT AND BSD-3-Clause", vec!["BSD-3-Clause", "MIT"]),
        ("Apache-2.0 WITH LLVM-exception OR MIT", vec!["MIT"]),
        (
            "(MIT OR Apache-2.0) AND Unicode-3.0",
            vec!["Apache-2.0", "Unicode-3.0"],
        ),
    ] {
        assert_eq!(chosen(expression), Some(taken), "{expression}");
    }
    for refused in [
        "",
        "GPL-3.0-only",
        "MIT AND GPL-3.0-only",
        "Apache-2.0 WITH LLVM-exception",
        "MIT OR",
        "MIT Apache-2.0",
        "(MIT OR Apache-2.0",
        "MIT)",
    ] {
        assert_eq!(chosen(refused), None, "{refused}");
    }
}

#[test]
fn comments_and_copyright_lines_are_told_from_code_and_templates() {
    let text = "// first\n// Ann\n\nint a; // no\n/*\n Ben\n*/\nint b;\n";
    assert_eq!(
        native::comment_with(text, "Ben").as_deref(),
        Some("/*\n Ben\n*/\n")
    );
    assert_eq!(native::comment_with(text, "int b"), None);
    let spaced = "// CC0\n\n// waived\n\nint c;\n// apart\n";
    assert_eq!(
        native::comments(spaced),
        ["// CC0\n\n// waived\n", "// apart\n"]
    );
    let ended = "/* a */\n\n// b\n\n/* c */\n";
    assert_eq!(
        native::comments(ended),
        ["/* a */\n", "// b\n", "/* c */\n"]
    );
    let named = " * Copyright (c) 2001 A\n//  Copyright 2014 B\nCopyright © C\n\
                 // Copyright (c) D. All rights\n//  reserved.\n";
    assert_eq!(
        native::copyright_lines(named),
        [
            "Copyright (c) 2001 A",
            "Copyright 2014 B",
            "Copyright © C",
            "Copyright (c) D. All rights reserved.",
        ]
    );
    let not = "Copyright [yyyy] [name of copyright owner]\nCopyright (c) <year> <owner>\n\
               Copyright notice shall be included\nThe above copyright notice\n\
               Copyright (c)\nCopyright (C) 2011-present. All rights reserved.\n\
               Copyright (c) 2020. All rights reserved. Permission is hereby granted\n\
               Copyright 2020 Permission is hereby granted\n";
    assert_eq!(native::copyright_lines(not), Vec::<String>::new());
}

#[test]
fn a_text_needs_both_its_phrases() {
    let bsd =
        "// Redistribution and use in source and binary\n// forms\n// POSSIBILITY OF SUCH DAMAGE";
    assert!(licence::holds(bsd, "BSD-2-Clause"));
    assert!(!licence::holds(bsd, "BSD-3-Clause"));
    let three = format!("{bsd}\n// to endorse or promote products");
    assert!(licence::holds(&three, "BSD-3-Clause"));
    assert!(!licence::holds(&three, "BSD-2-Clause"));
    let isc = "Permission to use, copy, modify, and/or distribute this software for any purpose \
               with or without fee is hereby granted, provided that the above copyright notice";
    assert!(licence::holds(isc, "ISC"));
    assert!(!licence::holds(isc, "0BSD"));
    assert!(!licence::holds("under the CC0 license", "CC0-1.0"));
    assert!(!licence::holds(
        "Permission is hereby granted, free of charge",
        "MIT"
    ));

    assert!(!licence::opens_a_text("/// <font color=\"#CC0000\">"));
    assert!(licence::opens_a_text("// CC0: all rights are waived"));

    // Our own licence, and a native part taken whole, are held to the same.
    let fixture = Fixture::new();
    fixture.write("dep/c/one.c", "int one;\n");
    fixture.write("dep/COPYING.c", "");
    fixture.write("dep/build.rs", "fn main() {\n    b.file(\"c/one.c\");\n}\n");
    let whole = Tables {
        natives: &[Native {
            name: "dep",
            version: "1.0.0",
            features: "",
            build: Build::Named,
            parts: &[Part {
                file: "c/one.c",
                take: Take::Whole("MIT"),
            }],
        }],
        ..NATIVE
    };
    let said = fixture.refused(&whole);
    assert!(
        said.contains("c/one.c does not hold the text of MIT"),
        "{said}"
    );
    fixture.write("ws/LICENSE", "");
    let said = fixture.refused(&NATIVE);
    assert!(said.contains("LICENSE does not hold the text"), "{said}");
}

#[test]
fn rust_sources_give_their_texts_and_copyright_lines() {
    let fixture = Fixture::new();
    let inside = format!("/*\n * Copyright 2025 Inside authors.\n *\n * {BARE_MIT}\n */\n");
    fixture.write("dep/src/deep/routine.rs", &inside);
    fixture.write("dep/src/lib.rs", "// Copyright (c) 2026 Line\n");
    let text = fixture.notices(&EMPTY).expect("notices");
    assert!(text.contains("  src/deep/routine.rs: text 2\n"), "{text}");
    assert!(
        text.contains("----\n\n/*\n * Copyright 2025 Inside"),
        "{text}"
    );
    assert!(
        text.contains("    Copyright 2025 Inside authors.\n"),
        "{text}"
    );
    assert!(text.contains("    Copyright (c) 2026 Line\n"), "{text}");
}

#[test]
fn what_the_toolchain_says_and_the_packages_of_one_name_are_checked() {
    let root = workspace_root();
    let said = library_notices(&root, "no-such-target", false).expect_err("refused");
    assert!(said.contains("--target no-such-target` failed"), "{said}");
    // rustc knows this target and rustup ships no library for it, so none is ever installed: a
    // check looks at the host, what is written needs the target's own.
    let other = "mipsel-sony-psp";
    assert!(library_notices(&root, other, false).is_ok());
    assert!(library_notices(&root, other, true).is_err());
    assert!(!is_library_notices(""));

    let package = serde_json::json!({"name": "a", "version": "1.0.0"});
    let metadata = serde_json::json!({"packages": [package, package]});
    let said = by_name_and_version(&metadata).expect_err("refused");
    assert!(said.contains("two packages are a 1.0.0"), "{said}");
}

#[test]
fn this_workspace_has_every_notice_and_other_arguments_are_a_usage_error() {
    assert_eq!(run(&["check".into()]), 0);
    for args in [
        &[][..],
        &["write"],
        &["check", "x"],
        &["check", "--features"],
    ] {
        let args: Vec<OsString> = args.iter().map(OsString::from).collect();
        assert_eq!(run(&args), 2, "{args:?}");
    }
}
