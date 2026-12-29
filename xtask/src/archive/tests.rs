use std::os::unix::fs::PermissionsExt;

use super::*;

fn script(path: &Path, body: &str) {
    std::fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

// Answers from a file for each option, and only about a copy, in the C locale.
const READELF: &str = "test \"$LC_ALL\" = C || exit 1; case \"$2\" in */programs/*) exit 1;; esac
f=\"$(dirname \"$0\")/readelf$1\"; cat \"$f-$(basename \"$2\")\" 2>/dev/null || cat \"$f\"";
const HEADER: &str = "Class: ELF64\nType: DYN\nMachine: Advanced Micro Devices X86-64\n";
const LOADER: &str = "[Requesting program interpreter: /lib64/ld-linux-x86-64.so.2]";
const LLD: &str = " VMA   LMA Size Align Out     In      Symbol\n";
const NOTICE: &str =
    "GNU GENERAL PUBLIC LICENSE\n<https://www.gnu.org/licenses/why-not-lgpl.html>.\n\
                      GCC RUNTIME LIBRARY EXCEPTION\nrequirements of the\nlicense of GCC.\n";

/// A committed tree, and beside it stand-ins for the programs and all else an archive takes.
fn inputs() -> (Scratch, Inputs) {
    let folder = Scratch::new("archive-test").unwrap();
    let at = |name: &str| folder.0.join(name);
    for made in ["tree", "programs", "notices"] {
        std::fs::create_dir(at(made)).unwrap();
    }
    std::fs::write(at("tree/LICENSE"), "the licence").unwrap();
    for args in ["init -q", "add LICENSE", "commit -q -m one"] {
        let mut git = Command::new("git");
        git.current_dir(at("tree"))
            .env("GIT_CONFIG_GLOBAL", "/dev/null");
        git.args("-c user.name=t -c user.email=t@t -c core.hooksPath=/dev/null".split(' '));
        said(git.args(args.split(' '))).unwrap();
    }
    let commit = git(&at("tree"), &["rev-parse", "HEAD"]).unwrap();
    let version = format!(
        "case \"$0\" in */programs/*) exit 1;; esac; echo 'grax {VERSION} (commit {commit})'"
    );
    script(&at("programs/grax"), &version);
    script(
        &at("programs/grax-server"),
        "echo from-the-archive >&2; exit 3",
    );
    script(&at("readelf"), READELF);
    std::fs::write(at("notices").join(NOTICES_FILE), "notices").unwrap();
    std::fs::write(at("notices").join(LIBRARY_FILE), "library").unwrap();
    std::fs::write(at("gcc"), NOTICE).unwrap();
    std::fs::write(at("map"), "LOAD x.o\nlibstdc++_nonshared.a(x.o)").unwrap();
    std::fs::write(at("map2"), format!("{LLD}1 1 4 4 /x/libgcc.a(y.o):(.text)")).unwrap();
    std::fs::write(at("readelf-h"), HEADER).unwrap();
    std::fs::write(at("readelf-l"), LOADER).unwrap();
    std::fs::write(at("readelf--version-info"), "Name: GLIBC_2.28").unwrap();
    std::fs::write(at("readelf-d"), "Shared library: [libc.so.6]").unwrap();
    let inputs = Inputs {
        root: at("tree"),
        programs: at("programs"),
        notices: at("notices"),
        out: at("out"),
        commit,
        gcc_notices: vec![at("gcc")],
        link_maps: vec![at("map"), at("map2")],
        readelf: at("readelf"),
    };
    (folder, inputs)
}

#[test]
fn the_same_input_gives_the_same_bytes_and_nothing_of_the_machine() {
    let (folder, mut inputs) = inputs();
    let time: u64 = commit_time(&inputs).unwrap();
    let first = read(&pack(&inputs).unwrap()).unwrap();
    inputs.out = folder.0.join("again");
    let archive = pack(&inputs).unwrap();
    assert_eq!(first, read(&archive).unwrap());
    let line = format!("{}  {}.tar.gz\n", sum(&first), name());
    assert_eq!(text(&inputs.out.join(SUMS)).unwrap(), line);
    let mut unzip = Command::new("gzip");
    let tar = unzip.arg("-dc").arg(&archive).output().unwrap().stdout;
    let octal = |field: &[u8]| {
        u64::from_str_radix(std::str::from_utf8(&field[..field.len() - 1]).unwrap(), 8).unwrap()
    };
    let (mut at, mut held) = (0, Vec::new());
    while tar[at] != 0 {
        let header = &tar[at..at + 512];
        let path = String::from_utf8_lossy(&header[..100]).replace('\0', "");
        assert_eq!(octal(&header[108..116]) + octal(&header[116..124]), 0);
        assert_eq!(octal(&header[136..148]), time, "{path}");
        let path = path.strip_prefix(&format!("{}/", name())).unwrap();
        held.push(format!("{:o} {path}", octal(&header[100..108])));
        at += 512 + (octal(&header[124..136]) as usize).next_multiple_of(512);
    }
    let expected = "755 ,644 BUILD-INFO.txt,644 GCC-RUNTIME-NOTICE.txt,644 LICENSE,644 README.md,\
                    644 RUST-LIBRARY-COPYRIGHT.html,644 THIRD-PARTY-NOTICES.txt,755 bin/,\
                    755 bin/grax,755 bin/grax-server";
    assert_eq!(held.join(","), expected);
    // Two blocks of nothing end the file.
    assert_eq!(tar[at..], [0; 1024]);
    let record = String::from_utf8_lossy(&tar);
    for part in [
        "by the link maps: libgcc.a, libstdc++_nonshared.a\n",
        "needs: libc.so.6\n",
    ] {
        assert!(record.contains(part), "{part}");
    }
}

#[test]
fn what_does_not_match_is_refused() {
    let refused = |change: &dyn Fn(&mut Inputs), why: &str| {
        let (_folder, mut inputs) = inputs();
        change(&mut inputs);
        let error = pack(&inputs).expect_err(why);
        assert!(error.contains(why), "{why}: {error}");
        assert!(!inputs.out.exists(), "{why}");
    };
    let dirty = |i: &mut Inputs| std::fs::write(i.root.join("new"), "").unwrap();
    refused(&dirty, "the tree has changes");
    refused(&|i| i.commit = "0".repeat(40), "the tree is at");
    let other = |i: &mut Inputs| script(&i.programs.join("grax"), "echo grax 0.1.0");
    refused(&other, "`grax --version` says");
    let other_machine = HEADER.replace("Advanced Micro Devices X86-64", "AArch64");
    let (small, object) = (HEADER.replace("64\n", "32\n"), HEADER.replace("DYN", "REL"));
    let unended = NOTICE.replace("why-not-lgpl", "");
    let cut = NOTICE.replace("license of GCC.", "");
    for (file, holds, why) in [
        ("readelf-h", small.as_str(), "not an x86-64 program"),
        ("readelf-h", &other_machine, "not an x86-64 program"),
        ("readelf-h", &object, "not an x86-64 program"),
        ("readelf--version-info", "", "no GLIBC_ version"),
        (
            "readelf--version-info",
            "Name: GLIBC_2.29",
            "needs GLIBC_2.29",
        ),
        (
            "readelf--version-info",
            "Name: GLIBC_2.2 Name: Z_1",
            "needs Z_1",
        ),
        (
            "readelf-d",
            "Shared library: [libz.so.1]",
            "library libz.so.1",
        ),
        (
            "readelf-d",
            "Shared library: [/lib/libc.so.6]",
            "library /lib",
        ),
        ("readelf-d", "(RPATH)", "(RPATH)"),
        ("readelf-d", "(RUNPATH)", "(RUNPATH)"),
        ("map", "libgcc.a(x.o)", "a file that is not one"),
        ("map2", LLD, "a file that is not one"),
        ("map2", "a.o:(.text)", "a file that is not one"),
        ("readelf-l-grax-server", "", "grax-server: not started"),
        ("gcc", &unended, "why-not-lgpl"),
        ("gcc", &cut, "requirements of the license"),
    ] {
        let change = |i: &mut Inputs| {
            std::fs::write(i.readelf.with_file_name(file), holds).unwrap();
        };
        refused(&change, why);
    }
    refused(&|i| i.link_maps.clear(), "no link map");
}

#[test]
fn a_failed_run_leaves_no_pair_of_an_earlier_one() {
    let (_folder, inputs) = inputs();
    let archive = pack(&inputs).unwrap();
    release(&inputs, || false).expect_err("no notices");
    assert!(!archive.exists() && !inputs.out.join(SUMS).exists());
}

#[test]
fn smoke_starts_the_programs_of_an_archive_whose_sum_is_right() {
    let (_folder, inputs) = inputs();
    let archive = pack(&inputs).unwrap();
    let error = smoke(&archive).expect_err("a server that ends at once");
    assert!(error.contains("from-the-archive"), "{error}");
    std::fs::write(inputs.out.join(SUMS), "0  other\n").unwrap();
    let error = smoke(&archive).expect_err("a wrong sum");
    assert!(error.contains("does not hold the sum"), "{error}");
}

#[test]
fn versions_are_compared_as_numbers_family_by_family() {
    let listing = "Name: GLIBC_2.3.4 Name: GLIBC_2.28 Name: GLIBCXX_3.4.25 Name: CXXABI_TM_1 \
                   Name: GCC_7.0.0";
    assert_eq!(symbols::above_floor(listing), Vec::<String>::new());
    let newer = "GLIBC_2.100 GLIBC_ABI_DT_RELR GLIBCXX_3.4.26 CXXABI_1.3.12 GCC_12.0.0 OTHER_9";
    let listing = newer.replace(' ', " Name: ");
    let found = symbols::above_floor(&format!("Name: {listing}"));
    assert_eq!(found.join(" "), newer);
    let floor = symbols::FLOOR.map(|(family, most)| format!("Name: {family}{most} "));
    assert!(symbols::floor_differs(&floor.concat()).is_empty());
    assert_eq!(symbols::floor_differs(&floor[1..].concat()).len(), 1);
}
