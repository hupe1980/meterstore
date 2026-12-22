//! Three documentation conventions, enforced rather than reviewed.
//!
//! All three are about the same thing: what a reader of a *reference* doc is
//! entitled to. They want to know what the thing does and why it is the way it
//! is — neither a chapter, nor a diff, nor a plan.
//!
//! Needs no database and no feature flag, so this module carries no `#![cfg]`
//! gate.

use std::path::{Path, PathBuf};

/// Every documentation-bearing file: `src/`, `tests/`, the site pages,
/// `README.md` and `SECURITY.md`.
///
/// Two root Markdown files are deliberately absent, for different reasons.
/// `CHANGELOG.md` is the one place history belongs, and the whole point of the
/// second check is that it belongs *only* there. `AGENTS.md` teaches the
/// convention by counter-example — it shows the past-tense phrasing beside the
/// present-tense one — so the check it exists to explain would fail it.
fn documented_files() -> Vec<(PathBuf, String)> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .unwrap_or_else(|e| panic!("read {}: {e}", dir.display()))
            .map(|e| e.expect("dir entry").path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs" || e == "md") {
                out.push(path);
            }
        }
    }

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut paths = Vec::new();
    for dir in ["src", "tests", "site/content"] {
        walk(&root.join(dir), &mut paths);
    }
    paths.extend(ROOT_PAGES.map(|page| root.join(page)));

    assert!(paths.len() > 40, "the file walk found almost nothing");
    paths
        .into_iter()
        .map(|p| {
            let text = std::fs::read_to_string(&p).expect("read");
            (p, text)
        })
        .collect()
}

/// The Markdown files at the repository root that GitHub renders as pages and
/// whose relative links therefore resolve against the checkout.
const ROOT_PAGES: [&str; 2] = ["README.md", "SECURITY.md"];

/// Every relative link in a root page names a file that exists and, where it
/// carries a fragment into a site page, a heading that page has.
///
/// `SECURITY.md` states no boundary itself; it points at the page that does.
/// A pointer to a moved page or a renamed heading leaves a reporter with a
/// policy that names a defence and links nothing.
#[test]
fn every_relative_link_in_a_root_page_resolves() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut broken = Vec::new();
    for page in ROOT_PAGES {
        let text = std::fs::read_to_string(root.join(page)).expect("read");
        for target in markdown_link_targets(&text) {
            if target.contains("://") || target.starts_with('#') || target.starts_with("mailto:") {
                continue;
            }
            let (path, fragment) = target.split_once('#').unwrap_or((target, ""));
            let file = root.join(path);
            if !file.exists() {
                broken.push(format!("{page}: {target} (no such file)"));
            } else if !fragment.is_empty() {
                let body = std::fs::read_to_string(&file).expect("read link target");
                if !heading_anchors(&body).iter().any(|a| a == fragment) {
                    broken.push(format!("{page}: {target} (no such heading)"));
                }
            }
        }
    }
    assert!(broken.is_empty(), "broken links:\n{}", broken.join("\n"));
}

/// The `(target)` of every inline Markdown link `[text](target)`.
fn markdown_link_targets(text: &str) -> Vec<&str> {
    text.match_indices("](")
        .filter_map(|(at, _)| {
            let rest = &text[at + 2..];
            rest.find(')').map(|end| rest[..end].trim())
        })
        .collect()
}

/// The anchors a site page's headings produce: an explicit `{#id}`, or the
/// heading text slugified as the site generator does — lowercase, punctuation
/// dropped, whitespace runs joined by `-`.
fn heading_anchors(page: &str) -> Vec<String> {
    page.lines()
        .filter(|l| l.starts_with('#'))
        .map(|l| {
            let heading = l.trim_start_matches('#').trim();
            if let Some((_, id)) = heading.split_once("{#") {
                return id.trim_end_matches('}').to_owned();
            }
            heading
                .to_lowercase()
                .chars()
                .filter(|c| c.is_alphanumeric() || c.is_whitespace() || *c == '-' || *c == '_')
                .collect::<String>()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join("-")
        })
        .collect()
}

#[test]
fn the_link_check_catches_a_missing_page_and_a_renamed_heading() {
    let page = "## Errors, and which to retry\n## Locks {#locks-and-ddl}\n";
    let anchors = heading_anchors(page);
    assert!(anchors.contains(&"errors-and-which-to-retry".to_owned()));
    assert!(anchors.contains(&"locks-and-ddl".to_owned()));
    assert!(!anchors.contains(&"errors".to_owned()));
    assert_eq!(
        markdown_link_targets("see [a](x.md#y) and [b](https://e.org)"),
        ["x.md#y", "https://e.org"]
    );
}

/// The longest a single `///` block may run.
///
/// Module docs (`//!`) are exempt: a module's own documentation is where the
/// long-form argument belongs, and it is not standing between a reader and the
/// item after it.
const MAX_ITEM_DOC_LINES: usize = 60;

#[test]
fn no_item_doc_grows_into_a_chapter() {
    let mut offenders = Vec::new();

    for (path, text) in documented_files() {
        if path.extension().is_some_and(|e| e != "rs") {
            continue;
        }
        let mut run = 0usize;
        let mut start = 0usize;
        for (i, line) in text.lines().enumerate() {
            if line.trim_start().starts_with("///") {
                if run == 0 {
                    start = i + 1;
                }
                run += 1;
            } else {
                if run > MAX_ITEM_DOC_LINES {
                    offenders.push(format!("{}:{start} — {run} lines", path.display()));
                }
                run = 0;
            }
        }
        if run > MAX_ITEM_DOC_LINES {
            offenders.push(format!("{}:{start} — {run} lines", path.display()));
        }
    }

    assert!(
        offenders.is_empty(),
        "a doc comment runs past {MAX_ITEM_DOC_LINES} lines:\n  {}\n\
         A block that long buries the item after it. Move the argument to the \
         module documentation or to the guide, and leave the item saying what it \
         does and why.",
        offenders.join("\n  ")
    );
}

#[test]
fn reference_docs_are_not_a_changelog() {
    // Documentation says what is true. A reader arrives with a question about
    // the code in front of them, not about the code that used to be there — and
    // a doc that narrates its own history is stale the moment the next change
    // lands, in a way nothing detects.
    //
    // The phrases are the ones that only ever introduce history. "no longer" is
    // deliberately absent: "a column the configuration no longer declares" is a
    // *state* the schema comparison reports, not a note about a past release.
    // A floor rather than a proof. These are the spellings that *only* introduce
    // history; the bare past tense — "it was ~1.6 s, on the reasoning that …" —
    // is not on the list because "it was written by", "it was in force" and
    // "nothing was changed" are ordinary present-tense description, and a rule
    // that fired on all of them would be ignored rather than obeyed.
    const HISTORY: [&str; 15] = [
        "an earlier version",
        "a first draft",
        "previously",
        "in an earlier",
        "this release",
        "was renamed",
        "has been replaced",
        "we changed",
        "before this change",
        "the old behaviour",
        "the previous behaviour",
        "originally",
        "formerly",
        "at one point",
        "until recently",
    ];

    // "used to" needs a grammar rule rather than a substring, because English
    // spells two unrelated things the same way: *"used to cast incoming
    // batches"* is a purpose, and *"each used to reassemble the builder"* is a
    // changelog. The purposive sense is passive or sentence-initial — it follows
    // a form of "to be", a comma, or a full stop. Anything else is a subject
    // doing something it no longer does.
    const PURPOSIVE_LEAD_IN: [&str; 7] = ["is", "are", "be", "been", "being", "was", "were"];
    fn narrates_the_past(line: &str) -> bool {
        let lower = line.to_lowercase();
        let mut from = 0;
        while let Some(at) = lower[from..].find("used to ") {
            let at = from + at;
            let before = lower[..at].trim_end();
            // Sentence-initial, or the start of the comment's own text.
            let initial = before.is_empty()
                || before.ends_with('.')
                || before.ends_with(',')
                || before.ends_with("//")
                || before.ends_with("///")
                || before.ends_with("//!");
            let lead_in = before.rsplit([' ', '\t']).next().unwrap_or("");
            if !initial && !PURPOSIVE_LEAD_IN.contains(&lead_in) {
                return true;
            }
            from = at + "used to ".len();
        }
        false
    }

    /// The comment part of a Rust line, leading or trailing.
    ///
    /// `://` is skipped so a URL in a string literal is not read as one.
    fn comment_of(line: &str) -> Option<&str> {
        let bytes = line.as_bytes();
        (0..line.len().saturating_sub(1)).find_map(|i| {
            (bytes[i] == b'/' && bytes[i + 1] == b'/' && (i == 0 || bytes[i - 1] != b':'))
                .then(|| &line[i..])
        })
    }

    let mut offenders = Vec::new();
    for (path, text) in documented_files() {
        // This file names the phrases it forbids.
        if path.ends_with("doc_conventions.rs") {
            continue;
        }
        let is_rust = path.extension().is_some_and(|e| e == "rs");
        for (i, line) in text.lines().enumerate() {
            // In Rust, the comment part of the line — trailing comments carry
            // documentation too, and a check that only saw leading ones would
            // pass a file whose asides narrate its history. In Markdown, the
            // whole line.
            let line = match is_rust {
                false => line,
                true => match comment_of(line) {
                    Some(comment) => comment,
                    None => continue,
                },
            };
            let lower = line.to_lowercase();
            let found = HISTORY
                .iter()
                .find(|p| lower.contains(**p))
                .copied()
                .or_else(|| narrates_the_past(line).then_some("used to"));
            if let Some(found) = found {
                offenders.push(format!(
                    "{}:{}: {found:?} — {}",
                    path.display(),
                    i + 1,
                    line.trim()
                ));
            }
        }
    }

    assert!(
        offenders.is_empty(),
        "a reference doc reads like a changelog:\n  {}\n\
         State what is true now. History belongs in CHANGELOG.md, which is the \
         one file this check does not read.",
        offenders.join("\n  ")
    );
}

#[test]
fn the_published_docs_are_not_a_backlog() {
    // The landing page, guides and README describe the shipped behavior.
    // Match explicit promises so ordinary phrases like "query planned" stay valid.
    const PLANS: [&str; 12] = [
        "not yet implemented",
        "not yet supported",
        "not yet exercised",
        "on the roadmap",
        "in a future release",
        "will be added",
        "is planned for",
        "are planned for",
        "we intend to",
        "todo:",
        "fixme",
        "coming soon",
    ];

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let site = root.join("site/content");
    let readme = root.join("README.md");
    let mut offenders = Vec::new();
    for (path, text) in documented_files() {
        if path != readme && !path.starts_with(&site) {
            continue;
        }
        for (i, line) in text.lines().enumerate() {
            let lower = line.to_lowercase();
            if let Some(found) = PLANS.iter().find(|p| lower.contains(**p)) {
                offenders.push(format!(
                    "{}:{}: {found:?} — {}",
                    path.display(),
                    i + 1,
                    line.trim()
                ));
            }
        }
    }

    assert!(
        offenders.is_empty(),
        "a published page carries a plan:\n  {}\n\
         Say what the code does. What it does not do yet belongs in the backlog, \
         which is not published — and a gap worth warning a reader about is a \
         limitation, stated as one.",
        offenders.join("\n  ")
    );
}

#[test]
fn no_message_carries_a_lost_line_continuation() {
    // A long message is split across lines with a trailing `\`, which joins the
    // next line and drops its indentation. A continuation lost in an edit still
    // compiles — the string just carries the indentation as a run of spaces in
    // the middle of a sentence, which `rustfmt` does not touch and only the
    // reader of the error sees. The tell is a line whose quoted text, before it
    // closes, holds a word, ten or more spaces, and another word.
    let gap = |line: &str| -> bool {
        let Some(open) = line.trim_start().strip_prefix('"') else {
            return false;
        };
        let quoted = open.split('"').next().unwrap_or("");
        let bytes = quoted.as_bytes();
        let mut run = 0;
        for (i, b) in bytes.iter().enumerate() {
            if *b == b' ' {
                run += 1;
            } else {
                // After an explicit `\n` the spaces are layout the string asks
                // for — a DDL statement indented for the server log.
                let after_newline = i >= run + 2 && &bytes[i - run - 2..i - run] == b"\\n";
                if run >= 10 && i > run && bytes[i - run - 1] != b' ' && !after_newline {
                    return true;
                }
                run = 0;
            }
        }
        false
    };
    let sources: Vec<(std::path::PathBuf, String)> = documented_files()
        .into_iter()
        .filter(|(p, _)| {
            p.extension().is_some_and(|e| e == "rs")
                && p.starts_with(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"))
        })
        .collect();
    assert!(
        sources.len() > 30,
        "the scan read {} source files; a guard that reads nothing passes everything",
        sources.len()
    );
    let offenders: Vec<String> = sources
        .into_iter()
        .flat_map(|(p, text)| {
            text.lines()
                .enumerate()
                .filter(|(_, l)| gap(l))
                .map(|(n, _)| format!("{}:{}", p.display(), n + 1))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "a message lost a `\\` continuation: {offenders:#?}"
    );
}

#[test]
fn a_boundary_move_is_raised_through_the_constructor_that_counts_it() {
    // `meterstore.tiering.boundary_moved` is recorded by `Error::boundary_moved`.
    // A struct literal anywhere else raises the error without the count, and the
    // instrument then reads low for exactly the site nobody remembered.
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let sources: Vec<(std::path::PathBuf, String)> = documented_files()
        .into_iter()
        .filter(|(p, _)| {
            p.starts_with(&root)
                && p.extension().is_some_and(|e| e == "rs")
                && !p.ends_with("error.rs")
        })
        .collect();
    assert!(
        sources.len() > 30,
        "the scan read {} source files; a guard that reads nothing passes everything",
        sources.len()
    );
    let offenders: Vec<String> = sources
        .into_iter()
        .flat_map(|(p, text)| {
            // Only the code before a file's test module: a test may build the
            // value it asserts about.
            let code = text.split("#[cfg(test)]").next().unwrap_or("").to_string();
            code.lines()
                .enumerate()
                .filter(|(_, l)| l.contains("BoundaryMoved {") && !l.contains("{ .. }"))
                .map(|(n, _)| format!("{}:{}", p.display(), n + 1))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "raise it with Error::boundary_moved, which counts it: {offenders:#?}"
    );

    // The one uncounted form ends a retry loop whose rounds were each counted,
    // and has exactly one caller; a second would raise a move nobody counts.
    let uncounted: Vec<String> = documented_files()
        .into_iter()
        .filter(|(p, _)| p.starts_with(&root) && !p.ends_with("error.rs"))
        .flat_map(|(p, text)| {
            text.lines()
                .enumerate()
                .filter(|(_, l)| l.contains("boundary_moved_exhausted("))
                .map(|(n, _)| format!("{}:{}", p.display(), n + 1))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        uncounted.len(),
        1,
        "boundary_moved_exhausted is for the end of the append retry loop only: {uncounted:#?}"
    );
}

#[test]
fn the_test_count_is_one_figure() {
    // The README's figure is the newest release's, and that release's figure is
    // the sum of its own breakdown. A count edited in one place drifts from the
    // other silently; the figures themselves come from test output.
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let read = |name: &str| std::fs::read_to_string(root.join(name)).expect(name);
    let number = |text: &str| -> u32 {
        text.trim_matches(|c: char| !c.is_ascii_digit())
            .parse()
            .unwrap_or_else(|_| panic!("not a count: {text:?}"))
    };

    let readme = read("README.md");
    let claimed = readme
        .split("**")
        .find(|part| part.ends_with(" tests"))
        .map(number)
        .expect("README.md states **N tests**");

    let changelog = read("CHANGELOG.md");
    let line = changelog
        .lines()
        .find(|l| l.contains(" tests pass ("))
        .expect("the newest release states `N tests pass (…)`");
    let (total, breakdown) = line.split_once(" tests pass (").unwrap();
    let parts: u32 = breakdown
        .split([',', ' '])
        .filter(|w| w.chars().all(|c| c.is_ascii_digit()) && !w.is_empty())
        .map(number)
        .sum();

    assert_eq!(number(total), parts, "CHANGELOG.md: {line}");
    assert_eq!(
        claimed,
        number(total),
        "README.md and CHANGELOG.md disagree"
    );
}
