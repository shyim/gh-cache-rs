//! `@actions/glob` as `@actions/cache` uses it: a match stands for all that is in it, so that only the topmost ones matter.

use std::collections::HashSet;
use std::env;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, MAIN_SEPARATOR, Path, PathBuf};

use anyhow::{Context, Result, bail};

const ESCAPE: Option<char> = if cfg!(windows) { None } else { Some('\\') };

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Char(char),
    One,
    Many,
    /// Ranges of characters, and whether it is for all others.
    Set(Vec<(char, char)>, bool),
}

#[derive(Debug, Clone, PartialEq)]
enum Segment {
    Literal(String),
    Glob(Vec<Token>),
    /// `**`: any number of segments.
    Globstar,
}

#[derive(Debug)]
struct Pattern {
    is_negated: bool,
    only_directories: bool,
    /// What comes before the first wildcard.
    root: PathBuf,
    segments: Vec<Segment>,
}

fn fold(c: char) -> char {
    if cfg!(windows) {
        c.to_lowercase().next().unwrap_or(c)
    } else {
        c
    }
}

fn tokens(text: &str) -> Vec<Token> {
    let chars: Vec<char> = text.chars().collect();
    let (mut tokens, mut at) = (Vec::new(), 0);
    while let Some(&c) = chars.get(at) {
        at += 1;
        tokens.push(match c {
            _ if Some(c) == ESCAPE && at < chars.len() => {
                at += 1;
                Token::Char(chars[at - 1])
            }
            '*' => Token::Many,
            '?' => Token::One,
            '[' => match set(&chars, at) {
                Some((token, next)) => {
                    at = next;
                    token
                }
                None => Token::Char('['),
            },
            _ => Token::Char(c),
        });
    }
    tokens
}

/// What is between brackets, and where it goes on.
fn set(chars: &[char], mut at: usize) -> Option<(Token, usize)> {
    let is_negated = matches!(chars.get(at)?, '!' | '^');
    at += usize::from(is_negated);
    let (start, mut ranges) = (at, Vec::new());
    loop {
        let next = |at: &mut usize| {
            if Some(*chars.get(*at)?) == ESCAPE {
                *at += 1;
            }
            *at += 1;
            chars.get(*at - 1).copied()
        };
        if *chars.get(at)? == ']' && at > start {
            return Some((Token::Set(ranges, is_negated), at + 1));
        }
        let first = next(&mut at)?;
        let mut last = first;
        if chars.get(at) == Some(&'-') && chars.get(at + 1).is_some_and(|&it| it != ']') {
            at += 1;
            last = next(&mut at)?;
        }
        ranges.push((first, last));
    }
}

impl Segment {
    fn new(text: &str) -> Self {
        if text == "**" {
            return Self::Globstar;
        }
        let tokens = tokens(text);
        let literal: Option<String> = tokens
            .iter()
            .map(|it| match it {
                Token::Char(c) => Some(*c),
                // `[*]` is a way to escape.
                Token::Set(ranges, false) => match ranges[..] {
                    [(first, last)] if first == last => Some(first),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        literal.map_or(Self::Glob(tokens), Self::Literal)
    }

    fn matches(&self, name: &str) -> bool {
        match self {
            Self::Literal(text) => {
                text == name || cfg!(windows) && text.chars().map(fold).eq(name.chars().map(fold))
            }
            Self::Glob(tokens) => {
                !name.is_empty() && matches_tokens(tokens, &name.chars().collect::<Vec<_>>())
            }
            Self::Globstar => true,
        }
    }
}

fn matches_tokens(tokens: &[Token], name: &[char]) -> bool {
    // Where to go on if it does not work out: one more character for the last `*`.
    let (mut token, mut at, mut retry) = (0, 0, None);
    while at < name.len() {
        let c = fold(name[at]);
        let is_match = match tokens.get(token) {
            Some(Token::Many) => {
                retry = Some((token, at));
                token += 1;
                continue;
            }
            Some(Token::One) => true,
            Some(Token::Char(it)) => fold(*it) == c,
            Some(Token::Set(ranges, is_negated)) => {
                let is_in =
                    |(first, last): &(char, char)| (fold(*first)..=fold(*last)).contains(&c);
                ranges.iter().any(is_in) != *is_negated
            }
            None => false,
        };
        if is_match {
            (token, at) = (token + 1, at + 1);
        } else if let Some((many, from)) = retry {
            (token, at, retry) = (many + 1, from + 1, Some((many, from + 1)));
        } else {
            return false;
        }
    }
    tokens[token..].iter().all(|it| *it == Token::Many)
}

/// Whether all of `names` is matched. If it `is_partial`, more names may have to follow.
fn matches_segments(segments: &[Segment], names: &[String], is_partial: bool) -> bool {
    match (segments, names) {
        (_, []) if is_partial => true,
        ([], names) => names.is_empty(),
        ([Segment::Globstar, rest @ ..], names) => {
            (0..=names.len()).any(|skipped| matches_segments(rest, &names[skipped..], is_partial))
        }
        (_, []) => false,
        ([segment, segments @ ..], [name, names @ ..]) => {
            segment.matches(name) && matches_segments(segments, names, is_partial)
        }
    }
}

fn home() -> Result<PathBuf> {
    let name = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    let home = env::var_os(name).filter(|it| !it.is_empty());
    home.map(PathBuf::from)
        .with_context(|| format!("{name} is not set"))
}

/// Of a path without wildcards: everything but the prefix and the root.
fn names(path: &Path) -> Vec<String> {
    path.components()
        .filter_map(|it| match it {
            Component::Normal(name) => Some(name.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect()
}

fn root_of(path: &Path) -> PathBuf {
    path.components()
        .take_while(|it| matches!(it, Component::Prefix(_) | Component::RootDir))
        .collect()
}

impl Pattern {
    fn new(text: &str, directory: &Path) -> Result<Self> {
        let (mut text, mut is_negated) = (text.trim(), false);
        while let Some(rest) = text.strip_prefix('!') {
            (text, is_negated) = (rest.trim(), !is_negated);
        }
        if text.is_empty() {
            bail!("pattern cannot be empty");
        }
        let is_separator = |c| c == '/' || c == MAIN_SEPARATOR;
        let mut parts = text
            .split(is_separator)
            .filter(|it| !it.is_empty())
            .peekable();

        // Where the pattern starts.
        let base =
            if text == "~" || text.starts_with("~/") || cfg!(windows) && text.starts_with("~\\") {
                parts.next();
                home()?
            } else if text.starts_with(is_separator) {
                root_of(directory)
            } else if cfg!(windows) && parts.peek().is_some_and(|it| it.ends_with(':')) {
                PathBuf::from(format!("{}\\", parts.next().unwrap_or_default()))
            } else {
                directory.to_owned()
            };
        let mut segments: Vec<Segment> = names(&base).into_iter().map(Segment::Literal).collect();
        for part in parts {
            match part {
                "." => {}
                ".." => {
                    if !matches!(segments.pop(), Some(Segment::Literal(_)) | None) {
                        bail!("Invalid pattern '{text}'. '..' cannot follow a wildcard.");
                    }
                }
                _ => segments.push(Segment::new(part)),
            }
        }
        let literals = segments.iter().map_while(|it| match it {
            Segment::Literal(name) => Some(name),
            _ => None,
        });
        Ok(Self {
            is_negated,
            only_directories: text.ends_with(is_separator),
            root: root_of(&base).join(literals.collect::<PathBuf>()),
            segments,
        })
    }
}

struct Search<'a> {
    patterns: &'a [Pattern],
    found: Vec<PathBuf>,
}

impl Search<'_> {
    /// `names` are those of `path`. `above` are the real paths of the directories it is in.
    fn visit(
        &mut self,
        path: &Path,
        names: &mut Vec<String>,
        above: &mut Vec<PathBuf>,
    ) -> Result<()> {
        let (mut as_file, mut as_directory) = (false, false);
        for pattern in self.patterns {
            if matches_segments(&pattern.segments, names, false) {
                as_directory = !pattern.is_negated;
                if !pattern.only_directories {
                    as_file = !pattern.is_negated;
                }
            }
        }
        let goes_on = self
            .patterns
            .iter()
            .any(|it| !it.is_negated && matches_segments(&it.segments, names, true));
        if !as_file && !as_directory && !goes_on {
            return Ok(());
        }
        // This follows links. Those that lead nowhere are left out.
        let metadata = match fs::metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error).with_context(|| path.display().to_string()),
        };
        if !metadata.is_dir() {
            if as_file {
                self.found.push(path.to_owned());
            }
            return Ok(());
        }
        if as_directory {
            self.found.push(path.to_owned());
        }
        // For more below it, a pattern has to have a segment left.
        let has_more = goes_on
            && self.patterns.iter().any(|it| {
                let is_longer =
                    it.segments.len() > names.len() || it.segments.contains(&Segment::Globstar);
                !it.is_negated && is_longer && matches_segments(&it.segments, names, true)
            });
        if !has_more {
            return Ok(());
        }
        let real = fs::canonicalize(path).with_context(|| path.display().to_string())?;
        if above.contains(&real) {
            return Ok(());
        }
        above.push(real);
        let mut children = fs::read_dir(path)
            .and_then(|it| {
                it.map(|it| Ok(it?.file_name()))
                    .collect::<std::io::Result<Vec<_>>>()
            })
            .with_context(|| path.display().to_string())?;
        children.sort();
        for child in children {
            names.push(child.to_string_lossy().into_owned());
            self.visit(&path.join(&child), names, above)?;
            names.pop();
        }
        above.pop();
        Ok(())
    }
}

/// Whether a walk of `ancestor` gets to `path`, as it does not follow links.
fn is_reached_from(ancestor: &Path, path: &Path) -> bool {
    path.ancestors()
        .skip(1)
        .take_while(|it| it.starts_with(ancestor))
        .all(|it| fs::symlink_metadata(it).is_ok_and(|it| it.is_dir()))
}

/// The topmost files and directories that match.
pub fn resolve(patterns: &[String], directory: &Path) -> Result<Vec<PathBuf>> {
    let patterns: Vec<Pattern> = patterns
        .iter()
        .filter(|it| !it.trim().is_empty() && !it.trim().starts_with('#'))
        .map(|it| Pattern::new(it, directory))
        .collect::<Result<_>>()?;

    let roots: HashSet<&PathBuf> = (patterns.iter().filter(|it| !it.is_negated))
        .map(|it| &it.root)
        .collect();
    let mut search = Search {
        patterns: &patterns,
        found: Vec::new(),
    };
    let mut seen = HashSet::new();
    for pattern in patterns.iter().filter(|it| !it.is_negated) {
        let root = &pattern.root;
        // The search from further up gets there too.
        if root
            .ancestors()
            .skip(1)
            .any(|it| roots.contains(&it.to_owned()))
            || !seen.insert(root)
        {
            continue;
        }
        search.visit(root, &mut names(root), &mut Vec::new())?;
    }

    let mut found = search.found;
    let all: HashSet<PathBuf> = found.iter().cloned().collect();
    found.retain(|path| {
        let mut above = path.ancestors().skip(1).filter(|it| all.contains(*it));
        !above.any(|it| is_reached_from(it, path))
    });
    Ok(found)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn tree(paths: &[&str]) -> tempfile::TempDir {
        let directory = tempfile::tempdir().unwrap();
        for path in paths {
            let path = directory.path().join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "").unwrap();
        }
        directory
    }

    fn found(directory: &Path, patterns: &[&str]) -> Vec<String> {
        let patterns: Vec<String> = patterns.iter().map(|&it| it.to_owned()).collect();
        let found = resolve(&patterns, directory).unwrap();
        let relative = |it: &PathBuf| it.strip_prefix(directory).unwrap().display().to_string();
        found.iter().map(relative).collect()
    }

    #[test]
    fn finds_what_the_toolkit_does() {
        let tree = tree(&[
            "node_modules/a/index.js",
            "packages/x/node_modules/b/index.js",
            "packages/y/node_modules/c/index.js",
            "packages/y/src/main.ts",
            ".hidden/file",
            "we[i]rd/file",
        ]);
        let at = tree.path();
        assert_eq!(found(at, &["node_modules"]), ["node_modules"]);
        assert_eq!(
            found(at, &["node_modules/", "node_modules/a/index.js/"]),
            ["node_modules"]
        );
        assert_eq!(
            found(at, &["missing", "node_modules/a/../a"]),
            ["node_modules/a"]
        );
        assert_eq!(
            found(at, &["**/node_modules"]),
            [
                "node_modules",
                "packages/x/node_modules",
                "packages/y/node_modules"
            ]
        );
        assert_eq!(
            found(at, &["packages/*/node_modules", "!packages/x/node_modules"]),
            ["packages/y/node_modules"]
        );
        assert_eq!(found(at, &["packages/y/**"]), ["packages/y"]);
        assert_eq!(
            found(at, &["packages/y/*", "!**/src"]),
            ["packages/y/node_modules"]
        );
        assert_eq!(
            found(at, &["**/*.ts", "packages/[xz]/*"]),
            ["packages/x/node_modules", "packages/y/src/main.ts"]
        );
        // As with the toolkit, a leading dot is nothing special.
        assert_eq!(found(at, &["*idde?"]), [".hidden"]);
        assert_eq!(found(at, &["*"]).len(), 4);
        assert_eq!(found(at, &["we[[]i]rd", "# no", "."]), [""]);
        assert_eq!(found(at, &["we[[]i]rd"]), ["we[i]rd"]);
    }

    #[test]
    fn copes_with_links() {
        let tree = tree(&["a/file", "b/file"]);
        let at = tree.path();
        std::os::unix::fs::symlink(at, at.join("a/up")).unwrap();
        std::os::unix::fs::symlink("nowhere", at.join("a/broken")).unwrap();
        std::os::unix::fs::symlink("../b", at.join("a/b")).unwrap();
        assert_eq!(found(at, &["a/broken"]), Vec::<String>::new());
        // Files behind a link are not in the archive with the directory the link is in.
        let all = found(at, &["a/**"]);
        assert!(all.contains(&"a".to_owned()) && all.contains(&"a/b/file".to_owned()));
        assert!(!all.contains(&"a/file".to_owned()));
    }

    #[test]
    fn matches_names() {
        let is_match = |pattern: &str, name: &str| Segment::new(pattern).matches(name);
        assert!(is_match("*.t*t", "a.test.txt") && is_match("a*", "a") && is_match("[a-c]?", "b1"));
        assert!(is_match("[!a]", "b") && !is_match("[!a]", "a") && is_match("\\*", "*"));
        assert!(!is_match("*.js", "a.ts") && !is_match("a", "ab") && is_match("[]a]", "]"));
        assert!(is_match("[open", "[open") && is_match("[*]x", "*x") && !is_match("[*]x", "ax"));
    }
}
