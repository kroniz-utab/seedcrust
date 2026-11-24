//! Byte-level glob matcher matching EarthScope `libslink` `sl_globmatch()` (`globmatch.c`).

/// Match `string` against `pattern` using SeedLink glob semantics:
/// - `*` matches zero or more bytes
/// - `?` matches any single byte
/// - `[abc]`, `[a-z]`, `[!abc]`, `[^abc]` character classes (leading `]` and `-` are literal;
///   descending ranges `[z-a]` are literal characters; escapes are not interpreted inside `[...]`)
/// - `\` escapes the next byte (a trailing `\` matches literal `\`)
pub fn glob_match(string: &str, pattern: &str) -> bool {
    let s = string.as_bytes();
    let p = pattern.as_bytes();

    let mut si = 0usize;
    let mut pi = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_si = 0usize;
    let mut star_skip: Option<u8> = None;

    loop {
        if pi == p.len() {
            if si == s.len() {
                return true;
            }
            if !backtrack(s, &mut si, &mut pi, star_pi, &mut star_si, star_skip) {
                return false;
            }
            continue;
        }

        let c = p[pi];
        pi += 1;

        match c {
            b'?' => {
                if si == s.len() {
                    if !backtrack(s, &mut si, &mut pi, star_pi, &mut star_si, star_skip) {
                        return false;
                    }
                    continue;
                }
                si += 1;
            }
            b'*' => {
                while pi < p.len() && p[pi] == b'*' {
                    pi += 1;
                }
                if pi == p.len() {
                    return true;
                }

                let next = p[pi];
                let skip = if next == b'\\' && pi + 1 < p.len() {
                    Some(p[pi + 1])
                } else if next == b'?' || next == b'[' {
                    None
                } else {
                    Some(next)
                };

                star_skip = skip;
                if let Some(target) = skip {
                    let Some(rel) = s[si..].iter().position(|&b| b == target) else {
                        return false;
                    };
                    si += rel;
                }

                star_pi = Some(pi - 1);
                star_si = si;
            }
            b'[' => {
                if si == s.len() {
                    if !backtrack(s, &mut si, &mut pi, star_pi, &mut star_si, star_skip) {
                        return false;
                    }
                    continue;
                }
                let mut class_pi = pi;
                if !match_charclass(p, &mut class_pi, s[si]) {
                    if !backtrack(s, &mut si, &mut pi, star_pi, &mut star_si, star_skip) {
                        return false;
                    }
                    continue;
                }
                pi = class_pi;
                si += 1;
            }
            b'\\' => {
                let lit = if pi < p.len() {
                    let next = p[pi];
                    pi += 1;
                    next
                } else {
                    b'\\'
                };
                if si == s.len() || s[si] != lit {
                    if !backtrack(s, &mut si, &mut pi, star_pi, &mut star_si, star_skip) {
                        return false;
                    }
                    continue;
                }
                si += 1;
            }
            lit => {
                if si == s.len() || s[si] != lit {
                    if !backtrack(s, &mut si, &mut pi, star_pi, &mut star_si, star_skip) {
                        return false;
                    }
                    continue;
                }
                si += 1;
            }
        }
    }
}

fn backtrack(
    s: &[u8],
    si: &mut usize,
    pi: &mut usize,
    star_pi: Option<usize>,
    star_si: &mut usize,
    star_skip: Option<u8>,
) -> bool {
    let Some(sp) = star_pi else {
        return false;
    };
    if *star_si >= s.len() {
        return false;
    }
    *star_si += 1;
    if let Some(target) = star_skip {
        let Some(rel) = s[*star_si..].iter().position(|&b| b == target) else {
            return false;
        };
        *star_si += rel;
    } else if *star_si == s.len() {
        return false;
    }
    *si = *star_si;
    *pi = sp + 1;
    true
}

fn match_charclass(p: &[u8], pi: &mut usize, c: u8) -> bool {
    let mut i = *pi;
    let mut negate = false;
    let mut matched = false;

    if i < p.len() && (p[i] == b'^' || p[i] == b'!') {
        negate = true;
        i += 1;
    }

    if i < p.len() && p[i] == b']' {
        matched |= c == b']';
        i += 1;
    }

    if i < p.len() && p[i] == b'-' {
        matched |= c == b'-';
        i += 1;
    }

    while i < p.len() && p[i] != b']' {
        let pc = p[i];
        if i + 2 < p.len() && p[i + 1] == b'-' && p[i + 2] != b']' && pc <= p[i + 2] {
            let start = pc;
            let end = p[i + 2];
            matched |= c >= start && c <= end;
            i += 3;
        } else {
            matched |= c == pc;
            i += 1;
        }
    }

    if i >= p.len() || p[i] != b']' {
        *pi = i;
        return false;
    }

    *pi = i + 1;
    if negate { !matched } else { matched }
}
