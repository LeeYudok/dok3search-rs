//! English function words and inflections, for matching sentences.

/// Words that only phrase a question.
const PHRASING: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "been", "by", "can", "could", "do", "does", "did",
    "doing", "for", "from", "get", "had", "has", "have", "how", "i", "if", "in", "into", "is",
    "it", "its", "me", "my", "of", "on", "or", "our", "should", "so", "some", "that", "the",
    "their", "them", "then", "there", "these", "they", "this", "those", "to", "us", "using", "use",
    "want", "was", "we", "what", "when", "where", "which", "while", "who", "why", "will", "with",
    "without", "would", "you", "your", "way", "make", "sure", "need",
];

/// Whether a lower-case word only phrases a question.
#[must_use]
pub fn is_english_phrasing(word: &str) -> bool {
    PHRASING.contains(&word)
}

/// Other inflections of a lower-case English word: singular and plural, `-ing`, `-ed`.
/// Some of them are not words; the index simply does not have those.
#[must_use]
pub fn english_forms(word: &str) -> Vec<String> {
    if word.len() < 4 || !word.bytes().all(|b| b.is_ascii_lowercase()) {
        return Vec::new();
    }
    let mut out: Vec<String> = Vec::new();
    for stem in stems(word) {
        let base = &stem[..stem.len() - 1];
        let last = &stem[stem.len() - 1..];
        let mut forms = vec![stem.clone()];
        if stem.ends_with("ing") || stem.ends_with("ed") {
            // Already inflected.
        } else if last == "e" {
            forms.extend([format!("{stem}s"), format!("{stem}d"), format!("{base}ing")]);
        } else if last == "y" && stem.len() > 3 {
            forms.extend([
                format!("{base}ies"),
                format!("{base}ied"),
                format!("{stem}ing"),
                format!("{stem}s"),
            ]);
        } else {
            forms.extend(["s", "es", "ed", "ing"].map(|ending| format!("{stem}{ending}")));
            forms.extend(["ing", "ed"].map(|ending| format!("{stem}{last}{ending}")));
        }
        for form in forms {
            if form != word && !out.contains(&form) {
                out.push(form);
            }
        }
    }
    out
}

/// The word and what it may be an inflection of.
fn stems(word: &str) -> Vec<String> {
    const ENDINGS: &[(&str, &[&str])] = &[
        ("ies", &["y", "ie"]),
        ("ing", &["", "e"]),
        ("ied", &["y"]),
        ("ed", &["", "e"]),
        ("es", &["", "e"]),
        ("s", &[""]),
    ];
    let mut out = vec![word.to_string()];
    for (ending, replacements) in ENDINGS {
        if ending.ends_with('s')
            && *ending != "ies"
            && ["ss", "us", "is"].iter().any(|end| word.ends_with(end))
        {
            break;
        }
        let Some(stem) = word.strip_suffix(ending).filter(|stem| stem.len() >= 3) else {
            continue;
        };
        out.extend(replacements.iter().map(|end| format!("{stem}{end}")));
        // "running" and "stopped" double the last letter.
        let bytes = stem.as_bytes();
        if matches!(*ending, "ing" | "ed")
            && bytes.len() > 3
            && bytes[bytes.len() - 1] == bytes[bytes.len() - 2]
        {
            out.push(stem[..stem.len() - 1].to_string());
        }
        break;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forms_cover_common_inflections() {
        for (word, form) in [
            ("jobs", "job"),
            ("limiting", "limit"),
            ("stopped", "stop"),
            ("queries", "query"),
            ("store", "storing"),
            ("database", "databases"),
            ("split", "splitting"),
            ("cached", "cache"),
        ] {
            assert!(
                english_forms(word).iter().any(|f| f == form),
                "{word}: {:?}",
                english_forms(word)
            );
        }
        assert!(!english_forms("status").iter().any(|f| f == "statu"));
        assert!(english_forms("run").is_empty());
        assert!(english_forms("한국어").is_empty());
        assert!(english_forms("utf8x").is_empty());
    }
}
