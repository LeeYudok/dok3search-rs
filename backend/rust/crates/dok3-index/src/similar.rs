//! Finds the words of the index that a mistyped word may stand for.

use std::collections::HashMap;

use tantivy::query::FuzzyTermQuery;
use tantivy::schema::Field;
use tantivy::{Searcher, TantivyError, Term};

/// More words than this would only add noise.
const MAX_TERMS: usize = 12;

/// Words of the index within one or two edits of `word`, the likeliest first, with their
/// distance. A Hangul syllable counts by its letters, so that "데코레이토" is one edit
/// from "데코레이터", while two words that differ in a whole syllable are further apart.
pub(crate) fn similar_terms(
    searcher: &Searcher,
    fields: &[Field],
    word: &str,
) -> Result<Vec<(String, usize)>, TantivyError> {
    let length = word.chars().count();
    let hangul = word.chars().any(is_hangul);
    // Three syllables are six to nine letters.
    if length < if hangul { 3 } else { 4 } {
        return Ok(Vec::new());
    }
    let max_distance = if length >= 7 { 2 } else { 1 };
    let letters = letters(word);
    let first = word.chars().next();

    let mut found: HashMap<String, (usize, u64)> = HashMap::new();
    for field in fields {
        // Finds more than wanted: one syllable may stand for several letters.
        let term = Term::from_field_text(*field, word);
        let query = FuzzyTermQuery::new(term, max_distance, true);
        for segment in searcher.segment_readers() {
            let index = segment.inverted_index(*field)?;
            let mut terms = index.terms().search(query.automaton()?).into_stream()?;
            while terms.advance() {
                let Ok(term) = std::str::from_utf8(terms.key()) else {
                    continue;
                };
                // Hardly anyone mistypes the first letter of a word.
                if !hangul && term.chars().next() != first {
                    continue;
                }
                let distance = distance(&letters, &self::letters(term));
                if distance > usize::from(max_distance) {
                    continue;
                }
                let documents = u64::from(terms.value().doc_freq);
                found.entry(term.to_string()).or_insert((distance, 0)).1 += documents;
            }
        }
    }
    let mut found: Vec<_> = found.into_iter().collect();
    found.sort_by(|(a, (near_a, many_a)), (b, (near_b, many_b))| {
        (near_a, many_b, a).cmp(&(near_b, many_a, b))
    });
    found.truncate(MAX_TERMS);
    Ok(found
        .into_iter()
        .map(|(term, (distance, _))| (term, distance))
        .collect())
}

fn is_hangul(c: char) -> bool {
    ('가'..='힣').contains(&c)
}

/// The characters of `word`, with Hangul syllables split into their letters.
fn letters(word: &str) -> Vec<u32> {
    let mut out = Vec::with_capacity(word.len());
    for c in word.chars() {
        let code = u32::from(c);
        if !is_hangul(c) {
            out.push(code);
            continue;
        }
        let index = code - u32::from('가');
        out.push(0x1100 + index / 588);
        out.push(0x1161 + index % 588 / 28);
        if !index.is_multiple_of(28) {
            out.push(0x11A7 + index % 28);
        }
    }
    out
}

/// Number of letters to add, remove, replace, or swap with the next one.
fn distance(a: &[u32], b: &[u32]) -> usize {
    let mut before: Vec<usize> = Vec::new();
    let mut previous: Vec<usize> = (0..=b.len()).collect();
    for i in 1..=a.len() {
        let mut row = vec![i; b.len() + 1];
        for j in 1..=b.len() {
            row[j] = (previous[j - 1] + usize::from(a[i - 1] != b[j - 1]))
                .min(previous[j] + 1)
                .min(row[j - 1] + 1);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                row[j] = row[j].min(before[j - 2] + 1);
            }
        }
        before = std::mem::replace(&mut previous, row);
    }
    previous[b.len()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distance_counts_letters_and_swaps() {
        let between = |a: &str, b: &str| distance(&letters(a), &letters(b));
        assert_eq!(between("rebsae", "rebase"), 1);
        assert_eq!(between("autovacum", "autovacuum"), 1);
        assert_eq!(between("같음", "같음"), 0);
        assert_eq!(between("데코레이토", "데코레이터"), 1);
        assert_eq!(between("서버", "선버"), 1);
        assert_eq!(between("서버", "문서"), 4);
        assert_eq!(between("", "ab"), 2);
    }
}
