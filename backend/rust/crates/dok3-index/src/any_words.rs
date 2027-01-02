//! Query for sentences: documents that contain a good part of the words.

use tantivy::query::{EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::{DocId, DocSet, Score, SegmentReader, TERMINATED, TantivyError, Term};

/// The share of a query, by the weight of its words, that a document must contain.
const MIN_SHARE: Score = 0.3;

/// Matches documents that contain words with at least [`MIN_SHARE`] of the total weight.
///
/// The score is the sum of the scores of the words times the share of the weight the
/// document has, so that documents with all words come first. The `optional` queries add
/// to the score of a document but do not have to match.
#[derive(Debug)]
pub(crate) struct AnyWordsQuery {
    /// Heaviest first.
    words: Vec<(Box<dyn Query>, Score)>,
    optional: Vec<Box<dyn Query>>,
}

impl AnyWordsQuery {
    pub(crate) fn new(
        mut words: Vec<(Box<dyn Query>, Score)>,
        optional: Vec<Box<dyn Query>>,
    ) -> Self {
        words.sort_by(|a, b| b.1.total_cmp(&a.1));
        Self { words, optional }
    }
}

impl Clone for AnyWordsQuery {
    fn clone(&self) -> Self {
        Self {
            words: self
                .words
                .iter()
                .map(|(query, weight)| (query.box_clone(), *weight))
                .collect(),
            optional: self
                .optional
                .iter()
                .map(|query| query.box_clone())
                .collect(),
        }
    }
}

impl Query for AnyWordsQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let words = self
            .words
            .iter()
            .map(|(query, weight)| Ok((query.weight(enable_scoring)?, *weight)))
            .collect::<tantivy::Result<_>>()?;
        let optional = if enable_scoring.is_scoring_enabled() {
            self.optional
                .iter()
                .map(|query| query.weight(enable_scoring))
                .collect::<tantivy::Result<_>>()?
        } else {
            Vec::new()
        };
        Ok(Box::new(AnyWordsWeight { words, optional }))
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        for (query, _) in &self.words {
            query.query_terms(visitor);
        }
    }
}

struct AnyWordsWeight {
    words: Vec<(Box<dyn Weight>, Score)>,
    optional: Vec<Box<dyn Weight>>,
}

impl Weight for AnyWordsWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let total: Score = self.words.iter().map(|(_, weight)| weight).sum();
        let need = total * MIN_SHARE * 0.9999;
        // A document without any of the leading words cannot reach `need`, so the
        // other, more common words are only looked up in the documents found.
        let mut rest = total;
        let leading = self
            .words
            .iter()
            .take_while(|(_, weight)| {
                let leads = rest >= need;
                rest -= weight;
                leads
            })
            .count();
        let words = self
            .words
            .iter()
            .map(|(word, weight)| Ok((word.scorer(reader, boost)?, *weight)))
            .collect::<tantivy::Result<_>>()?;
        let optional = self
            .optional
            .iter()
            .map(|word| word.scorer(reader, boost))
            .collect::<tantivy::Result<_>>()?;
        let mut scorer = AnyWordsScorer {
            words,
            optional,
            leading,
            need,
            total,
            doc: 0,
            share: 0.0,
        };
        scorer.find();
        Ok(Box::new(scorer))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut scorer = self.scorer(reader, 1.0)?;
        if scorer.seek(doc) != doc {
            return Err(TantivyError::InvalidArgument(format!(
                "document {doc} does not match"
            )));
        }
        Ok(Explanation::new("words times their share", scorer.score()))
    }
}

struct AnyWordsScorer {
    words: Vec<(Box<dyn Scorer>, Score)>,
    optional: Vec<Box<dyn Scorer>>,
    leading: usize,
    need: Score,
    total: Score,
    doc: DocId,
    /// Weight of the words in `doc`.
    share: Score,
}

/// Moves `scorer` to `doc` and tells whether it matches there.
fn matches(scorer: &mut dyn Scorer, doc: DocId) -> bool {
    scorer.doc() == doc || scorer.doc() < doc && scorer.seek(doc) == doc
}

impl AnyWordsScorer {
    /// Goes to the first match from the current position of the leading words.
    fn find(&mut self) -> DocId {
        loop {
            self.doc = self.words[..self.leading]
                .iter()
                .map(|(word, _)| word.doc())
                .min()
                .unwrap_or(TERMINATED);
            if self.doc == TERMINATED {
                return TERMINATED;
            }
            let doc = self.doc;
            self.share = self
                .words
                .iter_mut()
                .filter_map(|(word, weight)| matches(word.as_mut(), doc).then_some(*weight))
                .sum();
            if self.share >= self.need {
                return doc;
            }
            self.leave();
        }
    }

    /// Moves the leading words past the current document.
    fn leave(&mut self) {
        for (word, _) in &mut self.words[..self.leading] {
            if word.doc() == self.doc {
                word.advance();
            }
        }
    }
}

impl DocSet for AnyWordsScorer {
    fn advance(&mut self) -> DocId {
        if self.doc == TERMINATED {
            return TERMINATED;
        }
        self.leave();
        self.find()
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if self.doc >= target {
            return self.doc;
        }
        for (word, _) in &mut self.words[..self.leading] {
            if word.doc() < target {
                word.seek(target);
            }
        }
        self.find()
    }

    fn doc(&self) -> DocId {
        self.doc
    }

    fn size_hint(&self) -> u32 {
        self.words[..self.leading]
            .iter()
            .map(|(word, _)| word.size_hint())
            .fold(0, u32::saturating_add)
    }

    fn cost(&self) -> u64 {
        self.words.iter().map(|(word, _)| word.cost()).sum()
    }
}

impl Scorer for AnyWordsScorer {
    fn score(&mut self) -> Score {
        let doc = self.doc;
        let words: Score = self
            .words
            .iter_mut()
            .filter(|(word, _)| word.doc() == doc)
            .map(|(word, _)| word.score())
            .sum();
        let optional: Score = self
            .optional
            .iter_mut()
            .filter_map(|word| matches(word.as_mut(), doc).then(|| word.score()))
            .sum();
        (words + optional) * self.share / self.total
    }
}
