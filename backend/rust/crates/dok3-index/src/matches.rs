//! The set of documents that a query matches, for counting parts of it without
//! running the query again.

use tantivy::collector::{Collector, SegmentCollector};
use tantivy::schema::IndexRecordOption;
use tantivy::{BitSet, DocId, DocSet, Score, Searcher, SegmentOrdinal, SegmentReader, TERMINATED};
use tantivy::{Term, query::Query};

/// The matching documents of each segment.
pub(crate) struct Matches(Vec<BitSet>);

impl Matches {
    pub(crate) fn find(searcher: &Searcher, query: &dyn Query) -> tantivy::Result<Self> {
        searcher.search(query, &MatchCollector)
    }

    pub(crate) fn len(&self) -> usize {
        self.0.iter().map(BitSet::len).sum()
    }

    /// The matches that also contain `term`.
    pub(crate) fn with_term(&self, searcher: &Searcher, term: &Term) -> tantivy::Result<Self> {
        self.0
            .iter()
            .zip(searcher.segment_readers())
            .map(|(matches, reader)| {
                let mut out = BitSet::with_max_value(reader.max_doc());
                let index = reader.inverted_index(term.field())?;
                if let Some(mut postings) = index.read_postings(term, IndexRecordOption::Basic)? {
                    let mut doc = postings.doc();
                    while doc != TERMINATED {
                        if matches.contains(doc) {
                            out.insert(doc);
                        }
                        doc = postings.advance();
                    }
                }
                Ok(out)
            })
            .collect::<tantivy::Result<_>>()
            .map(Self)
    }
}

/// Collects [`Matches`], alone or next to the best documents.
pub(crate) struct MatchCollector;

pub(crate) struct SegmentMatches(BitSet);

impl Collector for MatchCollector {
    type Fruit = Matches;
    type Child = SegmentMatches;

    fn for_segment(
        &self,
        _: SegmentOrdinal,
        reader: &SegmentReader,
    ) -> tantivy::Result<SegmentMatches> {
        Ok(SegmentMatches(BitSet::with_max_value(reader.max_doc())))
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, segments: Vec<BitSet>) -> tantivy::Result<Matches> {
        Ok(Matches(segments))
    }
}

impl SegmentCollector for SegmentMatches {
    type Fruit = BitSet;

    fn collect(&mut self, doc: DocId, _: Score) {
        self.0.insert(doc);
    }

    fn harvest(self) -> BitSet {
        self.0
    }
}
