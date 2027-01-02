//! Adapts shared analysis to Tantivy token streams.

use dok3_analyzer::{AnalyzeOptions, analyze_text, generate_char_ngrams, word_spans};
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};

/// Distance between the positions of neighbouring words, for phrase queries.
pub(crate) const WORD_STRIDE: usize = 4;

/// Position of the `nth` term of the word that is number `index` in the text.
///
/// Words stand `WORD_STRIDE` apart, and so do Korean words without their particle. Parts
/// of identifiers stand where no two neighbours are that far apart: a phrase must not
/// match the halves of `defaultValue`, nor `peer` in `peerOptional` and the next word.
fn term_position(index: usize, word: &str, nth: usize, term: &str) -> usize {
    let whole = nth == 0 || (!term.is_ascii() && word.to_lowercase().starts_with(term));
    index * WORD_STRIDE
        + match (whole, index % 2) {
            (true, _) => 0,
            (false, 0) => 1,
            (false, _) => 3,
        }
}

/// Retains the original byte ranges so snippets can highlight the original identifier.
#[derive(Clone, Default)]
pub(crate) struct TextTokenizer;

impl Tokenizer for TextTokenizer {
    type TokenStream<'a> = AnalyzedStream;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        let words = word_spans(text).enumerate();
        AnalyzedStream::new(words.flat_map(|(position, (from, to, word))| {
            // Components share the identifier's byte range. Tantivy snippets
            // require monotonically increasing offsets.
            analyze_text(
                word,
                AnalyzeOptions {
                    split_identifiers: true,
                    char_ngrams: false,
                },
            )
            .terms
            .into_iter()
            .enumerate()
            .map(move |(nth, term)| (term_position(position, word, nth, &term), from, to, term))
        }))
    }
}

/// The gram field stores basic postings and is never used to generate snippets.
#[derive(Clone, Default)]
pub(crate) struct GramTokenizer;

impl Tokenizer for GramTokenizer {
    type TokenStream<'a> = AnalyzedStream;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        let grams = generate_char_ngrams(text);
        AnalyzedStream::new(
            grams
                .into_iter()
                .enumerate()
                .map(|(position, gram)| (position, 0, text.len(), gram)),
        )
    }
}

pub(crate) struct AnalyzedStream {
    tokens: std::vec::IntoIter<Token>,
    current: Token,
}

impl AnalyzedStream {
    fn new(tokens: impl Iterator<Item = (usize, usize, usize, String)>) -> Self {
        let tokens: Vec<_> = tokens
            .map(|(position, offset_from, offset_to, text)| Token {
                offset_from,
                offset_to,
                position,
                text,
                position_length: 1,
            })
            .collect();
        Self {
            tokens: tokens.into_iter(),
            current: Token::default(),
        }
    }
}

impl TokenStream for AnalyzedStream {
    fn advance(&mut self) -> bool {
        if let Some(token) = self.tokens.next() {
            self.current = token;
            true
        } else {
            false
        }
    }

    fn token(&self) -> &Token {
        &self.current
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.current
    }
}
