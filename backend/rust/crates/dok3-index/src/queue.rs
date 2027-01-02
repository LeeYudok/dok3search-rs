//! Keeps the documents that wait for the index writer from filling the memory.

use std::sync::{Arc, Condvar, Mutex, PoisonError};

use tantivy::TantivyDocument;
use tantivy::schema::{Document, Field};

/// Tantivy lets 10,000 documents wait, whatever their size. Here they wait outside
/// once the waiting ones reach this many bytes of text.
const MAX_WAITING_BYTES: usize = 16_000_000;

/// How many bytes are waiting.
#[derive(Debug, Default, Clone)]
pub(crate) struct Waiting(Arc<(Mutex<usize>, Condvar)>);

impl Waiting {
    /// Waits for room, which a single document of any size always gets.
    pub(crate) fn admit(&self, doc: TantivyDocument, bytes: usize) -> QueuedDocument {
        let (waiting, left) = &*self.0;
        let mut waiting = left
            .wait_while(
                waiting.lock().unwrap_or_else(PoisonError::into_inner),
                |waiting| *waiting > 0 && *waiting + bytes > MAX_WAITING_BYTES,
            )
            .unwrap_or_else(PoisonError::into_inner);
        *waiting += bytes;
        QueuedDocument {
            doc,
            _place: Place {
                queue: self.clone(),
                bytes,
            },
        }
    }
}

/// Counts as waiting until it is dropped.
struct Place {
    queue: Waiting,
    bytes: usize,
}

impl Drop for Place {
    fn drop(&mut self) {
        let (waiting, left) = &*self.queue.0;
        *waiting.lock().unwrap_or_else(PoisonError::into_inner) -= self.bytes;
        left.notify_all();
    }
}

/// A document on its way to the index writer, which drops it when it takes it up.
pub(crate) struct QueuedDocument {
    doc: TantivyDocument,
    _place: Place,
}

impl Document for QueuedDocument {
    type Value<'a> = <TantivyDocument as Document>::Value<'a>;
    type FieldsValuesIter<'a> = <TantivyDocument as Document>::FieldsValuesIter<'a>;

    fn iter_fields_and_values(&self) -> Self::FieldsValuesIter<'_> {
        self.doc.iter_fields_and_values()
    }

    fn into_tantivy_document(self) -> TantivyDocument {
        self.doc
    }
}

/// Bytes of text in the named fields of a document, which is most of its memory.
pub(crate) fn text_bytes(doc: &TantivyDocument, fields: &[Field]) -> usize {
    use tantivy::schema::Value;
    fields
        .iter()
        .filter_map(|field| doc.get_first(*field)?.as_str())
        .map(str::len)
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::channel;
    use std::time::Duration;

    #[test]
    fn documents_wait_until_there_is_room() {
        let waiting = Waiting::default();
        // Larger than the limit, but the only one.
        let first = waiting.admit(TantivyDocument::default(), MAX_WAITING_BYTES + 1);
        let (sent, admitted) = channel();
        std::thread::scope(|scope| {
            let queue = waiting.clone();
            scope.spawn(move || {
                let second = queue.admit(TantivyDocument::default(), 1);
                sent.send(()).unwrap();
                drop(second);
            });
            assert!(admitted.recv_timeout(Duration::from_millis(50)).is_err());
            let _ = first.into_tantivy_document();
            admitted.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        assert_eq!(*waiting.0.0.lock().unwrap(), 0);
    }
}
