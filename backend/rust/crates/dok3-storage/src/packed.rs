//! How a document is laid out in a row of `meta.db`.
//!
//! A document holds its text up to three times: as the body, as Markdown, and split into
//! sections, and the original usually is the same text once more. A row refers to text
//! that exists elsewhere by its byte range, as `[start, end]`: the `body` in the original,
//! and the `body` of a section in the body of the document. `markdown` is `true` if it
//! equals the body. A body that is not in the original is in the `body` column, compressed.

use dok3_core::Dok3Error;
use dok3_domain::Document;
use serde_json::{Value, json};

use crate::fsutil::storage_err;

/// Sections follow the body in order. After this many that do not, the rest are kept as
/// they are instead of searching a long body again and again.
const MAX_MISSES: usize = 8;
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Row {
    pub(crate) payload: String,
    pub(crate) body: Option<Vec<u8>>,
}

pub(crate) fn pack(doc: &Document, original: Option<&[u8]>) -> Result<Row, Dok3Error> {
    let encode = |e| storage_err("encode document", e);
    // The text is not copied into the JSON only to be taken out again.
    let mut value = serde_json::to_value(header(doc)).map_err(encode)?;
    value["markdown"] = match &doc.markdown {
        Some(markdown) if *markdown == doc.body => Value::Bool(true),
        markdown => json!(markdown),
    };
    let mut from = 0;
    let mut misses = 0;
    if let Some(sections) = value["sections"].as_array_mut() {
        for (section, value) in doc.sections.iter().zip(sections) {
            let at = (misses < MAX_MISSES)
                .then(|| doc.body[from..].find(&section.body))
                .flatten();
            value["body"] = if let Some(at) = at {
                from += at;
                json!([from, from + section.body.len()])
            } else {
                misses += 1;
                json!(section.body)
            };
        }
    }
    let in_original = original
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .and_then(|original| original.find(&doc.body));
    let body = if let Some(at) = in_original {
        value["body"] = json!([at, at + doc.body.len()]);
        None
    } else {
        if let Some(fields) = value.as_object_mut() {
            fields.remove("body");
        }
        let body = zstd::stream::encode_all(doc.body.as_bytes(), 3)
            .map_err(|e| storage_err("compress document", e))?;
        Some(body)
    };
    let payload = serde_json::to_string(&value).map_err(encode)?;
    Ok(Row { payload, body })
}

/// The document without its text.
pub(crate) fn header(doc: &Document) -> Document {
    Document {
        id: doc.id.clone(),
        revision_id: doc.revision_id.clone(),
        source_id: doc.source_id.clone(),
        source: doc.source.clone(),
        title: doc.title.clone(),
        summary: doc.summary.clone(),
        category: doc.category.clone(),
        topic: doc.topic.clone(),
        tag: doc.tag.clone(),
        tags: doc.tags.clone(),
        keywords: doc.keywords.clone(),
        language: doc.language.clone(),
        version: doc.version.clone(),
        date: doc.date.clone(),
        source_uri: doc.source_uri.clone(),
        sample_path: doc.sample_path.clone(),
        acl_scope: doc.acl_scope.clone(),
        content_hash: doc.content_hash.clone(),
        body: String::new(),
        markdown: None,
        sections: doc
            .sections
            .iter()
            .map(|section| dok3_domain::DocumentSection {
                section_id: section.section_id.clone(),
                heading: section.heading.clone(),
                anchor: section.anchor.clone(),
                order: section.order,
                line_start: section.line_start,
                line_end: section.line_end,
                body: String::new(),
            })
            .collect(),
    }
}

/// The JSON of a row as stored.
pub(crate) fn compress_payload(payload: &str) -> Result<Vec<u8>, Dok3Error> {
    zstd::stream::encode_all(payload.as_bytes(), 3).map_err(|e| storage_err("compress document", e))
}

/// Earlier versions stored the JSON as text.
pub(crate) fn read_payload(stored: rusqlite::types::ValueRef<'_>) -> Result<String, Dok3Error> {
    use rusqlite::types::ValueRef;
    let bytes = match stored {
        ValueRef::Blob(blob) => {
            zstd::stream::decode_all(blob).map_err(|e| storage_err("decompress document", e))?
        }
        ValueRef::Text(text) => text.to_vec(),
        _ => return Err(Dok3Error::Storage("decode document: no fields".into())),
    };
    String::from_utf8(bytes).map_err(|e| storage_err("decode document", e))
}

/// Reads only what [`header`] keeps of a document.
pub(crate) fn unpack_header(payload: &str) -> Result<Document, Dok3Error> {
    let decode = |e| storage_err("decode document", e);
    let mut value: Value = serde_json::from_str(payload).map_err(decode)?;
    value["body"] = json!("");
    value["markdown"] = Value::Null;
    for section in value["sections"].as_array_mut().into_iter().flatten() {
        section["body"] = json!("");
    }
    serde_json::from_value(value).map_err(decode)
}

/// Reads a row. `original` gives the original for a content hash.
pub(crate) fn unpack(
    row: &Row,
    original: impl FnOnce(&str) -> Result<Vec<u8>, Dok3Error>,
) -> Result<Document, Dok3Error> {
    let decode = |e| storage_err("decode document", e);
    let invalid = |what: &str| Dok3Error::Storage(format!("decode document: {what}"));
    let mut value: Value = serde_json::from_str(&row.payload).map_err(decode)?;
    let body = match (&value["body"], &row.body) {
        // Rows of the first version hold the whole document.
        (Value::String(body), _) => body.clone(),
        (range @ Value::Array(_), _) => {
            let bytes = original(value["content_hash"].as_str().unwrap_or_default())?;
            let text = String::from_utf8(bytes).map_err(|_| invalid("text is not UTF-8"))?;
            match slice(&text, range) {
                Some(body) if body.len() == text.len() => text,
                Some(body) => body.to_string(),
                None => return Err(invalid("body outside of the original")),
            }
        }
        (_, Some(body)) => {
            let bytes = if body.starts_with(&ZSTD_MAGIC) {
                zstd::stream::decode_all(&body[..])
                    .map_err(|e| invalid(&format!("damaged text: {e}")))?
            } else {
                // Rows of the second version.
                lz4_flex::block::decompress_size_prepended(body)
                    .map_err(|e| invalid(&format!("damaged text: {e}")))?
            };
            String::from_utf8(bytes).map_err(|_| invalid("text is not UTF-8"))?
        }
        _ => return Err(invalid("no text")),
    };
    if value["markdown"] == Value::Bool(true) {
        value["markdown"] = Value::String(body.clone());
    }
    for section in value["sections"].as_array_mut().into_iter().flatten() {
        if section["body"].is_array() {
            let text = slice(&body, &section["body"])
                .ok_or_else(|| invalid("section outside of the text"))?;
            section["body"] = Value::String(text.to_string());
        }
    }
    value["body"] = Value::String(body);
    serde_json::from_value(value).map_err(decode)
}

fn slice<'a>(text: &'a str, range: &Value) -> Option<&'a str> {
    let bound = |i: usize| usize::try_from(range.get(i)?.as_u64()?).ok();
    text.get(bound(0)?..bound(1)?)
}

#[cfg(test)]
mod tests {
    use dok3_domain::{AclScope, DocumentId, DocumentSection, RevisionId, SectionId, SourceId};

    use super::*;

    fn doc(body: &str, markdown: Option<&str>, sections: &[&str]) -> Document {
        Document {
            id: DocumentId::new("d"),
            revision_id: RevisionId::new("sha256:x"),
            source_id: SourceId::new("s"),
            source: "S".into(),
            title: "T".into(),
            summary: "요약".into(),
            category: "guide".into(),
            topic: None,
            tag: "docs".into(),
            tags: vec!["ko".into()],
            keywords: vec![],
            language: "ko".into(),
            version: "v1".into(),
            date: None,
            source_uri: "file:///d.md".into(),
            sample_path: Some("d.md".into()),
            acl_scope: AclScope::Public,
            content_hash: "x".into(),
            body: body.into(),
            markdown: markdown.map(Into::into),
            sections: sections
                .iter()
                .enumerate()
                .map(|(i, text)| DocumentSection {
                    section_id: SectionId::new(format!("s{i}")),
                    heading: "H".into(),
                    anchor: "h".into(),
                    order: i,
                    line_start: 1,
                    line_end: 2,
                    body: (*text).into(),
                })
                .collect(),
        }
    }

    fn no_original(_: &str) -> Result<Vec<u8>, Dok3Error> {
        panic!("the original is not needed")
    }

    #[test]
    fn documents_come_back_unchanged() {
        let body = "# 가\n본문 하나\n\n# 나\n본문 둘\n";
        for document in [
            doc(body, Some(body), &["본문 하나", "본문 둘"]),
            doc(body, Some("다른 마크다운"), &["본문 둘", "본문 하나", ""]),
            doc(body, None, &["본문에 없는 글", "본문 하나\n\n# 나", "나"]),
            doc("", Some(""), &[""]),
            doc(body, Some(body), &["x"; 30]),
        ] {
            let packed = pack(&document, None).unwrap();
            assert_eq!(unpack(&packed, no_original).unwrap(), document);
            assert_eq!(unpack_header(&packed.payload).unwrap(), header(&document));

            for original in [document.body.clone(), format!("앞{}뒤", document.body)] {
                let packed = pack(&document, Some(original.as_bytes())).unwrap();
                assert!(packed.body.is_none());
                let read = |hash: &str| {
                    assert_eq!(hash, document.content_hash);
                    Ok(original.clone().into_bytes())
                };
                assert_eq!(unpack(&packed, read).unwrap(), document);
            }
            let plain = Row {
                payload: serde_json::to_string(&document).unwrap(),
                body: None,
            };
            assert_eq!(unpack(&plain, no_original).unwrap(), document);
            let lz4 = Row {
                payload: pack(&document, None).unwrap().payload,
                body: Some(lz4_flex::block::compress_prepend_size(
                    document.body.as_bytes(),
                )),
            };
            assert_eq!(unpack(&lz4, no_original).unwrap(), document);
        }
    }

    #[test]
    fn text_is_stored_once() {
        let body = "차례로 다른 글자들 0123456789 ".repeat(200);
        let document = doc(&body, Some(&body), &[&body]);
        let row = pack(&document, None).unwrap();
        assert!(row.payload.len() + row.body.unwrap().len() < body.len() / 2);
        let row = pack(&document, Some(body.as_bytes())).unwrap();
        assert!(row.payload.len() < 600 && row.body.is_none());
    }

    #[test]
    fn damaged_rows_are_errors() {
        let row = pack(&doc("본문", None, &["본문"]), None).unwrap();
        let broken = |payload: String, body: Option<Vec<u8>>| {
            assert!(unpack(&Row { payload, body }, no_original).is_err());
        };
        let text = row.body.clone().unwrap();
        broken(row.payload.clone(), Some(text[..text.len() - 2].to_vec()));
        broken(row.payload.clone(), Some(vec![1, 2]));
        broken(row.payload.clone(), None);
        broken(row.payload.replace("[0,6]", "[0,5]"), Some(text.clone()));
        broken(row.payload.replace("[0,6]", "[0,99]"), Some(text));

        let row = pack(&doc("본문", None, &[]), Some("본문".as_bytes())).unwrap();
        assert!(unpack(&row, |_| Ok(b"x".to_vec())).is_err());
    }
}
