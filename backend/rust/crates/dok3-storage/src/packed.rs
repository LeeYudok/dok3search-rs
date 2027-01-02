//! How a document is laid out in a row of `meta.db`.
//!
//! A document holds its text up to three times: as the body, as Markdown, and split into
//! sections. A row holds the body once, compressed, in its own column. In the JSON of the
//! other fields, `markdown` is `true` if it equals the body, and the `body` of a section
//! is its byte range in the body. Text that differs stays in the JSON as it is.

use dok3_core::Dok3Error;
use dok3_domain::Document;
use serde_json::{Value, json};

use crate::fsutil::storage_err;

/// Sections follow the body in order. After this many that do not, the rest are kept as
/// they are instead of searching a long body again and again.
const MAX_MISSES: usize = 8;

pub(crate) fn pack(doc: &Document) -> Result<(String, Vec<u8>), Dok3Error> {
    let encode = |e| storage_err("encode document", e);
    let mut value = serde_json::to_value(doc).map_err(encode)?;
    if doc.markdown.as_deref() == Some(doc.body.as_str()) {
        value["markdown"] = Value::Bool(true);
    }
    let mut from = 0;
    let mut misses = 0;
    if let Some(sections) = value["sections"].as_array_mut() {
        for (section, value) in doc.sections.iter().zip(sections) {
            if misses == MAX_MISSES {
                break;
            }
            if let Some(at) = doc.body[from..].find(&section.body) {
                from += at;
                value["body"] = json!([from, from + section.body.len()]);
            } else {
                misses += 1;
            }
        }
    }
    if let Some(fields) = value.as_object_mut() {
        fields.remove("body");
    }
    let payload = serde_json::to_string(&value).map_err(encode)?;
    Ok((
        payload,
        lz4_flex::block::compress_prepend_size(doc.body.as_bytes()),
    ))
}

/// Reads a row. Rows from before the `body` column have the whole document as JSON.
pub(crate) fn unpack(payload: &str, body: Option<&[u8]>) -> Result<Document, Dok3Error> {
    let decode = |e| storage_err("decode document", e);
    let Some(body) = body else {
        return serde_json::from_str(payload).map_err(decode);
    };
    let invalid = |what: &str| Dok3Error::Storage(format!("decode document: {what}"));
    let body = lz4_flex::block::decompress_size_prepended(body)
        .map_err(|e| invalid(&format!("damaged text: {e}")))?;
    let body = String::from_utf8(body).map_err(|_| invalid("text is not UTF-8"))?;

    let mut value: Value = serde_json::from_str(payload).map_err(decode)?;
    if value["markdown"] == Value::Bool(true) {
        value["markdown"] = Value::String(body.clone());
    }
    for section in value["sections"].as_array_mut().into_iter().flatten() {
        if let Some(range) = section["body"].as_array() {
            let bound = |i: usize| usize::try_from(range.get(i)?.as_u64()?).ok();
            let text = bound(0)
                .zip(bound(1))
                .and_then(|(start, end)| body.get(start..end))
                .ok_or_else(|| invalid("section outside of the text"))?;
            section["body"] = Value::String(text.to_string());
        }
    }
    value["body"] = Value::String(body);
    serde_json::from_value(value).map_err(decode)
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

    #[test]
    fn documents_come_back_unchanged() {
        let body = "# 가\n본문 하나\n\n# 나\n본문 둘\n";
        for original in [
            doc(body, Some(body), &["본문 하나", "본문 둘"]),
            doc(body, Some("다른 마크다운"), &["본문 둘", "본문 하나", ""]),
            doc(body, None, &["본문에 없는 글", "본문 하나\n\n# 나", "나"]),
            doc("", Some(""), &[""]),
            doc(body, Some(body), &["x"; 30]),
        ] {
            let (payload, text) = pack(&original).unwrap();
            assert_eq!(unpack(&payload, Some(&text)).unwrap(), original);
            let plain = serde_json::to_string(&original).unwrap();
            assert_eq!(unpack(&plain, None).unwrap(), original);
        }
    }

    #[test]
    fn text_is_stored_once() {
        let body = "차례로 다른 글자들 0123456789 ".repeat(200);
        let (payload, text) = pack(&doc(&body, Some(&body), &[&body])).unwrap();
        assert!(payload.len() + text.len() < body.len() / 2);
    }

    #[test]
    fn damaged_rows_are_errors() {
        let (payload, text) = pack(&doc("본문", None, &["본문"])).unwrap();
        assert!(unpack(&payload, Some(&text[..2])).is_err());
        assert!(unpack(&payload.replace("[0,6]", "[0,5]"), Some(&text)).is_err());
        assert!(unpack(&payload.replace("[0,6]", "[0,99]"), Some(&text)).is_err());
    }
}
