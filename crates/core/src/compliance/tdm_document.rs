use quick_xml::{
    NsReader, XmlVersion,
    events::{BytesStart, Event},
    name::ResolveResult,
};
use std::{borrow::Cow, io::Read};

const XML_LIMIT: usize = 256 * 1024;
const XML_DEPTH: usize = 128;

pub(in crate::compliance) fn pdf_reserved(bytes: &[u8]) -> Result<bool, ()> {
    let document = lopdf::Document::load_mem_with_options(
        bytes,
        lopdf::LoadOptions {
            strict: true,
            ..Default::default()
        },
    )
    .map_err(|_| ())?;
    if document.is_encrypted() {
        return Err(());
    }
    let catalog = document.catalog().map_err(|_| ())?;
    if !catalog.has(b"Metadata") {
        return Ok(false);
    }
    let metadata = catalog
        .get_deref(b"Metadata", &document)
        .and_then(lopdf::Object::as_stream)
        .map_err(|_| ())?;
    if !metadata.dict.has(b"Filter") {
        return xmp_reserved(&metadata.content);
    }
    if !matches!(
        metadata.filters().map_err(|_| ())?.as_slice(),
        [b"FlateDecode" | b"Fl"]
    ) {
        return Err(());
    }
    let bytes = read_metadata(flate2::read::ZlibDecoder::new(metadata.content.as_slice()))?;
    xmp_reserved(&bytes)
}

pub(in crate::compliance) fn epub_reserved(bytes: &[u8]) -> Result<bool, ()> {
    let mut archive = crate::content::checked_archive(bytes).map_err(|_| ())?;
    let container = read_metadata(archive.by_name("META-INF/container.xml").map_err(|_| ())?)?;
    let container = xml_text(&container)?;
    let mut paths = Vec::new();
    scan_xml(&container, |_, tag, _| {
        if tag.local_name().as_ref() != "rootfile" {
            return Ok(false);
        }
        let path = attribute(tag, "full-path")?.ok_or(())?;
        if paths.len() >= 16 || path.split('/').any(|part| matches!(part, "" | "." | "..")) {
            return Err(());
        }
        paths.push(path.into_owned());
        Ok(false)
    })?;
    if paths.is_empty() {
        return Err(());
    }
    for path in paths {
        let package = read_metadata(archive.by_name(&path).map_err(|_| ())?)?;
        if package_reserved(&package)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn read_metadata(reader: impl Read) -> Result<Vec<u8>, ()> {
    let mut bytes = Vec::new();
    reader
        .take(XML_LIMIT as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ())?;
    if bytes.len() > XML_LIMIT {
        return Err(());
    }
    Ok(bytes)
}

fn xml_text(bytes: &[u8]) -> Result<Cow<'_, str>, ()> {
    if bytes.len() > XML_LIMIT {
        return Err(());
    }
    let encoding = encoding_rs::Encoding::for_bom(bytes)
        .map(|(encoding, _)| encoding)
        .unwrap_or(encoding_rs::UTF_8);
    let (text, _, malformed) = encoding.decode(bytes);
    if malformed || text.contains('\0') {
        return Err(());
    }
    Ok(text)
}

fn attribute<'a>(tag: &'a BytesStart<'_>, key: &str) -> Result<Option<Cow<'a, str>>, ()> {
    let mut value = None;
    for attr in tag.attributes() {
        let attr = attr.map_err(|_| ())?;
        if attr.key.as_ref() == key {
            value = Some(
                attr.normalized_value(XmlVersion::Implicit1_0)
                    .map_err(|_| ())?,
            );
        }
    }
    Ok(value)
}

fn tdm_namespace(uri: &str) -> bool {
    matches!(
        uri,
        "http://www.w3.org/ns/tdmrep/" | "http://www.w3.org/ns/tdmrep#"
    )
}

// Visit properly nested elements. A visitor may consume a scalar element and
// signal that it did so. No DTDs or external XML resources are resolved.
fn scan_xml<'a>(
    text: &'a str,
    mut visit: impl FnMut(&mut NsReader<&'a [u8]>, &BytesStart<'a>, usize) -> Result<bool, ()>,
) -> Result<(), ()> {
    let mut reader = NsReader::from_str(text);
    reader.config_mut().expand_empty_elements = true;
    let mut depth = 0;
    let mut saw_root = false;
    loop {
        match reader.read_event().map_err(|_| ())? {
            Event::Start(tag) => {
                if depth == 0 && std::mem::replace(&mut saw_root, true) {
                    return Err(());
                }
                if depth >= XML_DEPTH {
                    return Err(());
                }
                if !visit(&mut reader, &tag, depth)? {
                    depth += 1;
                }
            }
            Event::End(_) if depth > 0 => depth -= 1,
            Event::End(_) | Event::DocType(_) => return Err(()),
            Event::Text(text) if depth == 0 && !text.xml10_content().trim().is_empty() => {
                return Err(());
            }
            Event::Eof => {
                return if saw_root && depth == 0 {
                    Ok(())
                } else {
                    Err(())
                };
            }
            _ => {}
        }
    }
}

fn scalar_reserved(reader: &mut NsReader<&[u8]>, tag: &BytesStart<'_>) -> Result<bool, ()> {
    let value = reader.read_text(tag.name()).map_err(|_| ())?;
    Ok(quick_xml::escape::unescape(&value.xml10_content())
        .map_err(|_| ())?
        .trim()
        != "0")
}

fn xmp_reserved(bytes: &[u8]) -> Result<bool, ()> {
    let text = xml_text(bytes)?;
    let mut reserved = false;
    scan_xml(&text, |reader, tag, _| {
        for attribute in tag.attributes() {
            let attribute = attribute.map_err(|_| ())?;
            let (ns, name) = reader.resolver().resolve_attribute(attribute.key);
            if name.as_ref() == "reservation"
                && matches!(ns, ResolveResult::Bound(ns) if tdm_namespace(ns.as_ref()))
            {
                reserved |= attribute
                    .normalized_value(XmlVersion::Implicit1_0)
                    .map_err(|_| ())?
                    .trim()
                    != "0";
            }
        }
        let (ns, name) = reader.resolver().resolve_element(tag.name());
        if name.as_ref() == "reservation"
            && matches!(ns, ResolveResult::Bound(ns) if tdm_namespace(ns.as_ref()))
        {
            reserved |= scalar_reserved(reader, tag)?;
            Ok(true)
        } else {
            Ok(false)
        }
    })?;
    Ok(reserved)
}

fn package_reserved(bytes: &[u8]) -> Result<bool, ()> {
    let text = xml_text(bytes)?;
    let mut aliases = Vec::new();
    let mut reserved = false;
    let mut saw_metadata = false;
    scan_xml(&text, |reader, tag, depth| {
        let name = tag.local_name();
        if depth == 0 {
            if name.as_ref() != "package" {
                return Err(());
            }
            if let Some(prefix) = attribute(tag, "prefix")? {
                let mut parts = prefix.split_ascii_whitespace();
                while let Some(alias) = parts.next() {
                    let uri = parts.next().ok_or(())?;
                    let alias = alias.strip_suffix(':').ok_or(())?;
                    if tdm_namespace(uri) {
                        aliases.push(alias.to_owned());
                    }
                }
            }
        }
        if depth == 1 && name.as_ref() == "metadata" {
            saw_metadata = true;
        }
        if name.as_ref() != "meta" {
            return Ok(false);
        }
        if attribute(tag, "name")?.as_deref() == Some("tdm:reservation") {
            reserved |= attribute(tag, "content")?.is_none_or(|value| value.trim() != "0");
        }
        if attribute(tag, "property")?.is_some_and(|property| {
            property.split_once(':').is_some_and(|(prefix, name)| {
                name == "reservation"
                    && (prefix == "tdm" || aliases.iter().any(|alias| alias == prefix))
            })
        }) {
            reserved |= scalar_reserved(reader, tag)?;
            return Ok(true);
        }
        Ok(false)
    })?;
    if !saw_metadata {
        return Err(());
    }
    Ok(reserved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ContentPurpose, FetchedPage};
    use lopdf::{Document, Stream, dictionary};
    use std::io::{Cursor, Write};

    fn pdf(xmp: &str) -> Vec<u8> {
        let mut document = Document::with_version("1.5");
        let mut encoder =
            flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(xmp.as_bytes()).unwrap();
        let stream = Stream::new(
            dictionary! { "Type" => "Metadata", "Subtype" => "XML", "Filter" => "FlateDecode" },
            encoder.finish().unwrap(),
        );
        let metadata = document.add_object(stream);
        let pages = document.add_object(
            dictionary! { "Type" => "Pages", "Count" => 0, "Kids" => Vec::<lopdf::Object>::new() },
        );
        let catalog = document.add_object(
            dictionary! { "Type" => "Catalog", "Pages" => pages, "Metadata" => metadata },
        );
        document.trailer.set("Root", catalog);
        let mut pdf = Vec::new();
        document.save_to(&mut pdf).unwrap();
        pdf
    }

    fn epub(package: &str) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (name, contents) in [
            (
                "META-INF/container.xml",
                r#"<container><rootfiles><rootfile full-path="OPS/pkg.opf"/></rootfiles></container>"#,
            ),
            ("OPS/pkg.opf", package),
        ] {
            zip.start_file(name, zip::write::SimpleFileOptions::default())
                .unwrap();
            zip.write_all(contents.as_bytes()).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }

    #[tokio::test]
    async fn blocks_reserved_pdf_and_epub_before_extraction() {
        let xmp = r#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:r="http://www.w3.org/ns/tdmrep/"><rdf:Description r:reservation="0"><r:reservation>&#49;</r:reservation></rdf:Description></rdf:RDF>"#;
        for (mime, body, format) in [
            ("application/pdf", pdf(xmp), "PDF"),
            (
                "application/epub+zip",
                epub(
                    r#"<package><metadata><meta name="tdm:reservation" content="1"/></metadata></package>"#,
                ),
                "EPUB",
            ),
            (
                "application/epub+zip",
                epub(
                    r#"<package prefix="rights: http://www.w3.org/ns/tdmrep#"><metadata><meta property="rights:reservation">1</meta></metadata></package>"#,
                ),
                "EPUB",
            ),
        ] {
            let page = FetchedPage {
                body,
                headers: vec![("content-type".into(), mime.into())],
                ..Default::default()
            };
            let error = ContentPurpose::AiTrain
                .check_tdm_document(page, false)
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("{format} TDM metadata")),
                "{error}"
            );
            assert!(
                error.to_string().contains("content purpose denied"),
                "{error}"
            );
        }
    }

    #[test]
    fn reads_zero_from_valid_metadata_and_rejects_oversized_expansion() {
        let xmp = r#"<xmp xmlns:tdm="http://www.w3.org/ns/tdmrep/"><tdm:reservation>0</tdm:reservation></xmp>"#;
        assert!(!pdf_reserved(&pdf(xmp)).unwrap());
        assert!(!epub_reserved(&epub(r#"<package><metadata><meta name="tdm:reservation" content="0"/></metadata></package>"#)).unwrap());
        assert!(pdf_reserved(&pdf(&" ".repeat(XML_LIMIT + 1))).is_err());
    }
}
