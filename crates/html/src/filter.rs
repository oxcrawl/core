use crate::token::Tok;

#[derive(Debug)]
pub struct Block<'a> {
    pub toks: Vec<Tok<'a>>,
    pub text: String,
}

pub fn split_blocks<'a>(toks: &[Tok<'a>]) -> Vec<Block<'a>> {
    // Index subtree boundaries once, keeping deeply nested filtering linear.
    let mut ends = vec![toks.len(); toks.len()];
    let mut stack = Vec::new();
    for (index, tok) in toks.iter().enumerate() {
        match tok {
            Tok::Start {
                self_closing: false,
                ..
            } => stack.push(index),
            Tok::End { .. } => {
                if let Some(start) = stack.pop() {
                    ends[start] = index + 1;
                }
            }
            _ => {}
        }
    }
    let mut next_block = vec![toks.len(); toks.len() + 1];
    for index in (0..toks.len()).rev() {
        next_block[index] = if matches!(&toks[index],Tok::Start { name, .. } if is_block(name)) {
            index
        } else {
            next_block[index + 1]
        };
    }
    let mut blocks = Vec::new();
    let mut ancestors: Vec<Tok<'a>> = Vec::new();
    let mut index = 0;
    while index < toks.len() {
        match &toks[index] {
            Tok::Start { name: "head", .. } => {
                while index < toks.len() && !matches!(toks[index], Tok::End { name: "head" }) {
                    index += 1;
                }
            }
            Tok::Start {
                name,
                self_closing: false,
                ..
            } if is_block(name) || (is_container(name) && next_block[index + 1] >= ends[index]) => {
                let end = ends[index];
                let mut block = ancestors.clone();
                block.extend_from_slice(&toks[index..end]);
                close_ancestors(&mut block, &ancestors);
                let text = toks[index..end]
                    .iter()
                    .filter_map(|t| if let Tok::Text(v) = t { Some(*v) } else { None })
                    .collect::<Vec<_>>()
                    .join(" ");
                blocks.push(Block { toks: block, text });
                index = end;
                continue;
            }
            Tok::Start {
                name: "html" | "body",
                ..
            }
            | Tok::End {
                name: "html" | "body",
            } => {}
            Tok::Start {
                self_closing: false,
                ..
            } => ancestors.push(toks[index].clone()),
            Tok::End { .. } => {
                ancestors.pop();
            }
            Tok::Text(text) if !text.trim().is_empty() => {
                let mut block = ancestors.clone();
                block.push(toks[index].clone());
                close_ancestors(&mut block, &ancestors);
                blocks.push(Block {
                    toks: block,
                    text: text.to_string(),
                });
            }
            _ => {}
        }
        index += 1;
    }
    blocks
}
fn is_container(name: &str) -> bool {
    matches!(
        name,
        "body" | "main" | "article" | "section" | "div" | "aside" | "header" | "footer" | "nav"
    )
}

fn close_ancestors<'a>(block: &mut Vec<Tok<'a>>, ancestors: &[Tok<'a>]) {
    for tok in ancestors.iter().rev() {
        if let Tok::Start { name, .. } = tok {
            block.push(Tok::End { name });
        }
    }
}
fn is_block(name: &str) -> bool {
    matches!(
        name,
        "h1" | "h2"
            | "h3"
            | "h4"
            | "h5"
            | "h6"
            | "p"
            | "ul"
            | "ol"
            | "pre"
            | "table"
            | "blockquote"
            | "dl"
            | "figure"
            | "details"
    )
}

pub fn prune<'a>(blocks: Vec<Block<'a>>, word_threshold: usize) -> Vec<Block<'a>> {
    blocks
        .into_iter()
        .filter(|block| {
            let words = word_count(&block.text);
            let protected = block.toks.iter().any(|t| matches!(t, Tok::Start { name, .. } if matches!(*name,"h1" | "h2" | "h3" | "h4" | "h5" | "h6" | "pre" | "ul" | "ol" | "table" | "figure" | "dl")));
            if protected { return true; }
            if words < word_threshold && words < 5 {
                return false;
            }
            let link_chars = link_char_count(&block.toks);
            let text_chars = block.text.trim().chars().count().max(1);
            let density = link_chars as f32 / text_chars as f32;
            !(density > 0.65 && words < 40)
        })
        .collect()
}

pub fn bm25<'a>(blocks: Vec<Block<'a>>, query: &str) -> Vec<Block<'a>> {
    let terms = tokenize_terms(query);
    if terms.is_empty() {
        return prune(blocks, 1);
    }
    let docs: Vec<Vec<String>> = blocks.iter().map(|b| tokenize_terms(&b.text)).collect();
    let avgdl = docs.iter().map(|d| d.len()).sum::<usize>() as f32 / docs.len().max(1) as f32;
    let n = docs.len() as f32;
    let mut df_of: std::collections::HashMap<String, f32> = std::collections::HashMap::new();
    for doc in &docs {
        let mut seen = std::collections::HashSet::new();
        for term in doc {
            if seen.insert(term.clone()) {
                *df_of.entry(term.clone()).or_insert(0.0) += 1.0;
            }
        }
    }
    let k1 = 1.5f32;
    let b = 0.75f32;
    let mut scored: Vec<(f32, Block<'a>)> = blocks
        .into_iter()
        .zip(docs)
        .map(|(block, doc)| {
            let mut score = 0.0f32;
            for term in &terms {
                let tf = doc.iter().filter(|w| *w == term).count() as f32;
                if tf == 0.0 {
                    continue;
                }
                let df = df_of.get(term).copied().unwrap_or(0.0);
                let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();
                let dl = doc.len() as f32;
                score += idf * (tf * (k1 + 1.0)) / (tf + k1 * (1.0 - b + b * dl / avgdl.max(1.0)));
            }
            (score, block)
        })
        .collect();
    let mut scores: Vec<f32> = scored.iter().map(|(s, _)| *s).collect();
    scores.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let median = scores.get(scores.len() / 2).copied().unwrap_or(0.0);
    scored.retain(|(score, _)| *score > 0.0 && *score >= median);
    if scored.is_empty() {
        return Vec::new();
    }
    scored.into_iter().map(|(_, block)| block).collect()
}

fn link_char_count(toks: &[Tok<'_>]) -> usize {
    let mut in_a = false;
    let mut n = 0;
    for tok in toks {
        match tok {
            Tok::Start { name, .. } if name.eq_ignore_ascii_case("a") => in_a = true,
            Tok::End { name } if name.eq_ignore_ascii_case("a") => in_a = false,
            Tok::Text(t) if in_a => n += t.chars().count(),
            _ => {}
        }
    }
    n
}

pub fn word_count(text: &str) -> usize {
    crawl4rs_core::text_word_count(text)
}

pub fn tokenize_terms(text: &str) -> Vec<String> {
    crawl4rs_core::search_terms(text)
}
