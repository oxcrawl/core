use crate::token::Tok;

#[derive(Debug)]
pub struct Block<'a> {
    pub toks: Vec<Tok<'a>>,
    pub text: String,
}

pub fn split_blocks<'a>(toks: &[Tok<'a>]) -> Vec<Block<'a>> {
    let mut blocks = Vec::new();
    let mut cur = Vec::new();
    let mut text = String::new();
    for tok in toks {
        match tok {
            Tok::Start { name, .. } if is_heading(name) && !cur.is_empty() => {
                blocks.push(Block {
                    toks: std::mem::take(&mut cur),
                    text: std::mem::take(&mut text),
                });
            }
            Tok::Text(t) => text.push_str(t),
            _ => {}
        }
        cur.push(tok.clone());
    }
    if !cur.is_empty() {
        blocks.push(Block { toks: cur, text });
    }
    blocks
}

fn is_heading(name: &str) -> bool {
    matches!(name, "h1" | "h2" | "h3" | "h4" | "h5" | "h6")
}

pub fn prune<'a>(blocks: Vec<Block<'a>>, word_threshold: usize) -> Vec<Block<'a>> {
    blocks
        .into_iter()
        .filter(|block| {
            let words = word_count(&block.text);
            if words < word_threshold && words < 5 {
                return false;
            }
            let link_chars = link_char_count(&block.toks);
            let text_chars = block.text.trim().len().max(1);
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
            Tok::Text(t) if in_a => n += t.len(),
            _ => {}
        }
    }
    n
}

pub fn word_count(text: &str) -> usize {
    text.split_whitespace().filter(|w| !w.is_empty()).count()
}

pub fn tokenize_terms(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() > 1)
        .map(|w| w.to_ascii_lowercase())
        .collect()
}
