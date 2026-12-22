//! Characters that forge the shape of a rendered line of untrusted
//! text. `is_control` covers `Cc` only — the `Zl`/`Zp` separators a
//! renderer honors as line breaks and the `Cf` format controls
//! (ZWSP/ZWJ family, bidi marks, embeddings and isolates, deprecated
//! format characters, tag characters, BOM, soft hyphen, invisible
//! operators, Khmer inherent vowels) all pass through it; the ranges
//! below are the Unicode 16 `Cf` table plus the two separators —
//! anything assigned to either forges the line and is flattened or
//! collapsed, never rendered raw (#580).
pub fn forges_line_shape(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{2028}' | '\u{2029}'
                | '\u{00AD}'
                | '\u{0600}'..='\u{0605}'
                | '\u{061C}'
                | '\u{06DD}'
                | '\u{070F}'
                | '\u{0890}'..='\u{0891}'
                | '\u{08E2}'
                | '\u{17B4}'..='\u{17B5}'
                | '\u{180E}'
                | '\u{200B}'..='\u{200F}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2060}'..='\u{2064}'
                | '\u{2066}'..='\u{206F}'
                | '\u{FEFF}'
                | '\u{FFF9}'..='\u{FFFB}'
                | '\u{110BD}'
                | '\u{110CD}'
                | '\u{13430}'..='\u{1345F}'
                | '\u{1BCA0}'..='\u{1BCA3}'
                | '\u{1D173}'..='\u{1D17A}'
                | '\u{E0001}'
                | '\u{E0020}'..='\u{E007F}'
        )
}
