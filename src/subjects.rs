use std::collections::HashSet;

#[cfg(test)]
use serde_json::Value;

use crate::normalize::{self, ScalarValue};

#[cfg(test)]
const SUBJECT_KEYS: &[&str] = &[
    "openlib_subject",
    "zlib_category_name",
    "rgb_subject",
    "sciencereading_category",
    "edsebk_subject",
    "lgrsnf_topic",
    "nexusstc_tag",
];

#[cfg(test)]
pub fn synthesize(classifications: Option<&Value>) -> Option<String> {
    let Some(classifications) = classifications.and_then(Value::as_object) else {
        return None;
    };

    collect(SUBJECT_KEYS.iter().map(|key| classifications.get(*key)))
}

pub(crate) fn collect<'a, V: ScalarValue + 'a>(
    groups: impl IntoIterator<Item = Option<&'a V>>,
) -> Option<String> {
    let mut seen = HashSet::new();
    let mut subjects = Vec::new();

    for values in groups {
        for subject in normalize::cleaned_texts_of(values) {
            if !looks_human_meaningful(&subject) {
                continue;
            }

            let normalized = subject.to_ascii_lowercase();
            if seen.insert(normalized) {
                subjects.push(subject);
            }
        }
    }

    normalize::join_parts(subjects, " ; ")
}

fn looks_human_meaningful(value: &str) -> bool {
    if value.len() > 300 || !value.chars().any(|ch| ch.is_alphabetic()) {
        return false;
    }

    let lower = value.to_ascii_lowercase();

    if lower.contains("://")
        || lower.contains(".torrent")
        || value.starts_with('/')
        || value.starts_with("./")
        || value.starts_with("../")
        || value.starts_with("~/")
        || value.contains('\\')
    {
        return false;
    }

    !looks_like_hash(value)
}

fn looks_like_hash(value: &str) -> bool {
    value.len() >= 16 && value.chars().all(|ch| ch.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::synthesize;

    #[test]
    fn synthesizes_subjects_in_readable_order() {
        let classifications = json!({
            "openlib_subject": [" Machine learning ", "NLP"],
            "rgb_subject": ["machine learning", "Artificial Intelligence"],
            "zlib_category_name": ["/srv/path/to/file", "abcdef1234567890", "Computer Science"]
        });

        assert_eq!(
            synthesize(Some(&classifications)),
            Some("Machine learning ; NLP ; Computer Science ; Artificial Intelligence".into())
        );
    }
}
