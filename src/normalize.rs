use serde_json::Value;

pub trait ScalarValue: Sized {
    fn as_str(&self) -> Option<&str> {
        None
    }

    fn as_i64(&self) -> Option<i64> {
        None
    }

    fn as_u64(&self) -> Option<u64> {
        None
    }

    fn as_f64(&self) -> Option<f64> {
        None
    }

    fn as_bool(&self) -> Option<bool> {
        None
    }

    fn as_array(&self) -> Option<&[Self]> {
        None
    }
}

impl ScalarValue for Value {
    fn as_str(&self) -> Option<&str> {
        self.as_str()
    }

    fn as_i64(&self) -> Option<i64> {
        self.as_i64()
    }

    fn as_u64(&self) -> Option<u64> {
        self.as_u64()
    }

    fn as_f64(&self) -> Option<f64> {
        self.as_f64()
    }

    fn as_bool(&self) -> Option<bool> {
        self.as_bool()
    }

    fn as_array(&self) -> Option<&[Self]> {
        self.as_array().map(Vec::as_slice)
    }
}

pub fn clean_text(input: &str) -> Option<String> {
    let mut out = String::with_capacity(input.len());

    for part in input.split_whitespace() {
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(part);
    }

    (!out.is_empty()).then_some(out)
}

pub fn trim_to_option(input: &str) -> Option<String> {
    let trimmed = input.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

pub fn join_parts(parts: Vec<String>, separator: &str) -> Option<String> {
    (!parts.is_empty()).then(|| parts.join(separator))
}

pub(crate) fn cleaned_texts_of<V: ScalarValue>(value: Option<&V>) -> Vec<String> {
    let mut out = Vec::new();
    collect_strings_of(value, &mut out, clean_text);
    out
}

pub(crate) fn trimmed_strings_of<V: ScalarValue>(value: Option<&V>) -> Vec<String> {
    let mut out = Vec::new();
    collect_strings_of(value, &mut out, trim_to_option);
    out
}

pub(crate) fn first_clean_text_of<V: ScalarValue>(value: Option<&V>) -> Option<String> {
    first_string_of(value, clean_text)
}

pub(crate) fn first_trimmed_string_of<V: ScalarValue>(value: Option<&V>) -> Option<String> {
    first_string_of(value, trim_to_option)
}

pub(crate) fn parse_i64_of<V: ScalarValue>(value: Option<&V>) -> Option<i64> {
    let value = value?;

    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|n| n.try_into().ok()))
        .or_else(|| match value.as_f64() {
            Some(number) if number.fract() == 0.0 => Some(number as i64),
            _ => None,
        })
        .or_else(|| value.as_str().and_then(|text| text.trim().parse().ok()))
        .or_else(|| value.as_bool().map(i64::from))
        .or_else(|| {
            value
                .as_array()?
                .iter()
                .find_map(|value| parse_i64_of(Some(value)))
        })
}

pub(crate) fn parse_year_of<V: ScalarValue>(value: Option<&V>) -> Option<i32> {
    let text = first_trimmed_string_of(value)?;

    if text.len() != 4 || !text.chars().all(|ch| ch.is_ascii_digit()) {
        return None;
    }

    text.parse().ok()
}

pub(crate) fn parse_bool_flag_of<V: ScalarValue>(value: Option<&V>) -> Option<i64> {
    let value = value?;

    value
        .as_bool()
        .map(i64::from)
        .or_else(|| parse_i64_of(Some(value)).map(|number| i64::from(number != 0)))
        .or_else(
            || match value.as_str()?.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" => Some(1),
                "0" | "false" | "no" => Some(0),
                _ => None,
            },
        )
        .or_else(|| {
            value
                .as_array()?
                .iter()
                .find_map(|value| parse_bool_flag_of(Some(value)))
        })
}

fn first_string_of<V: ScalarValue>(
    value: Option<&V>,
    f: impl Copy + Fn(&str) -> Option<String>,
) -> Option<String> {
    let Some(value) = value else {
        return None;
    };

    if let Some(text) = value.as_str() {
        return f(text);
    }

    if let Some(number) = value.as_i64() {
        return f(&number.to_string());
    }

    if let Some(number) = value.as_u64() {
        return f(&number.to_string());
    }

    if let Some(number) = value.as_f64() {
        return f(&number.to_string());
    }

    if let Some(flag) = value.as_bool() {
        return f(if flag { "true" } else { "false" });
    }

    value.as_array().and_then(|values| {
        values
            .iter()
            .find_map(|value| first_string_of(Some(value), f))
    })
}

fn collect_strings_of<V: ScalarValue>(
    value: Option<&V>,
    out: &mut Vec<String>,
    f: impl Copy + Fn(&str) -> Option<String>,
) {
    let Some(value) = value else {
        return;
    };

    if let Some(text) = value.as_str() {
        if let Some(value) = f(text) {
            out.push(value);
        }
        return;
    }

    if let Some(number) = value.as_i64() {
        if let Some(value) = f(&number.to_string()) {
            out.push(value);
        }
        return;
    }

    if let Some(number) = value.as_u64() {
        if let Some(value) = f(&number.to_string()) {
            out.push(value);
        }
        return;
    }

    if let Some(number) = value.as_f64() {
        if let Some(value) = f(&number.to_string()) {
            out.push(value);
        }
        return;
    }

    if let Some(flag) = value.as_bool() {
        if let Some(value) = f(if flag { "true" } else { "false" }) {
            out.push(value);
        }
        return;
    }

    if let Some(values) = value.as_array() {
        for value in values {
            collect_strings_of(Some(value), out, f);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        clean_text, first_clean_text_of, join_parts, parse_bool_flag_of, parse_i64_of,
        parse_year_of, trimmed_strings_of,
    };

    #[test]
    fn cleans_whitespace() {
        assert_eq!(
            clean_text("  hello\n   world  "),
            Some("hello world".into())
        );
    }

    #[test]
    fn extracts_first_clean_text_from_arrays() {
        assert_eq!(
            first_clean_text_of(Some(&json!(["  ", " first ", "second"]))),
            Some("first".into())
        );
    }

    #[test]
    fn parses_scalar_types() {
        assert_eq!(parse_i64_of(Some(&json!("42"))), Some(42));
        assert_eq!(parse_year_of(Some(&json!("2024"))), Some(2024));
        assert_eq!(parse_year_of(Some(&json!("2024?"))), None);
        assert_eq!(parse_bool_flag_of(Some(&json!(true))), Some(1));
        assert_eq!(parse_bool_flag_of(Some(&json!("no"))), Some(0));
    }

    #[test]
    fn trims_string_arrays() {
        assert_eq!(
            trimmed_strings_of(Some(&json!(["  abc  ", "", " def "]))),
            vec!["abc".to_string(), "def".to_string()]
        );
    }

    #[test]
    fn joins_non_empty_parts() {
        assert_eq!(
            join_parts(vec!["one".into(), "two".into()], " ; "),
            Some("one ; two".into())
        );
        assert_eq!(join_parts(Vec::new(), " ; "), None);
    }
}
