/// Deterministic spoken-text normalization applied before local TTS.
///
/// Native-audio providers (OpenAI Realtime, Gemini Live) generate audio
/// directly, so normalization only affects the local STT -> LLM -> TTS
/// pipeline. The rules are intentionally conservative: they expand notation
/// that TTS engines commonly mispronounce without rewriting ordinary prose.
pub fn normalize_spoken_text(input: &str) -> String {
    let mut text = expand_complexity(input);
    text = expand_symbols(&text);
    text = expand_currency(&text);
    text = expand_percent(&text);
    text = expand_index_numbers(&text);
    text = expand_identifiers(&text);
    collapse_whitespace(&text)
}

fn expand_complexity(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut remainder = input;
    while let Some(start) = remainder.find("O(") {
        output.push_str(&remainder[..start]);
        let after = &remainder[start + 2..];
        let Some(end) = after.find(')') else {
            output.push_str(&remainder[start..]);
            return output;
        };
        let inner = &after[..end];
        let spoken = inner
            .replace("n^2", "n squared")
            .replace("n^3", "n cubed")
            .replace('*', " times ")
            .replace('/', " over ")
            .replace('+', " plus ")
            .replace("1", "one");
        output.push_str("O of ");
        output.push_str(spoken.trim());
        remainder = &after[end + 1..];
    }
    output.push_str(remainder);
    output
}

fn expand_symbols(input: &str) -> String {
    input
        .replace("->", " arrow ")
        .replace("<-", " from ")
        .replace("=>", " arrow ")
        .replace("==", " equals ")
        .replace("!=", " not equals ")
        .replace("<=", " less than or equal to ")
        .replace(">=", " greater than or equal to ")
        .replace("&&", " and ")
        .replace("||", " or ")
        .replace(" e.g. ", " for example ")
        .replace(" i.e. ", " that is ")
        .replace(" etc. ", " et cetera ")
        .replace(" & ", " and ")
        .replace(" @ ", " at ")
}

fn expand_currency(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'$' {
            let start = index + 1;
            let mut end = start;
            while end < bytes.len() {
                let byte = bytes[end];
                if byte.is_ascii_digit() {
                    end += 1;
                    continue;
                }
                // Thousands separators and decimal points are part of the
                // amount only when a digit follows; a trailing comma belongs to
                // the surrounding sentence.
                if (byte == b',' || byte == b'.')
                    && bytes.get(end + 1).is_some_and(u8::is_ascii_digit)
                {
                    end += 1;
                    continue;
                }
                break;
            }
            let number = input[start..end].replace(',', "");
            if !number.is_empty() {
                if let Some((whole, cents)) = number.split_once('.') {
                    if cents.len() == 2 {
                        output.push_str(whole);
                        output.push_str(if whole == "1" {
                            " dollar and "
                        } else {
                            " dollars and "
                        });
                        output.push_str(cents);
                        output.push_str(if cents == "01" { " cent" } else { " cents" });
                        index = end;
                        continue;
                    }
                }
                output.push_str(&number);
                output.push_str(if number == "1" { " dollar" } else { " dollars" });
                index = end;
                continue;
            }
        }
        output.push(bytes[index] as char);
        index += 1;
    }
    output
}

fn expand_percent(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let mut start = output.len();
            let output_bytes = output.as_bytes();
            while start > 0
                && (output_bytes[start - 1].is_ascii_digit() || output_bytes[start - 1] == b'.')
            {
                start -= 1;
            }
            if start < output.len() {
                let number: String = output[start..].to_owned();
                output.truncate(start);
                output.push_str(&number);
                output.push_str(" percent");
                index += 1;
                continue;
            }
        }
        output.push(bytes[index] as char);
        index += 1;
    }
    output
}

fn expand_index_numbers(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut previous_word = String::new();
    let mut words = input.split_inclusive(char::is_whitespace).peekable();
    while let Some(word) = words.next() {
        let trimmed = word.trim();
        let is_index_context = matches!(
            previous_word.to_ascii_lowercase().as_str(),
            "index" | "indices" | "element" | "position" | "indexes"
        );
        if is_index_context {
            if let Ok(value) = trimmed.parse::<u32>() {
                if value < 100 {
                    output.push_str(&number_word(value));
                    if word.ends_with(char::is_whitespace) {
                        output.push(' ');
                    }
                    previous_word = trimmed.to_owned();
                    continue;
                }
            }
        }
        output.push_str(word);
        if !trimmed.is_empty() {
            previous_word = trimmed.to_owned();
        }
        let _ = words.peek();
    }
    output
}

fn expand_identifiers(input: &str) -> String {
    // snake_case identifiers read better when underscores become spaces.
    // Only apply when the token has at least one ASCII letter on both sides.
    let mut output = String::with_capacity(input.len());
    let mut token = String::new();
    let flush = |token: &mut String, output: &mut String| {
        if token.contains('_')
            && token
                .chars()
                .any(|character| character.is_ascii_alphabetic())
            && !token.starts_with("http")
        {
            output.push_str(&token.replace('_', " "));
        } else {
            output.push_str(token);
        }
        token.clear();
    };
    for character in input.chars() {
        if character.is_ascii_alphanumeric() || character == '_' {
            token.push(character);
        } else {
            flush(&mut token, &mut output);
            output.push(character);
        }
    }
    flush(&mut token, &mut output);
    output
}

fn collapse_whitespace(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut previous_space = false;
    for character in input.chars() {
        if character.is_whitespace() {
            if !previous_space {
                output.push(' ');
            }
            previous_space = true;
        } else {
            output.push(character);
            previous_space = false;
        }
    }
    output.trim().to_owned()
}

fn number_word(value: u32) -> String {
    const SMALL: [&str; 20] = [
        "zero",
        "one",
        "two",
        "three",
        "four",
        "five",
        "six",
        "seven",
        "eight",
        "nine",
        "ten",
        "eleven",
        "twelve",
        "thirteen",
        "fourteen",
        "fifteen",
        "sixteen",
        "seventeen",
        "eighteen",
        "nineteen",
    ];
    const TENS: [&str; 10] = [
        "", "", "twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety",
    ];
    if value < 20 {
        return SMALL[value as usize].to_owned();
    }
    let tens = value / 10;
    let ones = value % 10;
    if ones == 0 {
        TENS[tens as usize].to_owned()
    } else {
        format!("{}-{}", TENS[tens as usize], SMALL[ones as usize])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_dsa_complexity_notation() {
        assert_eq!(
            normalize_spoken_text("Binary search is O(log n), sorting is O(n log n)."),
            "Binary search is O of log n, sorting is O of n log n."
        );
        assert_eq!(
            normalize_spoken_text("This is O(n^2) and O(1) space."),
            "This is O of n squared and O of one space."
        );
    }

    #[test]
    fn expands_index_digits_and_identifiers() {
        assert_eq!(
            normalize_spoken_text("Check index 6 and max_depth."),
            "Check index six and max depth."
        );
    }

    #[test]
    fn expands_currency_and_percentages() {
        assert_eq!(
            normalize_spoken_text("It costs $12.50, a 15% increase."),
            "It costs 12 dollars and 50 cents, a 15 percent increase."
        );
        assert_eq!(
            normalize_spoken_text("Only $1 remains."),
            "Only 1 dollar remains."
        );
    }

    #[test]
    fn expands_operators() {
        assert_eq!(
            normalize_spoken_text("if a >= b && c != d then a -> b"),
            "if a greater than or equal to b and c not equals d then a arrow b"
        );
    }

    #[test]
    fn leaves_ordinary_prose_intact() {
        assert_eq!(
            normalize_spoken_text("Hello, how are you today?"),
            "Hello, how are you today?"
        );
    }
}
