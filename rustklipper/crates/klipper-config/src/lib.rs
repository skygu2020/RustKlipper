//! Klipper-style configuration parsing primitives.
//!
//! This crate is the Rust counterpart of the parsing layer in
//! `klippy/configfile.py`. It intentionally preserves section order and
//! option insertion order so later config loading can reproduce Klipper's
//! deterministic traversal. File includes are handled by the loader layer.
use std::collections::{HashMap, HashSet};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigOption {
    pub name: String,
    pub value: String,
    pub line: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigSection {
    pub name: String,
    pub line: usize,
    options: Vec<ConfigOption>,
    index: HashMap<String, usize>,
}

impl ConfigSection {
    fn new(name: String, line: usize) -> Self {
        Self { name, line, options: Vec::new(), index: HashMap::new() }
    }

    pub fn name(&self) -> &str { &self.name }

    pub fn line(&self) -> usize { self.line }

    fn set(&mut self, name: String, value: String, line: usize) {
        let key = name.to_ascii_lowercase();
        if let Some(&index) = self.index.get(&key) {
            self.options[index].value = value;
            self.options[index].line = line;
        } else {
            let index = self.options.len();
            self.options.push(ConfigOption { name: key.clone(), value, line });
            self.index.insert(key, index);
        }
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.index.get(&name.to_ascii_lowercase())
            .map(|&index| self.options[index].value.as_str())
    }

    pub fn has_option(&self, name: &str) -> bool {
        self.index.contains_key(&name.to_ascii_lowercase())
    }

    /// Return option names beginning with a prefix, preserving config order.
    pub fn options_with_prefix(&self, prefix: &str) -> impl Iterator<Item = &str> {
        self.options.iter().map(|option| option.name.as_str())
            .filter(move |name| name.starts_with(prefix))
    }

    pub fn options(&self) -> &[ConfigOption] { &self.options }

    /// Match Klipper's ConfigWrapper.get_prefix_options(): option names are
    /// normalized when parsed, but the caller-supplied prefix is not.
    pub fn prefixed_options(&self, prefix: &str) -> impl Iterator<Item = &ConfigOption> {
        self.options.iter().filter(move |option| option.name.starts_with(prefix))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConfigDocument {
    sections: Vec<ConfigSection>,
    index: HashMap<String, usize>,
    autosave_options: HashSet<(String, String)>,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConfigParseError {
    #[error("{filename}:{line}: option appears before the first section")]
    MissingSection { filename: String, line: usize },
    #[error("{filename}:{line}: malformed section header")]
    InvalidSection { filename: String, line: usize },
    #[error("{filename}:{line}: expected key=value option")]
    InvalidOption { filename: String, line: usize },
    #[error("{filename}:{line}: empty option name")]
    EmptyOption { filename: String, line: usize },
    #[error("{filename}:{line}: continuation without an option")]
    OrphanContinuation { filename: String, line: usize },
}

impl ConfigDocument {
    pub fn parse(input: &str) -> Result<Self, ConfigParseError> {
        Self::parse_named(input, "<memory>")
    }

    pub fn parse_named(input: &str, source: impl Into<String>) -> Result<Self, ConfigParseError> {
        Self::parse_named_at(input, source.into(), 0)
    }

    fn parse_named_at(input: &str, source: String, line_offset: usize) -> Result<Self, ConfigParseError> {
        let mut document = Self::default();
        let mut current: Option<usize> = None;
        let mut last_option: Option<(usize, usize)> = None;
        let mut last_option_indent: Option<usize> = None;
        let mut pending_blank_lines = 0usize;

        for (zero_line, raw) in input.lines().enumerate() {
            let line_no = zero_line + 1 + line_offset;
            let line = raw.trim_end_matches('\r');
            let uncommented = strip_hash_comment(line);
            let trimmed = uncommented.trim();

            if trimmed.is_empty() {
                // configparser preserves blank lines inside a multiline value
                // when another indented continuation follows, but discards
                // trailing blank lines when joining the value.
                if last_option.is_some() {
                    pending_blank_lines += 1;
                }
                continue;
            }
            if trimmed.starts_with(';') {
                // configparser skips comment-only lines; unlike blank lines,
                // they do not become empty lines in a multiline value.
                continue;
            }

            // ConfigParser.SECTCRE.match() is anchored at column zero.
            // Do not promote an indented bracketed line to a new section:
            // when it follows an option, it is a multiline continuation.
            if uncommented.starts_with('[') {
                pending_blank_lines = 0;
                // Python ConfigParser uses SECTCRE.match(), not a full-line
                // match: the first closing bracket ends the section name and
                // trailing text is ignored. Its expression also consumes
                // literal spaces immediately inside the brackets.
                let Some(close) = trimmed.find(']') else {
                    return Err(ConfigParseError::InvalidSection { filename: source, line: line_no });
                };
                let name = trimmed[1..close].trim_matches(' ');
                if name.is_empty() {
                    return Err(ConfigParseError::InvalidSection { filename: source, line: line_no });
                }
                let key = name.to_owned();
                let index = if let Some(&index) = document.index.get(&key) {
                    index
                } else {
                    let index = document.sections.len();
                    document.sections.push(ConfigSection::new(key.clone(), line_no));
                    document.index.insert(key, index);
                    index
                };
                current = Some(index);
                last_option = None;
                last_option_indent = None;
                continue;
            }

            let section_index = current.ok_or_else(|| ConfigParseError::MissingSection {
                filename: source.clone(), line: line_no,
            })?;

            let indent = line.len() - line.trim_start().len();
            if last_option_indent.is_some_and(|previous| indent > previous) {
                let Some((option_section, option_index)) = last_option else {
                    return Err(ConfigParseError::OrphanContinuation {
                        filename: source.clone(), line: line_no,
                    });
                };
                if option_section == section_index {
                    let continuation = strip_inline_comment(trimmed).trim_end();
                    if !continuation.is_empty() {
                        let value = &mut document.sections[section_index].options[option_index].value;
                        if !value.is_empty() {
                            value.push('\n');
                        }
                        value.extend(std::iter::repeat_n('\n', pending_blank_lines));
                        value.push_str(continuation);
                    }
                    pending_blank_lines = 0;
                    continue;
                }
            }

            pending_blank_lines = 0;
            let option_text = strip_inline_comment(trimmed);
            let Some(delimiter) = option_text.find(|ch| ch == '=' || ch == ':') else {
                return Err(ConfigParseError::InvalidOption {
                    filename: source.clone(), line: line_no,
                });
            };
            let name = &option_text[..delimiter];
            let value = &option_text[delimiter + 1..];
            let name = name.trim();
            if name.is_empty() {
                return Err(ConfigParseError::EmptyOption {
                    filename: source.clone(), line: line_no,
                });
            }
            let value = value.trim().to_owned();
            let section = &mut document.sections[section_index];
            section.set(name.to_owned(), value, line_no);
            let option_index = *section.index.get(&name.to_ascii_lowercase()).unwrap();
            last_option = Some((section_index, option_index));
            last_option_indent = Some(indent);
        }
        Ok(document)
    }

    fn merge_missing(&mut self, other: ConfigDocument) {
        for incoming in other.sections {
            let section_index = if let Some(&index) = self.index.get(&incoming.name) {
                index
            } else {
                let index = self.sections.len();
                self.index.insert(incoming.name.clone(), index);
                self.sections
                    .push(ConfigSection::new(incoming.name.clone(), incoming.line));
                index
            };
            for option in incoming.options {
                if !self.sections[section_index].has_option(&option.name) {
                    self.autosave_options.insert((
                        incoming.name.to_ascii_lowercase(),
                        option.name.to_ascii_lowercase(),
                    ));
                    self.sections[section_index].set(
                        option.name,
                        option.value,
                        option.line,
                    );
                }
            }
        }
    }

    fn merge(&mut self, other: ConfigDocument) {
        for incoming in other.sections {
            let section_index = if let Some(&index) = self.index.get(&incoming.name) {
                index
            } else {
                let index = self.sections.len();
                self.index.insert(incoming.name.clone(), index);
                self.sections.push(ConfigSection::new(incoming.name.clone(), incoming.line));
                index
            };
            for option in incoming.options {
                self.sections[section_index].set(option.name, option.value, option.line);
            }
        }
    }

    pub fn section(&self, name: &str) -> Option<&ConfigSection> {
        self.index.get(name).map(|&index| &self.sections[index])
    }

    pub fn has_section(&self, name: &str) -> bool { self.index.contains_key(name) }

    pub fn sections(&self) -> &[ConfigSection] { &self.sections }

    pub fn is_autosave_option(&self, section: &str, option: &str) -> bool {
        self.autosave_options
            .contains(&(section.to_ascii_lowercase(), option.to_ascii_lowercase()))
    }

    pub fn sections_with_prefix(&self, prefix: &str) -> impl Iterator<Item = &ConfigSection> {
        self.sections.iter().filter(move |section| section.name.starts_with(prefix))
    }

    /// Return all sections whose names begin with the supplied prefix, in source order.
    pub fn get_prefix_sections(&self, prefix: &str) -> Vec<&ConfigSection> {
        self.sections.iter().filter(|section| section.name.starts_with(prefix)).collect()
    }

    /// Alias matching Klipper ConfigWrapper.getsection().
    pub fn get_section(&self, name: &str) -> Option<&ConfigSection> {
        self.section(name)
    }

    /// Return option names with a prefix from a named section, in source order.
    pub fn options_with_prefix(&self, section: &str, prefix: &str) -> Vec<&str> {
        self.section(section).map(|section| section.options_with_prefix(prefix).collect())
            .unwrap_or_default()
    }

    pub fn get(&self, section: &str, option: &str) -> Option<&str> {
        self.section(section)?.get(option)
    }

    pub fn get_required(&self, section: &str, option: &str) -> Result<&str, ConfigValueError> {
        self.get(section, option).ok_or_else(|| ConfigValueError::Missing {
            section: section.to_owned(), option: option.to_owned(),
        })
    }

    pub fn get_i64(&self, section: &str, option: &str) -> Result<i64, ConfigValueError> {
        let value = self.get_required(section, option)?;
        value.parse().map_err(|_| ConfigValueError::Invalid {
            section: section.to_owned(), option: option.to_owned(),
            value: value.to_owned(), expected: "integer",
        })
    }

    /// Read an integer with an optional fallback and inclusive bounds.
    pub fn get_i64_bounded(
        &self, section: &str, option: &str, default: Option<i64>,
        min: Option<i64>, max: Option<i64>,
    ) -> Result<i64, ConfigValueError> {
        let Some(raw) = self.get(section, option) else {
            return default.ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(), option: option.to_owned(),
            });
        };
        let value = raw.parse::<i64>().map_err(|_| ConfigValueError::Invalid {
            section: section.to_owned(), option: option.to_owned(),
            value: raw.to_owned(), expected: "integer",
        })?;
        if min.is_some_and(|bound| value < bound) || max.is_some_and(|bound| value > bound) {
            return Err(ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: raw.to_owned(), expected: "integer within configured bounds",
            });
        }
        Ok(value)
    }

    pub fn get_f64(&self, section: &str, option: &str) -> Result<f64, ConfigValueError> {
        let value = self.get_required(section, option)?;
        let parsed: f64 = value.parse().map_err(|_| ConfigValueError::Invalid {
            section: section.to_owned(), option: option.to_owned(),
            value: value.to_owned(), expected: "number",
        })?;
        if !parsed.is_finite() {
            return Err(ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: value.to_owned(), expected: "finite number",
            });
        }
        Ok(parsed)
    }

    /// Read a finite float with an optional fallback and inclusive bounds.
    /// Read a finite float with inclusive and exclusive bounds.
    pub fn get_f64_constrained(
        &self, section: &str, option: &str, default: Option<f64>,
        min: Option<f64>, max: Option<f64>, above: Option<f64>, below: Option<f64>,
    ) -> Result<f64, ConfigValueError> {
        let Some(raw) = self.get(section, option) else {
            return default.ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(), option: option.to_owned(),
            });
        };
        let value = raw.parse::<f64>().ok().filter(|value| value.is_finite())
            .ok_or_else(|| ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: raw.to_owned(), expected: "finite number",
            })?;
        let valid = !min.is_some_and(|bound| value < bound)
            && !max.is_some_and(|bound| value > bound)
            && !above.is_some_and(|bound| value <= bound)
            && !below.is_some_and(|bound| value >= bound);
        if !valid {
            return Err(ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: raw.to_owned(), expected: "number within configured inclusive/exclusive bounds",
            });
        }
        Ok(value)
    }

    pub fn get_f64_bounded(
        &self, section: &str, option: &str, default: Option<f64>,
        min: Option<f64>, max: Option<f64>,
    ) -> Result<f64, ConfigValueError> {
        let Some(raw) = self.get(section, option) else {
            return default.ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(), option: option.to_owned(),
            });
        };
        let value = raw.parse::<f64>().ok().filter(|value| value.is_finite())
            .ok_or_else(|| ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: raw.to_owned(), expected: "finite number",
            })?;
        if min.is_some_and(|bound| value < bound) || max.is_some_and(|bound| value > bound) {
            return Err(ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: raw.to_owned(), expected: "number within configured bounds",
            });
        }
        Ok(value)
    }

    /// Resolve a string-valued option through an explicit choice table.
    pub fn get_choice<T: Clone>(
        &self, section: &str, option: &str, choices: &[(&str, T)], default: Option<&str>,
    ) -> Result<T, ConfigValueError> {
        let value = self.get(section, option).or(default).ok_or_else(|| ConfigValueError::Missing {
            section: section.to_owned(), option: option.to_owned(),
        })?;
        choices.iter().find(|(choice, _)| *choice == value).map(|(_, result)| result.clone())
            .ok_or_else(|| ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: value.to_owned(), expected: "one of the configured choices",
            })
    }

    /// Parse a comma-separated option, trimming whitespace around each item.
    pub fn get_list(&self, section: &str, option: &str, separator: char, count: Option<usize>)
        -> Result<Vec<String>, ConfigValueError>
    {
        let value = self.get_required(section, option)?;
        let values: Vec<String> = if value.trim().is_empty() {
            Vec::new()
        } else {
            value.split(separator).map(str::trim).map(str::to_owned).collect()
        };
        if let Some(expected) = count {
            if values.len() != expected {
                return Err(ConfigValueError::ElementCount {
                    section: section.to_owned(), option: option.to_owned(),
                    expected, actual: values.len(),
                });
            }
        }
        Ok(values)
    }

    /// Parse a two-level nested list using outer and inner separators.
    /// Empty outer groups are omitted, matching Klipper's getlists() recursion.
    pub fn get_lists<T, F>(
        &self, section: &str, option: &str, separators: (char, char),
        count: Option<usize>, mut parser: F,
    ) -> Result<Vec<Vec<T>>, ConfigValueError>
    where F: FnMut(&str) -> Result<T, String> {
        let raw = self.get_required(section, option)?;
        let mut result = Vec::new();
        if raw.trim().is_empty() { return Ok(result); }
        for group in raw.split(separators.0) {
            if group.is_empty() { continue; }
            let mut values = Vec::new();
            for item in group.split(separators.1).map(str::trim) {
                values.push(parser(item).map_err(|_| ConfigValueError::Invalid {
                    section: section.to_owned(), option: option.to_owned(),
                    value: item.to_owned(), expected: "nested list element",
                })?);
            }
            if let Some(expected) = count {
                if values.len() != expected {
                    return Err(ConfigValueError::ElementCount {
                        section: section.to_owned(), option: option.to_owned(),
                        expected, actual: values.len(),
                    });
                }
            }
            result.push(values);
        }
        Ok(result)
    }

    /// Parse lists with any number of nesting levels; separators are ordered inner-to-outer.
    pub fn get_lists_recursive<T, F>(&self, section: &str, option: &str,
        separators: &[char], count: Option<usize>, mut parser: F)
        -> Result<ConfigList<T>, ConfigValueError>
    where F: FnMut(&str) -> Result<T, String> {
        let raw = self.get_required(section, option)?;
        if separators.is_empty() { return Err(ConfigValueError::Invalid {
            section: section.to_owned(), option: option.to_owned(), value: raw.to_owned(),
            expected: "at least one list separator",
        }); }
        parse_recursive_lists(raw, separators, separators.len() - 1, count,
            section, option, &mut parser)
    }

    /// Parse arbitrarily nested integer lists with per-leaf count validation.
    pub fn get_i64_lists_recursive(
        &self, section: &str, option: &str, separators: &[char], count: Option<usize>,
    ) -> Result<ConfigList<i64>, ConfigValueError> {
        self.get_lists_recursive(section, option, separators, count, |value| {
            value.parse::<i64>().map_err(|error| error.to_string())
        })
    }

    /// Parse arbitrarily nested finite floating-point lists.
    pub fn get_f64_lists_recursive(
        &self, section: &str, option: &str, separators: &[char], count: Option<usize>,
    ) -> Result<ConfigList<f64>, ConfigValueError> {
        self.get_lists_recursive(section, option, separators, count, |value| {
            let parsed = value.parse::<f64>().map_err(|error| error.to_string())?;
            if !parsed.is_finite() { return Err("non-finite float".to_owned()); }
            Ok(parsed)
        })
    }

    pub fn get_i64_lists_recursive_default(
        &self, section: &str, option: &str, default: Option<ConfigList<i64>>,
        separators: &[char], count: Option<usize>,
    ) -> Result<ConfigList<i64>, ConfigValueError> {
        if self.get(section, option).is_none() {
            return default.ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(), option: option.to_owned(),
            });
        }
        self.get_i64_lists_recursive(section, option, separators, count)
    }

    pub fn get_f64_lists_recursive_default(
        &self, section: &str, option: &str, default: Option<ConfigList<f64>>,
        separators: &[char], count: Option<usize>,
    ) -> Result<ConfigList<f64>, ConfigValueError> {
        if self.get(section, option).is_none() {
            return default.ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(), option: option.to_owned(),
            });
        }
        self.get_f64_lists_recursive(section, option, separators, count)
    }

    pub fn get_i64_lists(
        &self, section: &str, option: &str, separators: (char, char), count: Option<usize>,
    ) -> Result<Vec<Vec<i64>>, ConfigValueError> {
        self.get_lists(section, option, separators, count, |value| {
            value.parse::<i64>().map_err(|error| error.to_string())
        })
    }

    pub fn get_f64_lists(
        &self, section: &str, option: &str, separators: (char, char), count: Option<usize>,
    ) -> Result<Vec<Vec<f64>>, ConfigValueError> {
        self.get_lists(section, option, separators, count, |value| {
            let parsed = value.parse::<f64>().map_err(|error| error.to_string())?;
            if !parsed.is_finite() { return Err("non-finite float".to_owned()); }
            Ok(parsed)
        })
    }

    /// Parse a string list, using the supplied fallback when the option is absent.
    pub fn get_list_default(
        &self, section: &str, option: &str, default: Option<Vec<String>>,
        separator: char, count: Option<usize>,
    ) -> Result<Vec<String>, ConfigValueError> {
        if self.get(section, option).is_none() {
            return default.ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(), option: option.to_owned(),
            });
        }
        self.get_list(section, option, separator, count)
    }

    /// Parse an integer list with an optional fallback.
    pub fn get_i64_list_default(
        &self, section: &str, option: &str, default: Option<Vec<i64>>,
        separator: char, count: Option<usize>,
    ) -> Result<Vec<i64>, ConfigValueError> {
        if self.get(section, option).is_none() {
            return default.ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(), option: option.to_owned(),
            });
        }
        self.get_i64_list(section, option, separator, count)
    }

    /// Parse a finite float list with an optional fallback.
    pub fn get_f64_list_default(
        &self, section: &str, option: &str, default: Option<Vec<f64>>,
        separator: char, count: Option<usize>,
    ) -> Result<Vec<f64>, ConfigValueError> {
        if self.get(section, option).is_none() {
            return default.ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(), option: option.to_owned(),
            });
        }
        self.get_f64_list(section, option, separator, count)
    }

    /// Resolve an integer option through an explicit integer choice table.
    pub fn get_i64_choice<T: Clone>(
        &self, section: &str, option: &str, choices: &[(i64, T)], default: Option<i64>,
    ) -> Result<T, ConfigValueError> {
        let value = match self.get(section, option) {
            Some(raw) => raw.parse::<i64>().map_err(|_| ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: raw.to_owned(), expected: "integer choice",
            })?,
            None => default.ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(), option: option.to_owned(),
            })?,
        };
        choices.iter().find(|(choice, _)| *choice == value).map(|(_, result)| result.clone())
            .ok_or_else(|| ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: value.to_string(), expected: "one of the configured integer choices",
            })
    }

    pub fn get_i64_list(&self, section: &str, option: &str, separator: char, count: Option<usize>)
        -> Result<Vec<i64>, ConfigValueError>
    {
        self.get_list(section, option, separator, count)?
            .into_iter()
            .map(|value| value.parse().map_err(|_| ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value, expected: "integer list",
            }))
            .collect()
    }

    pub fn get_f64_list(&self, section: &str, option: &str, separator: char, count: Option<usize>)
        -> Result<Vec<f64>, ConfigValueError>
    {
        self.get_list(section, option, separator, count)?
            .into_iter()
            .map(|value| {
                let parsed: f64 = value.parse().map_err(|_| ConfigValueError::Invalid {
                    section: section.to_owned(), option: option.to_owned(),
                    value: value.clone(), expected: "number list",
                })?;
                if !parsed.is_finite() {
                    return Err(ConfigValueError::Invalid {
                        section: section.to_owned(), option: option.to_owned(),
                        value, expected: "finite number list",
                    });
                }
                Ok(parsed)
            })
            .collect()
    }

    pub fn get_bool(&self, section: &str, option: &str) -> Result<bool, ConfigValueError> {
        let value = self.get_required(section, option)?;
        match value.to_ascii_lowercase().as_str() {
            "1" | "yes" | "true" | "on" => Ok(true),
            "0" | "no" | "false" | "off" => Ok(false),
            _ => Err(ConfigValueError::Invalid {
                section: section.to_owned(), option: option.to_owned(),
                value: value.to_owned(), expected: "boolean",
            }),
        }
    }
}


/// Filesystem-backed config loader with Klipper-compatible `[include ...]`
/// expansion. Includes are expanded in-place, sorted lexicographically, and
/// resolved relative to the file containing the include directive.
#[derive(Debug, Error)]
pub enum ConfigLoadError {
    #[error("unable to read config file '{path}': {source}")]
    Io { path: String, #[source] source: std::io::Error },
    #[error(transparent)]
    Parse(#[from] ConfigParseError),
    #[error("include file '{pattern}' does not exist")]
    IncludeNotFound { pattern: String },
    #[error("recursive include of config file '{path}'")]
    RecursiveInclude { path: String },
    #[error("invalid include pattern '{pattern}': {message}")]
    InvalidPattern { pattern: String, message: String },
}

/// Loads a main config file and recursively expands its include directives.
#[derive(Debug, Default, Clone, Copy)]
pub struct ConfigFileLoader;

pub const AUTOSAVE_HEADER: &str =
    "#*# <---------------------- SAVE_CONFIG ---------------------->\n#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\n#*#";

impl ConfigFileLoader {
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<ConfigDocument, ConfigLoadError> {
        let path = path.as_ref();
        let mut visited = std::collections::HashSet::new();
        let mut config = Self::load_inner(path, &mut visited)?;
        if let Some(autosave) = Self::load_autosave(path)? {
            config.merge_missing(autosave);
        }
        Ok(config)
    }

    fn load_autosave(
        path: &std::path::Path,
    ) -> Result<Option<ConfigDocument>, ConfigLoadError> {
        let data = std::fs::read_to_string(path).map_err(|source| ConfigLoadError::Io {
            path: path.display().to_string(),
            source,
        })?;
        // Python opens Klipper config files with universal-newline handling.
        // Normalize CRLF here as well as in load_inner so the SAVE_CONFIG
        // header is recognized on Windows-authored configuration files.
        let data = normalize_newlines(&data);
        let Some(marker_index) = data.find(AUTOSAVE_HEADER) else {
            return Ok(None);
        };
        let regular_data = &data[..marker_index];
        // Klipper rejects the autosave block if an autosave-prefixed line
        // already appears before the marker; this indicates a damaged block.
        if regular_data.contains("\n#*# ") {
            return Ok(None);
        }
        let marker_line = regular_data.lines().count() + 1;
        let autosave = &data[marker_index + AUTOSAVE_HEADER.len()..];
        if autosave.contains(AUTOSAVE_HEADER) {
            return Ok(None);
        }

        let mut lines = Vec::new();
        for line in autosave.lines() {
            if line.trim().is_empty()
                || line == "#*#"
                || line == "#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated."
            {
                // The standard Klipper SAVE_CONFIG header contains this
                // explanatory line before the generated section data.
                lines.push(String::new());
            } else if let Some(content) = line.strip_prefix("#*# ") {
                lines.push(content.to_owned());
            } else {
                // Match Klipper's behavior: a malformed autosave block is
                // ignored rather than allowing its contents into normal config.
                return Ok(None);
            }
        }
        if lines.iter().all(|line| line.trim().is_empty()) {
            return Ok(None);
        }
        let parsed = ConfigDocument::parse_named_at(
            &lines.join("\n"),
            format!("{} (autosave)", path.display()),
            marker_line,
        )?;
        Ok(Some(parsed))
    }

    fn load_inner(
        path: &std::path::Path,
        visited: &mut std::collections::HashSet<std::path::PathBuf>,
    ) -> Result<ConfigDocument, ConfigLoadError> {
        use std::io::Read;
        let canonical = std::fs::canonicalize(path).map_err(|source| ConfigLoadError::Io {
            path: path.display().to_string(), source,
        })?;
        if !visited.insert(canonical.clone()) {
            return Err(ConfigLoadError::RecursiveInclude { path: path.display().to_string() });
        }
        let result = (|| {
            let mut file = std::fs::File::open(&canonical).map_err(|source| ConfigLoadError::Io {
                path: canonical.display().to_string(), source,
            })?;
            let mut data = String::new();
            file.read_to_string(&mut data).map_err(|source| ConfigLoadError::Io {
                path: canonical.display().to_string(), source,
            })?;
            let data = normalize_newlines(&data);
            let mut merged = ConfigDocument::default();
            let mut buffered = Vec::new();
            let mut buffered_start_line = 1usize;
            let parent = canonical.parent().unwrap_or_else(|| std::path::Path::new("."));

            let flush = |lines: &mut Vec<String>, start_line: usize, merged: &mut ConfigDocument| -> Result<(), ConfigLoadError> {
                if lines.iter().all(|line| line.trim().is_empty()) {
                    lines.clear();
                    return Ok(());
                }
                let chunk = lines.join("\n");
                let parsed = ConfigDocument::parse_named_at(
                    &chunk, canonical.display().to_string(), start_line.saturating_sub(1),
                )?;
                merged.merge(parsed);
                lines.clear();
                Ok(())
            };

            for (line_index, line) in data.lines().enumerate() {
                let line_number = line_index + 1;
                let without_comment = strip_hash_comment(line);
                // Klipper's include detection follows ConfigParser's
                // section-header match: it starts at column zero, captures
                // through the first closing bracket, and ignores trailing text.
                let include_spec = without_comment.strip_prefix('[')
                    .and_then(|value| value.find(']').map(|close| &value[..close]))
                    .and_then(|header| header.strip_prefix("include "))
                    .map(str::trim);
                if let Some(spec) = include_spec {
                    flush(&mut buffered, buffered_start_line, &mut merged)?;
                    buffered_start_line = line_number + 1;
                    if spec.is_empty() {
                        return Err(ConfigLoadError::InvalidPattern {
                            pattern: spec.to_owned(),
                            message: "include pattern cannot be empty".to_owned(),
                        });
                    }
                    let pattern = parent.join(spec);
                    let pattern_text = pattern.to_string_lossy().into_owned();
                    let mut matches = Vec::new();
                    for entry in glob::glob(&pattern_text).map_err(|error| ConfigLoadError::InvalidPattern {
                        pattern: pattern_text.clone(), message: error.to_string(),
                    })? {
                        matches.push(entry.map_err(|error| ConfigLoadError::InvalidPattern {
                            pattern: pattern_text.clone(), message: error.to_string(),
                        })?);
                    }
                    matches.sort();
                    let has_wildcards = spec.chars().any(|ch| matches!(ch, '*' | '?' | '['));
                    if matches.is_empty() && !has_wildcards {
                        return Err(ConfigLoadError::IncludeNotFound { pattern: pattern_text });
                    }
                    for included in matches {
                        let included_doc = Self::load_inner(&included, visited)?;
                        merged.merge(included_doc);
                    }
                } else {
                    if buffered.is_empty() {
                        buffered_start_line = line_number;
                    }
                    buffered.push(line.to_owned());
                }
            }
            flush(&mut buffered, buffered_start_line, &mut merged)?;
            Ok(merged)
        })();
        visited.remove(&canonical);
        result
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConfigValueError {
    #[error("required option '{option}' is missing from section '{section}'")]
    Missing { section: String, option: String },
    #[error("option '{option}' in section '{section}' has invalid value '{value}' (expected {expected})")]
    Invalid { section: String, option: String, value: String, expected: &'static str },
    #[error("option '{option}' in section '{section}' must contain {expected} elements, got {actual}")]
    ElementCount { section: String, option: String, expected: usize, actual: usize },
}

/// Recursive representation of Klipper's `getlists()` result.
#[derive(Debug, Clone, PartialEq)]
pub enum ConfigList<T> { Values(Vec<T>), Nested(Vec<ConfigList<T>>) }

fn parse_recursive_lists<T, F>(raw: &str, separators: &[char], level: usize,
    count: Option<usize>, section: &str, option: &str, parser: &mut F)
    -> Result<ConfigList<T>, ConfigValueError>
where F: FnMut(&str) -> Result<T, String> {
    if level == 0 {
        let parts: Vec<&str> = if raw.trim().is_empty() { Vec::new() }
            else { raw.split(separators[0]).map(str::trim).collect() };
        if let Some(expected) = count {
            if parts.len() != expected { return Err(ConfigValueError::ElementCount {
                section: section.to_owned(), option: option.to_owned(), expected, actual: parts.len(),
            }); }
        }
        let values = parts.into_iter().map(|part| parser(part).map_err(|_| ConfigValueError::Invalid {
            section: section.to_owned(), option: option.to_owned(), value: part.to_owned(),
            expected: "nested list element",
        })).collect::<Result<Vec<_>, _>>()?;
        return Ok(ConfigList::Values(values));
    }
    let mut groups = Vec::new();
    for part in raw.split(separators[level]).filter(|part| !part.is_empty()) {
        groups.push(parse_recursive_lists(part, separators, level - 1, count,
            section, option, parser)?);
    }
    Ok(ConfigList::Nested(groups))
}

/// Tracks which configuration options were consumed by host components.
#[derive(Debug, Default)]
pub struct ConfigUsageTracker {
    used: std::sync::Mutex<std::collections::HashSet<(String, String)>>,
    warnings: std::sync::Mutex<Vec<ConfigWarning>>,
    transactions: std::sync::Mutex<
        std::collections::HashMap<std::thread::ThreadId, Vec<ConfigUsageDelta>>,
    >,
}

#[derive(Debug, Default)]
struct ConfigUsageDelta {
    used: std::collections::HashSet<(String, String)>,
    warnings: Vec<ConfigWarning>,
}

pub struct ConfigUsageTransaction<'a> {
    tracker: &'a ConfigUsageTracker,
    thread_id: std::thread::ThreadId,
    completed: bool,
    // Reads are attributed by the creating thread; moving this guard would
    // silently make subsequent reads bypass the transaction.
    _not_send: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl ConfigUsageTransaction<'_> {
    /// Commit the reads and warnings recorded by this transaction.
    pub fn commit(mut self) {
        self.tracker.finish_transaction(&self.thread_id, true);
        self.completed = true;
    }
}

impl Drop for ConfigUsageTransaction<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.tracker.finish_transaction(&self.thread_id, false);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnusedConfigOption {
    pub section: String,
    pub option: String,
    pub line: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigWarningKind {
    DeprecatedOption,
    DeprecatedValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigWarning {
    pub kind: ConfigWarningKind,
    pub section: String,
    pub option: String,
    pub value: Option<String>,
    pub message: String,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConfigValidationError {
    #[error("section '{section}' is not a valid config section")]
    UnknownSection { section: String },
    #[error("option '{option}' is not valid in section '{section}'")]
    UnknownOption { section: String, option: String },
}

/// A document-level tracked view, equivalent to Klipper ConfigWrapper navigation.
pub struct TrackedConfigDocument<'a> { document: &'a ConfigDocument, tracker: &'a ConfigUsageTracker }

impl<'a> TrackedConfigDocument<'a> {
    /// Section lookup does not mark any option as used.
    pub fn get_section(&self, name: &str) -> Option<TrackedConfigSection<'a>> {
        self.document.section(name).map(|section| self.tracker.track_section(section))
    }
    pub fn section(&self, name: &str) -> Option<TrackedConfigSection<'a>> { self.get_section(name) }
    pub fn has_section(&self, name: &str) -> bool { self.document.has_section(name) }
    /// Matching sections retain their source order and share the same usage tracker.
    pub fn get_prefix_sections(&self, prefix: &str) -> Vec<TrackedConfigSection<'a>> {
        self.document.get_prefix_sections(prefix).into_iter()
            .map(|section| self.tracker.track_section(section)).collect()
    }
    pub fn sections(&self) -> impl Iterator<Item = TrackedConfigSection<'a>> + '_ {
        self.document.sections().iter().map(|section| self.tracker.track_section(section))
    }
}

/// A section view that records option reads against a usage tracker.
pub struct TrackedConfigSection<'a> {
    section: &'a ConfigSection,
    tracker: &'a ConfigUsageTracker,
}

impl<'a> TrackedConfigSection<'a> {
    pub fn name(&self) -> &'a str {
        &self.section.name
    }

    pub fn line(&self) -> usize {
        self.section.line
    }

    pub fn get(&self, option: &str) -> Option<&'a str> {
        let value = self.section.get(option)?;
        self.tracker.mark_used(&self.section.name, option);
        Some(value)
    }

    pub fn has_option(&self, option: &str) -> bool {
        self.section.has_option(option)
    }

    /// Record a deprecation warning when the option exists in this section.
    ///
    /// A value-specific deprecation only applies when the configured value
    /// matches. Looking up the option also marks it as consumed, including
    /// when its value is not the deprecated one.
    pub fn deprecate(
        &self,
        option: &str,
        value: Option<&str>,
        message: Option<&str>,
    ) {
        let Some(configured) = self.get(option) else {
            return;
        };
        if value.is_some_and(|deprecated| deprecated != configured) {
            return;
        }
        self.tracker
            .deprecate(&self.section.name, option, value, message);
    }

    /// Read an option or return a default; a supplied default counts as used.
    pub fn get_with_default(
        &self,
        option: &str,
        default: Option<&'a str>,
        note_valid: bool,
    ) -> Option<&'a str> {
        if let Some(value) = self.section.get(option) {
            if note_valid {
                self.tracker.mark_used(&self.section.name, option);
            }
            return Some(value);
        }
        if default.is_some() && note_valid {
            self.tracker.mark_used(&self.section.name, option);
        }
        default
    }

    pub fn get_required(&self, option: &str) -> Result<&'a str, ConfigValueError> {
        self.get(option).ok_or_else(|| ConfigValueError::Missing {
            section: self.section.name.clone(),
            option: option.to_owned(),
        })
    }

    /// Parse a tracked boolean option using ConfigParser's accepted spellings.
    /// The option is marked as consumed before its value is validated.
    pub fn get_bool(&self, option: &str) -> Result<bool, ConfigValueError> {
        let value = self.get_required(option)?;
        match value.to_ascii_lowercase().as_str() {
            "1" | "yes" | "true" | "on" => Ok(true),
            "0" | "no" | "false" | "off" => Ok(false),
            _ => Err(ConfigValueError::Invalid {
                section: self.section.name.clone(),
                option: option.to_owned(),
                value: value.to_owned(),
                expected: "boolean",
            }),
        }
    }

    pub fn get_list(
        &self,
        option: &str,
        separator: char,
        count: Option<usize>,
    ) -> Result<Vec<String>, ConfigValueError> {
        let value = self.get_required(option)?;
        let values: Vec<String> = if value.trim().is_empty() {
            Vec::new()
        } else {
            value
                .split(separator)
                .map(str::trim)
                .map(str::to_owned)
                .collect()
        };
        if let Some(expected) = count {
            if values.len() != expected {
                return Err(ConfigValueError::ElementCount {
                    section: self.section.name.clone(),
                    option: option.to_owned(),
                    expected,
                    actual: values.len(),
                });
            }
        }
        Ok(values)
    }

    /// Parse a tracked two-level nested list using outer and inner separators.
    pub fn get_lists<T, F>(
        &self, option: &str, separators: (char, char), count: Option<usize>,
        mut parser: F,
    ) -> Result<Vec<Vec<T>>, ConfigValueError>
    where F: FnMut(&str) -> Result<T, String> {
        let raw = self.get_required(option)?;
        let mut result = Vec::new();
        if raw.trim().is_empty() { return Ok(result); }
        for group in raw.split(separators.0) {
            if group.is_empty() { continue; }
            let mut values = Vec::new();
            for item in group.split(separators.1).map(str::trim) {
                if item.is_empty() { continue; }
                values.push(parser(item).map_err(|_| ConfigValueError::Invalid {
                    section: self.section.name.clone(), option: option.to_owned(),
                    value: item.to_owned(), expected: "nested list element",
                })?);
            }
            if let Some(expected) = count {
                if values.len() != expected {
                    return Err(ConfigValueError::ElementCount {
                        section: self.section.name.clone(), option: option.to_owned(),
                        expected, actual: values.len(),
                    });
                }
            }
            result.push(values);
        }
        Ok(result)
    }

    /// Parse arbitrarily nested lists and record the option read.
    pub fn get_lists_recursive<T, F>(&self, option: &str, separators: &[char],
        count: Option<usize>, mut parser: F) -> Result<ConfigList<T>, ConfigValueError>
    where F: FnMut(&str) -> Result<T, String> {
        let raw = self.get_required(option)?;
        if separators.is_empty() { return Err(ConfigValueError::Invalid {
            section: self.section.name.clone(), option: option.to_owned(), value: raw.to_owned(),
            expected: "at least one list separator",
        }); }
        parse_recursive_lists(raw, separators, separators.len() - 1, count,
            &self.section.name, option, &mut parser)
    }

    pub fn get_i64_lists_recursive(
        &self, option: &str, separators: &[char], count: Option<usize>,
    ) -> Result<ConfigList<i64>, ConfigValueError> {
        self.get_lists_recursive(option, separators, count, |value| {
            value.parse::<i64>().map_err(|error| error.to_string())
        })
    }

    pub fn get_f64_lists_recursive(
        &self, option: &str, separators: &[char], count: Option<usize>,
    ) -> Result<ConfigList<f64>, ConfigValueError> {
        self.get_lists_recursive(option, separators, count, |value| {
            let parsed = value.parse::<f64>().map_err(|error| error.to_string())?;
            if !parsed.is_finite() { return Err("non-finite float".to_owned()); }
            Ok(parsed)
        })
    }

    /// Defaults bypass parsing and count validation, matching Klipper's wrapper.
    pub fn get_lists_recursive_with_default<T, F>(&self, option: &str,
        default: Option<ConfigList<T>>, separators: &[char], count: Option<usize>,
        mut parser: F) -> Result<ConfigList<T>, ConfigValueError>
    where F: FnMut(&str) -> Result<T, String> {
        if self.section.get(option).is_none() {
            if let Some(value) = default {
                self.tracker.mark_used(&self.section.name, option);
                return Ok(value);
            }
            return Err(ConfigValueError::Missing { section: self.section.name.clone(), option: option.to_owned() });
        }
        self.get_lists_recursive(option, separators, count, &mut parser)
    }

    pub fn get_i64_lists_recursive_with_default(
        &self, option: &str, default: Option<ConfigList<i64>>,
        separators: &[char], count: Option<usize>,
    ) -> Result<ConfigList<i64>, ConfigValueError> {
        if self.section.get(option).is_none() {
            return default.map(|value| {
                self.tracker.mark_used(&self.section.name, option);
                value
            }).ok_or_else(|| ConfigValueError::Missing {
                section: self.section.name.clone(), option: option.to_owned(),
            });
        }
        self.get_i64_lists_recursive(option, separators, count)
    }

    pub fn get_f64_lists_recursive_with_default(
        &self, option: &str, default: Option<ConfigList<f64>>,
        separators: &[char], count: Option<usize>,
    ) -> Result<ConfigList<f64>, ConfigValueError> {
        if self.section.get(option).is_none() {
            return default.map(|value| {
                self.tracker.mark_used(&self.section.name, option);
                value
            }).ok_or_else(|| ConfigValueError::Missing {
                section: self.section.name.clone(), option: option.to_owned(),
            });
        }
        self.get_f64_lists_recursive(option, separators, count)
    }

    pub fn get_i64_lists(
        &self, option: &str, separators: (char, char), count: Option<usize>,
    ) -> Result<Vec<Vec<i64>>, ConfigValueError> {
        self.get_lists(option, separators, count, |value| {
            value.parse::<i64>().map_err(|error| error.to_string())
        })
    }

    pub fn get_f64_lists(
        &self, option: &str, separators: (char, char), count: Option<usize>,
    ) -> Result<Vec<Vec<f64>>, ConfigValueError> {
        self.get_lists(option, separators, count, |value| {
            let parsed = value.parse::<f64>().map_err(|error| error.to_string())?;
            if !parsed.is_finite() { return Err("non-finite float".to_owned()); }
            Ok(parsed)
        })
    }

    pub fn get_f64_list(
        &self,
        option: &str,
        separator: char,
        count: Option<usize>,
    ) -> Result<Vec<f64>, ConfigValueError> {
        self.get_list(option, separator, count)?
            .into_iter()
            .map(|value| {
                let parsed: f64 = value.parse().map_err(|_| ConfigValueError::Invalid {
                    section: self.section.name.clone(),
                    option: option.to_owned(),
                    value: value.clone(),
                    expected: "float list",
                })?;
                if !parsed.is_finite() {
                    return Err(ConfigValueError::Invalid {
                        section: self.section.name.clone(),
                        option: option.to_owned(),
                        value,
                        expected: "finite float list",
                    });
                }
                Ok(parsed)
            })
            .collect()
    }

    pub fn get_i64_list(
        &self,
        option: &str,
        separator: char,
        count: Option<usize>,
    ) -> Result<Vec<i64>, ConfigValueError> {
        self.get_list(option, separator, count)?
            .into_iter()
            .map(|value| {
                value.parse().map_err(|_| ConfigValueError::Invalid {
                    section: self.section.name.clone(),
                    option: option.to_owned(),
                    value,
                    expected: "integer list",
                })
            })
            .collect()
    }

    pub fn get_i64(&self, option: &str) -> Result<i64, ConfigValueError> {
        let value = self.get_required(option)?;
        value.parse().map_err(|_| ConfigValueError::Invalid {
            section: self.section.name.clone(),
            option: option.to_owned(),
            value: value.to_owned(),
            expected: "integer",
        })
    }

    pub fn get_i64_range(
        &self,
        option: &str,
        min: Option<i64>,
        max: Option<i64>,
    ) -> Result<i64, ConfigValueError> {
        let value = self.get_i64(option)?;
        if min.is_some_and(|minimum| value < minimum)
            || max.is_some_and(|maximum| value > maximum)
        {
            return Err(ConfigValueError::Invalid {
                section: self.section.name.clone(),
                option: option.to_owned(),
                value: value.to_string(),
                expected: "integer within configured range",
            });
        }
        Ok(value)
    }

    pub fn get_f64(&self, option: &str) -> Result<f64, ConfigValueError> {
        let value = self.get_required(option)?;
        let parsed: f64 = value.parse().map_err(|_| ConfigValueError::Invalid {
            section: self.section.name.clone(),
            option: option.to_owned(),
            value: value.to_owned(),
            expected: "float",
        })?;
        if !parsed.is_finite() {
            return Err(ConfigValueError::Invalid {
                section: self.section.name.clone(),
                option: option.to_owned(),
                value: value.to_owned(),
                expected: "finite float",
            });
        }
        Ok(parsed)
    }

    /// Read a string option and map it through an explicit set of choices.
    pub fn get_choice<T: Clone>(
        &self,
        option: &str,
        choices: &[(String, T)],
        default: Option<&'a str>,
    ) -> Result<T, ConfigValueError> {
        let value = self
            .get_with_default(option, default, true)
            .ok_or_else(|| ConfigValueError::Missing {
                section: self.section.name.clone(),
                option: option.to_owned(),
            })?;
        choices
            .iter()
            .find(|(choice, _)| choice == value)
            .map(|(_, result)| result.clone())
            .ok_or_else(|| ConfigValueError::Invalid {
                section: self.section.name.clone(),
                option: option.to_owned(),
                value: value.to_owned(),
                expected: "valid choice",
            })
    }

    pub fn get_f64_range(
        &self,
        option: &str,
        min: Option<f64>,
        max: Option<f64>,
        above: Option<f64>,
        below: Option<f64>,
    ) -> Result<f64, ConfigValueError> {
        let value = self.get_f64(option)?;
        for bound in [min, max, above, below].into_iter().flatten() {
            if !bound.is_finite() {
                return Err(ConfigValueError::Invalid {
                    section: self.section.name.clone(),
                    option: option.to_owned(),
                    value: bound.to_string(),
                    expected: "finite range bound",
                });
            }
        }
        if min.is_some_and(|minimum| value < minimum)
            || max.is_some_and(|maximum| value > maximum)
            || above.is_some_and(|minimum| value <= minimum)
            || below.is_some_and(|maximum| value >= maximum)
        {
            return Err(ConfigValueError::Invalid {
                section: self.section.name.clone(),
                option: option.to_owned(),
                value: value.to_string(),
                expected: "float within configured bounds",
            });
        }
        Ok(value)
    }

    pub fn get_bool(&self, option: &str) -> Result<bool, ConfigValueError> {
        let value = self.get_required(option)?;
        match value.to_ascii_lowercase().as_str() {
            "1" | "yes" | "true" | "on" => Ok(true),
            "0" | "no" | "false" | "off" => Ok(false),
            _ => Err(ConfigValueError::Invalid {
                section: self.section.name.clone(),
                option: option.to_owned(),
                value: value.to_owned(),
                expected: "boolean",
            }),
        }
    }

    /// Parse an integer option, or return a default without range validation.
    pub fn get_i64_with_default(
        &self, option: &str, default: Option<i64>, min: Option<i64>, max: Option<i64>,
    ) -> Result<i64, ConfigValueError> {
        let Some(raw) = self.section.get(option) else {
            if let Some(value) = default { self.tracker.mark_used(&self.section.name, option); return Ok(value); }
            return Err(ConfigValueError::Missing { section: self.section.name.clone(), option: option.to_owned() });
        };
        self.tracker.mark_used(&self.section.name, option);
        let value = raw.parse::<i64>().map_err(|_| ConfigValueError::Invalid {
            section: self.section.name.clone(), option: option.to_owned(),
            value: raw.to_owned(), expected: "integer",
        })?;
        if min.is_some_and(|bound| value < bound) || max.is_some_and(|bound| value > bound) {
            return Err(ConfigValueError::Invalid {
                section: self.section.name.clone(), option: option.to_owned(),
                value: raw.to_owned(), expected: "integer within configured bounds",
            });
        }
        Ok(value)
    }

    /// Parse a finite float with inclusive/exclusive bounds and tracked defaults.
    pub fn get_f64_with_default(
        &self, option: &str, default: Option<f64>,
        min: Option<f64>, max: Option<f64>, above: Option<f64>, below: Option<f64>,
    ) -> Result<f64, ConfigValueError> {
        let Some(raw) = self.section.get(option) else {
            if let Some(value) = default { self.tracker.mark_used(&self.section.name, option); return Ok(value); }
            return Err(ConfigValueError::Missing { section: self.section.name.clone(), option: option.to_owned() });
        };
        self.tracker.mark_used(&self.section.name, option);
        let value = raw.parse::<f64>().ok().filter(|value| value.is_finite())
            .ok_or_else(|| ConfigValueError::Invalid {
                section: self.section.name.clone(), option: option.to_owned(),
                value: raw.to_owned(), expected: "finite number",
            })?;
        if min.is_some_and(|bound| value < bound) || max.is_some_and(|bound| value > bound)
            || above.is_some_and(|bound| value <= bound) || below.is_some_and(|bound| value >= bound) {
            return Err(ConfigValueError::Invalid {
                section: self.section.name.clone(), option: option.to_owned(),
                value: raw.to_owned(), expected: "number within configured inclusive/exclusive bounds",
            });
        }
        Ok(value)
    }

    /// Read an integer with inclusive bounds and tracked default handling.
    pub fn get_i64_bounded(
        &self, option: &str, default: Option<i64>, min: Option<i64>, max: Option<i64>,
    ) -> Result<i64, ConfigValueError> {
        self.get_i64_with_default(option, default, min, max)
    }

    /// Read a finite float with inclusive bounds and tracked default handling.
    pub fn get_f64_bounded(
        &self, option: &str, default: Option<f64>, min: Option<f64>, max: Option<f64>,
    ) -> Result<f64, ConfigValueError> {
        self.get_f64_with_default(option, default, min, max, None, None)
    }

    /// Read a finite float with inclusive/exclusive bounds and tracked defaults.
    /// As in Klipper's wrapper, a supplied default bypasses parsing and bounds checks.
    pub fn get_f64_constrained(
        &self, option: &str, default: Option<f64>, min: Option<f64>, max: Option<f64>,
        above: Option<f64>, below: Option<f64>,
    ) -> Result<f64, ConfigValueError> {
        self.get_f64_with_default(option, default, min, max, above, below)
    }

    /// Resolve a tracked string option through a borrowed choice table.
    pub fn get_choice_from<T: Clone>(
        &self, option: &str, choices: &[(&str, T)], default: Option<&'a str>,
    ) -> Result<T, ConfigValueError> {
        let value = self.get_with_default(option, default, true)
            .ok_or_else(|| ConfigValueError::Missing {
                section: self.section.name.clone(), option: option.to_owned(),
            })?;
        choices.iter().find(|(choice, _)| *choice == value)
            .map(|(_, result)| result.clone())
            .ok_or_else(|| ConfigValueError::Invalid {
                section: self.section.name.clone(), option: option.to_owned(),
                value: value.to_owned(), expected: "one of the configured choices",
            })
    }

    /// Parse a boolean option with an optional tracked default.
    pub fn get_bool_with_default(
        &self, option: &str, default: Option<bool>,
    ) -> Result<bool, ConfigValueError> {
        let Some(value) = self.section.get(option) else {
            if let Some(value) = default {
                self.tracker.mark_used(&self.section.name, option);
                return Ok(value);
            }
            return Err(ConfigValueError::Missing { section: self.section.name.clone(), option: option.to_owned() });
        };
        self.tracker.mark_used(&self.section.name, option);
        match value.to_ascii_lowercase().as_str() {
            "1" | "yes" | "true" | "on" => Ok(true),
            "0" | "no" | "false" | "off" => Ok(false),
            _ => Err(ConfigValueError::Invalid {
                section: self.section.name.clone(), option: option.to_owned(),
                value: value.to_owned(), expected: "boolean",
            }),
        }
    }

    pub fn get_list_with_default(
        &self, option: &str, default: Option<Vec<String>>,
        separator: char, count: Option<usize>,
    ) -> Result<Vec<String>, ConfigValueError> {
        if self.section.get(option).is_none() {
            return default.map(|value| { self.tracker.mark_used(&self.section.name, option); value })
                .ok_or_else(|| ConfigValueError::Missing { section: self.section.name.clone(), option: option.to_owned() });
        }
        self.get_list(option, separator, count)
    }

    pub fn get_i64_list_with_default(
        &self, option: &str, default: Option<Vec<i64>>,
        separator: char, count: Option<usize>,
    ) -> Result<Vec<i64>, ConfigValueError> {
        if self.section.get(option).is_none() {
            return default.map(|value| { self.tracker.mark_used(&self.section.name, option); value })
                .ok_or_else(|| ConfigValueError::Missing { section: self.section.name.clone(), option: option.to_owned() });
        }
        self.get_i64_list(option, separator, count)
    }

    pub fn get_f64_list_with_default(
        &self, option: &str, default: Option<Vec<f64>>,
        separator: char, count: Option<usize>,
    ) -> Result<Vec<f64>, ConfigValueError> {
        if self.section.get(option).is_none() {
            return default.map(|value| { self.tracker.mark_used(&self.section.name, option); value })
                .ok_or_else(|| ConfigValueError::Missing { section: self.section.name.clone(), option: option.to_owned() });
        }
        self.get_f64_list(option, separator, count)
    }

    pub fn get_i64_choice<T: Clone>(
        &self, option: &str, choices: &[(i64, T)], default: Option<i64>,
    ) -> Result<T, ConfigValueError> {
        let value = self.get_i64_with_default(option, default, None, None)?;
        choices.iter().find(|(choice, _)| *choice == value).map(|(_, result)| result.clone())
            .ok_or_else(|| ConfigValueError::Invalid {
                section: self.section.name.clone(), option: option.to_owned(),
                value: value.to_string(), expected: "one of the configured integer choices",
            })
    }

    pub fn prefixed_options(
        &self,
        prefix: &str,
    ) -> impl Iterator<Item = &'a ConfigOption> {
        let options: Vec<_> = self.section.prefixed_options(prefix).collect();
        for option in &options {
            self.tracker.mark_used(&self.section.name, &option.name);
        }
        options.into_iter()
    }
}

impl ConfigUsageTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Begin a thread-scoped usage transaction. Reads and warnings produced on
    /// this thread remain provisional until commit; dropping the guard rolls
    /// them back without disturbing concurrent readers on other threads.
    pub fn begin_transaction(&self) -> ConfigUsageTransaction<'_> {
        let thread_id = std::thread::current().id();
        self.transactions
            .lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(thread_id)
            .or_default()
            .push(ConfigUsageDelta::default());
        ConfigUsageTransaction {
            tracker: self,
            thread_id,
            completed: false,
            _not_send: std::marker::PhantomData,
        }
    }

    fn finish_transaction(&self, thread_id: &std::thread::ThreadId, commit: bool) {
        let delta = {
            let mut transactions = self
                .transactions
                .lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(stack) = transactions.get_mut(thread_id) else {
                return;
            };
            let Some(delta) = stack.pop() else {
                return;
            };
            if commit {
                if let Some(parent) = stack.last_mut() {
                    parent.used.extend(delta.used);
                    for warning in delta.warnings {
                        if !parent.warnings.contains(&warning) {
                            parent.warnings.push(warning);
                        }
                    }
                    return;
                }
            }
            if stack.is_empty() {
                transactions.remove(thread_id);
            }
            delta
        };

        if commit {
            self.used
                .lock().unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend(delta.used);
            let mut warnings = self.warnings.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            for warning in delta.warnings {
                if !warnings.contains(&warning) {
                    warnings.push(warning);
                }
            }
        }
    }

    /// Reset access history when a new configuration document is installed.
    pub fn clear(&self) {
        self.used
            .lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.warnings
            .lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.transactions
            .lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    /// Add a deduplicated deprecation warning.
    pub fn deprecate(
        &self,
        section: &str,
        option: &str,
        value: Option<&str>,
        message: Option<&str>,
    ) {
        let kind = if value.is_some() {
            ConfigWarningKind::DeprecatedValue
        } else {
            ConfigWarningKind::DeprecatedOption
        };
        let default_message = match value {
            Some(value) => format!(
                "Value '{value}' in option '{option}' in section '{section}' is deprecated."
            ),
            None => format!("Option '{option}' in section '{section}' is deprecated."),
        };
        let warning = ConfigWarning {
            kind,
            section: section.to_owned(),
            option: option.to_owned(),
            value: value.map(str::to_owned),
            message: message.unwrap_or(&default_message).to_owned(),
        };
        let thread_id = std::thread::current().id();
        let mut transactions = self
            .transactions
            .lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(delta) = transactions.get_mut(&thread_id).and_then(|stack| stack.last_mut()) {
            if !delta.warnings.contains(&warning) {
                delta.warnings.push(warning);
            }
            return;
        }
        drop(transactions);
        let mut warnings = self.warnings.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !warnings.contains(&warning) {
            warnings.push(warning);
        }
    }

    pub fn warnings(&self) -> Vec<ConfigWarning> {
        self.warnings
            .lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Create a tracked document view for section navigation and option reads.
    pub fn track_document<'a>(&'a self, config: &'a ConfigDocument) -> TrackedConfigDocument<'a> {
        TrackedConfigDocument { document: config, tracker: self }
    }

    pub fn track_section<'a>(
        &'a self,
        section: &'a ConfigSection,
    ) -> TrackedConfigSection<'a> {
        TrackedConfigSection {
            section,
            tracker: self,
        }
    }

    fn mark_used(&self, section: &str, option: &str) {
        let key = (section.to_ascii_lowercase(), option.to_ascii_lowercase());
        let thread_id = std::thread::current().id();
        let mut transactions = self
            .transactions
            .lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(delta) = transactions.get_mut(&thread_id).and_then(|stack| stack.last_mut()) {
            delta.used.insert(key);
            return;
        }
        drop(transactions);
        self.used
            .lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key);
    }

    /// Read an option and mark it as used when it exists.
    pub fn get<'a>(
        &self,
        config: &'a ConfigDocument,
        section: &str,
        option: &str,
    ) -> Option<&'a str> {
        let value = config.get(section, option)?;
        self.mark_used(section, option);
        Some(value)
    }

    /// Read an option or return a default; a supplied default counts as used.
    pub fn get_with_default<'a>(
        &self,
        config: &'a ConfigDocument,
        section: &str,
        option: &str,
        default: Option<&'a str>,
        note_valid: bool,
    ) -> Option<&'a str> {
        if let Some(value) = config.get(section, option) {
            if note_valid {
                self.mark_used(section, option);
            }
            return Some(value);
        }
        if default.is_some() && note_valid {
            self.mark_used(section, option);
        }
        default
    }

    pub fn get_required<'a>(
        &self,
        config: &'a ConfigDocument,
        section: &str,
        option: &str,
    ) -> Result<&'a str, ConfigValueError> {
        self.get(config, section, option)
            .ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(),
                option: option.to_owned(),
            })
    }

    pub fn get_list(
        &self,
        config: &ConfigDocument,
        section: &str,
        option: &str,
        separator: char,
        count: Option<usize>,
    ) -> Result<Vec<String>, ConfigValueError> {
        let value = self.get_required(config, section, option)?;
        let values: Vec<String> = if value.trim().is_empty() {
            Vec::new()
        } else {
            value
                .split(separator)
                .map(str::trim)
                .map(str::to_owned)
                .collect()
        };
        if let Some(expected) = count {
            if values.len() != expected {
                return Err(ConfigValueError::ElementCount {
                    section: section.to_owned(),
                    option: option.to_owned(),
                    expected,
                    actual: values.len(),
                });
            }
        }
        Ok(values)
    }

    pub fn get_i64_list(
        &self,
        config: &ConfigDocument,
        section: &str,
        option: &str,
        separator: char,
        count: Option<usize>,
    ) -> Result<Vec<i64>, ConfigValueError> {
        self.get_list(config, section, option, separator, count)?
            .into_iter()
            .map(|value| {
                value.parse().map_err(|_| ConfigValueError::Invalid {
                    section: section.to_owned(),
                    option: option.to_owned(),
                    value,
                    expected: "integer list",
                })
            })
            .collect()
    }

    pub fn get_f64_list(
        &self,
        config: &ConfigDocument,
        section: &str,
        option: &str,
        separator: char,
        count: Option<usize>,
    ) -> Result<Vec<f64>, ConfigValueError> {
        self.get_list(config, section, option, separator, count)?
            .into_iter()
            .map(|value| {
                let parsed: f64 = value.parse().map_err(|_| ConfigValueError::Invalid {
                    section: section.to_owned(),
                    option: option.to_owned(),
                    value: value.clone(),
                    expected: "float list",
                })?;
                if !parsed.is_finite() {
                    return Err(ConfigValueError::Invalid {
                        section: section.to_owned(),
                        option: option.to_owned(),
                        value,
                        expected: "finite float list",
                    });
                }
                Ok(parsed)
            })
            .collect()
    }

    pub fn get_choice<T: Clone>(
        &self,
        config: &ConfigDocument,
        section: &str,
        option: &str,
        choices: &[(String, T)],
        default: Option<&str>,
    ) -> Result<T, ConfigValueError> {
        let value = self
            .get_with_default(config, section, option, default, true)
            .ok_or_else(|| ConfigValueError::Missing {
                section: section.to_owned(),
                option: option.to_owned(),
            })?;
        choices
            .iter()
            .find(|(choice, _)| choice == value)
            .map(|(_, result)| result.clone())
            .ok_or_else(|| ConfigValueError::Invalid {
                section: section.to_owned(),
                option: option.to_owned(),
                value: value.to_owned(),
                expected: "valid choice",
            })
    }

    pub fn get_i64_range(
        &self,
        config: &ConfigDocument,
        section: &str,
        option: &str,
        min: Option<i64>,
        max: Option<i64>,
    ) -> Result<i64, ConfigValueError> {
        let value = self.get_i64(config, section, option)?;
        if min.is_some_and(|minimum| value < minimum)
            || max.is_some_and(|maximum| value > maximum)
        {
            return Err(ConfigValueError::Invalid {
                section: section.to_owned(),
                option: option.to_owned(),
                value: value.to_string(),
                expected: "integer within configured range",
            });
        }
        Ok(value)
    }

    pub fn get_i64(
        &self,
        config: &ConfigDocument,
        section: &str,
        option: &str,
    ) -> Result<i64, ConfigValueError> {
        let value = self.get_required(config, section, option)?;
        value.parse().map_err(|_| ConfigValueError::Invalid {
            section: section.to_owned(),
            option: option.to_owned(),
            value: value.to_owned(),
            expected: "integer",
        })
    }

    pub fn get_f64(
        &self,
        config: &ConfigDocument,
        section: &str,
        option: &str,
    ) -> Result<f64, ConfigValueError> {
        let value = self.get_required(config, section, option)?;
        let parsed: f64 = value.parse().map_err(|_| ConfigValueError::Invalid {
            section: section.to_owned(),
            option: option.to_owned(),
            value: value.to_owned(),
            expected: "float",
        })?;
        if !parsed.is_finite() {
            return Err(ConfigValueError::Invalid {
                section: section.to_owned(),
                option: option.to_owned(),
                value: value.to_owned(),
                expected: "finite float",
            });
        }
        Ok(parsed)
    }

    pub fn get_f64_range(
        &self,
        config: &ConfigDocument,
        section: &str,
        option: &str,
        min: Option<f64>,
        max: Option<f64>,
        above: Option<f64>,
        below: Option<f64>,
    ) -> Result<f64, ConfigValueError> {
        let value = self.get_f64(config, section, option)?;
        if min.is_some_and(|minimum| value < minimum)
            || max.is_some_and(|maximum| value > maximum)
            || above.is_some_and(|minimum| value <= minimum)
            || below.is_some_and(|maximum| value >= maximum)
        {
            return Err(ConfigValueError::Invalid {
                section: section.to_owned(),
                option: option.to_owned(),
                value: value.to_string(),
                expected: "float within configured bounds",
            });
        }
        Ok(value)
    }

    pub fn get_bool(
        &self,
        config: &ConfigDocument,
        section: &str,
        option: &str,
    ) -> Result<bool, ConfigValueError> {
        let value = self.get_required(config, section, option)?;
        match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(ConfigValueError::Invalid {
                section: section.to_owned(),
                option: option.to_owned(),
                value: value.to_owned(),
                expected: "boolean",
            }),
        }
    }

    /// Validate section and option names against registered objects and reads.
    /// Returns the first validation error in source order for compatibility.
    pub fn validate(
        &self,
        config: &ConfigDocument,
        valid_sections: &[String],
    ) -> Result<(), ConfigValidationError> {
        self.validate_all(config, valid_sections).into_iter().next().map_or(Ok(()), Err)
    }

    /// Collect every unknown section and option in deterministic config order.
    ///
    /// Sections not registered by a component are reported once and their
    /// options are not inspected, matching the single-error validator's
    /// section-first behavior. Autosave-generated options remain exempt.
    pub fn validate_all(
        &self,
        config: &ConfigDocument,
        valid_sections: &[String],
    ) -> Vec<ConfigValidationError> {
        let mut valid: std::collections::HashSet<String> = valid_sections
            .iter()
            .map(|section| section.to_ascii_lowercase())
            .collect();
        let used = self.used.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        valid.extend(used.iter().map(|(section, _)| section.clone()));
        valid.extend(
            config
                .autosave_options
                .iter()
                .map(|(section, _)| section.clone()),
        );

        let mut errors = Vec::new();
        for section in config.sections() {
            let section_name = section.name.to_ascii_lowercase();
            if !valid.contains(&section_name) {
                errors.push(ConfigValidationError::UnknownSection {
                    section: section.name.clone(),
                });
                continue;
            }
            for option in section.options() {
                let key = (section_name.clone(), option.name.clone());
                if config.is_autosave_option(&section.name, &option.name) {
                    continue;
                }
                if !used.contains(&key) {
                    errors.push(ConfigValidationError::UnknownOption {
                        section: section.name.clone(),
                        option: option.name.clone(),
                    });
                }
            }
        }
        errors
    }

    /// Return every option that no component has read, preserving config order.
    pub fn unused_options(&self, config: &ConfigDocument) -> Vec<UnusedConfigOption> {
        let used = self.used.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        config
            .sections()
            .iter()
            .flat_map(|section| {
                section.options().iter().filter_map(|option| {
                    let key = (section.name.to_ascii_lowercase(), option.name.clone());
                    (!config.is_autosave_option(&section.name, &option.name)
                        && !used.contains(&key))
                    .then(|| UnusedConfigOption {
                        section: section.name.clone(),
                        option: option.name.clone(),
                        line: option.line,
                    })
                })
            })
            .collect()
    }
}

/// Match Python's universal-newline mode for Klipper configuration files.
fn normalize_newlines(data: &str) -> String {
    data.replace("\r\n", "\n").replace('\r', "\n")
}

fn strip_hash_comment(line: &str) -> &str {
    // Klipper's ConfigFileReader removes everything from the first '#'
    // before handing each line to configparser, including text in quotes.
    line.split_once('#').map_or(line, |(prefix, _)| prefix)
}

fn strip_inline_comment(line: &str) -> &str {
    // Python configparser (used by Klipper) recognizes inline comment
    // prefixes even inside quoted values; a prefix must be at line start
    // or preceded by whitespace.
    for (index, ch) in line.char_indices() {
        if ch == ';'
            && (index == 0
                || line[..index].chars().next_back().is_some_and(char::is_whitespace))
        {
            return &line[..index];
        }
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_all_reports_unknown_config_entries_in_source_order() {
        let config = ConfigDocument::parse(
            "[printer]\nknown = 1\nunknown_a = 2\nunknown_b = 3\n[unregistered]\nvalue = 4\n[stepper_x]\npin = PA0\nextra = 5\n",
        ).unwrap();
        let tracker = ConfigUsageTracker::new();
        let printer = tracker.track_section(config.section("printer").unwrap());
        let stepper = tracker.track_section(config.section("stepper_x").unwrap());
        assert_eq!(printer.get_required("known").unwrap(), "1");
        assert_eq!(stepper.get_required("pin").unwrap(), "PA0");

        let valid_sections = vec!["printer".to_owned(), "stepper_x".to_owned()];
        assert_eq!(
            tracker.validate_all(&config, &valid_sections),
            vec![
                ConfigValidationError::UnknownOption {
                    section: "printer".to_owned(), option: "unknown_a".to_owned(),
                },
                ConfigValidationError::UnknownOption {
                    section: "printer".to_owned(), option: "unknown_b".to_owned(),
                },
                ConfigValidationError::UnknownSection {
                    section: "unregistered".to_owned(),
                },
                ConfigValidationError::UnknownOption {
                    section: "stepper_x".to_owned(), option: "extra".to_owned(),
                },
            ]
        );
        assert_eq!(
            tracker.validate(&config, &valid_sections),
            Err(ConfigValidationError::UnknownOption {
                section: "printer".to_owned(), option: "unknown_a".to_owned(),
            })
        );
    }

    #[test]
    fn validate_all_keeps_registered_sections_and_autosave_exemptions() {
        let mut config = ConfigDocument::parse(
            "[printer]\nname = test\n[stepper_x]\npin = PA0\n",
        ).unwrap();
        let autosave = ConfigDocument::parse(
            "[stepper_x]\nposition_endstop = 0\n",
        ).unwrap();
        config.merge_missing(autosave);
        let tracker = ConfigUsageTracker::new();
        let printer = tracker.track_section(config.section("printer").unwrap());
        let stepper = tracker.track_section(config.section("stepper_x").unwrap());
        printer.get_required("name").unwrap();
        stepper.get_required("pin").unwrap();

        assert!(tracker.validate_all(&config, &["PRINTER".to_owned(), "stepper_x".to_owned()]).is_empty());
    }

    #[test]
    fn value_deprecation_only_warns_for_matching_value_and_tracks_the_read() {
        let config = ConfigDocument::parse(
            "[printer]\nkinematics = corexy\nold_option = legacy\n",
        ).unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("printer").unwrap());

        section.deprecate("kinematics", Some("cartesian"), None);
        assert!(tracker.warnings().is_empty());
        assert_eq!(tracker.unused_options(&config).len(), 1);
        assert_eq!(tracker.unused_options(&config)[0].option, "old_option");

        section.deprecate("kinematics", Some("corexy"), Some("Use the new selector"));
        assert_eq!(tracker.warnings().len(), 1);
        assert_eq!(tracker.warnings()[0].kind, ConfigWarningKind::DeprecatedValue);
        assert_eq!(tracker.warnings()[0].value.as_deref(), Some("corexy"));
        assert_eq!(tracker.warnings()[0].message, "Use the new selector");
        assert_eq!(tracker.unused_options(&config).len(), 1);

        section.deprecate("old_option", None, None);
        assert_eq!(tracker.warnings().len(), 2);
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn hash_comments_are_stripped_even_inside_quoted_values_like_klipper() {
        let config = ConfigDocument::parse(
            "[gcode_macro TEST]\nmessage: \"value #1; still text\"\ncommand: 'RESPOND MSG=hello #world' ; real comment\n",
        ).unwrap();
        assert_eq!(config.get("gcode_macro TEST", "message"), Some("\"value"));
        assert_eq!(config.get("gcode_macro TEST", "command"), Some("'RESPOND MSG=hello"));
    }

    #[test]
    fn hash_comments_are_stripped_even_after_an_escape_like_klipper() {
        let config = ConfigDocument::parse(
            "[printer]\nserial: /dev/serial\\#0\n",
        ).unwrap();
        assert_eq!(config.get("printer", "serial"), Some("/dev/serial\\"));
    }

    #[test]
    fn semicolon_inline_comments_follow_configparser_whitespace_rules() {
        let config = ConfigDocument::parse(
            "[gcode_macro TEST]\nquoted_without_space: \"value; trailing text\"\nquoted_with_space: \"value ; trailing text\"\nescaped: value\\ ; trailing text\nembedded: value;kept\n",
        ).unwrap();
        assert_eq!(
            config.get("gcode_macro TEST", "quoted_without_space"),
            Some("\"value; trailing text\"")
        );
        assert_eq!(
            config.get("gcode_macro TEST", "quoted_with_space"),
            Some("\"value")
        );
        assert_eq!(config.get("gcode_macro TEST", "escaped"), Some("value\\"));
        assert_eq!(config.get("gcode_macro TEST", "embedded"), Some("value;kept"));
    }

    #[test]
    fn parses_sections_options_comments_and_case_insensitive_keys() {
        let config = ConfigDocument::parse(
            "# printer config\n[printer]\nMax_velocity = 300 ; mm/s\nmax_accel=5000 # limit\n",
        ).unwrap();
        assert_eq!(config.get("printer", "MAX_VELOCITY"), Some("300"));
        assert_eq!(config.get("printer", "max_accel"), Some("5000"));
        assert_eq!(config.sections()[0].options().len(), 2);
    }

    #[test]
    fn repeated_options_override_without_changing_order() {
        let config = ConfigDocument::parse("[stepper_x]\npin=PA0\nposition_endstop=0\npin=PA1\n").unwrap();
        let options = config.section("stepper_x").unwrap().options();
        assert_eq!(options.len(), 2);
        assert_eq!(options[0].name, "pin");
        assert_eq!(options[0].value, "PA1");
        assert_eq!(options[1].name, "position_endstop");
    }

    #[test]
    fn supports_multiline_values_and_preserves_internal_blank_lines() {
        let config = ConfigDocument::parse(
            "[gcode_macro TEST]\n  gcode:\n    G28\n\n    M400\n\n",
        ).unwrap();
        assert_eq!(config.get("gcode_macro TEST", "gcode"), Some("G28\n\nM400"));

        let empty_value =
            ConfigDocument::parse("[gcode_macro TEST]\n  gcode:\n\n    G28\n").unwrap();
        assert_eq!(empty_value.get("gcode_macro TEST", "gcode"), Some("\nG28"));

        let comment_line = ConfigDocument::parse(
            "[gcode_macro TEST]\n  gcode:\n    G28\n    ; comment only\n    M400\n",
        ).unwrap();
        assert_eq!(
            comment_line.get("gcode_macro TEST", "gcode"),
            Some("G28\nM400")
        );
    }

    #[test]
    fn section_headers_follow_configparser_match_semantics() {
        let config = ConfigDocument::parse("[printer] trailing text\nmax_velocity=300\n").unwrap();
        assert_eq!(config.get("printer", "max_velocity"), Some("300"));

        // ConfigParser's SECTCRE consumes literal spaces at the edges.
        let spaced = ConfigDocument::parse("[  printer   ]\nvalue=1\n").unwrap();
        assert_eq!(spaced.get("printer", "value"), Some("1"));
    }

    #[test]
    fn indented_bracketed_lines_remain_multiline_continuations() {
        let config = ConfigDocument::parse(
            "[printer]\nnotes=first line\n  [not_a_section]\nnext=still_printer\n",
        )
        .unwrap();

        assert_eq!(
            config.get("printer", "notes"),
            Some("first line\n[not_a_section]"),
        );
        assert_eq!(config.get("printer", "next"), Some("still_printer"));
        assert!(config.section("not_a_section").is_none());
    }

    #[test]
    fn validates_section_and_option_syntax() {
        assert!(matches!(ConfigDocument::parse("key=value"), Err(ConfigParseError::MissingSection { .. })));
        assert!(matches!(ConfigDocument::parse("[printer\n"), Err(ConfigParseError::InvalidSection { .. })));
        assert!(matches!(ConfigDocument::parse("[]\n"), Err(ConfigParseError::InvalidSection { .. })));
        assert!(matches!(ConfigDocument::parse("[printer]\ninvalid"), Err(ConfigParseError::InvalidOption { .. })));
    }

    #[test]
    fn typed_getters_validate_values_and_ranges_are_left_to_callers() {
        let config = ConfigDocument::parse("[printer]\nmax_velocity=300\nmax_accel=5000\nuse_pin=true\n").unwrap();
        assert_eq!(config.get_i64("printer", "max_velocity").unwrap(), 300);
        assert_eq!(config.get_f64("printer", "max_accel").unwrap(), 5000.0);
        assert!(config.get_bool("printer", "use_pin").unwrap());
        assert!(config.get_bool("printer", "missing").is_err());
    }

    #[test]
    fn usage_tracker_validates_unknown_sections_and_options() {
        let config = ConfigDocument::parse(
            "[printer]\nkinematics=cartesian\nunknown_option=1\n[unknown]\nvalue=2\n",
        )
        .unwrap();
        let tracker = ConfigUsageTracker::new();
        assert_eq!(tracker.get(&config, "printer", "kinematics"), Some("cartesian"));
        let valid_sections = vec!["printer".to_owned()];
        assert_eq!(
            tracker.validate(&config, &valid_sections),
            Err(ConfigValidationError::UnknownOption {
                section: "printer".to_owned(),
                option: "unknown_option".to_owned(),
            })
        );

        let clean = ConfigDocument::parse("[printer]\nkinematics=cartesian\n").unwrap();
        tracker.clear();
        tracker.get(&clean, "printer", "kinematics");
        assert!(tracker.validate(&clean, &valid_sections).is_ok());
    }

    #[test]
    fn deprecation_warnings_are_deduplicated_and_reset() {
        let config = ConfigDocument::parse("[printer]\nkinematics=cartesian\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("printer").unwrap());
        section.deprecate("kinematics", None, None);
        section.deprecate("kinematics", None, None);
        assert_eq!(tracker.warnings().len(), 1);
        assert_eq!(
            tracker.warnings()[0].kind,
            ConfigWarningKind::DeprecatedOption
        );
        section.deprecate("kinematics", Some("cartesian"), Some("Use a new value"));
        assert_eq!(tracker.warnings().len(), 2);
        assert_eq!(
            tracker.warnings()[1].kind,
            ConfigWarningKind::DeprecatedValue
        );
        assert_eq!(tracker.warnings()[1].message, "Use a new value");
        tracker.clear();
        assert!(tracker.warnings().is_empty());
    }

    #[test]
    fn config_defaults_are_tracked_only_when_non_null_and_valid() {
        let config = ConfigDocument::parse("[printer]\nkinematics=cartesian\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        assert_eq!(tracker.get(&config, "printer", "kinematics"), Some("cartesian"));
        assert_eq!(
            tracker.get_with_default(&config, "printer", "missing", Some("default"), true),
            Some("default")
        );
        assert_eq!(
            tracker.get_with_default(&config, "printer", "optional", None, true),
            None
        );
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn missing_deprecated_options_do_not_emit_warnings() {
        let config = ConfigDocument::parse("[printer]\nkinematics=cartesian\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("printer").unwrap());
        section.deprecate("missing_option", None, None);
        assert!(tracker.warnings().is_empty());
    }

    #[test]
    fn config_reads_can_skip_access_tracking() {
        let config = ConfigDocument::parse("[printer]\nkinematics=cartesian\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        assert_eq!(
            tracker.get_with_default(
                &config,
                "printer",
                "kinematics",
                Some("fallback"),
                false,
            ),
            Some("cartesian")
        );
        assert_eq!(tracker.unused_options(&config).len(), 1);
    }

    #[test]
    fn usage_tracker_can_be_reset_for_config_reload() {
        let config = ConfigDocument::parse("[printer]\nkinematics=cartesian\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        assert_eq!(tracker.get(&config, "printer", "kinematics"), Some("cartesian"));
        assert!(tracker.unused_options(&config).is_empty());
        tracker.clear();
        assert_eq!(tracker.unused_options(&config).len(), 1);
    }

    #[test]
    fn tracked_section_supports_typed_and_prefixed_reads() {
        let config = ConfigDocument::parse(
            "[heater]\nmax_temp=275\ncontrol=pid\npid_kp=22.2\npid_ki=1.1\n",
        )
        .unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("heater").unwrap());
        assert_eq!(section.get_i64("max_temp").unwrap(), 275);
        assert_eq!(section.prefixed_options("PID_").count(), 0);
        assert_eq!(section.prefixed_options("pid_").count(), 2);
        let unused = tracker.unused_options(&config);
        assert_eq!(unused.len(), 1);
        assert_eq!(unused[0].option, "control");
    }

    #[test]
    fn tracked_section_parses_finite_float_lists() {
        let config = ConfigDocument::parse("[bed_mesh]\nmesh_min=0.5, 1.25\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("bed_mesh").unwrap());
        assert_eq!(
            section.get_f64_list("mesh_min", ',', Some(2)).unwrap(),
            vec![0.5, 1.25]
        );
    }

    #[test]
    fn tracked_numeric_getters_enforce_inclusive_and_exclusive_bounds() {
        let config = ConfigDocument::parse(
            "[printer]\nmax_velocity=300\nmax_accel=5000.5\n",
        )
        .unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("printer").unwrap());
        assert_eq!(section.get_i64_range("max_velocity", Some(100), Some(300)).unwrap(), 300);
        assert_eq!(
            section
                .get_f64_range("max_accel", Some(1000.0), None, Some(5000.0), None)
                .unwrap(),
            5000.5
        );
        assert!(matches!(
            section.get_f64_range("max_accel", None, None, Some(5000.5), None),
            Err(ConfigValueError::Invalid { .. })
        ));
    }

    #[test]
    fn tracked_float_range_rejects_non_finite_bounds() {
        let config = ConfigDocument::parse("[heater]\nmax_temp=250\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("heater").unwrap());

        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            for bounds in [
                (Some(invalid), None, None, None),
                (None, Some(invalid), None, None),
                (None, None, Some(invalid), None),
                (None, None, None, Some(invalid)),
            ] {
                assert!(matches!(
                    section.get_f64_range("max_temp", bounds.0, bounds.1, bounds.2, bounds.3),
                    Err(ConfigValueError::Invalid { expected: "finite range bound", .. })
                ));
            }
        }

        assert_eq!(
            section.get_f64_range("max_temp", Some(100.0), Some(300.0), None, None).unwrap(),
            250.0
        );
    }

    #[test]
    fn tracked_section_maps_choice_values() {
        let config = ConfigDocument::parse("[heater]\ncontrol=pid\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("heater").unwrap());
        let choices = vec![
            ("pid".to_owned(), 1u8),
            ("watermark".to_owned(), 2u8),
        ];
        assert_eq!(section.get_choice("control", &choices, None).unwrap(), 1);
        assert!(tracker.unused_options(&config).is_empty());
        let invalid_choices = vec![("watermark".to_owned(), 2u8)];
        assert!(matches!(
            section.get_choice("control", &invalid_choices, None),
            Err(ConfigValueError::Invalid { .. })
        ));
    }

    #[test]
    fn tracked_section_parses_lists_and_checks_element_count() {
        let config = ConfigDocument::parse("[stepper_x]\nposition=10, 20,30\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("stepper_x").unwrap());
        assert_eq!(
            section.get_i64_list("position", ',', Some(3)).unwrap(),
            vec![10, 20, 30]
        );
        assert!(matches!(
            section.get_list("position", ',', Some(2)),
            Err(ConfigValueError::ElementCount {
                expected: 2,
                actual: 3,
                ..
            })
        ));
    }

    #[test]
    fn tracked_section_parses_finite_float_values() {
        let config = ConfigDocument::parse("[heater]\nmax_power=0.75\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("heater").unwrap());
        assert_eq!(section.get_f64("max_power").unwrap(), 0.75);
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn usage_tracker_maps_config_choice_values() {
        let config = ConfigDocument::parse("[heater]\ncontrol=pid\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let choices = vec![
            ("pid".to_owned(), 1u8),
            ("watermark".to_owned(), 2u8),
        ];
        assert_eq!(
            tracker
                .get_choice(&config, "heater", "control", &choices, None)
                .unwrap(),
            1
        );
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn usage_tracker_parses_integer_and_float_lists() {
        let config = ConfigDocument::parse(
            "[stepper_x]\nposition=10, 20,30\n[bed_mesh]\nmesh_min=0.5,1.25\n",
        )
        .unwrap();
        let tracker = ConfigUsageTracker::new();
        assert_eq!(
            tracker
                .get_i64_list(&config, "stepper_x", "position", ',', Some(3))
                .unwrap(),
            vec![10, 20, 30]
        );
        assert_eq!(
            tracker
                .get_f64_list(&config, "bed_mesh", "mesh_min", ',', Some(2))
                .unwrap(),
            vec![0.5, 1.25]
        );
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn usage_tracker_recovers_poisoned_internal_locks() {
        use std::panic::{catch_unwind, AssertUnwindSafe};

        let tracker = ConfigUsageTracker::new();
        let config = ConfigDocument::parse(
            "[printer]\nkinematics=cartesian\n[heater]\nmax_temp=250\n",
        ).unwrap();

        let _ = catch_unwind(AssertUnwindSafe(|| {
            let _guard = tracker.used.lock().unwrap();
            panic!("poison usage lock");
        }));
        assert_eq!(tracker.get(&config, "printer", "kinematics"), Some("cartesian"));

        let _ = catch_unwind(AssertUnwindSafe(|| {
            let _guard = tracker.warnings.lock().unwrap();
            panic!("poison warning lock");
        }));
        tracker.deprecate("heater", "max_temp", None, None);
        assert_eq!(tracker.warnings().len(), 1);

        let _ = catch_unwind(AssertUnwindSafe(|| {
            let _guard = tracker.transactions.lock().unwrap();
            panic!("poison transaction lock");
        }));
        {
            let transaction = tracker.begin_transaction();
            assert_eq!(tracker.get(&config, "heater", "max_temp"), Some("250"));
            transaction.commit();
        }
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn usage_transactions_support_nested_commit_and_outer_rollback() {
        let config = ConfigDocument::parse(
            "[fan]\npin=PA0\nspeed=100\n",
        ).unwrap();
        let tracker = ConfigUsageTracker::new();

        {
            let outer = tracker.begin_transaction();
            assert_eq!(tracker.get(&config, "fan", "pin"), Some("PA0"));
            {
                let inner = tracker.begin_transaction();
                assert_eq!(tracker.get(&config, "fan", "speed"), Some("100"));
                inner.commit();
            }
            // Dropping the outer transaction rolls back both its own reads
            // and the nested transaction that committed into it.
            drop(outer);
        }
        assert_eq!(tracker.unused_options(&config).len(), 2);

        {
            let outer = tracker.begin_transaction();
            assert_eq!(tracker.get(&config, "fan", "pin"), Some("PA0"));
            {
                let _inner = tracker.begin_transaction();
                assert_eq!(tracker.get(&config, "fan", "speed"), Some("100"));
                // Inner drop rolls back only the inner transaction.
            }
            outer.commit();
        }
        let unused = tracker.unused_options(&config);
        assert_eq!(unused.len(), 1);
        assert_eq!(unused[0].option, "speed");
    }

    #[test]
    fn usage_tracker_marks_reads_and_reports_unused_options_in_order() {
        let config = ConfigDocument::parse(
            "[printer]\nmax_velocity=300\nmax_accel=5000\nuse_pin=yes\n",
        )
        .unwrap();
        let tracker = ConfigUsageTracker::new();
        assert_eq!(tracker.get_i64(&config, "printer", "MAX_VELOCITY").unwrap(), 300);
        assert!(tracker.get_bool(&config, "printer", "use_pin").unwrap());
        let unused = tracker.unused_options(&config);
        assert_eq!(unused.len(), 1);
        assert_eq!(unused[0].section, "printer");
        assert_eq!(unused[0].option, "max_accel");
    }

    #[test]
    fn parses_string_and_integer_lists_with_optional_element_count() {
        let config = ConfigDocument::parse("[stepper_x]\nposition=10, 20,30\n").unwrap();
        assert_eq!(
            config.get_list("stepper_x", "position", ',', Some(3)).unwrap(),
            vec!["10", "20", "30"],
        );
        assert_eq!(
            config.get_i64_list("stepper_x", "position", ',', Some(3)).unwrap(),
            vec![10, 20, 30],
        );
        assert!(matches!(
            config.get_list("stepper_x", "position", ',', Some(2)),
            Err(ConfigValueError::ElementCount { expected: 2, actual: 3, .. })
        ));
    }

    #[test]
    fn parses_finite_float_lists() {
        let config = ConfigDocument::parse("[bed_mesh]\nmesh_min=0.5, 1.25\n").unwrap();
        assert_eq!(
            config.get_f64_list("bed_mesh", "mesh_min", ',', Some(2)).unwrap(),
            vec![0.5, 1.25],
        );
    }

    #[test]
    fn include_headers_match_section_prefix_and_ignore_trailing_text() {
        use std::fs;
        let dir = std::env::temp_dir().join(format!(
            "rustklipper-config-include-header-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("base.cfg"), "[printer]\nmax_velocity=200\n").unwrap();

        // ConfigParser's header match ends at the first closing bracket;
        // trailing text does not prevent Klipper from recognizing the include.
        fs::write(
            dir.join("trailing.cfg"),
            "[include base.cfg] trailing text\n",
        )
        .unwrap();
        let config = ConfigFileLoader::load(dir.join("trailing.cfg")).unwrap();
        assert_eq!(config.get("printer", "max_velocity"), Some("200"));

        // ConfigParser section headers are anchored at column zero.
        // An indented include header is therefore not a section and must not
        // be interpreted as an include directive.
        fs::write(
            dir.join("indented.cfg"),
            " [include base.cfg]\n",
        )
        .unwrap();
        assert!(matches!(
            ConfigFileLoader::load(dir.join("indented.cfg")),
            Err(ConfigLoadError::Parse(ConfigParseError::MissingSection {
                line: 1,
                ..
            }))
        ));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn loads_relative_includes_in_source_order() {
        use std::fs;
        let dir = std::env::temp_dir().join(format!("rustklipper-config-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("base.cfg"), "[printer]\nmax_velocity=200\n").unwrap();
        fs::write(dir.join("main.cfg"),
            "[printer]\nmax_accel=3000\n[include base.cfg]\n[stepper_x]\npin=PA0\n"
        ).unwrap();
        let config = ConfigFileLoader::load(dir.join("main.cfg")).unwrap();
        assert_eq!(config.get("printer", "max_velocity"), Some("200"));
        assert_eq!(config.get("printer", "max_accel"), Some("3000"));
        assert_eq!(config.get("stepper_x", "pin"), Some("PA0"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn regular_config_values_are_not_marked_as_autosave() {
        use std::fs;
        let path = std::env::temp_dir().join(format!(
            "rustklipper-config-no-autosave-{}.cfg",
            std::process::id()
        ));
        fs::write(&path, "[printer]\nkinematics=cartesian\n").unwrap();
        let config = ConfigFileLoader::load(&path).unwrap();
        assert!(!config.is_autosave_option("printer", "kinematics"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn loads_autosave_values_without_overriding_main_config() {
        use std::fs;
        let path = std::env::temp_dir().join(format!(
            "rustklipper-config-autosave-{}.cfg",
            std::process::id()
        ));
        fs::write(
            &path,
            "[printer]\nkinematics=cartesian\n#*# <---------------------- SAVE_CONFIG ---------------------->\n#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\n#*#\n#*# [printer]\n#*# kinematics = delta\n#*# max_velocity = 250\n#*#\n#*# [stepper_x]\n#*# position_endstop = 0\n",
        )
        .unwrap();
        let config = ConfigFileLoader::load(&path).unwrap();
        assert_eq!(config.get("printer", "kinematics"), Some("cartesian"));
        assert_eq!(config.get("printer", "max_velocity"), Some("250"));
        assert_eq!(config.get("stepper_x", "position_endstop"), Some("0"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn loads_autosave_values_from_crlf_config_files() {
        use std::fs;
        let path = std::env::temp_dir().join(format!(
            "rustklipper-config-autosave-crlf-{}.cfg",
            std::process::id()
        ));
        fs::write(
            &path,
            "[printer]\r\nkinematics=cartesian\r\n#*# <---------------------- SAVE_CONFIG ---------------------->\r\n#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\r\n#*#\r\n#*# [printer]\r\n#*# max_velocity = 250\r\n",
        )
        .unwrap();

        let config = ConfigFileLoader::load(&path).unwrap();
        assert_eq!(config.get("printer", "kinematics"), Some("cartesian"));
        assert_eq!(config.get("printer", "max_velocity"), Some("250"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn loads_autosave_values_from_cr_only_config_files() {
        use std::fs;
        let path = std::env::temp_dir().join(format!(
            "rustklipper-config-autosave-cr-only-{}.cfg",
            std::process::id()
        ));
        fs::write(
            &path,
            "[printer]\rkinematics=cartesian\r#*# <---------------------- SAVE_CONFIG ---------------------->\r#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\r#*#\r#*# [printer]\r#*# max_velocity = 250\r",
        )
        .unwrap();

        let config = ConfigFileLoader::load(&path).unwrap();
        assert_eq!(config.get("printer", "kinematics"), Some("cartesian"));
        assert_eq!(config.get("printer", "max_velocity"), Some("250"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn autosave_merge_respects_included_config_values() {
        use std::fs;
        let dir = std::env::temp_dir().join(format!(
            "rustklipper-config-autosave-include-{}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("base.cfg"),
            "[printer]\nkinematics=cartesian\nmax_accel=3000\n",
        )
        .unwrap();
        fs::write(
            dir.join("main.cfg"),
            "[include base.cfg]\n#*# <---------------------- SAVE_CONFIG ---------------------->\n#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\n#*#\n#*# [printer]\n#*# kinematics=delta\n#*# max_velocity=250\n",
        )
        .unwrap();
        let config = ConfigFileLoader::load(dir.join("main.cfg")).unwrap();
        assert_eq!(config.get("printer", "kinematics"), Some("cartesian"));
        assert_eq!(config.get("printer", "max_accel"), Some("3000"));
        assert_eq!(config.get("printer", "max_velocity"), Some("250"));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn autosave_option_line_numbers_match_source_file() {
        use std::fs;
        let path = std::env::temp_dir().join(format!(
            "rustklipper-config-autosave-lines-{}.cfg",
            std::process::id()
        ));
        fs::write(
            &path,
            "[printer]\nkinematics=cartesian\n#*# <---------------------- SAVE_CONFIG ---------------------->\n#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\n#*#\n#*# [printer]\n#*# max_velocity = 250\n",
        )
        .unwrap();
        let config = ConfigFileLoader::load(&path).unwrap();
        let option = config
            .section("printer")
            .unwrap()
            .options()
            .iter()
            .find(|option| option.name == "max_velocity")
            .unwrap();
        assert_eq!(option.line, 6);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn autosave_options_are_exempt_from_unused_option_validation() {
        use std::fs;
        let path = std::env::temp_dir().join(format!(
            "rustklipper-config-autosave-validation-{}.cfg",
            std::process::id()
        ));
        fs::write(
            &path,
            "[printer]\nkinematics=cartesian\n#*# <---------------------- SAVE_CONFIG ---------------------->\n#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\n#*#\n#*# [bed_mesh]\n#*# profile = default\n",
        )
        .unwrap();
        let config = ConfigFileLoader::load(&path).unwrap();
        let tracker = ConfigUsageTracker::new();
        assert_eq!(
            tracker.get(&config, "printer", "kinematics"),
            Some("cartesian")
        );
        assert!(tracker.unused_options(&config).is_empty());
        assert!(tracker.validate(&config, &["printer".to_owned()]).is_ok());
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn ignores_autosave_when_prefixed_lines_precede_header() {
        use std::fs;
        let path = std::env::temp_dir().join(format!(
            "rustklipper-config-autosave-prefix-corrupt-{}.cfg",
            std::process::id()
        ));
        fs::write(
            &path,
            "[printer]\nkinematics=cartesian\n#*# stale generated line\n#*# <---------------------- SAVE_CONFIG ---------------------->\n#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\n#*#\n#*# [printer]\n#*# max_velocity=250\n",
        )
        .unwrap();

        let config = ConfigFileLoader::load(&path).unwrap();
        assert_eq!(config.get("printer", "kinematics"), Some("cartesian"));
        assert!(!config.section("printer").unwrap().has_option("max_velocity"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn ignores_bare_save_config_marker_without_standard_header() {
        use std::fs;
        let path = std::env::temp_dir().join(format!(
            "rustklipper-config-autosave-bare-marker-{}.cfg",
            std::process::id()
        ));
        fs::write(
            &path,
            "[printer]\nkinematics=cartesian\n#*# <---------------------- SAVE_CONFIG ---------------------->\n#*# [printer]\n#*# max_velocity=250\n",
        )
        .unwrap();

        let config = ConfigFileLoader::load(&path).unwrap();
        assert_eq!(config.get("printer", "kinematics"), Some("cartesian"));
        assert!(!config.section("printer").unwrap().has_option("max_velocity"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn ignores_corrupted_autosave_blocks() {
        use std::fs;
        let path = std::env::temp_dir().join(format!(
            "rustklipper-config-autosave-corrupt-{}.cfg",
            std::process::id()
        ));
        fs::write(
            &path,
            "[printer]\nkinematics=cartesian\n#*# <---------------------- SAVE_CONFIG ---------------------->\n#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\n#*#\n#*# [printer]\n#*# <---------------------- SAVE_CONFIG ---------------------->\n#*# DO NOT EDIT THIS BLOCK OR BELOW. The contents are auto-generated.\n#*#\n",
        )
        .unwrap();
        let config = ConfigFileLoader::load(&path).unwrap();
        assert_eq!(config.get("printer", "kinematics"), Some("cartesian"));
        assert!(!config.section("printer").unwrap().has_option("max_velocity"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_empty_include_patterns() {
        use std::fs;
        let dir = std::env::temp_dir().join(format!(
            "rustklipper-config-empty-include-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("main.cfg");
        fs::write(&path, "[include ]\n").unwrap();

        assert!(matches!(
            ConfigFileLoader::load(&path),
            Err(ConfigLoadError::InvalidPattern { message, .. })
                if message == "include pattern cannot be empty"
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_missing_direct_include_but_allows_empty_glob() {
        use std::fs;
        let dir = std::env::temp_dir().join(format!("rustklipper-config-missing-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("direct.cfg"), "[include absent.cfg]\n").unwrap();
        assert!(matches!(
            ConfigFileLoader::load(dir.join("direct.cfg")),
            Err(ConfigLoadError::IncludeNotFound { .. })
        ));
        fs::write(dir.join("wildcard.cfg"), "[include optional-*.cfg]\n").unwrap();
        assert!(ConfigFileLoader::load(dir.join("wildcard.cfg")).is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expands_globs_in_sorted_order() {
        use std::fs;
        let dir = std::env::temp_dir().join(format!("rustklipper-config-glob-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("parts")).unwrap();
        fs::write(dir.join("parts/20.cfg"), "[printer]\nmax_velocity=200\n").unwrap();
        fs::write(dir.join("parts/10.cfg"), "[printer]\nmax_velocity=100\n").unwrap();
        fs::write(dir.join("main.cfg"), "[include parts/*.cfg]\n").unwrap();
        let config = ConfigFileLoader::load(dir.join("main.cfg")).unwrap();
        assert_eq!(config.get("printer", "max_velocity"), Some("200"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_recursive_includes() {
        use std::fs;
        let dir = std::env::temp_dir().join(format!("rustklipper-config-cycle-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("a.cfg"), "[include b.cfg]\n").unwrap();
        fs::write(dir.join("b.cfg"), "[include a.cfg]\n").unwrap();
        assert!(matches!(
            ConfigFileLoader::load(dir.join("a.cfg")),
            Err(ConfigLoadError::RecursiveInclude { .. })
        ));
        let _ = fs::remove_dir_all(&dir);
    }


    #[test]
    fn tracked_typed_getters_mark_present_and_defaulted_options_used() {
        let config = ConfigDocument::parse(
            "[probe]\ncount = 4\nratio = 1.5\nenabled = yes\nlabels = a, b\nmode = 2\n",
        ).unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("probe").unwrap());
        assert_eq!(section.get_i64_with_default("count", Some(1), Some(1), Some(4)).unwrap(), 4);
        assert_eq!(section.get_i64_with_default("missing_count", Some(9), Some(100), Some(200)).unwrap(), 9);
        assert_eq!(section.get_f64_with_default("ratio", None, Some(1.0), Some(2.0), Some(1.0), Some(2.0)).unwrap(), 1.5);
        assert_eq!(section.get_f64_with_default("missing_ratio", Some(8.0), None, None, Some(9.0), None).unwrap(), 8.0);
        assert!(section.get_bool_with_default("enabled", Some(false)).unwrap());
        assert!(!section.get_bool_with_default("missing_enabled", Some(false)).unwrap());
        assert_eq!(section.get_list_with_default("labels", None, ',', Some(2)).unwrap(), vec!["a", "b"]);
        assert_eq!(section.get_i64_list_with_default("missing_values", Some(vec![1]), ',', Some(5)).unwrap(), vec![1]);
        assert_eq!(section.get_f64_list_with_default("missing_weights", Some(vec![f64::NAN]), ',', Some(9)).unwrap()[0].is_nan(), true);
        assert_eq!(section.get_i64_choice("mode", &[(1, "one"), (2, "two")], None).unwrap(), "two");
        assert_eq!(section.get_i64_choice("missing_mode", &[(1, "one"), (2, "two")], Some(1)).unwrap(), "one");
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn tracked_typed_getters_do_not_mark_absent_options_without_defaults() {
        let config = ConfigDocument::parse("[probe]\nknown = 1\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("probe").unwrap());
        assert!(matches!(section.get_i64_with_default("missing", None, None, None), Err(ConfigValueError::Missing { .. })));
        assert!(matches!(section.get_bool_with_default("missing", None), Err(ConfigValueError::Missing { .. })));
        assert_eq!(tracker.unused_options(&config).len(), 1);
    }

    #[test]
    fn nested_lists_and_prefix_section_queries_match_config_semantics() {
        let config = ConfigDocument::parse(
            "[stepper_x]\nvalues = 1, 2; 3, 4;; 5, 6\n[stepper_y]\nvalues = 7, 8\n[printer]\nname = test\n",
        ).unwrap();
        assert_eq!(config.get_i64_lists("stepper_x", "values", (';', ','), Some(2)).unwrap(),
            vec![vec![1, 2], vec![3, 4], vec![5, 6]]);
        assert_eq!(config.get_f64_lists("stepper_x", "values", (';', ','), Some(2)).unwrap(),
            vec![vec![1.0, 2.0], vec![3.0, 4.0], vec![5.0, 6.0]]);
        assert_eq!(config.get_prefix_sections("stepper_").iter().map(|section| section.name()).collect::<Vec<_>>(),
            vec!["stepper_x", "stepper_y"]);
        assert_eq!(config.get_section("printer").unwrap().get("name"), Some("test"));
        assert!(config.get_section("missing").is_none());
        assert!(matches!(config.get_i64_lists("stepper_x", "values", (';', ','), Some(3)),
            Err(ConfigValueError::ElementCount { expected: 3, actual: 2, .. })));
        let invalid = ConfigDocument::parse("[probe]\nvalues = 1,,2\n").unwrap();
        assert!(matches!(invalid.get_i64_lists("probe", "values", (';', ','), None),
            Err(ConfigValueError::Invalid { .. })));
        let empty_groups = ConfigDocument::parse("[probe]\nvalues = 1, 2;; 3, 4\n").unwrap();
        assert_eq!(empty_groups.get_i64_lists("probe", "values", (';', ','), Some(2)).unwrap(),
            vec![vec![1, 2], vec![3, 4]]);
    }

    #[test]
    fn tracked_nested_lists_register_option_usage() {
        let config = ConfigDocument::parse("[probe]\nvalues = 1, 2; 3, 4\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("probe").unwrap());
        assert_eq!(section.get_i64_lists("values", (';', ','), Some(2)).unwrap(),
            vec![vec![1, 2], vec![3, 4]]);
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn tracked_document_navigation_preserves_prefix_order_and_shared_usage() {
        let config = ConfigDocument::parse("[printer]\nname = test\n[stepper_x]\nstep_pin = PA1\n[stepper_y]\nstep_pin = PA2\n[extruder]\nnozzle_diameter = 0.4\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let document = tracker.track_document(&config);
        assert!(document.has_section("printer"));
        assert!(!document.has_section("missing"));
        let printer = document.get_section("printer").unwrap();
        assert_eq!(printer.name(), "printer");
        assert_eq!(printer.get_required("name").unwrap(), "test");
        let steppers = document.get_prefix_sections("stepper_");
        assert_eq!(steppers.iter().map(|section| section.name()).collect::<Vec<_>>(), vec!["stepper_x", "stepper_y"]);
        assert_eq!(steppers[0].get_required("step_pin").unwrap(), "PA1");
        assert!(tracker.unused_options(&config).iter().any(|item| item.section == "stepper_y" && item.option == "step_pin"));
        assert!(document.get_section("absent").is_none());
    }

    #[test]
    fn recursive_lists_match_upstream_nesting_empty_group_and_count_semantics() {
        let config = ConfigDocument::parse("[probe]\nvalues = 1, 2; 3, 4;; 5, 6\ntriple = 1,2|3,4;5,6|7,8\nempty =\n").unwrap();
        assert_eq!(config.get_lists_recursive("probe", "values", &[',', ';'], Some(2),
            |v| v.parse::<i32>().map_err(|e| e.to_string())).unwrap(), ConfigList::Nested(vec![
                ConfigList::Values(vec![1, 2]), ConfigList::Values(vec![3, 4]), ConfigList::Values(vec![5, 6]) ]));
        assert_eq!(config.get_lists_recursive("probe", "triple", &[',', '|', ';'], Some(2),
            |v| v.parse::<i32>().map_err(|e| e.to_string())).unwrap(), ConfigList::Nested(vec![
                ConfigList::Nested(vec![ConfigList::Values(vec![1, 2]), ConfigList::Values(vec![3, 4])]),
                ConfigList::Nested(vec![ConfigList::Values(vec![5, 6]), ConfigList::Values(vec![7, 8])]) ]));
        assert_eq!(config.get_lists_recursive("probe", "empty", &[',', ';'], Some(0),
            |v| v.parse::<i32>().map_err(|e| e.to_string())).unwrap(), ConfigList::Nested(vec![]));
        assert!(matches!(config.get_lists_recursive("probe", "values", &[',', ';'], Some(3),
            |v| v.parse::<i32>().map_err(|e| e.to_string())), Err(ConfigValueError::ElementCount { expected: 3, actual: 2, .. })));
        assert!(matches!(config.get_lists_recursive("probe", "values", &[], None,
            |v| Ok(v.to_owned())), Err(ConfigValueError::Invalid { .. })));
    }

    #[test]
    fn tracked_recursive_lists_record_reads_and_default_usage() {
        let config = ConfigDocument::parse("[probe]\nvalues = 1, 2; 3, 4\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("probe").unwrap());
        assert_eq!(section.get_lists_recursive("values", &[',', ';'], Some(2),
            |v| v.parse::<i64>().map_err(|e| e.to_string())).unwrap(), ConfigList::Nested(vec![
                ConfigList::Values(vec![1, 2]), ConfigList::Values(vec![3, 4]) ]));
        assert_eq!(section.get_lists_recursive_with_default("missing", Some(ConfigList::Values(vec![9])),
            &[','], Some(2), |v| v.parse::<i64>().map_err(|e| e.to_string())).unwrap(), ConfigList::Values(vec![9]));
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn typed_recursive_lists_cover_numeric_parsing_and_tracked_defaults() {
        let config = ConfigDocument::parse(
            "[probe]\nints = 1, 2; 3, 4\nfloats = 0.5, 1.5; 2.5, 3.5\n"
        ).unwrap();
        assert_eq!(
            config.get_i64_lists_recursive("probe", "ints", &[',', ';'], Some(2)).unwrap(),
            ConfigList::Nested(vec![
                ConfigList::Values(vec![1, 2]),
                ConfigList::Values(vec![3, 4]),
            ])
        );
        assert_eq!(
            config.get_f64_lists_recursive("probe", "floats", &[',', ';'], Some(2)).unwrap(),
            ConfigList::Nested(vec![
                ConfigList::Values(vec![0.5, 1.5]),
                ConfigList::Values(vec![2.5, 3.5]),
            ])
        );
        let int_default = ConfigList::Nested(vec![ConfigList::Values(vec![7])]);
        assert_eq!(
            config.get_i64_lists_recursive_default(
                "probe", "absent", Some(int_default.clone()), &[','], Some(2)
            ).unwrap(),
            int_default
        );
        let float_default = config.get_f64_lists_recursive_default(
            "probe", "absent", Some(ConfigList::Values(vec![f64::NAN])), &[','], Some(2)
        ).unwrap();
        match float_default {
            ConfigList::Values(values) => assert!(values[0].is_nan()),
            ConfigList::Nested(_) => panic!("expected default leaf list"),
        }

        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("probe").unwrap());
        assert_eq!(
            section.get_i64_lists_recursive("ints", &[',', ';'], Some(2)).unwrap(),
            ConfigList::Nested(vec![
                ConfigList::Values(vec![1, 2]),
                ConfigList::Values(vec![3, 4]),
            ])
        );
        assert_eq!(
            section.get_f64_lists_recursive("floats", &[',', ';'], Some(2)).unwrap(),
            ConfigList::Nested(vec![
                ConfigList::Values(vec![0.5, 1.5]),
                ConfigList::Values(vec![2.5, 3.5]),
            ])
        );
        assert_eq!(
            section.get_i64_lists_recursive_with_default(
                "absent_ints", Some(ConfigList::Values(vec![9])), &[','], Some(2)
            ).unwrap(),
            ConfigList::Values(vec![9])
        );
        assert_eq!(
            section.get_f64_lists_recursive_with_default(
                "absent_floats", Some(ConfigList::Values(vec![f64::INFINITY])), &[','], Some(2)
            ).unwrap(),
            ConfigList::Values(vec![f64::INFINITY])
        );
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn tracked_bounded_and_choice_getters_cover_defaults_validation_and_usage() {
        let config = ConfigDocument::parse(
            "[probe]\ncount = 4\nratio = 1.5\nedge = 2.0\nmode = fast\ninvalid = unknown\n",
        ).unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("probe").unwrap());

        assert_eq!(section.get_i64_bounded("count", Some(1), Some(1), Some(4)).unwrap(), 4);
        assert_eq!(section.get_i64_bounded("missing_count", Some(9), Some(100), Some(200)).unwrap(), 9);
        assert!(matches!(section.get_i64_bounded("count", None, Some(5), None), Err(ConfigValueError::Invalid { .. })));
        assert_eq!(section.get_f64_bounded("ratio", None, Some(1.0), Some(2.0)).unwrap(), 1.5);
        assert_eq!(section.get_f64_bounded("missing_ratio", Some(8.0), Some(9.0), None).unwrap(), 8.0);
        assert!(matches!(section.get_f64_bounded("ratio", None, Some(1.6), None), Err(ConfigValueError::Invalid { .. })));
        assert_eq!(section.get_f64_constrained("ratio", None, Some(1.0), Some(2.0), Some(1.2), Some(1.8)).unwrap(), 1.5);
        assert_eq!(section.get_f64_constrained("missing_edge", Some(2.0), None, None, Some(3.0), None).unwrap(), 2.0);
        assert!(matches!(section.get_f64_constrained("edge", None, None, None, None, Some(2.0)), Err(ConfigValueError::Invalid { .. })));
        assert_eq!(section.get_choice_from("mode", &[("slow", 1), ("fast", 2)], None).unwrap(), 2);
        assert_eq!(section.get_choice_from("missing_mode", &[("slow", 1), ("fast", 2)], Some("slow")).unwrap(), 1);
        assert!(matches!(section.get_choice_from("invalid", &[("slow", 1), ("fast", 2)], None), Err(ConfigValueError::Invalid { .. })));
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn tracked_boolean_getter_matches_configparser_spellings_and_usage() {
        let config = ConfigDocument::parse(
            "[probe]\nenabled = YES\ndisabled = off\ninvalid = maybe\n",
        ).unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("probe").unwrap());

        assert!(section.get_bool("enabled").unwrap());
        assert!(!section.get_bool("disabled").unwrap());
        assert!(matches!(
            section.get_bool("invalid"),
            Err(ConfigValueError::Invalid { expected: "boolean", .. })
        ));
        assert!(matches!(
            section.get_bool("missing"),
            Err(ConfigValueError::Missing { .. })
        ));
        assert!(tracker.unused_options(&config).is_empty());
    }

    #[test]
    fn tracked_bounded_getters_do_not_mark_missing_options_without_defaults() {
        let config = ConfigDocument::parse("[probe]\nknown = 1\n").unwrap();
        let tracker = ConfigUsageTracker::new();
        let section = tracker.track_section(config.section("probe").unwrap());
        assert!(matches!(section.get_i64_bounded("missing_int", None, None, None), Err(ConfigValueError::Missing { .. })));
        assert!(matches!(section.get_f64_bounded("missing_float", None, None, None), Err(ConfigValueError::Missing { .. })));
        assert!(matches!(section.get_choice_from("missing_choice", &[("yes", true)], None), Err(ConfigValueError::Missing { .. })));
        assert_eq!(tracker.unused_options(&config).len(), 1);
    }

    #[test]
    fn constrained_float_getter_supports_exclusive_bounds() {
        let config = ConfigDocument::parse("[probe]\nvalue = 1.5\nedge = 2.0\n").unwrap();
        assert_eq!(config.get_f64_constrained("probe", "value", None, Some(1.0), Some(2.0), Some(1.2), Some(1.8)).unwrap(), 1.5);
        assert!(matches!(config.get_f64_constrained("probe", "edge", None, None, None, None, Some(2.0)), Err(ConfigValueError::Invalid { .. })));
        assert_eq!(config.get_f64_constrained("probe", "missing", Some(9.0), None, None, Some(9.0), None).unwrap(), 9.0);
    }

    #[test]
    fn typed_list_getters_preserve_unvalidated_upstream_defaults() {
        let config = ConfigDocument::parse("[probe]\nlabels = x, y\ncounts = 2, 3\nweights = 0.25, 0.75\n").unwrap();
        assert_eq!(config.get_list_default("probe", "missing", Some(vec!["a".into(), "b".into()]), ',', Some(2)).unwrap(), vec!["a", "b"]);
        assert_eq!(config.get_i64_list_default("probe", "missing", Some(vec![4, 5]), ',', Some(2)).unwrap(), vec![4, 5]);
        assert_eq!(config.get_i64_list_default("probe", "missing", Some(vec![1]), ',', Some(2)).unwrap(), vec![1]);
        assert_eq!(config.get_f64_list_default("probe", "missing", Some(vec![0.1, 0.9]), ',', Some(2)).unwrap(), vec![0.1, 0.9]);
        assert_eq!(config.get_list_default("probe", "labels", None, ',', Some(2)).unwrap(), vec!["x", "y"]);
        assert_eq!(config.get_i64_list_default("probe", "counts", None, ',', Some(2)).unwrap(), vec![2, 3]);
        assert_eq!(config.get_f64_list_default("probe", "weights", None, ',', Some(2)).unwrap(), vec![0.25, 0.75]);
        assert_eq!(config.get_i64_list_default("probe", "missing", Some(vec![1]), ',', Some(2)).unwrap(), vec![1]);
        assert!(config.get_f64_list_default("probe", "missing", Some(vec![f64::NAN]), ',', None).unwrap()[0].is_nan());
    }

    #[test]
    fn integer_choice_getter_supports_numeric_keys_and_defaults() {
        let config = ConfigDocument::parse("[probe]\nmode = 2\n").unwrap();
        let choices = [(1, "slow"), (2, "fast")];
        assert_eq!(config.get_i64_choice("probe", "mode", &choices, None).unwrap(), "fast");
        assert_eq!(config.get_i64_choice("probe", "missing", &choices, Some(1)).unwrap(), "slow");
        assert!(matches!(config.get_i64_choice("probe", "mode", &[(3, "other")], None), Err(ConfigValueError::Invalid { .. })));
    }

    #[test]
    fn bounded_numeric_getters_apply_defaults_and_inclusive_limits() {
        let config = ConfigDocument::parse("[stepper]\ncount = 4\nratio = 0.75\n").unwrap();
        assert_eq!(config.get_i64_bounded("stepper", "count", Some(2), Some(1), Some(4)).unwrap(), 4);
        assert_eq!(config.get_i64_bounded("stepper", "missing", Some(3), Some(1), Some(4)).unwrap(), 3);
        assert!(matches!(config.get_i64_bounded("stepper", "count", None, Some(5), None), Err(ConfigValueError::Invalid { .. })));
        assert_eq!(config.get_f64_bounded("stepper", "ratio", None, Some(0.0), Some(1.0)).unwrap(), 0.75);
        assert_eq!(config.get_f64_bounded("stepper", "absent", Some(2.5), Some(0.0), Some(1.0)).unwrap(), 2.5);
        assert!(matches!(config.get_f64_bounded("stepper", "ratio", None, Some(0.8), None), Err(ConfigValueError::Invalid { .. })));
    }

    #[test]
    fn choice_getter_validates_values_and_supports_defaults() {
        let config = ConfigDocument::parse("[motor]\nmode = spread\n").unwrap();
        let choices = [("spread", 1), ("stealth", 2)];
        assert_eq!(config.get_choice("motor", "mode", &choices, None).unwrap(), 1);
        assert_eq!(config.get_choice("motor", "missing", &choices, Some("stealth")).unwrap(), 2);
        assert!(matches!(config.get_choice("motor", "mode", &[("quiet", 0)], None), Err(ConfigValueError::Invalid { .. })));
    }

    #[test]
    fn prefix_option_lookup_preserves_option_order_and_matches_upstream_case_rules() {
        let config = ConfigDocument::parse("[stepper]\nposition_endstop = 1\nposition_min = 0\nrotation_distance = 40\nposition_max = 200\n").unwrap();
        assert_eq!(config.options_with_prefix("stepper", "position_"), vec!["position_endstop", "position_min", "position_max"]);
        assert_eq!(config.options_with_prefix("missing", "position_"), Vec::<&str>::new());
        assert_eq!(config.options_with_prefix("stepper", "POSITION_"), Vec::<&str>::new());
        let stepper = config.section("stepper").unwrap();
        assert_eq!(stepper.prefixed_options("position_").count(), 3);
        assert_eq!(stepper.prefixed_options("POSITION_").count(), 0);
    }

    #[test]
    fn duplicate_sections_merge_in_source_order() {
        let config = ConfigDocument::parse("[printer]\na=1\n[stepper_x]\npin=PA0\n[printer]\nb=2\n").unwrap();
        let printer = config.section("printer").unwrap();
        assert_eq!(printer.get("a"), Some("1"));
        assert_eq!(printer.get("b"), Some("2"));
        assert_eq!(config.sections().len(), 2);
    }
}
