//! Typed, list-preserving tag payload handed from the tagger to the writer.

/// One tag name with every value it carries, in emission order.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TagEntry {
    /// Container tag name, already in the pipeline's canonical spelling.
    pub name: String,
    /// Every value for this name. A one-element vector is a scalar tag.
    pub values: Vec<String>,
}

/// The tagger's hand-off to the writer: ordered, list-preserving.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TagPayload {
    /// Entries in emission order. Repeated names are folded into one entry.
    pub entries: Vec<TagEntry>,
}

impl TagPayload {
    /// Builds a payload from ordered `(name, value)` pairs.
    ///
    /// Repeated names are folded into one [`TagEntry`] in first-seen order,
    /// preserving each name's value order.
    #[must_use]
    pub fn from_pairs(pairs: Vec<(String, String)>) -> Self {
        let mut payload = Self::default();
        for (name, value) in pairs {
            payload.insert(&name, &value);
        }
        payload
    }

    /// Inserts one value for `name`, folding repeated names into one entry.
    ///
    /// Name matching is ASCII case-insensitive so case-variant spellings from
    /// different sources do not produce duplicate entries. An identical value
    /// already present for that name is not added again.
    pub fn insert(&mut self, name: &str, value: &str) {
        if let Some(entry) =
            self.entries.iter_mut().find(|entry| entry.name.eq_ignore_ascii_case(name))
        {
            if !entry.values.iter().any(|existing| existing == value) {
                entry.values.push(value.to_string());
            }
        } else {
            self.entries.push(TagEntry { name: name.to_string(), values: vec![value.to_string()] });
        }
    }

    /// Returns every value carried by `name`, in emission order.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&[String]> {
        self.entries.iter().find(|entry| entry.name == name).map(|entry| entry.values.as_slice())
    }

    /// Returns values for the first entry whose name matches `name` case-insensitively.
    ///
    /// Comparison is ASCII case-insensitive only; separator normalization stays in
    /// the ffmetadata/sanitize path. When several stored entries match, the first
    /// in emission order wins so lookup stays deterministic.
    #[must_use]
    pub fn get_canonical(&self, name: &str) -> Option<&[String]> {
        self.entries
            .iter()
            .find(|entry| entry.name.eq_ignore_ascii_case(name))
            .map(|entry| entry.values.as_slice())
    }

    /// Validates that every entry has a name and at least one value.
    ///
    /// # Errors
    ///
    /// Returns an error naming the offending tag when an entry has an empty
    /// name or an empty value list.
    pub fn validate(&self) -> Result<(), String> {
        for entry in &self.entries {
            if entry.name.is_empty() {
                return Err(format!("tag '{}' has an empty name", entry.name));
            }
            if entry.values.is_empty() {
                return Err(format!("tag '{}' has no values", entry.name));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_values_stay_separate_entries() {
        let payload = TagPayload::from_pairs(vec![
            ("ARTIST".into(), "Sonny Rollins".into()),
            ("ARTIST".into(), "Sonny Stitt".into()),
            ("ISRC".into(), "USX1".into()),
            ("ISRC".into(), "USX2".into()),
        ]);
        assert_eq!(
            payload.get("ARTIST"),
            Some(&["Sonny Rollins".to_string(), "Sonny Stitt".to_string()][..])
        );
        assert_eq!(payload.get("ISRC"), Some(&["USX1".to_string(), "USX2".to_string()][..]));
    }

    #[test]
    fn from_pairs_folds_case_variant_names_and_drops_duplicate_values() {
        let payload = TagPayload::from_pairs(vec![
            ("ARTIST".into(), "Rick Astley".into()),
            ("artist".into(), "Rick Astley".into()),
            ("ARTIST".into(), "Rick Astley".into()),
            ("GENRE".into(), "Pop".into()),
            ("genre".into(), "Rock".into()),
        ]);
        assert_eq!(payload.entries.len(), 2);
        assert_eq!(payload.entries[0].name, "ARTIST");
        assert_eq!(payload.entries[0].values, vec!["Rick Astley".to_string()]);
        assert_eq!(payload.entries[1].name, "GENRE");
        assert_eq!(payload.entries[1].values, vec!["Pop".to_string(), "Rock".to_string()]);
    }

    #[test]
    fn payload_rejects_an_empty_value_list() {
        let payload =
            TagPayload { entries: vec![TagEntry { name: "ARTIST".into(), values: vec![] }] };
        assert_eq!(payload.validate(), Err("tag 'ARTIST' has no values".to_string()));
    }

    #[test]
    fn get_canonical_finds_a_name_case_insensitively() {
        let payload =
            TagPayload::from_pairs(vec![("album".into(), "Never Gonna Give You Up".into())]);
        for query in ["album", "ALBUM", "Album", "aLbUm"] {
            let values =
                payload.get_canonical(query).unwrap_or_else(|| panic!("{query} must match"));
            assert_eq!(values, ["Never Gonna Give You Up"], "query={query}");
        }
    }

    #[test]
    fn get_canonical_uses_first_match_for_duplicate_case_entries() {
        let payload = TagPayload {
            entries: vec![
                TagEntry { name: "album".into(), values: vec!["one".into()] },
                TagEntry { name: "ALBUM".into(), values: vec!["two".into()] },
            ],
        };
        let values = payload.get_canonical("Album").expect("entry must exist");
        assert_eq!(values, ["one"]);
    }

    #[test]
    fn payload_rejects_an_empty_name() {
        let payload = TagPayload {
            entries: vec![TagEntry { name: String::new(), values: vec!["x".into()] }],
        };
        assert_eq!(payload.validate(), Err("tag '' has an empty name".to_string()));
    }

    #[test]
    fn payload_round_trips_through_json_without_reordering() {
        let payload = TagPayload::from_pairs(vec![
            ("ARTIST".into(), "B".into()),
            ("ALBUM".into(), "A".into()),
            ("ARTIST".into(), "C".into()),
        ]);
        let json = serde_json::to_string(&payload).expect("serializable");
        let back: TagPayload = serde_json::from_str(&json).expect("deserializable");
        assert_eq!(back, payload);
        assert_eq!(back.entries[0].values, vec!["B".to_string(), "C".to_string()]);
    }
}
