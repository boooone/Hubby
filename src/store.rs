//! Saved layouts and scenes, kept in one JSON file next to the config.

use std::{collections::BTreeMap, path::PathBuf};

use serde::{Deserialize, Serialize};

use crate::Command;

/// A page of tiles in the UI.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Layout {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub tiles: Vec<Tile>,
}

/// One control card. With one light it controls that light; with several,
/// every change goes to all of them at once.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Tile {
    pub id: String,
    pub name: String,
    pub lights: Vec<String>,
    /// Any of "power", "brightness", "color_temp", "color".
    pub controls: Vec<String>,
}

/// A named snapshot: what each light should be set to.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Scene {
    pub id: String,
    pub name: String,
    pub states: BTreeMap<String, Command>,
}

#[derive(Serialize, Deserialize, Default, Clone, Debug)]
pub struct Data {
    #[serde(default)]
    pub layouts: Vec<Layout>,
    #[serde(default)]
    pub scenes: Vec<Scene>,
}

pub struct Store {
    path: PathBuf,
    pub data: Data,
}

impl Store {
    /// Loads the file, or starts empty if it doesn't exist yet.
    pub fn open(path: impl Into<PathBuf>) -> anyhow::Result<Self> {
        let path = path.into();
        let data = match std::fs::read_to_string(&path) {
            Ok(s) => serde_json::from_str(&s)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Data::default(),
            Err(e) => return Err(e.into()),
        };
        Ok(Self { path, data })
    }

    /// Writes to a temp file and renames it, so a crash never leaves half a file.
    pub fn save(&self) -> anyhow::Result<()> {
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(&self.data)?)?;
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

pub fn new_id() -> String {
    use std::sync::atomic::{AtomicU32, Ordering};
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    format!("{t:x}{:x}", COUNTER.fetch_add(1, Ordering::Relaxed) % 4096)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_through_file() {
        let path = std::env::temp_dir().join(format!("hubby-test-{}.json", new_id()));
        let mut store = Store::open(&path).unwrap();
        assert!(store.data.layouts.is_empty());
        store.data.layouts.push(Layout {
            id: "a".into(),
            name: "Living room".into(),
            tiles: vec![Tile {
                id: "t".into(),
                name: "Bulbs".into(),
                lights: vec!["lamp".into(), "lamp2".into()],
                controls: vec!["power".into(), "brightness".into(), "color".into()],
            }],
        });
        store.save().unwrap();
        let again = Store::open(&path).unwrap();
        assert_eq!(again.data.layouts, store.data.layouts);
        std::fs::remove_file(path).ok();
    }
}
