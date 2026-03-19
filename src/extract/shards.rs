use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

pub fn discover_input_shards(input: &Path, max_shards: Option<usize>) -> Result<Vec<PathBuf>> {
    let mut paths = if input.is_file() {
        let file_name = input
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();

        if !is_data_shard_file_name(file_name) {
            bail!(
                "input file is not a data shard: {} (expected aarecords__<n>.json.gz)",
                input.display()
            );
        }

        vec![input.to_path_buf()]
    } else if input.is_dir() {
        let mut paths = Vec::new();

        for entry in std::fs::read_dir(input)
            .with_context(|| format!("failed to read {}", input.display()))?
        {
            let entry = entry?;
            let path = entry.path();

            if !path.is_file() {
                continue;
            }

            let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };

            if is_data_shard_file_name(file_name) {
                paths.push(path);
            }
        }

        paths.sort_by_key(|path| shard_sort_key(path));
        paths
    } else {
        bail!("input path does not exist: {}", input.display());
    };

    if let Some(limit) = max_shards {
        paths.truncate(limit);
    }

    Ok(paths)
}

fn is_data_shard_file_name(file_name: &str) -> bool {
    file_name
        .strip_prefix("aarecords__")
        .and_then(|value| value.strip_suffix(".json.gz"))
        .is_some_and(|value| !value.is_empty() && value.chars().all(|ch| ch.is_ascii_digit()))
}

fn shard_sort_key(path: &Path) -> (u32, String) {
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_string();

    let shard_number = file_name
        .strip_prefix("aarecords__")
        .and_then(|value| value.strip_suffix(".json.gz"))
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(u32::MAX);

    (shard_number, file_name)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::discover_input_shards;

    fn unique_temp_dir(name: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("arcana-shards-test-{name}-{nonce}"));
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn discovers_only_numeric_data_shards_in_directory() {
        let root = unique_temp_dir("discover");

        for name in [
            "aarecords__0.json.gz",
            "aarecords__1.json.gz",
            "aarecords__0.alias.json.gz",
            "aarecords__0.mapping.json.gz",
            "aarecords__foo.json.gz",
        ] {
            fs::write(root.join(name), b"fixture").unwrap();
        }

        let shards = discover_input_shards(&root, None).unwrap();
        let file_names: Vec<_> = shards
            .iter()
            .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
            .collect();

        assert_eq!(
            file_names,
            vec!["aarecords__0.json.gz", "aarecords__1.json.gz"]
        );

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn rejects_non_data_shard_file_input() {
        let root = unique_temp_dir("reject-file");
        let path = root.join("aarecords__0.alias.json.gz");
        fs::write(&path, b"fixture").unwrap();

        let error = discover_input_shards(&path, None).unwrap_err().to_string();
        assert!(error.contains("input file is not a data shard"));

        let _ = fs::remove_dir_all(root);
    }
}
