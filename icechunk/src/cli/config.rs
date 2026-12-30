//! CLI configuration file parsing.

use std::{collections::HashMap, path::PathBuf, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::config::{
    AzureCredentials, GcsCredentials, RepositoryConfig, S3Credentials, S3Options,
};

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct RepoLocation {
    pub bucket: String,
    pub prefix: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct AzureRepoLocation {
    pub account: String,
    pub container: String,
    pub prefix: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum RepositoryDefinition {
    LocalFileSystem {
        path: PathBuf,
        config: RepositoryConfig,
    },
    S3 {
        location: RepoLocation,
        object_store_config: S3Options,
        credentials: S3Credentials,
        config: RepositoryConfig,
    },
    Tigris {
        location: RepoLocation,
        object_store_config: S3Options,
        credentials: S3Credentials,
        config: RepositoryConfig,
    },
    Azure {
        location: AzureRepoLocation,
        object_store_config: HashMap<String, String>,
        credentials: AzureCredentials,
        config: RepositoryConfig,
    },
    GCS {
        location: RepoLocation,
        object_store_config: HashMap<String, String>,
        credentials: GcsCredentials,
        config: RepositoryConfig,
    },
}

impl RepositoryDefinition {
    pub fn get_config(&self) -> &RepositoryConfig {
        match self {
            RepositoryDefinition::LocalFileSystem { config, .. }
            | RepositoryDefinition::S3 { config, .. }
            | RepositoryDefinition::Tigris { config, .. }
            | RepositoryDefinition::Azure { config, .. }
            | RepositoryDefinition::GCS { config, .. } => config,
        }
    }
}

#[derive(Debug, Hash, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct RepositoryAlias(pub String);

impl FromStr for RepositoryAlias {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(RepositoryAlias(s.to_string()))
    }
}

#[derive(Debug, Serialize, Deserialize, Default, Clone)]
pub struct CliConfig {
    pub repos: HashMap<RepositoryAlias, RepositoryDefinition>,
}

#[cfg(test)]
mod tests {
    use std::env::temp_dir;
    use std::fs;

    use crate::{
        config::{AzureStaticCredentials, S3Options},
        yaml,
    };

    use super::*;

    #[icechunk_macros::test]
    fn test_serialization() {
        let location = RepoLocation {
            bucket: "my-bucket".to_string(),
            prefix: Some("my-prefix".to_string()),
        };
        let object_store_config = S3Options::default().with_region("us-west-2");
        let credentials = S3Credentials::FromEnv;
        let repo_config = RepositoryConfig::default();

        let repo_def = RepositoryDefinition::S3 {
            location,
            object_store_config,
            credentials,
            config: repo_config,
        };

        let mut _repos = CliConfig { repos: HashMap::new() };

        let alias = RepositoryAlias("my-repo".to_string());
        _repos.repos.insert(alias.clone(), repo_def);

        // Assert: serde round-trip
        let serialized = yaml::to_string(&_repos).unwrap();
        let deserialized: CliConfig = yaml::from_slice(serialized.as_bytes()).unwrap();
        assert!(matches!(deserialized, _repos));

        // Assert: file round-trip
        let path = temp_dir().join("test_serialization.yaml");
        fs::write(&path, serialized).unwrap();
        let deserialized: CliConfig = yaml::from_slice(&fs::read(path).unwrap()).unwrap();
        assert!(matches!(deserialized, _repos));
    }

    #[icechunk_macros::test]
    fn test_reads_config_written_by_2_6_1() {
        let config: CliConfig = yaml::from_slice(
            br#"repos:
  my-repo: !Azure
    location:
      account: account
      container: '0123'
      prefix: null
    object_store_config:
      allow_http: off
    credentials:
      az_credential_type: static
      az_static_credential_type: access_key
      __field0: 'a+/=: #'
    config:
      inline_chunk_threshold_bytes: 512
      get_partial_values_concurrency: null
      compression: null
      max_concurrent_requests: null
      max_concurrent_decodes: null
      caching: null
      storage: null
      virtual_chunk_containers: {}
      manifest: null
      previous_file: null
      repo_update_retries: null
      num_updates_per_repo_info_file: null
"#,
        )
        .unwrap();

        let expected = CliConfig {
            repos: HashMap::from([(
                RepositoryAlias("my-repo".to_string()),
                RepositoryDefinition::Azure {
                    location: AzureRepoLocation {
                        account: "account".to_string(),
                        container: "0123".to_string(),
                        prefix: None,
                    },
                    object_store_config: HashMap::from([(
                        "allow_http".to_string(),
                        "off".to_string(),
                    )]),
                    credentials: AzureCredentials::Static(
                        AzureStaticCredentials::AccessKey("a+/=: #".to_string()),
                    ),
                    config: RepositoryConfig {
                        inline_chunk_threshold_bytes: Some(512),
                        virtual_chunk_containers: Some(HashMap::new()),
                        ..Default::default()
                    },
                },
            )]),
        };
        assert_eq!(
            serde_json::to_value(&config).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );

        let serialized = yaml::to_string(&expected).unwrap();
        assert!(serialized.starts_with("repos:\n  my-repo: !Azure\n    location:\n"));
        let roundtrip: CliConfig = yaml::from_slice(serialized.as_bytes()).unwrap();
        assert_eq!(
            serde_json::to_value(&roundtrip).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
    }
}
