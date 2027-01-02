#[cfg(test)]
mod tests {
    use crate::network::admin_server::MyAdminService;
    use crate::proto::admin_service_server::AdminService;
    use crate::proto::{FarcasterNetwork, RetryFnameRequest, RetryOnchainEventsRequest};
    use crate::storage;
    use crate::storage::db::RocksDB;
    use crate::storage::store::block_engine::BlockStores;
    use crate::storage::store::node_local_state::LocalStateStore;
    use crate::storage::store::test_helper::statsd_client;
    use crate::storage::trie::merkle_trie::MerkleTrie;
    use base64::Engine;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::{broadcast, mpsc};
    use tonic::{Code, Request};

    fn service(dir: &tempfile::TempDir) -> MyAdminService {
        let db = RocksDB::new(dir.path().join("a.db").to_str().unwrap());
        db.open().unwrap();
        let db = Arc::new(db);

        MyAdminService::new(
            "admin:secret".to_string(),
            mpsc::channel(1).0,
            broadcast::channel(1).0,
            broadcast::channel(1).0,
            HashMap::new(),
            BlockStores::new(
                db.clone(),
                MerkleTrie::new().unwrap(),
                FarcasterNetwork::Mainnet,
            ),
            storage::db::snapshot::Config::default(),
            FarcasterNetwork::Mainnet,
            statsd_client(),
            LocalStateStore::new(db),
        )
    }

    fn with_auth<T>(message: T) -> Request<T> {
        let token = base64::engine::general_purpose::STANDARD.encode("admin:secret");
        let mut request = Request::new(message);
        request
            .metadata_mut()
            .insert("authorization", format!("Basic {}", token).parse().unwrap());
        request
    }

    #[tokio::test]
    async fn retry_rpcs_require_authentication() {
        let dir = tempfile::TempDir::new().unwrap();
        let service = service(&dir);
        let onchain = RetryOnchainEventsRequest { kind: None };
        let fname = RetryFnameRequest { kind: None };

        let err = service
            .retry_onchain_events(Request::new(onchain.clone()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
        let err = service
            .retry_fname_events(Request::new(fname.clone()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);

        assert!(service
            .retry_onchain_events(with_auth(onchain))
            .await
            .is_ok());
        assert!(service.retry_fname_events(with_auth(fname)).await.is_ok());
    }
}
