use rocksdb::{DBCompressionType, Options, DB};
use teloxide::{
    dispatching::dialogue::{
        serializer::{Bincode, Cbor, Json},
        Serializer, Storage, StorageKeysError,
    },
    types::ChatId,
};
use teloxide_rocksdb::{RocksDbStorage, RocksDbStorageError};

use std::{
    collections::HashSet,
    fmt::{Debug, Display},
    path::Path,
    sync::Arc,
};

#[tokio::test(flavor = "multi_thread")]
async fn test_rocksdb_json() {
    test_rocksdb(Json).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rocksdb_bincode() {
    test_rocksdb(Bincode).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rocksdb_cbor() {
    test_rocksdb(Cbor).await;
}

type Dialogue = String;

async fn test_rocksdb<S>(serializer: S)
where
    S: Send + Sync + Serializer<Dialogue> + 'static,
    <S as Serializer<Dialogue>>::Error: Debug + Display,
{
    let dir = tempfile::tempdir().unwrap();
    let storage = open(dir.path(), serializer).await;
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(1)).await.unwrap(), None);
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(11)).await.unwrap(), None);
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(256)).await.unwrap(), None);

    Arc::clone(&storage).update_dialogue(ChatId(1), "ABC".to_owned()).await.unwrap();
    Arc::clone(&storage).update_dialogue(ChatId(11), "DEF".to_owned()).await.unwrap();
    Arc::clone(&storage).update_dialogue(ChatId(256), "GHI".to_owned()).await.unwrap();

    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(1)).await.unwrap(), Some("ABC".to_owned()));
    assert_eq!(
        Arc::clone(&storage).get_dialogue(ChatId(11)).await.unwrap(),
        Some("DEF".to_owned())
    );
    assert_eq!(
        Arc::clone(&storage).get_dialogue(ChatId(256)).await.unwrap(),
        Some("GHI".to_owned())
    );

    Arc::clone(&storage).remove_dialogue(ChatId(1)).await.unwrap();
    Arc::clone(&storage).remove_dialogue(ChatId(11)).await.unwrap();
    Arc::clone(&storage).remove_dialogue(ChatId(256)).await.unwrap();

    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(1)).await.unwrap(), None);
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(11)).await.unwrap(), None);
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(256)).await.unwrap(), None);

    // Check that a try to remove a non-existing dialogue results in an error.
    assert!(matches!(
        Arc::clone(&storage).remove_dialogue(ChatId(1)).await.unwrap_err(),
        RocksDbStorageError::DialogueNotFound
    ));
}

async fn open<S>(path: &Path, serializer: S) -> Arc<RocksDbStorage<S>> {
    RocksDbStorage::open(path.to_str().unwrap(), serializer, None).await.unwrap()
}

#[tokio::test]
async fn reopens_dialogues_and_lists_signed_chat_ids() {
    let dir = tempfile::tempdir().unwrap();
    let negative = ChatId(-1_001_234_567_890);
    let positive = ChatId(42);
    let storage = open(dir.path(), Json).await;
    assert!(storage.clone().keys().await.unwrap().is_empty());
    storage.clone().update_dialogue(negative, "group".to_owned()).await.unwrap();
    storage.clone().update_dialogue(positive, "private".to_owned()).await.unwrap();
    drop(storage);

    let storage = open(dir.path(), Json).await;
    assert_eq!(
        Storage::<Dialogue>::get_dialogue(storage.clone(), negative).await.unwrap(),
        Some("group".to_owned())
    );
    let expected = HashSet::from([negative, positive]);
    assert_eq!(storage.clone().keys().await.unwrap(), expected);
    assert_eq!(Storage::<Dialogue>::keys(storage.clone()).await.unwrap(), expected);
    Storage::<Dialogue>::remove_dialogue(storage.clone(), negative).await.unwrap();
    assert_eq!(storage.keys().await.unwrap(), HashSet::from([positive]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_one_concurrent_remove_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let storage = open(dir.path(), Json).await;
    let id = ChatId(-42);
    storage.clone().update_dialogue(id, "value".to_owned()).await.unwrap();

    let results = futures::future::join_all(
        (0..16).map(|_| Storage::<Dialogue>::remove_dialogue(storage.clone(), id)),
    )
    .await;
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert!(results
        .into_iter()
        .filter_map(Result::err)
        .all(|err| matches!(err, RocksDbStorageError::DialogueNotFound)));
    assert!(storage.keys().await.unwrap().is_empty());
}

#[tokio::test]
async fn reads_legacy_raw_key_and_value_format() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    tokio::task::spawn_blocking(move || {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_compression_type(DBCompressionType::Lz4);
        let db = DB::open(&opts, path).unwrap();
        // -256 as a signed 64-bit little-endian key; a JSON string as the value.
        db.put([0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff], br#""legacy""#).unwrap();
        db.flush().unwrap();
    })
    .await
    .unwrap();

    let storage = open(dir.path(), Json).await;
    assert_eq!(storage.clone().keys().await.unwrap(), HashSet::from([ChatId(-256)]));
    assert_eq!(
        Storage::<Dialogue>::get_dialogue(storage, ChatId(-256)).await.unwrap(),
        Some("legacy".to_owned())
    );
}

#[tokio::test]
async fn rejects_malformed_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    tokio::task::spawn_blocking(move || {
        let db = DB::open_default(path).unwrap();
        db.put(b"bad", br#""value""#).unwrap();
    })
    .await
    .unwrap();

    let storage = open(dir.path(), Json).await;
    assert!(matches!(storage.clone().keys().await, Err(RocksDbStorageError::InvalidKeyLength(3))));
    assert!(matches!(
        Storage::<Dialogue>::keys(storage).await,
        Err(StorageKeysError::Backend(RocksDbStorageError::InvalidKeyLength(3)))
    ));
}
