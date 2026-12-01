use rocksdb::{DBCompressionType, Options, DB};
use teloxide::{
    dispatching::dialogue::{
        serializer::{Bincode, Cbor, Json},
        DialogueKey, Serializer, Storage, StorageKeys,
    },
    types::{BusinessConnectionId, ChatId},
};
use teloxide_rocksdb::{RocksDbStorage, RocksDbStorageError};

use std::{
    collections::HashSet,
    fmt::{Debug, Display},
    path::Path,
    sync::{Arc, Barrier, OnceLock},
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
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(1).into()).await.unwrap(), None);
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(11).into()).await.unwrap(), None);
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(256).into()).await.unwrap(), None);

    Arc::clone(&storage).update_dialogue(ChatId(1).into(), "ABC".to_owned()).await.unwrap();
    Arc::clone(&storage).update_dialogue(ChatId(11).into(), "DEF".to_owned()).await.unwrap();
    Arc::clone(&storage).update_dialogue(ChatId(256).into(), "GHI".to_owned()).await.unwrap();

    assert_eq!(
        Arc::clone(&storage).get_dialogue(ChatId(1).into()).await.unwrap(),
        Some("ABC".to_owned())
    );
    assert_eq!(
        Arc::clone(&storage).get_dialogue(ChatId(11).into()).await.unwrap(),
        Some("DEF".to_owned())
    );
    assert_eq!(
        Arc::clone(&storage).get_dialogue(ChatId(256).into()).await.unwrap(),
        Some("GHI".to_owned())
    );

    Arc::clone(&storage).remove_dialogue(ChatId(1).into()).await.unwrap();
    Arc::clone(&storage).remove_dialogue(ChatId(11).into()).await.unwrap();
    Arc::clone(&storage).remove_dialogue(ChatId(256).into()).await.unwrap();

    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(1).into()).await.unwrap(), None);
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(11).into()).await.unwrap(), None);
    assert_eq!(Arc::clone(&storage).get_dialogue(ChatId(256).into()).await.unwrap(), None);

    // Check that a try to remove a non-existing dialogue results in an error.
    assert!(matches!(
        Arc::clone(&storage).remove_dialogue(ChatId(1).into()).await.unwrap_err(),
        RocksDbStorageError::DialogueNotFound
    ));
}

async fn open<S>(path: &Path, serializer: S) -> Arc<RocksDbStorage<S>> {
    RocksDbStorage::open(path.to_str().unwrap(), serializer, None).await.unwrap()
}

#[tokio::test]
async fn reopens_and_lists_ordinary_and_business_dialogues() {
    let dir = tempfile::tempdir().unwrap();
    let chat_id = ChatId(-1_001_234_567_890);
    let ordinary = DialogueKey::from(chat_id);
    let business = DialogueKey::business(chat_id, BusinessConnectionId("connection-é".to_owned()));
    let other = DialogueKey::business(chat_id, BusinessConnectionId(String::new()));
    let storage = open(dir.path(), Json).await;
    assert!(storage.clone().keys().await.unwrap().is_empty());
    storage.clone().update_dialogue(ordinary.clone(), "group".to_owned()).await.unwrap();
    storage.clone().update_dialogue(business.clone(), "business".to_owned()).await.unwrap();
    storage.clone().update_dialogue(other.clone(), "other".to_owned()).await.unwrap();
    drop(storage);

    let storage = open(dir.path(), Json).await;
    assert_eq!(
        Storage::<Dialogue>::get_dialogue(storage.clone(), ordinary.clone()).await.unwrap(),
        Some("group".to_owned())
    );
    assert_eq!(
        Storage::<Dialogue>::get_dialogue(storage.clone(), business.clone()).await.unwrap(),
        Some("business".to_owned())
    );
    let expected = HashSet::from([ordinary.clone(), business.clone(), other.clone()]);
    assert_eq!(storage.clone().keys().await.unwrap(), expected);
    assert_eq!(StorageKeys::keys(storage.clone()).await.unwrap(), expected);
    Storage::<Dialogue>::remove_dialogue(storage.clone(), business).await.unwrap();
    assert_eq!(storage.keys().await.unwrap(), HashSet::from([ordinary, other]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_one_concurrent_remove_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let storage = open(dir.path(), Json).await;
    let id = DialogueKey::from(ChatId(-42));
    storage.clone().update_dialogue(id.clone(), "value".to_owned()).await.unwrap();

    let results = futures::future::join_all(
        (0..16).map(|_| Storage::<Dialogue>::remove_dialogue(storage.clone(), id.clone())),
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
async fn reads_legacy_and_business_raw_key_formats() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    tokio::task::spawn_blocking(move || {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_compression_type(DBCompressionType::Lz4);
        let db = DB::open(&opts, path).unwrap();
        // -256 as a signed 64-bit little-endian key; a JSON string as the value.
        db.put([0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff], br#""legacy""#).unwrap();
        db.put(b"\x01\x00\xff\xff\xff\xff\xff\xff\xffconnection", br#""business""#).unwrap();
        db.flush().unwrap();
    })
    .await
    .unwrap();

    let storage = open(dir.path(), Json).await;
    let ordinary = DialogueKey::from(ChatId(-256));
    let business =
        DialogueKey::business(ChatId(-256), BusinessConnectionId("connection".to_owned()));
    assert_eq!(
        storage.clone().keys().await.unwrap(),
        HashSet::from([ordinary.clone(), business.clone()])
    );
    assert_eq!(
        Storage::<Dialogue>::get_dialogue(storage.clone(), ordinary).await.unwrap(),
        Some("legacy".to_owned())
    );
    assert_eq!(
        Storage::<Dialogue>::get_dialogue(storage, business).await.unwrap(),
        Some("business".to_owned())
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
        StorageKeys::keys(storage).await,
        Err(RocksDbStorageError::InvalidKeyLength(3))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_initializers_return_the_same_stored_value() {
    let dir = tempfile::tempdir().unwrap();
    let storage = open(dir.path(), Json).await;
    let key = DialogueKey::from(ChatId(5));
    let (left, right) = tokio::join!(
        storage.clone().get_or_insert_dialogue(key.clone(), || "left".to_owned(), false),
        storage.clone().get_or_insert_dialogue(key.clone(), || "right".to_owned(), false),
    );
    let stored = left.unwrap();
    assert_eq!(right.unwrap(), stored);
    assert_eq!(storage.get_dialogue(key).await.unwrap(), Some(stored));
}

#[tokio::test]
async fn resets_only_incompatible_values_when_enabled() {
    let dir = tempfile::tempdir().unwrap();
    let storage = open(dir.path(), Json).await;
    let key = DialogueKey::from(ChatId(42));
    let default = || "reset".to_owned();
    storage.clone().update_dialogue(key.clone(), 17u32).await.unwrap();
    let result = storage.clone().get_or_insert_dialogue(key.clone(), default, false).await;
    assert!(matches!(result, Err(RocksDbStorageError::SerdeError(_))));
    assert_eq!(Storage::<u32>::get_dialogue(storage.clone(), key.clone()).await.unwrap(), Some(17));
    assert_eq!(
        storage.clone().get_or_insert_dialogue(key.clone(), default, true).await.unwrap(),
        "reset"
    );
    assert_eq!(
        Storage::<Dialogue>::get_dialogue(storage, key).await.unwrap().as_deref(),
        Some("reset")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reset_does_not_overwrite_a_concurrent_update() {
    static GATES: OnceLock<(Barrier, Barrier)> = OnceLock::new();
    let (entered, resume) = GATES.get_or_init(|| (Barrier::new(2), Barrier::new(2)));
    let dir = tempfile::tempdir().unwrap();
    let storage = open(dir.path(), Json).await;
    let key = DialogueKey::from(ChatId(42));
    storage.clone().update_dialogue(key.clone(), 17u32).await.unwrap();

    let reset = tokio::spawn(storage.clone().get_or_insert_dialogue(
        key.clone(),
        || {
            let (entered, resume) = GATES.get().unwrap();
            entered.wait();
            resume.wait();
            "reset".to_owned()
        },
        true,
    ));
    tokio::task::spawn_blocking(move || entered.wait()).await.unwrap();
    let update = storage.clone().update_dialogue(key.clone(), "updated".to_owned()).await;
    tokio::task::spawn_blocking(move || resume.wait()).await.unwrap();
    update.unwrap();
    assert_eq!(reset.await.unwrap().unwrap(), "updated");
    assert_eq!(
        Storage::<Dialogue>::get_dialogue(storage, key).await.unwrap().as_deref(),
        Some("updated")
    );
}
