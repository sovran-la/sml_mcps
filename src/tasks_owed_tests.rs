//! [`TaskStore::owed`]: what a requestor is still owed, which is what a
//! draining daemon keeps a connection open for.

use super::*;

fn store() -> TaskStore {
    TaskStore::new(TaskConfig::default())
}

fn value() -> TaskOutcome {
    TaskOutcome::Value(serde_json::json!({ "ok": true }))
}

#[test]
fn an_empty_store_owes_nothing() {
    assert_eq!(store().owed().unwrap(), 0);
}

#[test]
fn a_running_task_is_owed() {
    let store = store();
    store.create(None, None).unwrap();
    assert_eq!(store.owed().unwrap(), 1);
}

#[test]
fn a_finished_task_is_owed_until_its_result_is_collected() {
    let store = store();
    let (task, _) = store.create(None, None).unwrap();
    store
        .finish(&task.task_id, TaskStatus::Completed, value())
        .unwrap();
    assert_eq!(store.owed().unwrap(), 1, "finished, not fetched");

    // Polling the status is not collecting the result.
    store.get(&task.task_id, None).unwrap();
    assert_eq!(store.owed().unwrap(), 1);

    store.try_result(&task.task_id, None).unwrap().unwrap();
    assert_eq!(store.owed().unwrap(), 0, "fetched");
    assert!(
        !store.is_empty().unwrap(),
        "the record itself stays for its TTL, for a client that asks again"
    );
}

#[test]
fn a_failed_task_is_owed_its_error_too() {
    let store = store();
    let (task, _) = store.create(None, None).unwrap();
    store
        .finish(
            &task.task_id,
            TaskStatus::Failed,
            TaskOutcome::Error(JsonRpcError::internal_error("no")),
        )
        .unwrap();
    assert_eq!(store.owed().unwrap(), 1);

    store.await_result(&task.task_id, None, None).unwrap();
    assert_eq!(store.owed().unwrap(), 0);
}

#[test]
fn asking_for_a_running_tasks_result_collects_nothing() {
    let store = store();
    let (task, _) = store.create(None, None).unwrap();
    assert!(store.try_result(&task.task_id, None).unwrap().is_none());
    store
        .finish(&task.task_id, TaskStatus::Completed, value())
        .unwrap();
    assert_eq!(store.owed().unwrap(), 1);
}

#[test]
fn a_cancelled_task_is_not_owed() {
    let store = store();
    let (task, _) = store.create(None, None).unwrap();
    store.cancel(&task.task_id, None).unwrap();
    assert_eq!(store.owed().unwrap(), 0);
}

#[test]
fn an_expired_result_is_not_owed() {
    let store = store();
    let (task, _) = store.create(Some(0), None).unwrap();
    store
        .finish(&task.task_id, TaskStatus::Completed, value())
        .unwrap();
    assert_eq!(store.owed().unwrap(), 0);
}

#[test]
fn each_task_is_counted_on_its_own() {
    let store = store();
    let (done, _) = store.create(None, None).unwrap();
    let (fetched, _) = store.create(None, None).unwrap();
    store.create(None, None).unwrap();
    for id in [&done.task_id, &fetched.task_id] {
        store.finish(id, TaskStatus::Completed, value()).unwrap();
    }
    store.try_result(&fetched.task_id, None).unwrap();

    assert_eq!(store.owed().unwrap(), 2, "one running, one unfetched");
}
