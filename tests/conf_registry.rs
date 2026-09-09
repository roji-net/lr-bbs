use lr_bbs::ConfRegistry;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_ID: AtomicU64 = AtomicU64::new(0);

fn fresh_registry() -> ConfRegistry {
    let id = TEST_ID.fetch_add(1, Ordering::SeqCst);
    let dir = PathBuf::from(format!("/tmp/lr-bbs-conf-test-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    ConfRegistry::new(dir)
}

#[test]
fn test_create_and_list_areas() {
    let reg = fresh_registry();
    assert!(!reg.area_exists("general"));
    reg.create_area("general").unwrap();
    assert!(reg.area_exists("general"));
    reg.create_area("sistemas").unwrap();
    let areas = reg.list_areas();
    assert_eq!(areas, vec!["general", "sistemas"]);
}

#[test]
fn test_add_and_get_msg() {
    let reg = fresh_registry();
    let msgno = reg
        .add_msg("general", "APR", "Re: Test", "Hola mundo\nSegunda linea")
        .unwrap();
    assert_eq!(msgno, 1);

    let msgno2 = reg
        .add_msg("general", "BOB", "Otro tema", "Contenido")
        .unwrap();
    assert_eq!(msgno2, 2);

    let msg = reg.get_msg("general", 1).unwrap();
    assert_eq!(msg.msgno, 1);
    assert_eq!(msg.from, "APR");
    assert_eq!(msg.subject, "Re: Test");
    assert_eq!(msg.body, "Hola mundo\nSegunda linea");
    assert!(!msg.date.is_empty());
    assert!(!msg.time.is_empty());

    let msg2 = reg.get_msg("general", 2).unwrap();
    assert_eq!(msg2.from, "BOB");
    assert_eq!(msg2.subject, "Otro tema");
}

#[test]
fn test_count_msgs() {
    let reg = fresh_registry();
    assert_eq!(reg.count_msgs("general"), 0);
    reg.add_msg("general", "A", "T1", "body1").unwrap();
    reg.add_msg("general", "B", "T2", "body2").unwrap();
    reg.add_msg("general", "C", "T3", "body3").unwrap();
    assert_eq!(reg.count_msgs("general"), 3);
}

#[test]
fn test_list_headers() {
    let reg = fresh_registry();
    reg.add_msg("general", "APR", "Tema 1", "body").unwrap();
    reg.add_msg("general", "BOB", "Tema 2", "body").unwrap();
    reg.add_msg("general", "CAR", "Tema 3", "body").unwrap();

    let hdrs = reg.list_headers("general", 1, 0);
    assert_eq!(hdrs.len(), 3);
    assert_eq!(hdrs[0].from, "APR");
    assert_eq!(hdrs[0].subject, "Tema 1");
    assert_eq!(hdrs[1].from, "BOB");
    assert_eq!(hdrs[2].from, "CAR");

    // Range
    let hdrs = reg.list_headers("general", 2, 3);
    assert_eq!(hdrs.len(), 2);
    assert_eq!(hdrs[0].msgno, 2);
    assert_eq!(hdrs[1].msgno, 3);
}

#[test]
fn test_delete_msg() {
    let reg = fresh_registry();
    reg.add_msg("general", "A", "T1", "body1").unwrap();
    reg.add_msg("general", "B", "T2", "body2").unwrap();
    reg.add_msg("general", "C", "T3", "body3").unwrap();

    reg.delete_msg("general", 2).unwrap();

    // Deleted message should not be retrievable
    assert!(reg.get_msg("general", 2).is_none());

    // But count still includes it (like CS/1's maxmsg)
    assert_eq!(reg.count_msgs("general"), 3);

    // Other messages still work
    let msg1 = reg.get_msg("general", 1).unwrap();
    assert_eq!(msg1.from, "A");
    let msg3 = reg.get_msg("general", 3).unwrap();
    assert_eq!(msg3.from, "C");

    // Listing skips deleted
    let hdrs = reg.list_headers("general", 1, 0);
    assert_eq!(hdrs.len(), 2);
}

#[test]
fn test_per_user_tracking() {
    let reg = fresh_registry();
    reg.add_msg("general", "A", "T1", "body").unwrap();
    reg.add_msg("general", "B", "T2", "body").unwrap();
    reg.add_msg("general", "C", "T3", "body").unwrap();

    // New user has 0 last_read, 3 new
    assert_eq!(reg.get_last_read("alice", "general"), 0);
    assert_eq!(reg.count_new("alice", "general"), 3);

    // Alice reads up to msg 2
    reg.set_last_read("alice", "general", 2);
    assert_eq!(reg.get_last_read("alice", "general"), 2);
    assert_eq!(reg.count_new("alice", "general"), 1);

    // Alice's areas
    let areas = reg.list_user_areas("alice");
    assert_eq!(areas.len(), 1);
    assert_eq!(areas[0].confname, "general");
    assert_eq!(areas[0].lastmsg, 2);

    // Bob joins another area
    reg.add_msg("sistemas", "D", "T4", "body").unwrap();
    reg.set_last_read("bob", "sistemas", 1);

    // list_new for alice
    let new = reg.list_new("alice");
    assert_eq!(new.len(), 1);
    assert_eq!(new[0].0, "general");
    assert_eq!(new[0].1, 1);
}

#[test]
fn test_persistence() {
    let dir = PathBuf::from("/tmp/lr-bbs-conf-persist-test");
    let _ = std::fs::remove_dir_all(&dir);

    // Create registry, add data
    {
        let reg = ConfRegistry::new(dir.clone());
        reg.add_msg("general", "APR", "Test", "Hello\nWorld")
            .unwrap();
        reg.set_last_read("alice", "general", 1);
    }

    // Recreate — data should persist
    {
        let reg = ConfRegistry::new(dir.clone());
        assert!(reg.area_exists("general"));
        assert_eq!(reg.count_msgs("general"), 1);
        let msg = reg.get_msg("general", 1).unwrap();
        assert_eq!(msg.from, "APR");
        assert_eq!(msg.body, "Hello\nWorld");
        assert_eq!(reg.get_last_read("alice", "general"), 1);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_multiline_body() {
    let reg = fresh_registry();
    let body = "Linea 1\nLinea 2\nLinea 3\n\nLinea 5 despues de vacia";
    reg.add_msg("test", "X", "Multi", body).unwrap();
    let msg = reg.get_msg("test", 1).unwrap();
    assert_eq!(msg.body, body);
}

#[test]
fn test_empty_area() {
    let reg = fresh_registry();
    reg.create_area("vacio").unwrap();
    assert_eq!(reg.count_msgs("vacio"), 0);
    assert_eq!(reg.list_headers("vacio", 1, 0).len(), 0);
    assert!(reg.get_msg("vacio", 1).is_none());
}
