use lr_bbs::MailRegistry;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_ID: AtomicU64 = AtomicU64::new(0);

fn fresh_registry() -> MailRegistry {
    let id = TEST_ID.fetch_add(1, Ordering::SeqCst);
    let dir = PathBuf::from(format!("/tmp/lr-bbs-mail-test-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    MailRegistry::new(dir)
}

#[test]
fn test_send_and_list() {
    let reg = fresh_registry();
    let msgno = reg.send("alice", "bob", "Hola Bob", "Que tal?").unwrap();
    assert_eq!(msgno, 1);

    let msgno2 = reg.send("carol", "bob", "Re: Hola", "Bien").unwrap();
    assert_eq!(msgno2, 2);

    let headers = reg.list_headers("bob");
    assert_eq!(headers.len(), 2);
    assert_eq!(headers[0].msgno, 1);
    assert_eq!(headers[0].from, "ALICE");
    assert_eq!(headers[0].subject, "Hola Bob");
    assert_eq!(headers[1].msgno, 2);
    assert_eq!(headers[1].from, "CAROL");
}

#[test]
fn test_get_msg() {
    let reg = fresh_registry();
    reg.send("alice", "bob", "Test", "Line 1\nLine 2").unwrap();

    let msg = reg.get_msg("bob", 1).unwrap();
    assert_eq!(msg.msgno, 1);
    assert_eq!(msg.from, "ALICE");
    assert_eq!(msg.subject, "Test");
    assert_eq!(msg.body, "Line 1\nLine 2");
    assert!(!msg.date.is_empty());
    assert!(!msg.time.is_empty());

    assert!(reg.get_msg("bob", 999).is_none());
    assert!(reg.get_msg("nobody", 1).is_none());
}

#[test]
fn test_count_and_has_mail() {
    let reg = fresh_registry();
    assert!(!reg.has_mail("bob"));
    assert_eq!(reg.count("bob"), 0);

    reg.send("alice", "bob", "Msg 1", "body").unwrap();
    reg.send("alice", "bob", "Msg 2", "body").unwrap();

    assert!(reg.has_mail("bob"));
    assert_eq!(reg.count("bob"), 2);
}

#[test]
fn test_delete_msg() {
    let reg = fresh_registry();
    reg.send("alice", "bob", "Msg 1", "body1").unwrap();
    reg.send("alice", "bob", "Msg 2", "body2").unwrap();
    reg.send("alice", "bob", "Msg 3", "body3").unwrap();

    reg.delete_msg("bob", 2).unwrap();

    assert_eq!(reg.count("bob"), 2);
    assert!(reg.get_msg("bob", 2).is_none());
    let msg1 = reg.get_msg("bob", 1).unwrap();
    assert_eq!(msg1.subject, "Msg 1");
    let msg3 = reg.get_msg("bob", 3).unwrap();
    assert_eq!(msg3.subject, "Msg 3");
}

#[test]
fn test_sequential_msgno() {
    let reg = fresh_registry();
    let n1 = reg.send("alice", "bob", "M1", "b").unwrap();
    let n2 = reg.send("alice", "bob", "M2", "b").unwrap();
    let n3 = reg.send("alice", "bob", "M3", "b").unwrap();
    assert_eq!(n1, 1);
    assert_eq!(n2, 2);
    assert_eq!(n3, 3);
}

#[test]
fn test_independent_mailboxes() {
    let reg = fresh_registry();
    reg.send("alice", "bob", "To Bob", "body").unwrap();
    reg.send("alice", "carol", "To Carol", "body").unwrap();

    assert_eq!(reg.count("bob"), 1);
    assert_eq!(reg.count("carol"), 1);
    assert_eq!(reg.count("alice"), 0);

    let bob_msg = reg.get_msg("bob", 1).unwrap();
    assert_eq!(bob_msg.subject, "To Bob");
    let carol_msg = reg.get_msg("carol", 1).unwrap();
    assert_eq!(carol_msg.subject, "To Carol");
}

#[test]
fn test_persistence() {
    let dir = PathBuf::from("/tmp/lr-bbs-mail-persist-test");
    let _ = std::fs::remove_dir_all(&dir);

    {
        let reg = MailRegistry::new(dir.clone());
        reg.send("alice", "bob", "Persist", "Hello").unwrap();
    }

    {
        let reg = MailRegistry::new(dir.clone());
        assert!(reg.has_mail("bob"));
        assert_eq!(reg.count("bob"), 1);
        let msg = reg.get_msg("bob", 1).unwrap();
        assert_eq!(msg.from, "ALICE");
        assert_eq!(msg.subject, "Persist");
        assert_eq!(msg.body, "Hello");
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_multiline_body() {
    let reg = fresh_registry();
    let body = "Line 1\nLine 2\n\nLine 4";
    reg.send("alice", "bob", "Multi", body).unwrap();
    let msg = reg.get_msg("bob", 1).unwrap();
    assert_eq!(msg.body, body);
}

#[test]
fn test_seq_persistence_across_instances() {
    let dir = PathBuf::from("/tmp/lr-bbs-mail-seq-persist-test");
    let _ = std::fs::remove_dir_all(&dir);

    {
        let reg = MailRegistry::new(dir.clone());
        reg.send("alice", "bob", "M1", "b").unwrap();
        reg.send("alice", "bob", "M2", "b").unwrap();
    }

    {
        let reg = MailRegistry::new(dir.clone());
        // Next msgno should be 3, not 1
        let n = reg.send("alice", "bob", "M3", "b").unwrap();
        assert_eq!(n, 3);
    }

    let _ = std::fs::remove_dir_all(&dir);
}
