use lr_bbs::{UserRegistry, CAT_SYSOP};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_ID: AtomicU64 = AtomicU64::new(0);

fn fresh_registry() -> UserRegistry {
    let id = TEST_ID.fetch_add(1, Ordering::SeqCst);
    let dir = PathBuf::from(format!("/tmp/lr-bbs-user-test-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    UserRegistry::new(dir)
}

#[test]
fn test_create_and_verify() {
    let reg = fresh_registry();
    assert!(!reg.exists("alice"));
    let num = reg.create("alice", "secret").unwrap();
    assert_eq!(num, 1);
    assert!(reg.exists("alice"));
    assert!(reg.exists("ALICE"));
    assert!(reg.exists("Alice"));
    assert!(reg.verify("alice", "secret"));
    assert!(reg.verify("ALICE", "SECRET"));
    assert!(!reg.verify("alice", "wrong"));
    assert!(!reg.verify("bob", "secret"));
}

#[test]
fn test_duplicate_create_fails() {
    let reg = fresh_registry();
    reg.create("bob", "pass1").unwrap();
    assert!(reg.create("bob", "pass2").is_err());
    assert!(reg.create("BOB", "pass3").is_err());
}

#[test]
fn test_sequential_usernumbers() {
    let reg = fresh_registry();
    let n1 = reg.create("user1", "p").unwrap();
    let n2 = reg.create("user2", "p").unwrap();
    let n3 = reg.create("user3", "p").unwrap();
    assert_eq!(n1, 1);
    assert_eq!(n2, 2);
    assert_eq!(n3, 3);
}

#[test]
fn test_get_and_update() {
    let reg = fresh_registry();
    reg.create("carol", "pass").unwrap();
    let mut rec = reg.get("carol").unwrap();
    assert_eq!(rec.username, "CAROL");
    assert_eq!(rec.password, "PASS");
    assert_eq!(rec.categoria, 0);
    assert!(!rec.is_sysop());

    rec.nombre = "Carol Smith".to_string();
    rec.categoria = CAT_SYSOP;
    reg.update(&rec).unwrap();

    let rec2 = reg.get("carol").unwrap();
    assert_eq!(rec2.nombre, "Carol Smith");
    assert_eq!(rec2.categoria, CAT_SYSOP);
    assert!(rec2.is_sysop());
}

#[test]
fn test_set_password() {
    let reg = fresh_registry();
    reg.create("dave", "oldpass").unwrap();
    assert!(reg.verify("dave", "oldpass"));
    assert!(!reg.verify("dave", "newpass"));

    reg.set_password("dave", "newpass").unwrap();
    assert!(!reg.verify("dave", "oldpass"));
    assert!(reg.verify("dave", "newpass"));
}

#[test]
fn test_touch_login() {
    let reg = fresh_registry();
    reg.create("eve", "pass").unwrap();
    let rec = reg.get("eve").unwrap();
    assert_eq!(rec.login_count, 0);
    assert_eq!(rec.last_login, 0);

    reg.touch_login("eve");
    let rec2 = reg.get("eve").unwrap();
    assert_eq!(rec2.login_count, 1);
    assert!(rec2.last_login > 0);

    reg.touch_login("eve");
    let rec3 = reg.get("eve").unwrap();
    assert_eq!(rec3.login_count, 2);
}

#[test]
fn test_is_sysop() {
    let reg = fresh_registry();
    reg.create("admin", "pass").unwrap();
    assert!(!reg.is_sysop("admin"));

    let mut rec = reg.get("admin").unwrap();
    rec.categoria = CAT_SYSOP;
    reg.update(&rec).unwrap();
    assert!(reg.is_sysop("admin"));
}

#[test]
fn test_list_all() {
    let reg = fresh_registry();
    assert_eq!(reg.count(), 0);
    reg.create("u1", "p").unwrap();
    reg.create("u2", "p").unwrap();
    reg.create("u3", "p").unwrap();
    assert_eq!(reg.count(), 3);

    let list = reg.list_all();
    assert_eq!(list.len(), 3);
    assert_eq!(list[0].username, "U1");
    assert_eq!(list[1].username, "U2");
    assert_eq!(list[2].username, "U3");
}

#[test]
fn test_get_by_number() {
    let reg = fresh_registry();
    let n = reg.create("frank", "pass").unwrap();
    let rec = reg.get_by_number(n).unwrap();
    assert_eq!(rec.username, "FRANK");
    assert_eq!(rec.usernumber, n);
    assert!(reg.get_by_number(999).is_none());
}

#[test]
fn test_persistence() {
    let dir = PathBuf::from("/tmp/lr-bbs-user-persist-test");
    let _ = std::fs::remove_dir_all(&dir);

    {
        let reg = UserRegistry::new(dir.clone());
        reg.create("persist", "mypass").unwrap();
        let mut rec = reg.get("persist").unwrap();
        rec.nombre = "Persistent User".to_string();
        reg.update(&rec).unwrap();
    }

    {
        let reg = UserRegistry::new(dir.clone());
        assert!(reg.exists("persist"));
        assert!(reg.verify("persist", "mypass"));
        let rec = reg.get("persist").unwrap();
        assert_eq!(rec.nombre, "Persistent User");
        assert_eq!(rec.usernumber, 1);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_case_insensitive() {
    let reg = fresh_registry();
    reg.create("TestUser", "pass").unwrap();
    assert!(reg.exists("testuser"));
    assert!(reg.exists("TESTUSER"));
    assert!(reg.verify("testuser", "PASS"));
    let rec = reg.get("TESTUSER").unwrap();
    assert_eq!(rec.username, "TESTUSER");
}
