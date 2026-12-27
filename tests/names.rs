use lr_bbs::{
    ConfRegistry, MailRegistry, UserRegistry, valid_area_name, valid_channel_name, valid_username,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_ID: AtomicU64 = AtomicU64::new(0);

fn fresh_dir(prefix: &str) -> PathBuf {
    let id = TEST_ID.fetch_add(1, Ordering::SeqCst);
    let dir = PathBuf::from(format!("/tmp/lr-bbs-{prefix}-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn accepts_plain_names() {
    assert!(valid_username("alice"));
    assert!(valid_username("LUAR"));
    assert!(valid_username("user_1"));
    assert!(valid_username("a-b"));
    assert!(valid_area_name("general"));
    assert!(valid_channel_name("dsc"));
}

#[test]
fn rejects_path_and_empty_names() {
    for name in [
        "", ".", "..", "../x", "a/b", "a\\b", "a b", "nombre!", "a.b",
    ] {
        assert!(!valid_username(name), "{name}");
        assert!(!valid_area_name(name), "{name}");
        assert!(!valid_channel_name(name), "{name}");
    }
    let long = "a".repeat(65);
    assert!(!valid_username(&long));
}

#[test]
fn registries_refuse_unsafe_names() {
    let users = UserRegistry::new(fresh_dir("user-names"));
    assert!(users.create("../x", "pass").is_err());
    assert!(!users.exists("../x"));
    assert!(!users.verify("a/b", "pass"));
    assert!(users.get("..").is_none());

    let mail = MailRegistry::new(fresh_dir("mail-names"));
    assert!(mail.send("alice", "../bob", "Tema", "Hola").is_err());
    assert!(mail.list_headers("../bob").is_empty());
    assert!(!mail.has_mail("a/b"));

    let conf = ConfRegistry::new(fresh_dir("conf-names"));
    assert!(conf.create_area("../etc").is_err());
    assert!(!conf.area_exists("../etc"));
    assert_eq!(conf.count_msgs("a/b"), 0);
    assert!(conf.get_msg("..", 1).is_none());
}
