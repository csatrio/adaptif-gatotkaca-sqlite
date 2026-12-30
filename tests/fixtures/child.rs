//! A test that runs in a process of its own: what it guards against ends the process, and with it every other test.

/// Set in the child.
const CHILD: &str = "GK_TEST_CHILD";

/// `true` in the child process, which is to run the test. `false` in the test itself, once the child has run it and
/// passed. `test` is the test's path: `concat!(module_path!(), "::name")`.
pub fn in_child(test: &str) -> bool {
    if std::env::var_os(CHILD).is_some() {
        return true;
    }
    // The harness names a test without the crate.
    let (_, name) = test.split_once("::").expect("a path with its crate");
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success(),
        "the child ended with {:?}\n{said}\n{}",
        child.status,
        String::from_utf8_lossy(&child.stderr)
    );
    // A name that matches no test passes too.
    assert!(said.contains("1 passed"), "no test is named {name}: {said}");
    false
}
