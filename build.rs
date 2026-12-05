//! Tells the binary which commit it was built from, for the panel to say.

fn main() {
    commit();
}

/// The commit built, short, `+` after it if there were changes not
/// committed yet: CORESPLITTER_COMMIT if given (a build without the
/// repository, as in a container), else what git says; nothing without
/// either.
fn commit() {
    println!("cargo:rerun-if-env-changed=CORESPLITTER_COMMIT");
    let given = std::env::var("CORESPLITTER_COMMIT")
        .ok()
        .filter(|c| !c.is_empty());
    let commit = given.or_else(|| {
        let git = |args: &[&str]| {
            std::process::Command::new("git")
                .args(args)
                .output()
                .ok()
                .filter(|out| out.status.success())
                .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_owned())
        };
        let head = git(&["rev-parse", "--short=7", "HEAD"])?;
        let dirty =
            git(&["status", "--porcelain", "--untracked-files=no"]).is_some_and(|s| !s.is_empty());
        // A new commit, or a file changed, builds again.
        if let Some(dir) = git(&["rev-parse", "--git-dir"]) {
            println!("cargo:rerun-if-changed={dir}/HEAD");
            println!("cargo:rerun-if-changed={dir}/index");
            if let Some(head_ref) = git(&["symbolic-ref", "-q", "HEAD"]) {
                println!("cargo:rerun-if-changed={dir}/{head_ref}");
            }
        }
        Some(if dirty { format!("{head}+") } else { head })
    });
    if let Some(commit) = commit {
        println!("cargo:rustc-env=CORESPLITTER_COMMIT={commit}");
    }
}
