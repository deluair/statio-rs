fn main() {
    let mut build = cc::Build::new();
    for dir in ["vendor/readstat", "vendor/readstat/sas"] {
        println!("cargo:rerun-if-changed={dir}");
        for entry in std::fs::read_dir(dir).unwrap() {
            let file = entry.unwrap().path();
            if file.extension().is_some_and(|s| s == "c") {
                build.file(file);
            }
        }
    }
    build.warnings(false).compile("statio_sas");
}
