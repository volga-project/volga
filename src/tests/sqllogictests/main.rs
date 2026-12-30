mod conversion;
mod volga_db;

use std::path::{Path, PathBuf};

use libtest_mimic::{Arguments, Failed, Trial};
use sqllogictest::{default_normalizer, default_validator, Runner};

use crate::conversion::VolgaColumnType;
use crate::volga_db::{VolgaDb, VolgaSltError};

const TEST_FILES_DIR: &str = "src/tests/sqllogictests/slt";
const COMPLETE_FLAG: &str = "--complete";
const COMPLETE_ENV: &str = "VOLGA_SLT_COMPLETE";
/// Label set on the runner; `.slt` files can use `skipif volga` / `onlyif volga`.
const ENGINE_LABEL: &str = "volga";

fn main() {
    let (args, complete) = parse_args();
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(TEST_FILES_DIR);

    let mut files = Vec::new();
    collect_slt_files(&root, &mut files);
    files.sort();

    let trials = files
        .into_iter()
        .map(|path| {
            let name = path
                .strip_prefix(&root)
                .expect("slt file is under the test root")
                .to_string_lossy()
                .replace('\\', "/");
            Trial::test(name.clone(), move || run_file(path, name, complete))
        })
        .collect();

    libtest_mimic::run(&args, trials).exit();
}

/// Strip runner-specific flags before handing the rest to libtest-mimic.
fn parse_args() -> (Arguments, bool) {
    let mut complete = std::env::var_os(COMPLETE_ENV).is_some_and(|v| v != "0" && v != "false");
    let filtered: Vec<String> = std::env::args()
        .filter(|a| {
            if a == COMPLETE_FLAG {
                complete = true;
                false
            } else {
                true
            }
        })
        .collect();
    (Arguments::from_iter(filtered), complete)
}

fn collect_slt_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("failed to read test dir {}: {e}", dir.display()));
    for entry in entries {
        let path = entry.expect("readable dir entry").path();
        if path.is_dir() {
            collect_slt_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "slt") {
            out.push(path);
        }
    }
}

fn strict_column_validator(actual: &Vec<VolgaColumnType>, expected: &Vec<VolgaColumnType>) -> bool {
    actual == expected
}

fn run_file(path: PathBuf, name: String, complete: bool) -> Result<(), Failed> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;

    rt.block_on(async move {
        let mut runner = Runner::new(move || {
            let name = name.clone();
            async move { Ok::<_, VolgaSltError>(VolgaDb::new(name)) }
        });
        runner.add_label(ENGINE_LABEL);
        runner.with_column_validator(strict_column_validator);

        if complete {
            runner
                .update_test_file(
                    &path,
                    " ",
                    default_validator,
                    default_normalizer,
                    strict_column_validator,
                )
                .await
                .map_err(|e| Failed::from(format!("failed to complete {}: {e}", path.display())))
        } else {
            runner
                .run_file_async(&path)
                .await
                .map_err(|e| Failed::from(e.display(false)))
        }
    })
}
