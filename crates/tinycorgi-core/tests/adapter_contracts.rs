//! S2.2 runner-adapter contracts (`INV-05`, `INV-06`).

use std::collections::BTreeMap;
use std::path::Path;

use tinycorgi_core::adapters::{
    AdapterCapabilities, FORBIDDEN_ENV_VARS, InspectedCommand, RunnerKind,
    inspect_command_with_env, shape_command,
};

fn to_vec(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

fn inspect(program: &str, args: &[&str]) -> InspectedCommand {
    inspect_command_with_env(Path::new(program), &to_vec(args), &|_| None)
}

fn inspect_with_env(program: &str, args: &[&str], vars: &[(&str, &str)]) -> InspectedCommand {
    let vars = vars
        .iter()
        .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
        .collect::<BTreeMap<_, _>>();
    inspect_command_with_env(Path::new(program), &to_vec(args), &|name| {
        vars.get(name).cloned()
    })
}

fn shape(inspected: &InspectedCommand, args: &[&str], workers: u32) -> Vec<String> {
    shape_command(
        inspected,
        &to_vec(args),
        workers,
        "tc_contract",
        AdapterCapabilities::default(),
    )
    .args
}

fn shaped(
    inspected: &InspectedCommand,
    args: &[&str],
    workers: u32,
    caps: AdapterCapabilities,
) -> tinycorgi_core::adapters::ShapedCommand {
    shape_command(inspected, &to_vec(args), workers, "tc_contract", caps)
}

#[test]
fn all_7_adapters_explicit_flag_precedence() {
    // Cargo: explicit -j wins; test-thread control never escapes the `--` separator.
    let cargo = inspect("cargo", &["test", "-j", "6", "--", "--test-threads=6"]);
    assert_eq!(cargo.runner, RunnerKind::Cargo);
    assert_eq!(cargo.explicit_workers, Some(6));
    assert_eq!(
        shape(&cargo, &["test", "-j", "6", "--", "--test-threads=6"], 3),
        to_vec(&["test", "-j", "6", "--", "--test-threads=6"])
    );

    // Nextest: both invocation forms and explicit --test-threads are preserved.
    for (program, args) in [
        ("cargo", vec!["nextest", "run", "--test-threads", "5"]),
        ("cargo-nextest", vec!["run", "--test-threads=5"]),
    ] {
        let inspected = inspect(program, &args);
        assert_eq!(inspected.runner, RunnerKind::Nextest);
        assert_eq!(inspected.explicit_workers, Some(5));
        assert_eq!(shape(&inspected, &args, 8), args);
    }

    // Pytest: numeric count wins over the lease allocation.
    let pytest = inspect("pytest", &["-n", "4", "tests/"]);
    assert_eq!(pytest.runner, RunnerKind::Pytest);
    assert_eq!(pytest.explicit_workers, Some(4));
    assert_eq!(
        shape(&pytest, &["-n", "4", "tests/"], 8),
        to_vec(&["-n", "4", "tests/"])
    );

    // Jest: -w and --runInBand are explicit serial controls.
    let jest = inspect("jest", &["-w", "3"]);
    assert_eq!(jest.runner, RunnerKind::Jest);
    assert_eq!(jest.explicit_workers, Some(3));
    assert_eq!(shape(&jest, &["-w", "3"], 8), to_vec(&["-w", "3"]));

    let jest_serial = inspect("jest", &["--runInBand"]);
    assert_eq!(jest_serial.explicit_workers, Some(1));
    assert_eq!(
        shape(&jest_serial, &["--runInBand"], 8),
        to_vec(&["--runInBand"])
    );

    // Vitest: explicit --maxWorkers wins.
    let vitest = inspect("vitest", &["run", "--maxWorkers", "2"]);
    assert_eq!(vitest.runner, RunnerKind::Vitest);
    assert_eq!(vitest.explicit_workers, Some(2));
    assert_eq!(
        shape(&vitest, &["run", "--maxWorkers", "2"], 8),
        to_vec(&["run", "--maxWorkers", "2"])
    );

    // Go: explicit -p / -parallel are preserved and no GOMAXPROCS is introduced.
    let go = inspect("go", &["test", "-p", "2", "-parallel=1", "./..."]);
    assert_eq!(go.runner, RunnerKind::Go);
    assert_eq!(go.explicit_workers, Some(1));
    let go_shaped = shaped(
        &go,
        &["test", "-p", "2", "-parallel=1", "./..."],
        8,
        AdapterCapabilities::default(),
    );
    assert_eq!(
        go_shaped.args,
        to_vec(&["test", "-p", "2", "-parallel=1", "./..."])
    );
    assert!(!go_shaped.env_overrides.contains_key("GOMAXPROCS"));

    // Go build/test/install accept the injected -p; only go test gets -parallel.
    assert_eq!(
        shape(
            &inspect("go", &["build", "./cmd/app"]),
            &["build", "./cmd/app"],
            3
        ),
        to_vec(&["build", "-p", "3", "./cmd/app"])
    );
    assert_eq!(
        shape(
            &inspect("go", &["install", "./cmd/app"]),
            &["install", "./cmd/app"],
            3
        ),
        to_vec(&["install", "-p", "3", "./cmd/app"])
    );
    assert_eq!(
        shape(&inspect("go", &["test", "./..."]), &["test", "./..."], 3),
        to_vec(&["test", "-p", "3", "./...", "-parallel", "3"])
    );

    // Generic: never reshaped.
    let generic = inspect("make", &["test"]);
    assert_eq!(generic.runner, RunnerKind::Generic);
    assert_eq!(shape(&generic, &["test"], 8), to_vec(&["test"]));
}

#[test]
fn forbidden_env_vars_never_set() {
    let cases: &[(&str, &[&str])] = &[
        ("cargo", &["test"]),
        ("cargo", &["nextest", "run"]),
        ("cargo-nextest", &["run"]),
        ("pytest", &["tests/"]),
        ("jest", &["--coverage"]),
        ("vitest", &["run"]),
        ("go", &["test", "./..."]),
        ("make", &["test"]),
    ];
    for (program, args) in cases {
        let inspected = inspect(program, args);
        let shaped = shaped(&inspected, args, 4, AdapterCapabilities::default());
        for forbidden in FORBIDDEN_ENV_VARS {
            assert!(
                !shaped.env_overrides.contains_key(*forbidden),
                "{forbidden} must never be set for {program}"
            );
        }
    }
}

#[test]
fn passthrough_detection() {
    for (program, args) in [
        ("cargo", vec!["fmt", "--all"]),
        ("cargo", vec!["metadata", "--format-version", "1"]),
        ("cargo", vec!["nextest", "list"]),
        ("cargo-nextest", vec!["show-config"]),
        ("pytest", vec!["--collect-only"]),
        ("pytest", vec!["--co", "tests/"]),
        ("jest", vec!["--listTests"]),
        ("jest", vec!["--showConfig"]),
        ("vitest", vec!["--version"]),
        ("go", vec!["version"]),
        ("go", vec!["mod", "tidy"]),
    ] {
        assert!(
            inspect(program, &args).passthrough,
            "{program} {args:?} must bypass lease shaping"
        );
    }

    for (program, args) in [
        ("cargo", vec!["test"]),
        ("cargo", vec!["nextest", "run"]),
        ("pytest", vec!["tests/"]),
        ("jest", vec![]),
        ("vitest", vec!["run"]),
        ("go", vec!["test", "./..."]),
        ("make", vec!["test"]),
    ] {
        assert!(
            !inspect(program, &args).passthrough,
            "{program} {args:?} must be managed"
        );
    }
}

#[test]
fn version_aware_vitest_flags() {
    // Vitest 3 and 4 both accept the flattened --maxWorkers spelling.
    let inspected = inspect("vitest", &["run"]);
    let shaped = shaped(&inspected, &["run"], 3, AdapterCapabilities::default());
    assert_eq!(shaped.args, to_vec(&["run", "--maxWorkers=3"]));
    assert!(shaped.args.iter().all(|arg| !arg.contains("poolOptions")));

    // A legacy explicit v3 control still wins and is never rewritten to the v4 spelling.
    let legacy = inspect("vitest", &["run", "--poolOptions.threads.maxThreads=2"]);
    assert_eq!(legacy.explicit_workers, Some(2));
    assert_eq!(
        shape(&legacy, &["run", "--poolOptions.threads.maxThreads=2"], 8),
        to_vec(&["run", "--poolOptions.threads.maxThreads=2"])
    );
}

#[test]
fn pytest_testmon_xdist_warning() {
    let inspected = inspect("pytest", &["--testmon", "tests/"]);
    let with_warning = shaped(
        &inspected,
        &["--testmon", "tests/"],
        4,
        AdapterCapabilities {
            pytest_xdist_available: true,
        },
    );
    assert_eq!(
        with_warning.args,
        to_vec(&["--testmon", "tests/", "-n", "auto"])
    );
    assert_eq!(
        with_warning
            .env_overrides
            .get("PYTEST_XDIST_AUTO_NUM_WORKERS"),
        Some(&"4".to_string())
    );
    assert_eq!(with_warning.warnings.len(), 1);
    assert!(with_warning.warnings[0].contains("pytest-testmon with xdist"));

    let isolated = inspect("pytest", &["--testmon", "--dist=loadfile", "tests/"]);
    let isolated_shape = shaped(
        &isolated,
        &["--testmon", "--dist=loadfile", "tests/"],
        4,
        AdapterCapabilities {
            pytest_xdist_available: true,
        },
    );
    assert_eq!(isolated_shape.warnings, [] as [String; 0]);

    let serial = inspect("pytest", &["--testmon", "-n", "0", "tests/"]);
    let serial_shape = shaped(
        &serial,
        &["--testmon", "-n", "0", "tests/"],
        4,
        AdapterCapabilities {
            pytest_xdist_available: true,
        },
    );
    assert_eq!(serial_shape.warnings, [] as [String; 0]);
}

#[test]
fn pytest_auto_selector_is_bounded_by_the_lease() {
    let args = ["-n", "auto", "tests/"];
    let inspected = inspect("pytest", &args);
    assert_eq!(inspected.explicit_workers, None);
    assert!(inspected.worker_control_present);
    let shaped = shaped(
        &inspected,
        &args,
        3,
        AdapterCapabilities {
            pytest_xdist_available: true,
        },
    );
    assert_eq!(shaped.args, to_vec(&args));
    assert_eq!(
        shaped.env_overrides.get("PYTEST_XDIST_AUTO_NUM_WORKERS"),
        Some(&"3".to_string())
    );
}

#[test]
fn go_and_jest_shaping_stops_at_the_option_separator() {
    let go_args = ["test", "./...", "--", "-test.v", "-p", "9"];
    let go = inspect("go", &go_args);
    let shaped = shape(&go, &go_args, 3);
    assert_eq!(
        shaped,
        to_vec(&[
            "test",
            "-p",
            "3",
            "./...",
            "-parallel",
            "3",
            "--",
            "-test.v",
            "-p",
            "9"
        ])
    );

    let jest_args = ["--", "--maxWorkers=9", "src/unit.test.ts"];
    let jest = inspect("jest", &jest_args);
    let shaped = shape(&jest, &jest_args, 3);
    assert_eq!(
        shaped,
        to_vec(&["--maxWorkers=3", "--", "--maxWorkers=9", "src/unit.test.ts"])
    );
}

#[test]
fn go_shaping_keeps_test_binary_arguments_after_dash_args() {
    let args = ["test", "./...", "-args", "-parallel", "99"];
    let inspected = inspect("go", &args);
    assert_eq!(inspected.explicit_workers, None);
    assert_eq!(
        shape(&inspected, &args, 3),
        to_vec(&[
            "test",
            "-p",
            "3",
            "./...",
            "-parallel",
            "3",
            "-args",
            "-parallel",
            "99"
        ])
    );

    let explicit = ["test", "./...", "-args", "-test.parallel=2"];
    let inspected = inspect("go", &explicit);
    assert_eq!(inspected.explicit_workers, Some(2));
    assert_eq!(shape(&inspected, &explicit, 3), to_vec(&explicit));
}

#[test]
fn worker_environment_controls_win_over_shaping() {
    let cargo = inspect_with_env("cargo", &["test"], &[("CARGO_BUILD_JOBS", "2")]);
    assert_eq!(cargo.explicit_workers, Some(2));
    assert_eq!(shape(&cargo, &["test"], 8), to_vec(&["test"]));

    let go = inspect_with_env("go", &["test", "./..."], &[("GOFLAGS", "-p=2")]);
    assert_eq!(go.explicit_workers, Some(2));
    assert_eq!(
        shape(&go, &["test", "./..."], 8),
        to_vec(&["test", "./..."])
    );
}
