use std::{fs, path::Path};

use kalshi_hype_dual_momentum_bot::repository_guard::{
    validate_no_production_risk_constants, validate_reference_reuse, RepositoryGuardError,
    ReuseCategory, ReuseProvenance,
};

fn visit_files(path: &Path, callback: &mut impl FnMut(&Path)) {
    if path.is_file() {
        callback(path);
        return;
    }
    for entry in fs::read_dir(path).expect("repository path must be readable") {
        let entry = entry.expect("directory entry must be readable");
        visit_files(&entry.path(), callback);
    }
}

#[test]
fn active_production_tree_contains_no_embedded_capital_or_sizing_doctrine() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for relative in ["src", "config"] {
        visit_files(&root.join(relative), &mut |path| {
            if matches!(
                path.extension().and_then(|value| value.to_str()),
                Some("rs" | "toml")
            ) {
                let text = fs::read_to_string(path).expect("production source must be UTF-8");
                validate_no_production_risk_constants(path, &text)
                    .unwrap_or_else(|error| panic!("{error}"));
            }
        });
    }
}

#[test]
fn deliberate_production_cap_is_rejected() {
    let name = ["operator_", "position_limit"].concat();
    let fixture = format!("{name} = 2.0\n");
    assert!(matches!(
        validate_no_production_risk_constants(Path::new("config/production.toml"), &fixture),
        Err(RepositoryGuardError::ProductionRiskConstant(_))
    ));
}

#[test]
fn reference_bot_non_ui_reuse_fails_while_ui_reuse_passes() {
    let hash = "a".repeat(64);
    let forbidden = ReuseProvenance {
        source_path: "/home/example/Bitcoinprototypeupdate4/src/strategy.rs".into(),
        destination_path: "src/strategy.rs".into(),
        category: ReuseCategory::Strategy,
        source_sha256: hash.clone(),
        notes: "deliberate rejection fixture".into(),
    };
    assert!(matches!(
        validate_reference_reuse(&[forbidden]),
        Err(RepositoryGuardError::ForbiddenReferenceReuse(_))
    ));

    let allowed = ReuseProvenance {
        source_path: "/home/example/SolanaBot/ui/theme.css".into(),
        destination_path: "ui/theme.css".into(),
        category: ReuseCategory::UiPresentation,
        source_sha256: hash,
        notes: "declared presentation-only fixture".into(),
    };
    validate_reference_reuse(&[allowed]).expect("declared UI-only reuse must be allowed");
}
