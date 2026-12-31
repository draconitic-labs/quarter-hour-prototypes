use super::CoreError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreBinding {
    pub engine_id: &'static str,
    pub constitution_sha256: &'static str,
    pub qualification_sha256: &'static str,
    pub fixture_sha256: &'static str,
    pub production_language: &'static str,
}

const RUST: &str = "Rust";
const RUST_ARCHIVAL_CPP: &str = "Rust executable-leg controller; preserved DOGE Aggressive C/C++ surface is archival qualification only";

pub const BINDINGS: [CoreBinding; 14] = [
    CoreBinding {
        engine_id: "btc-latency-rescue",
        constitution_sha256: "5e9c80c5362a620289556b7fdd9246ade6d8f3c86813f5ebb175f5331eab33ed",
        qualification_sha256: "6720ea2c0300c49f11453374b1e0a1774949dbc1009b2b33b833e18de682edcb",
        fixture_sha256: "e36970ec29f1327799af46cab8bd14770dfee84d676231f3f74c03714fdf92ea",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "btc-incremental-state",
        constitution_sha256: "fa925c9601858dbb421a23927c9cf28c679698b65af16706cb3caded1c907502",
        qualification_sha256: "1253f2179d40cea260f936bd03d58645c9b28830e446489f367bac4edd5a214f",
        fixture_sha256: "465eac2b5f06faede54a7e121f70bd976d278374441598fe0c4bad5eff8b28a5",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "btc-dual-clock",
        constitution_sha256: "ede1bf59345418621ba985b48ed851271feb5dc51c49b67d3fb028ee9b858fb2",
        qualification_sha256: "b9e1674c02d13a30fc23e8464aa9bbed791874480ac103bc4efff62166e7315e",
        fixture_sha256: "045dfd8ddd8e6a02e979ea8a7e1fcfa3ede5d480c4ab244f05704cb59243991a",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "btc-execution-owner",
        constitution_sha256: "5a45b502184e5ef9495f33ee4cc0de255ef81b0c8270ceb3f14c1b65837d4ec6",
        qualification_sha256: "ec40d8ed8fe09f29b96f79dcb0b7e6be9925edbd63eff7b0b8684e644effdf7b",
        fixture_sha256: "73cb76908915fabf5bf3267223e5dd364bd448b61eb2baec42e66be4acb9d49a",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "btc-family-fusion",
        constitution_sha256: "d1d0b58328e18b8f04a1d9ca95605c1b8d8ef9adb9a3d5d5cb915dd24e941540",
        qualification_sha256: "bfa3ba666a08c0651dbc9ee4337d33848813ebadcc4ff46de1e4ad4551ba1a71",
        fixture_sha256: "f2c42ce5c5a32bdaf3d1a2c01ea3670a4070a6a350e503d1474f60bacc4d27f3",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "btc-odds-catchup",
        constitution_sha256: "8f24b808594d9b6271fc4b30bbaf76e75e5ca5e23eb8337a07aac2fd1dc8bc8b",
        qualification_sha256: "056cb0ea59e2721c0b7691264efcc8093ccf30c5d5105fe2191909e45f187fe7",
        fixture_sha256: "d1a368bf04487953edc5aa0e023a57f5244e44367336461a5e93c8907b071d14",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "btc-reference-dislocation",
        constitution_sha256: "a1cbc58834f2a751601d47a59750742c9f61e23c46d3c37e271f2313d172e6e4",
        qualification_sha256: "ca7eb870e332793c5342bfbbd1bb78f5760ea11da85c53ac8e4cdb7506969a1a",
        fixture_sha256: "a9d5c8cf69be87ff449150e0f21b743d920bbe71fd6644d57e0c495a60bc6f5f",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "doge-lean-forecaster",
        constitution_sha256: "af094d8b7761267c6cff537784d738446869209de5829fc5510f8c60e432cde8",
        qualification_sha256: "31713b1167798979f56a108eb5024e3ad73d43dda9ddf4fd0a959bde3e947822",
        fixture_sha256: "1c7795c5668e65a581962220cc764e8448532e76749dc0a0663e8eff88dce7ea",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "doge-aggressive-extremum",
        constitution_sha256: "0675f003ee84f43f4d1763f8e6c97b739c280b21635c23b72827ec9b9c4f4d21",
        qualification_sha256: "2924db4f773e7184a418e3be08334c476112137ad3bd6d4b0da8050711df910a",
        fixture_sha256: "89b0f11700a220bc832d3ef04ef3d59b17c583d2c0952cfe72ecb9a43c7eb079",
        production_language: RUST_ARCHIVAL_CPP,
    },
    CoreBinding {
        engine_id: "sol-corrected-transfer",
        constitution_sha256: "7c3ecaf5aeba8383ff6c1db05e3c5daebdffe6bb01ffd520ae9a5ee930e8229c",
        qualification_sha256: "6a31b85ed38e27f8268e2232e502efd0ff5ab1ec80c81d91f7edfbb2dca69c2c",
        fixture_sha256: "028710d813ac039ab4d37398ab5f5484b1fc0d17f6c2d202ada6b9ef4b57f208",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "sol-hybrid-slot",
        constitution_sha256: "a8025b1d1df8f81710f60df400f894ceb051e3cc3999b89a556eeb2a6db6ce89",
        qualification_sha256: "3adaaf8010f118374a86eb9871c6d8142226242a2afe0883be8a5c9d97096911",
        fixture_sha256: "3bf753b89225f163560c4edac479130833e8c5b9c963fca95940d0b2ecd03554",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "sol-liquidity-graph",
        constitution_sha256: "e4fb16d7b0a6771d69d58227f1439510a88d7375619fc9c6c4852a7fd7e27017",
        qualification_sha256: "9d2370259d45abb44c5b7e9e96c858b346ce2bfcd1d95ef861cd3581a31bb592",
        fixture_sha256: "338c19595007b4db0f4fa1c08900862f801afc4ed20079ec68f6077583f42a2b",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "sol-flow-exhaustion",
        constitution_sha256: "4e52bae50a7a340495f9fd8ec4056dc133babe6de25644f12299f569ed10201d",
        qualification_sha256: "4985ac1070f63ba43687a8b8e3e9449c09f7340bc04ca253fae0d80a2c7540b3",
        fixture_sha256: "d831ef31d869a6921ec1cc4476eb4fcd63c0f084364ebd2436ec28829890b42f",
        production_language: RUST,
    },
    CoreBinding {
        engine_id: "sol-oracle-imitation",
        constitution_sha256: "cee86cf4b9444d083095f2f7e234f7a40ef320fdfdd61e2b8b6ed45371285d21",
        qualification_sha256: "3fba444f1cb9a85418ede9d2dffcb9e1b1b13f82387494c9c59b3351aa900ee4",
        fixture_sha256: "cceb40c1be76bfbb2178fa72e75a408cc18d405c32c80668310c97b6ae158200",
        production_language: RUST,
    },
];

#[must_use]
pub const fn bindings() -> &'static [CoreBinding; 14] {
    &BINDINGS
}

pub fn binding(engine_id: &str) -> Result<&'static CoreBinding, CoreError> {
    BINDINGS
        .iter()
        .find(|item| item.engine_id == engine_id)
        .ok_or(CoreError::InvalidNumericDomain)
}
