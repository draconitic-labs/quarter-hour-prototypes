.PHONY: source-check rust-static native test fixture source-package package clean

source-check:
	python3 scripts/validate_source_handoff.py
	python3 scripts/validate_authority.py
	python3 scripts/static_check_rust.py .
	python3 scripts/validate_sources.py

rust-static:
	python3 scripts/static_check_rust.py .

native:
	cmake -S native -B build/native -DCMAKE_BUILD_TYPE=RelWithDebInfo
	cmake --build build/native -j$$(nproc)

test: native
	ctest --test-dir build/native --output-on-failure
	cargo test --workspace --all-targets

fixture:
	python3 scripts/generate_fixture.py --out fixtures/synthetic.oflow --steps 1400

source-package: source-check
	./scripts/package_source.sh

package: source-package

clean:
	rm -rf build target run dist source-packages __pycache__
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	find . -type f -name '*.pyc' -delete
