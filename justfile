cargo := `command -v cargo 2>/dev/null || echo "$HOME/.cargo/bin/cargo"`

build:
    {{cargo}} build --release

testdata:
    #!/bin/bash
    command -v aws >/dev/null 2>&1 || (echo "aws CLI is required to download testdata" >&2; exit 1)
    aws s3 cp --recursive --only-show-errors s3://asr-load/testdata ./testdata
