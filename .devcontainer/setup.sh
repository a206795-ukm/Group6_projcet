#!/usr/bin/env bash
# Runs once when the codespace is created (about 5-8 minutes).
set -e
pip install --upgrade pip
pip install torch --index-url https://download.pytorch.org/whl/cpu   # CPU-only build, avoids a 2 GB GPU download
pip install -r requirements.txt
[ -f .env ] || cp .env.example .env

# Auto-generate a random PII_SALT when missing or still using the default placeholder
python3 - <<'PY_EOF'
import re, secrets
from pathlib import Path

env_path = Path(".env")
text = env_path.read_text(encoding="utf-8") if env_path.exists() else ""
m = re.search(r"^PII_SALT=(.*)$", text, flags=re.MULTILINE)
if not m or not m.group(1).strip() or "replace_with" in m.group(1):
    new_line = f"PII_SALT={secrets.token_hex(32)}"
    if m:
        text = re.sub(r"^PII_SALT=.*$", new_line, text, count=1, flags=re.MULTILINE)
    else:
        sep = "" if (not text or text.endswith("\n")) else "\n"
        text = f"{text}{sep}{new_line}\n"
    env_path.write_text(text, encoding="utf-8")
    print("[setup] Generated random PII_SALT in .env")
else:
    print("[setup] Keeping existing custom PII_SALT in .env")
PY_EOF

mkdir -p data/raw/people_pack data/lake/bronze data/lake/silver data/lake/quarantine data/lake/gold
echo "Setup complete. Run: python --version && docker --version"
