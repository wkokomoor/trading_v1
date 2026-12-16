#!/usr/bin/env bash
# Create the Cloud SQL user or change its password, with the password read from stdin.
# It goes to the Cloud SQL Admin API in a request body, never as a command-line argument:
# gcloud records every command's arguments in ~/.config/gcloud/logs, which is how an earlier
# version of setup.sh leaked the password into those logs.
#   printf '%s' "$password" | deploy/set-db-password.sh
set -euo pipefail
cd "$(dirname "$0")/.."
source deploy/env.sh

password="$(cat)"
[[ ${#password} -ge 16 ]] || { echo "refusing: password shorter than 16 characters"; exit 1; }
token="$(gcloud auth print-access-token)"
api="https://sqladmin.googleapis.com/v1/projects/$PROJECT/instances/$SQL_INSTANCE/users"
body="$(.venv/bin/python -c 'import json,sys; print(json.dumps({"name": sys.argv[1], "password": sys.stdin.read().rstrip("\n")}))' "$DB_USER" <<<"$password")"
unset password

exists="$(curl -sS -H "Authorization: Bearer $token" "$api" |
  .venv/bin/python -c "import json,sys; print(any(u['name']=='$DB_USER' for u in json.load(sys.stdin).get('items',[])))")"
if [[ "$exists" == "True" ]]; then
  op="$(curl -sS -X PUT -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
    "$api?name=$DB_USER" --data-binary @- <<<"$body")"
else
  op="$(curl -sS -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
    "$api" --data-binary @- <<<"$body")"
fi
unset body
.venv/bin/python -c "import json,sys; d=json.load(sys.stdin); sys.exit(f'Cloud SQL API error: {d[\"error\"][\"message\"]}') if 'error' in d else print(f'password set for user $DB_USER (operation {d.get(\"name\",\"?\")})')" <<<"$op"
