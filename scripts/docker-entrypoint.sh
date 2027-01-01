#!/bin/sh
# Apply pending migrations, then exec the gateway (or the Railway start command).
# Production keeps AUTO_MIGRATE=false in the Go process (config.Validate forbids
# in-process migrate), so nothing created the federation schema and every query
# failed while /ready stayed green. Same arrangement as iag-dms and iag-mes.
set -eu
/app/migrate
if [ "$#" -eq 0 ]; then
  exec /app/federation-gateway
fi
exec "$@"
