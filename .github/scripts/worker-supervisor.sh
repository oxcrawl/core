# Forward ECS shutdown to the worker while retaining bounded startup retries.
stopping=0
child=
stop() {
  stopping=1
  if [ -n "$child" ]; then kill -TERM "$child" 2>/dev/null || true; fi
}
trap stop TERM INT
attempt=0
while [ "$attempt" -lt 90 ] && [ "$stopping" -eq 0 ]; do
  "$@" &
  child=$!
  if [ "$stopping" -eq 1 ]; then kill -TERM "$child" 2>/dev/null || true; fi
  status=0
  wait "$child" || status=$?
  if [ "$stopping" -eq 1 ]; then
    wait "$child" || true
    exit 0
  fi
  child=
  if [ "$status" -eq 0 ]; then exit 0; fi
  attempt=$((attempt+1))
  sleep 2 &
  child=$!
  if [ "$stopping" -eq 1 ]; then kill -TERM "$child" 2>/dev/null || true; fi
  wait "$child" || true
  child=
done
if [ "$stopping" -eq 1 ]; then exit 0; fi
exit 1
