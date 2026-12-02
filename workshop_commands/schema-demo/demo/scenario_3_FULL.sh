# =====================================================================
#  SCHEMA REGISTRY - FULL COMPATIBILITY
#  Both directions: new reads old AND old reads new
#  Upgrade order: any order
#
#  Current schema (latest version): User with name, address, user_id,
#  city (default), country (default), phone (NO default)
#  Run in Git Bash from this folder. Nothing is registered: these are checks only.
# =====================================================================

# 0. (optional) see the current schema
curl -s http://localhost:8081/subjects/users-avro-value/versions/latest

# 1. set the mode to FULL
curl -X PUT http://localhost:8081/config/users-avro-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d '{"compatibility": "FULL"}'
#    expected: {"compatibility":"FULL"}

# 2. test: Add field 'email' WITHOUT default
curl -X POST "http://localhost:8081/compatibility/subjects/users-avro-value/versions/latest?verbose=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d @1_add_email_no_default.json
#    expected: {"is_compatible":false, "messages":[...reason...]}
#    why: fails in the backward direction (new consumer, old data: no default)

# 3. test: Remove field 'phone'
curl -X POST "http://localhost:8081/compatibility/subjects/users-avro-value/versions/latest?verbose=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d @2_remove_phone.json
#    expected: {"is_compatible":false, "messages":[...reason...]}
#    why: fails in the forward direction (old consumer, new data: phone has no default)

# 4. test: Add field 'email' WITH default ""
curl -X POST "http://localhost:8081/compatibility/subjects/users-avro-value/versions/latest?verbose=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d @3_add_email_with_default.json
#    expected: {"is_compatible":true}
#    why: old consumer ignores 'email'; new consumer uses "" when 'email' is missing

# last. put the default mode back
curl -X PUT http://localhost:8081/config/users-avro-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d '{"compatibility": "BACKWARD"}'
