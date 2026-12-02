# =====================================================================
#  SCHEMA REGISTRY - FORWARD COMPATIBILITY
#  Old schema can read NEW messages (old consumer, new data)
#  Upgrade order: producers first, then consumers
#
#  Current schema (latest version): User with name, address, user_id,
#  city (default), country (default), phone (NO default)
#  Run in Git Bash from this folder. Nothing is registered: these are checks only.
# =====================================================================

# 0. (optional) see the current schema
curl -s http://localhost:8081/subjects/users-avro-value/versions/latest

# 1. set the mode to FORWARD
curl -X PUT http://localhost:8081/config/users-avro-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d '{"compatibility": "FORWARD"}'
#    expected: {"compatibility":"FORWARD"}

# 2. test: Add field 'email' WITHOUT default
curl -X POST "http://localhost:8081/compatibility/subjects/users-avro-value/versions/latest?verbose=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d @1_add_email_no_default.json
#    expected: {"is_compatible":true}
#    why: old consumer reads a new message containing 'email' -> simply ignores it

# 3. test: Remove field 'phone'
curl -X POST "http://localhost:8081/compatibility/subjects/users-avro-value/versions/latest?verbose=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d @2_remove_phone.json
#    expected: {"is_compatible":false, "messages":[...reason...]}
#    why: old consumer reads a new message: 'phone' is missing and has no default in the old schema

# last. put the default mode back
curl -X PUT http://localhost:8081/config/users-avro-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d '{"compatibility": "BACKWARD"}'
