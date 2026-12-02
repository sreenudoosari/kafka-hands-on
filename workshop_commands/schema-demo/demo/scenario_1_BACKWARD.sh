# =====================================================================
#  SCHEMA REGISTRY - BACKWARD COMPATIBILITY
#  New schema can read OLD messages (new consumer, old data)
#  Upgrade order: consumers first, then producers
#
#  Current schema (latest version): User with name, address, user_id,
#  city (default), country (default), phone (NO default)
#  Run in Git Bash from this folder. Nothing is registered: these are checks only.
# =====================================================================

# 0. (optional) see the current schema
curl -s http://localhost:8081/subjects/users-avro-value/versions/latest

# 1. set the mode to BACKWARD
curl -X PUT http://localhost:8081/config/users-avro-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d '{"compatibility": "BACKWARD"}'
#    expected: {"compatibility":"BACKWARD"}

# 2. test: Remove field 'phone'
curl -X POST "http://localhost:8081/compatibility/subjects/users-avro-value/versions/latest?verbose=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d @2_remove_phone.json
#    expected: {"is_compatible":true}
#    why: new consumer reads an old message containing 'phone' -> simply ignores it

# 3. test: Add field 'email' WITHOUT default
curl -X POST "http://localhost:8081/compatibility/subjects/users-avro-value/versions/latest?verbose=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d @1_add_email_no_default.json
#    expected: {"is_compatible":false, "messages":[...reason...]}
#    why: new consumer reads an old message: 'email' is missing and has no default -> cannot build the record

# last. put the default mode back
curl -X PUT http://localhost:8081/config/users-avro-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" -d '{"compatibility": "BACKWARD"}'
