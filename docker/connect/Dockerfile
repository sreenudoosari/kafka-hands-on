FROM confluentinc/cp-kafka-connect:8.1.0

RUN confluent-hub install --no-prompt confluentinc/kafka-connect-elasticsearch:15.0.2

ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"

EXPOSE 8083
