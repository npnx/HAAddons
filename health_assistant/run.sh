#!/usr/bin/with-contenv bashio

CONFIG_PATH=/data/options.json
export CONVERSATION_AGENT=$(jq --raw-output '.conversation_agent' "$CONFIG_PATH")
export HR_ENTITY=$(jq --raw-output '.hr_entity' "$CONFIG_PATH")

bashio::log.info "Starting Health Assistant with agent ${CONVERSATION_AGENT} and HR entity ${HR_ENTITY}..."
exec python3 /app/app.py
