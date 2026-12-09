#!/usr/bin/with-contenv bashio

CONFIG_PATH=/data/options.json

CONVERSATION_AGENT=$(jq --raw-output '.conversation_agent // "conversation.home_assistant"' "$CONFIG_PATH")
HR_ENTITY=$(jq --raw-output '.hr_entity // "sensor.pixel_watch_heart_rate"' "$CONFIG_PATH")
WORKOUT_TOGGLE_ENTITY=$(jq --raw-output '.workout_toggle_entity // "input_boolean.workout_active"' "$CONFIG_PATH")

export CONVERSATION_AGENT
export HR_ENTITY
export WORKOUT_TOGGLE_ENTITY

bashio::log.info "Starting Health Assistant (agent=${CONVERSATION_AGENT}, hr=${HR_ENTITY})..."
exec uvicorn app:app --app-dir /app --host 0.0.0.0 --port 8099
