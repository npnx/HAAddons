ARG BUILD_FROM
FROM ${BUILD_FROM}

RUN apk add --no-cache python3 py3-pip jq

WORKDIR /app
COPY requirements.txt run.sh app.py ./
RUN pip3 install --no-cache-dir --break-system-packages -r requirements.txt \
    && chmod a+x /app/run.sh

CMD [ "/app/run.sh" ]
