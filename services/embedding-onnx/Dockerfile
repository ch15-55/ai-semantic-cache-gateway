# syntax=docker/dockerfile:1
FROM python:3.12-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir --only-binary=:all: onnxruntime==1.31.0 numpy==2.4.4 tokenizers==0.23.3
COPY server.py bge.sha256 /app/
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/bin/sh", "-ec", "sha256sum --strict --check \"${ROUTECACHE_EMBEDDING_SHA256:-/app/bge.sha256}\"; exec python -B /app/server.py --model-name \"${ROUTECACHE_EMBEDDING_MODEL_NAME:-BAAI/bge-small-zh-v1.5}\" \"$@\"", "embedding-onnx"]

FROM runtime AS e5
USER root
ARG HF_ENDPOINT=https://huggingface.co
ARG E5_REVISION=761b726dd34fb83930e26aab4e9ac3899aa1fa78
ADD --checksum=sha256:4d24e2bc01a447951524466ef533e52944bf48509e6552810bcee1a2711cb02c \
    ${HF_ENDPOINT}/Xenova/multilingual-e5-small/resolve/${E5_REVISION}/onnx/model_int8.onnx /opt/e5/model_int8.onnx
ADD --checksum=sha256:0b44a9d7b51c3c62626640cda0e2c2f70fdacdc25bbbd68038369d14ebdf4c39 \
    ${HF_ENDPOINT}/Xenova/multilingual-e5-small/resolve/${E5_REVISION}/tokenizer.json /opt/e5/tokenizer.json
COPY e5.sha256 /app/e5.sha256
RUN chmod 0444 /opt/e5/model_int8.onnx /opt/e5/tokenizer.json
ENV ROUTECACHE_EMBEDDING_SHA256=/app/e5.sha256 \
    ROUTECACHE_EMBEDDING_MODEL_NAME=intfloat/multilingual-e5-small
USER 65532:65532
CMD ["--model-dir", "/opt/e5", "--pooling", "mean", "--query-prefix", "query: "]

FROM runtime AS bundled
USER root
ARG HF_ENDPOINT=https://huggingface.co
ADD --checksum=sha256:b9837c19ce154ff0726d398ee77abbc03a7faf0476c6f93016c84e531be7ebb5 ${HF_ENDPOINT}/Xenova/bge-small-zh-v1.5/resolve/75c43b069aac4d136ba6bc1122f995fedcfd2781/onnx/model_int8.onnx /opt/bge/model_int8.onnx
ADD --checksum=sha256:48cea5d44424912a6fd1ea647bf4fe50b55ab8b1e5879c3275f80e339e8fae26 ${HF_ENDPOINT}/Xenova/bge-small-zh-v1.5/resolve/75c43b069aac4d136ba6bc1122f995fedcfd2781/tokenizer.json /opt/bge/tokenizer.json
RUN chmod 0444 /opt/bge/model_int8.onnx /opt/bge/tokenizer.json
USER 65532:65532
