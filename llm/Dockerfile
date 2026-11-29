# A real model server: llama.cpp's OpenAI-compatible llama-server with the
# Qwen2.5-0.5B-Instruct weights (4-bit GGUF, 491 MB) inside the image, so a pod
# starts without downloading anything.
#
# Get the weights (sha256 74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db):
#   mkdir -p models/qwen2.5-0.5b-instruct && curl -L -o models/qwen2.5-0.5b-instruct/qwen2.5-0.5b-instruct-q4_k_m.gguf \
#     https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/resolve/main/qwen2.5-0.5b-instruct-q4_k_m.gguf
# Build (the weights folder is the build context):
#   docker build -t qwen-llm:dev -f llm/Dockerfile models/qwen2.5-0.5b-instruct
#
# The rest is configured with LLAMA_ARG_* env vars in the ModelEndpoint.

# llama.cpp server, pinned by digest (tag "server", build 12843).
FROM ghcr.io/ggml-org/llama.cpp:server@sha256:d69b6baeb6a14f7a40a87154ab98dd76bf043656321c533121d6bd6e9f515cf3

COPY qwen2.5-0.5b-instruct-q4_k_m.gguf /models/model.gguf
ENV LLAMA_ARG_MODEL=/models/model.gguf

USER 65532:65532
