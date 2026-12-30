# The Siesta MCP server over Streamable HTTP. A small image: the server only calls the Siesta REST
# API, so it needs neither Spark nor Java.
#
#   docker build -t balaktsis/siesta-mcp siesta-mcp
#   docker run --rm -p 127.0.0.1:8001:8001 -e SIESTA_URL=http://host.docker.internal:8000 balaktsis/siesta-mcp
#
# For stdio clients, override the command: docker run -i --rm -e SIESTA_URL=... balaktsis/siesta-mcp siesta-mcp
FROM python:3.12-slim

# Lets the MCP Registry verify that this image belongs to the server entry in server.json.
LABEL io.modelcontextprotocol.server.name="io.github.siesta-tool/siesta"
LABEL org.opencontainers.image.source="https://github.com/siesta-tool/siesta-mcp"
LABEL org.opencontainers.image.description="MCP server for Siesta (event-log indexing, querying, mining, analysis)"
LABEL org.opencontainers.image.licenses="MIT"

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && useradd --uid 1001 --no-create-home siesta

USER 1001
ENV SIESTA_MCP_TRANSPORT=http \
    SIESTA_MCP_HOST=0.0.0.0 \
    SIESTA_MCP_PORT=8001
EXPOSE 8001
CMD ["siesta-mcp"]
