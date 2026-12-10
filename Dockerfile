# syntax=docker/dockerfile:1
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Generate the contract code inside the build, from the shared contracts
COPY --from=contracts /proto /contracts/proto
RUN mkdir gen && python -m grpc_tools.protoc -I /contracts/proto \
      --python_out=gen --grpc_python_out=gen $(find /contracts/proto -name '*.proto')

COPY tracker ./tracker
COPY migrations ./migrations

RUN useradd -u 10001 app && mkdir /data && chown app /data
USER app
CMD ["python", "-m", "tracker.main"]