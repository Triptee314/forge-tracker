python -m grpc_tools.protoc -I ../forge-contracts/proto \
  --python_out=gen --grpc_python_out=gen \
  $(find ../forge-contracts/proto -name '*.proto')
