# Host contract

`wasmcloud-host/{types,secret-source}.wit` are unmodified Apache-2.0 sources
from [wasmCloud b1d5462407a197c581d6c9ec017be26a9b613c6e](https://github.com/wasmCloud/wasmCloud/tree/b1d5462407a197c581d6c9ec017be26a9b613c6e/wit/host/wit).
They are the subset needed for `wasmcloud:host/secret-source@0.1.7`, including
`workload.owner`. The local wash override makes clean builds independent of
when the host WIT package is published to the registry.
