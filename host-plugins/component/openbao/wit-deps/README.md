# Host contract

`wasmcloud-host/{types,secret-source}.wit` are unmodified Apache-2.0 sources
from [wasmCloud v2.14.0](https://github.com/wasmCloud/wasmCloud/tree/v2.14.0/wit/host/wit) (`d1ffd08c4dca28b39b6146bbde123b3ac8c395ed`).
They are the subset needed for `wasmcloud:host/secret-source@0.1.7`, including
`workload.owner`. The local wash override makes clean builds independent of
when the host WIT package is published to the registry.
