# V16 auth contracts for mediapm Nickel config.

let shared = import "../shared/v16.ncl" in
let IntegerNumberV16 = shared.IntegerNumberV16 in

let AuthConfigV16 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV16 | optional,
}
in

let _AuthConfigV16 = AuthConfigV16 in
{
  AuthConfigV16 = _AuthConfigV16,
}
