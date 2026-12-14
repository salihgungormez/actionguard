import {ActionGuardClient, executeRequest, type WireResponse} from "./client.js";
// Compile-only regression controls. No credentials or requests are dispatched.
export function checkPublicTypes(client:ActionGuardClient,response:Readonly<WireResponse>){
 const input=executeRequest({plan_digest:"x",fingerprint:"y",request_key:"key",inputs:{delta:"-1"}});
 // @ts-expect-error validated input ownership is readonly
 input.request_key="changed";
 // @ts-expect-error input values must be exact strings, never lossy JS numbers
 void client.execute({plan_digest:"x",fingerprint:"y",request_key:"key",inputs:{delta:1}});
 // @ts-expect-error untrusted tenant is absent from the public wire request
 void client.execute({plan_digest:"x",fingerprint:"y",request_key:"key",inputs:{},tenant:"other"});
 // @ts-expect-error a bound fingerprint is required before dispatch
 void client.execute({plan_digest:"x",request_key:"key",inputs:{}});
 // @ts-expect-error authoritative result is readonly
 response.result.status="committed";
 // @ts-expect-error result status is a closed enum
 const status:WireResponse["result"]["status"]="success";
 return input;
}
