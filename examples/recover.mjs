// Observation only: this program NEVER executes or resumes business work.
import {ActionGuardClient} from '../sdk/client.ts';
const {AG_CORE_HTTP_URL,AG_CORE_TOKEN,AG_REQUEST_KEY,AG_FINGERPRINT}=process.env;
if(!AG_CORE_HTTP_URL||!AG_CORE_TOKEN||!AG_REQUEST_KEY||!AG_FINGERPRINT)throw new Error('URL,token,original request key and bound fingerprint required');
const c=new ActionGuardClient({baseURL:AG_CORE_HTTP_URL,bearerToken:AG_CORE_TOKEN});
const observation=await c.reconcile({request_key:AG_REQUEST_KEY,fingerprint:AG_FINGERPRINT});
console.log(JSON.stringify({observation,automatic_execution:false,original_identity_retained:true}));
if(observation.result.status!=='replayed')process.exitCode=2;
